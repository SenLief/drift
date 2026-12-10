package droptransport

import (
	"context"
	"fmt"
	"path/filepath"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"github.com/drift/drift/internal/tunnel"
	"github.com/tailscale/tailcat"
)

const (
	// Keep warm Tailcat tunnels alive for 10 minutes of inactivity by default on desktop
	// so Drive polls, consecutive Push/Pull actions, and Drop transfers never trigger
	// frequent DERP/P2P re-handshakes, while still releasing idle memory eventually.
	defaultPoolIdleGrace = 10 * time.Minute

	// Periodic lightweight keepalive keeps NAT/DERP mappings warm and detects
	// dead tunnels (e.g. after sleep/wake or Wi-Fi switches) proactively.
	poolKeepaliveInterval = 45 * time.Second
	poolKeepaliveTimeout  = 8 * time.Second
	poolMaxMissedPings    = 2
)

type poolKey struct {
	keyFile    string
	remoteAddr string
}

type pooledClient struct {
	cli           *tailcat.Client
	connSummary   string
	refs          int
	closed        bool
	evicted       bool
	idleTimer     *time.Timer
	keepaliveStop context.CancelFunc
	keepaliveDone chan struct{}
}

var (
	clientPoolMu  sync.Mutex
	clientPool    = make(map[poolKey]*pooledClient)
	poolIdleGrace = defaultPoolIdleGrace
)

// SetPoolIdleGrace configures how long idle Tailcat client tunnels remain warm
// before being closed (e.g., shorter duration on mobile to save battery & memory).
func SetPoolIdleGrace(d time.Duration) {
	if d <= 0 {
		d = defaultPoolIdleGrace
	}
	clientPoolMu.Lock()
	poolIdleGrace = d
	clientPoolMu.Unlock()
}

// TailcatLease represents a reference-counted lease on a pooled tailcat.Client.
type TailcatLease struct {
	Client      *tailcat.Client
	ConnSummary string
	Reused      bool
	Release     func()
	Invalidate  func()
}

func probeConnSummary(ctx context.Context, cli *tailcat.Client, fallback string) string {
	dpCtx, dpCancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer dpCancel()
	if dp, err := cli.DiscoPing(dpCtx); err == nil && dp != nil {
		if dp.Endpoint != "" {
			return fmt.Sprintf("P2P 直连 %s (%dms)", dp.Endpoint, int(dp.LatencySeconds*1000))
		}
		if dp.DERPRegionCode != "" {
			return fmt.Sprintf("DERP-%s 中继 (%dms)", dp.DERPRegionCode, int(dp.LatencySeconds*1000))
		}
	}
	return fallback
}

// LiveConnSummary returns the latest recorded connection path summary
// ("P2P 直连 ..." or "DERP-xxx 中继 ...") for an active pooled Tailcat tunnel,
// without performing network I/O.
func LiveConnSummary(keyFile, remoteAddr string) string {
	key := poolKey{
		keyFile:    filepath.Clean(strings.TrimSpace(keyFile)),
		remoteAddr: strings.TrimPrefix(strings.TrimSpace(remoteAddr), "tailcat://"),
	}
	clientPoolMu.Lock()
	defer clientPoolMu.Unlock()
	if ent, ok := clientPool[key]; ok && !ent.closed && !ent.evicted {
		return ent.connSummary
	}
	return ""
}

// ProbeTailcatConnSummary runs a fresh bounded DiscoPing on an existing pooled
// Tailcat tunnel to detect live P2P <-> DERP path switches, updates the pool's
// cached summary, and returns the latest summary.
func ProbeTailcatConnSummary(ctx context.Context, keyFile, remoteAddr string) string {
	key := poolKey{
		keyFile:    filepath.Clean(strings.TrimSpace(keyFile)),
		remoteAddr: strings.TrimPrefix(strings.TrimSpace(remoteAddr), "tailcat://"),
	}
	clientPoolMu.Lock()
	ent, ok := clientPool[key]
	if !ok || ent.closed || ent.evicted {
		clientPoolMu.Unlock()
		return ""
	}
	cli, cur := ent.cli, ent.connSummary
	clientPoolMu.Unlock()

	refreshed := probeConnSummary(ctx, cli, cur)
	if refreshed != "" && refreshed != cur {
		clientPoolMu.Lock()
		if !ent.closed {
			ent.connSummary = refreshed
		}
		clientPoolMu.Unlock()
	}
	return refreshed
}

// AcquireTailcat returns a shared, pre-warmed tailcat.Client for (keyFile, remoteAddr).
// Sharing one WireGuard/netstack engine across concurrent callers dramatically cuts RSS,
// prevents DERP same-key collisions, and keeps P2P connections warm.
func AcquireTailcat(ctx context.Context, keyFile, remoteAddr string) (*TailcatLease, error) {
	key := poolKey{
		keyFile:    filepath.Clean(strings.TrimSpace(keyFile)),
		remoteAddr: strings.TrimSpace(remoteAddr),
	}

	clientPoolMu.Lock()
	if ent, ok := clientPool[key]; ok && !ent.closed && !ent.evicted {
		if ent.idleTimer != nil {
			ent.idleTimer.Stop()
			ent.idleTimer = nil
		}
		ent.refs++
		cli, summary := ent.cli, ent.connSummary
		clientPoolMu.Unlock()
		// Refresh live path asynchronously on reuse so callers never stall up to 1.5s
		// waiting on DiscoPing while still updating DERP -> P2P direct upgrades in the background.
		go func(c *tailcat.Client, cur string, target *pooledClient) {
			rctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
			defer cancel()
			if refreshed := probeConnSummary(rctx, c, cur); refreshed != cur {
				clientPoolMu.Lock()
				if !target.closed {
					target.connSummary = refreshed
				}
				clientPoolMu.Unlock()
			}
		}(cli, summary, ent)
		return &TailcatLease{
			Client:      cli,
			ConnSummary: summary,
			Reused:      true,
			Release:     makeRelease(key, ent),
			Invalidate:  makeInvalidate(key, ent),
		}, nil
	}
	clientPoolMu.Unlock()

	cli, err := tunnel.NewClient(key.keyFile, key.remoteAddr)
	if err != nil {
		return nil, err
	}

	pingCtx, pingCancel := context.WithTimeout(ctx, 15*time.Second)
	pingRes, pingErr := cli.Ping(pingCtx)
	pingCancel()
	if pingErr != nil {
		_ = cli.Close()
		return nil, fmt.Errorf("tailcat tunnel connect failed: %w", pingErr)
	}

	connSummary := probeConnSummary(ctx, cli, fmt.Sprintf("Tailcat %dms", pingRes.Latency.Milliseconds()))

	clientPoolMu.Lock()
	if existing, ok := clientPool[key]; ok && !existing.closed && !existing.evicted {
		if existing.idleTimer != nil {
			existing.idleTimer.Stop()
			existing.idleTimer = nil
		}
		existing.refs++
		winCli, winSummary := existing.cli, existing.connSummary
		clientPoolMu.Unlock()
		_ = cli.Close()
		return &TailcatLease{
			Client:      winCli,
			ConnSummary: winSummary,
			Reused:      true,
			Release:     makeRelease(key, existing),
			Invalidate:  makeInvalidate(key, existing),
		}, nil
	}
	kaCtx, kaCancel := context.WithCancel(context.Background())
	ent := &pooledClient{
		cli:           cli,
		connSummary:   connSummary,
		refs:          1,
		keepaliveStop: kaCancel,
		keepaliveDone: make(chan struct{}),
	}
	clientPool[key] = ent
	clientPoolMu.Unlock()

	go runPoolKeepalive(kaCtx, key, ent)

	return &TailcatLease{
		Client:      cli,
		ConnSummary: connSummary,
		Reused:      false,
		Release:     makeRelease(key, ent),
		Invalidate:  makeInvalidate(key, ent),
	}, nil
}

func runPoolKeepalive(ctx context.Context, key poolKey, ent *pooledClient) {
	defer close(ent.keepaliveDone)
	tk := time.NewTicker(poolKeepaliveInterval)
	defer tk.Stop()

	missed := 0
	for {
		select {
		case <-ctx.Done():
			return
		case <-tk.C:
			pctx, cancel := context.WithTimeout(ctx, poolKeepaliveTimeout)
			_, err := ent.cli.Ping(pctx)
			cancel()
			if ctx.Err() != nil {
				return
			}
			if err != nil {
				missed++
				if missed >= poolMaxMissedPings {
					// Evict dead tunnel from the pool so subsequent callers dial fresh.
					evictEntry(key, ent)
					return
				}
			} else {
				missed = 0
				if refreshed := probeConnSummary(ctx, ent.cli, ""); refreshed != "" {
					clientPoolMu.Lock()
					if !ent.closed {
						ent.connSummary = refreshed
					}
					clientPoolMu.Unlock()
				}
			}
		}
	}
}

func evictEntry(key poolKey, ent *pooledClient) {
	clientPoolMu.Lock()
	if ent.closed {
		clientPoolMu.Unlock()
		return
	}
	ent.evicted = true
	if clientPool[key] == ent {
		delete(clientPool, key)
	}
	if ent.idleTimer != nil {
		ent.idleTimer.Stop()
		ent.idleTimer = nil
	}
	kaStop := ent.keepaliveStop
	var cliToClose *tailcat.Client
	if ent.refs <= 0 {
		ent.closed = true
		cliToClose = ent.cli
	}
	clientPoolMu.Unlock()

	if kaStop != nil {
		kaStop()
	}
	if cliToClose != nil {
		_ = cliToClose.Close()
		debug.FreeOSMemory()
	}
}

func makeInvalidate(key poolKey, ent *pooledClient) func() {
	var once sync.Once
	return func() {
		once.Do(func() {
			evictEntry(key, ent)
		})
	}
}

func makeRelease(key poolKey, ent *pooledClient) func() {
	var once sync.Once
	return func() {
		once.Do(func() {
			var cliToClose *tailcat.Client
			var kaStop context.CancelFunc
			var kaDone chan struct{}

			clientPoolMu.Lock()
			if ent.closed {
				clientPoolMu.Unlock()
				return
			}
			ent.refs--
			if ent.refs > 0 {
				clientPoolMu.Unlock()
				return
			}
			if ent.evicted {
				ent.closed = true
				if clientPool[key] == ent {
					delete(clientPool, key)
				}
				if ent.idleTimer != nil {
					ent.idleTimer.Stop()
					ent.idleTimer = nil
				}
				cliToClose = ent.cli
				kaStop = ent.keepaliveStop
				kaDone = ent.keepaliveDone
				clientPoolMu.Unlock()
				if kaStop != nil {
					kaStop()
				}
				if kaDone != nil {
					<-kaDone
				}
				_ = cliToClose.Close()
				debug.FreeOSMemory()
				return
			}
			if ent.idleTimer != nil {
				ent.idleTimer.Stop()
			}
			idleGrace := poolIdleGrace
			ent.idleTimer = time.AfterFunc(idleGrace, func() {
				clientPoolMu.Lock()
				if ent.closed || ent.refs > 0 {
					clientPoolMu.Unlock()
					return
				}
				ent.closed = true
				if clientPool[key] == ent {
					delete(clientPool, key)
				}
				cli := ent.cli
				stopKA := ent.keepaliveStop
				doneKA := ent.keepaliveDone
				clientPoolMu.Unlock()
				if stopKA != nil {
					stopKA()
				}
				if doneKA != nil {
					<-doneKA
				}
				_ = cli.Close()
				debug.FreeOSMemory()
			})
			clientPoolMu.Unlock()
		})
	}
}

// EvictIdle evicts all currently unreferenced pooled tunnels (useful on mobile network changes
// such as Wi-Fi <-> Cellular transitions without interrupting active in-flight transfers).
func EvictIdle() {
	type closing struct {
		cli    *tailcat.Client
		kaStop context.CancelFunc
		kaDone chan struct{}
	}
	clientPoolMu.Lock()
	var toClose []closing
	for k, ent := range clientPool {
		if ent.refs > 0 {
			continue
		}
		if ent.idleTimer != nil {
			ent.idleTimer.Stop()
			ent.idleTimer = nil
		}
		if !ent.closed {
			ent.closed = true
			toClose = append(toClose, closing{
				cli:    ent.cli,
				kaStop: ent.keepaliveStop,
				kaDone: ent.keepaliveDone,
			})
		}
		delete(clientPool, k)
	}
	clientPoolMu.Unlock()

	for _, item := range toClose {
		if item.kaStop != nil {
			item.kaStop()
		}
		if item.kaDone != nil {
			<-item.kaDone
		}
		_ = item.cli.Close()
	}
	if len(toClose) > 0 {
		debug.FreeOSMemory()
	}
}

// ClosePool closes all pooled Tailcat clients immediately (e.g., on graceful app exit)
// and asks the Go runtime to return freed pages to the OS.
func ClosePool() {
	type closing struct {
		cli    *tailcat.Client
		kaStop context.CancelFunc
		kaDone chan struct{}
	}
	clientPoolMu.Lock()
	toClose := make([]closing, 0, len(clientPool))
	for k, ent := range clientPool {
		if ent.idleTimer != nil {
			ent.idleTimer.Stop()
			ent.idleTimer = nil
		}
		if !ent.closed {
			ent.closed = true
			toClose = append(toClose, closing{
				cli:    ent.cli,
				kaStop: ent.keepaliveStop,
				kaDone: ent.keepaliveDone,
			})
		}
		delete(clientPool, k)
	}
	clientPoolMu.Unlock()

	for _, item := range toClose {
		if item.kaStop != nil {
			item.kaStop()
		}
		if item.kaDone != nil {
			<-item.kaDone
		}
		_ = item.cli.Close()
	}
	if len(toClose) > 0 {
		debug.FreeOSMemory()
	}
}

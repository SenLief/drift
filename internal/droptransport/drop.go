package droptransport

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	"github.com/drift/drift/internal/drop"
	"github.com/drift/drift/internal/tunnel"
)

// PeerStatus values returned by ResolveAndVerifyPeer.
const (
	PeerStatusOnline   = "online"
	PeerStatusUnpaired = "unpaired"
	PeerStatusOffline  = "offline"
)

// NormalizeAddr trims whitespace and prepends "tailcat://" when given a bare
// Tailcat address ("tc...") without a scheme.
func NormalizeAddr(raw string) string {
	return drop.NormalizeAddr(raw)
}

// PeerRoute holds all known endpoints and optional mutual pairing credentials for one device.
type PeerRoute struct {
	LANAddr     string
	TailcatAddr string
	PairToken   string
	DERPNodes   []drop.DERPNode
}

// SelfAnnounce carries our own current endpoints when checking pairing status so the peer
// can refresh our latest LAN IP, Tailcat address, and backup DERP list seamlessly.
type SelfAnnounce struct {
	DeviceName string
	LANURL     string
	TailcatURL string
	DERPNodes  []drop.DERPNode
}

// PeerCheckOutcome reports reachability, mutual pairing validity, optimal active route
// (LAN HTTP fast-path vs Tailcat P2P), latency, and any refreshed remote endpoints.
type PeerCheckOutcome struct {
	Status         string // "online", "unpaired", or "offline"
	ActiveURL      string // optimal endpoint to use for transfer
	RouteKind      string // "lan" or "tailcat"
	ConnSummary    string // live path summary, e.g. "局域网直连 (2ms)", "P2P 直连 ...", "DERP-hkg 中继 (45ms)"
	Latency        time.Duration
	PeerName       string
	PeerLANURL     string
	PeerTailcatURL string
	PeerDERPNodes  []drop.DERPNode
}

type dialedDrop struct {
	client      *http.Client
	baseURL     string
	reused      bool
	connSummary string
	invalidate  func()
	cleanup     func()
}

func dialDrop(ctx context.Context, keyFile, targetURL string, timeout time.Duration) (*dialedDrop, error) {
	destURL := NormalizeAddr(targetURL)
	if tcAddr, ok := strings.CutPrefix(destURL, "tailcat://"); ok {
		lease, err := AcquireTailcat(ctx, keyFile, tcAddr)
		if err != nil {
			return nil, fmt.Errorf("tailcat peer unreachable: %w", err)
		}
		tr := &http.Transport{
			MaxIdleConns:          2,
			IdleConnTimeout:       30 * time.Second,
			ResponseHeaderTimeout: 30 * time.Second,
			ForceAttemptHTTP2:     false,
			DialContext: func(dctx context.Context, _, _ string) (net.Conn, error) {
				conn, derr := lease.Client.DialTCPPort(dctx, drop.VirtualPort)
				if derr != nil && dctx.Err() == nil {
					lease.Invalidate()
				}
				return conn, derr
			},
		}
		return &dialedDrop{
			client:      &http.Client{Timeout: timeout, Transport: tr},
			baseURL:     "http://tailcat.local",
			reused:      lease.Reused,
			connSummary: lease.ConnSummary,
			invalidate:  lease.Invalidate,
			cleanup: func() {
				tr.CloseIdleConnections()
				lease.Release()
			},
		}, nil
	}
	tr := &http.Transport{
		MaxIdleConns:          2,
		IdleConnTimeout:       30 * time.Second,
		ResponseHeaderTimeout: 30 * time.Second,
		ForceAttemptHTTP2:     false,
	}
	return &dialedDrop{
		client:      &http.Client{Timeout: timeout, Transport: tr},
		baseURL:     destURL,
		connSummary: "局域网直连",
		invalidate:  func() {},
		cleanup:     tr.CloseIdleConnections,
	}, nil
}

// PairWithPeer sends a bidirectional POST /v1/pair handshake, racing LAN HTTP
// fast-path and Tailcat P2P/DERP in parallel so same-LAN pairing completes in
// milliseconds while cross-network pairing does not wait for a 2s LAN timeout.
func PairWithPeer(ctx context.Context, keyFile, lanAddr, tailcatAddr string, req drop.PairRequest) (drop.PairResponse, string, error) {
	lanAddr = strings.TrimSpace(lanAddr)
	tailcatAddr = NormalizeAddr(tailcatAddr)
	if lanAddr == "" && tailcatAddr == "" {
		return drop.PairResponse{}, "", errors.New("no reachable address for pairing")
	}

	pairOnce := func(pctx context.Context, addr, kind string, timeout time.Duration) (drop.PairResponse, string, error) {
		cctx, cancel := context.WithTimeout(pctx, timeout)
		defer cancel()
		d, err := dialDrop(cctx, keyFile, addr, timeout)
		if err != nil {
			return drop.PairResponse{}, kind, err
		}
		defer d.cleanup()
		resp, perr := drop.SendPair(cctx, d.client, d.baseURL, req)
		return resp, kind, perr
	}

	// Single-path fast cases.
	if lanAddr != "" && tailcatAddr == "" {
		return pairOnce(ctx, lanAddr, "lan", 2500*time.Millisecond)
	}
	if lanAddr == "" && tailcatAddr != "" {
		return pairOnce(ctx, tailcatAddr, "tailcat", 18*time.Second)
	}

	// Dual-path race: start LAN immediately; give LAN a tiny 150ms head start so
	// same-LAN pairing never even initializes a Tailcat tunnel, then launch Tailcat
	// in parallel so off-LAN pairing does not waste 2s waiting for LAN timeout.
	raceCtx, cancelRace := context.WithCancel(ctx)
	defer cancelRace()

	type pairOutcome struct {
		resp drop.PairResponse
		kind string
		err  error
	}
	ch := make(chan pairOutcome, 2)

	go func() {
		resp, kind, err := pairOnce(raceCtx, lanAddr, "lan", 2*time.Second)
		ch <- pairOutcome{resp: resp, kind: kind, err: err}
	}()

	tcStarted := false
	startTC := func() {
		if tcStarted {
			return
		}
		tcStarted = true
		go func() {
			resp, kind, err := pairOnce(raceCtx, tailcatAddr, "tailcat", 18*time.Second)
			ch <- pairOutcome{resp: resp, kind: kind, err: err}
		}()
	}

	headStart := time.NewTimer(150 * time.Millisecond)
	defer headStart.Stop()

	var (
		received int
		expected = 1
		lastErr  error
	)
	for received < expected {
		if !tcStarted {
			select {
			case out := <-ch:
				received++
				if out.err == nil || strings.Contains(out.err.Error(), "pairing rejected:") {
					cancelRace()
					return out.resp, out.kind, out.err
				}
				lastErr = out.err
				// LAN failed quickly (e.g. ECONNREFUSED/no route) -> launch Tailcat immediately.
				expected = 2
				startTC()
			case <-headStart.C:
				expected = 2
				startTC()
			case <-ctx.Done():
				return drop.PairResponse{}, "", ctx.Err()
			}
		} else {
			select {
			case out := <-ch:
				received++
				if out.err == nil || strings.Contains(out.err.Error(), "pairing rejected:") {
					cancelRace()
					return out.resp, out.kind, out.err
				}
				lastErr = out.err
			case <-ctx.Done():
				return drop.PairResponse{}, "", ctx.Err()
			}
		}
	}
	if lastErr != nil {
		return drop.PairResponse{}, "", lastErr
	}
	return drop.PairResponse{}, "", errors.New("no reachable address for pairing")
}

func isLoopbackHTTPURL(raw string) bool {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.Host == "" {
		return true
	}
	h := strings.ToLower(strings.TrimSpace(u.Hostname()))
	if h == "" || h == "localhost" {
		return true
	}
	if ip := net.ParseIP(h); ip != nil && ip.IsLoopback() {
		return true
	}
	return false
}

func tryLANPairCheck(ctx context.Context, keyFile, lanAddr, token string, self SelfAnnounce, timeout time.Duration) (PeerCheckOutcome, bool) {
	lanCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	start := time.Now()
	d, err := dialDrop(lanCtx, keyFile, lanAddr, timeout)
	if err != nil {
		return PeerCheckOutcome{}, false
	}
	defer d.cleanup()
	res, cerr := drop.CheckPair(lanCtx, d.client, d.baseURL, drop.PairCheckRequest{
		PairToken:      token,
		PeerName:       self.DeviceName,
		PeerLANURL:     self.LANURL,
		PeerTailcatURL: self.TailcatURL,
		DERPNodes:      self.DERPNodes,
	})
	if errors.Is(cerr, drop.ErrUnpaired) {
		return PeerCheckOutcome{Status: PeerStatusUnpaired, ActiveURL: lanAddr, RouteKind: "lan"}, true
	}
	if cerr != nil {
		return PeerCheckOutcome{}, false
	}
	lat := time.Since(start)
	return PeerCheckOutcome{
		Status:         PeerStatusOnline,
		ActiveURL:      lanAddr,
		RouteKind:      "lan",
		ConnSummary:    fmt.Sprintf("局域网直连 (%dms)", lat.Milliseconds()),
		Latency:        lat,
		PeerName:       res.DeviceName,
		PeerLANURL:     res.LANURL,
		PeerTailcatURL: res.TailcatURL,
		PeerDERPNodes:  res.DERPNodes,
	}, true
}

// ResolveAndVerifyPeer implements Strategy B smart routing + pre-send verification:
//  1. Tries LAN HTTP fast-path first (fast 1.2s timeout, full LAN speed & offline-capable).
//  2. Silently falls back to Tailcat P2P if LAN is unavailable.
//  3. When Tailcat returns a refreshed PeerLANURL different from the previously tried LANAddr,
//     immediately probes that fresh LAN endpoint so transfers upgrade to LAN without waiting.
//  4. When PairToken is present, calls POST /v1/pair/check to verify mutual trust and detect
//     remote removal (Status="unpaired") while refreshing any updated LAN/Tailcat addresses.
func ResolveAndVerifyPeer(ctx context.Context, keyFile string, route PeerRoute, self SelfAnnounce) PeerCheckOutcome {
	lanAddr := strings.TrimSpace(route.LANAddr)
	tcAddr := NormalizeAddr(route.TailcatAddr)
	token := strings.TrimSpace(route.PairToken)

	// 1. LAN HTTP fast-path
	if lanAddr != "" {
		if token != "" {
			if out, ok := tryLANPairCheck(ctx, keyFile, lanAddr, token, self, 1200*time.Millisecond); ok {
				return out
			}
		} else {
			if ok, lat := probeTCP(ctx, lanAddr, 900*time.Millisecond); ok {
				return PeerCheckOutcome{
					Status:      PeerStatusOnline,
					ActiveURL:   lanAddr,
					RouteKind:   "lan",
					ConnSummary: fmt.Sprintf("局域网直连 (%dms)", lat.Milliseconds()),
					Latency:     lat,
				}
			}
		}
	}

	// 2. Tailcat P2P fallback (auto LAN P2P direct via Disco, or cross-network P2P / DERP).
	// Merge self.DERPNodes and route.DERPNodes so peers that both switched to the same
	// custom DERP (replacing official DERP) discover each other immediately without re-pairing.
	if tcAddr != "" {
		candidates := buildTailcatCandidates(tcAddr, self.DERPNodes, route.DERPNodes)

		for idx, candTC := range candidates {
			if ctx.Err() != nil {
				break
			}
			dialTimeout := 6 * time.Second
			if idx > 0 {
				dialTimeout = 5 * time.Second
			}
			if token != "" {
				checkTC := func() (PeerCheckOutcome, bool) {
					tcCtx, cancel := context.WithTimeout(ctx, dialTimeout)
					defer cancel()
					start := time.Now()
					d, err := dialDrop(tcCtx, keyFile, candTC, dialTimeout)
					if err != nil {
						return PeerCheckOutcome{Status: PeerStatusOffline}, false
					}
					defer d.cleanup()
					res, cerr := drop.CheckPair(tcCtx, d.client, d.baseURL, drop.PairCheckRequest{
						PairToken:      token,
						PeerName:       self.DeviceName,
						PeerLANURL:     self.LANURL,
						PeerTailcatURL: self.TailcatURL,
						DERPNodes:      self.DERPNodes,
					})
					if errors.Is(cerr, drop.ErrUnpaired) {
						return PeerCheckOutcome{Status: PeerStatusUnpaired, ActiveURL: candTC, RouteKind: "tailcat"}, false
					}
					if cerr != nil {
						if d.reused && ctx.Err() == nil {
							d.invalidate()
							return PeerCheckOutcome{Status: PeerStatusOffline}, true
						}
						return PeerCheckOutcome{Status: PeerStatusOffline}, false
					}
					cs := ProbeTailcatConnSummary(tcCtx, keyFile, candTC)
					if cs == "" {
						cs = d.connSummary
					}
					peerTC := strings.TrimSpace(res.TailcatURL)
					if peerTC == "" && idx > 0 {
						peerTC = candTC
					}
					freshLAN := strings.TrimSpace(res.LANURL)
					if freshLAN != "" && freshLAN != lanAddr && !isLoopbackHTTPURL(freshLAN) {
						if lanOut, ok := tryLANPairCheck(ctx, keyFile, freshLAN, token, self, 800*time.Millisecond); ok && lanOut.Status == PeerStatusOnline {
							if lanOut.PeerLANURL == "" {
								lanOut.PeerLANURL = freshLAN
							}
							if lanOut.PeerTailcatURL == "" {
								lanOut.PeerTailcatURL = peerTC
							}
							if len(lanOut.PeerDERPNodes) == 0 {
								lanOut.PeerDERPNodes = res.DERPNodes
							}
							return lanOut, false
						}
					}
					return PeerCheckOutcome{
						Status:         PeerStatusOnline,
						ActiveURL:      candTC,
						RouteKind:      "tailcat",
						ConnSummary:    cs,
						Latency:        time.Since(start),
						PeerName:       res.DeviceName,
						PeerLANURL:     freshLAN,
						PeerTailcatURL: peerTC,
						PeerDERPNodes:  res.DERPNodes,
					}, false
				}
				out, retry := checkTC()
				if out.Status == PeerStatusOffline && retry {
					out, _ = checkTC()
				}
				if out.Status != PeerStatusOffline {
					return out
				}
				continue
			}

			if ok, lat := ProbePeer(ctx, keyFile, candTC); ok {
				cs := ProbeTailcatConnSummary(ctx, keyFile, candTC)
				peerTC := ""
				if idx > 0 {
					peerTC = candTC
				}
				return PeerCheckOutcome{
					Status:         PeerStatusOnline,
					ActiveURL:      candTC,
					RouteKind:      "tailcat",
					ConnSummary:    cs,
					Latency:        lat,
					PeerTailcatURL: peerTC,
				}
			}
		}
	}

	return PeerCheckOutcome{Status: PeerStatusOffline}
}

// buildTailcatCandidates constructs the ordered list of tailcat://tc... addresses
// to try when reaching a saved peer. When the local device has custom DERP nodes
// configured (replacing official DERP) and tcAddr still embeds a different/official
// DERP, our own custom DERP candidates are tried first so peers on the same custom
// DERP discover each other immediately without waiting for official DERP timeouts.
func buildTailcatCandidates(tcAddr string, selfNodes, peerNodes []drop.DERPNode) []string {
	enabledSelf := tunnel.EnabledDERPNodes(selfNodes)
	selfBackups := tunnel.BuildBackupTailcatAddrs(tcAddr, enabledSelf)
	tcAlreadyOnSelf := len(enabledSelf) > 0 && len(selfBackups) < len(enabledSelf)

	seen := make(map[string]struct{}, 1+len(selfBackups)+len(peerNodes))
	out := make([]string, 0, 1+len(selfBackups)+len(peerNodes))
	add := func(addr string) {
		if addr == "" {
			return
		}
		if _, dup := seen[addr]; dup {
			return
		}
		seen[addr] = struct{}{}
		out = append(out, addr)
	}

	if len(enabledSelf) > 0 && !tcAlreadyOnSelf {
		for _, a := range selfBackups {
			add(a)
		}
		add(tcAddr)
	} else {
		add(tcAddr)
		for _, a := range selfBackups {
			add(a)
		}
	}
	for _, a := range tunnel.BuildBackupTailcatAddrs(tcAddr, peerNodes) {
		add(a)
	}
	return out
}

func probeTCP(ctx context.Context, dest string, timeout time.Duration) (bool, time.Duration) {
	u, err := url.Parse(dest)
	if err != nil || u.Host == "" {
		return false, 0
	}
	hostPort := u.Host
	if _, _, err := net.SplitHostPort(hostPort); err != nil {
		if u.Scheme == "https" {
			hostPort = net.JoinHostPort(hostPort, "443")
		} else {
			hostPort = net.JoinHostPort(hostPort, "80")
		}
	}
	dialCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	start := time.Now()
	conn, err := (&net.Dialer{}).DialContext(dialCtx, "tcp", hostPort)
	if err != nil {
		return false, 0
	}
	_ = conn.Close()
	return true, time.Since(start)
}

// SendText sends a UTF-8 text snippet to either a direct HTTP base URL
// or a Tailcat peer address (tailcat://<addr> or bare tc...) over virtual port 7777.
// If a cached Tailcat tunnel went stale (e.g., sleep/wake or network switch), it retries once transparently.
func SendText(ctx context.Context, keyFile, deviceName, targetURL, text string) error {
	return SendTextWithRoute(ctx, SendTextOptions{
		KeyFile:    keyFile,
		DeviceName: deviceName,
		TargetURL:  targetURL,
		Text:       text,
	})
}

// SendTextOptions configures a Drop text transfer with optional dual-path routing & pre-send verification.
type SendTextOptions struct {
	KeyFile         string
	DeviceName      string
	TargetURL       string
	LANAddr         string
	TailcatAddr     string
	PairToken       string
	Self            SelfAnnounce
	Text            string
	OnRouteResolved func(PeerCheckOutcome)
}

// SendTextWithRoute verifies reachability/pairing and picks LAN fast-path or Tailcat P2P before sending text.
func SendTextWithRoute(ctx context.Context, opts SendTextOptions) error {
	targetURL := opts.TargetURL
	resolved := false
	if opts.LANAddr != "" || opts.TailcatAddr != "" {
		outcome := ResolveAndVerifyPeer(ctx, opts.KeyFile, PeerRoute{
			LANAddr:     opts.LANAddr,
			TailcatAddr: opts.TailcatAddr,
			PairToken:   opts.PairToken,
		}, opts.Self)
		if opts.OnRouteResolved != nil {
			opts.OnRouteResolved(outcome)
		}
		resolved = true
		switch outcome.Status {
		case PeerStatusUnpaired:
			return drop.ErrUnpaired
		case PeerStatusOffline:
			return errors.New("设备离线或未开启接收服务")
		default:
			targetURL = outcome.ActiveURL
		}
	}

	attempt := func() (bool, error) {
		d, err := dialDrop(ctx, opts.KeyFile, targetURL, 30*time.Second)
		if err != nil {
			return false, err
		}
		defer d.cleanup()
		if !resolved && opts.OnRouteResolved != nil {
			rk := "lan"
			if strings.HasPrefix(NormalizeAddr(targetURL), "tailcat://") {
				rk = "tailcat"
			}
			opts.OnRouteResolved(PeerCheckOutcome{
				Status:      PeerStatusOnline,
				ActiveURL:   targetURL,
				RouteKind:   rk,
				ConnSummary: d.connSummary,
			})
		}
		err = drop.SendTextWithToken(ctx, d.client, d.baseURL, opts.DeviceName, opts.Text, opts.PairToken)
		if err != nil && d.reused && ctx.Err() == nil && !errors.Is(err, drop.ErrUnpaired) && !strings.Contains(err.Error(), "drop rejected:") {
			d.invalidate()
			return true, err
		}
		return false, err
	}
	retry, err := attempt()
	if err != nil && retry {
		_, err = attempt()
	}
	return err
}

// ProbePeer performs a lightweight reachability check for a saved Drop peer
// (TCP connect for http(s)://, or pooled Tailcat Ping for tailcat://).
func ProbePeer(ctx context.Context, keyFile, targetURL string) (bool, time.Duration) {
	dest := NormalizeAddr(targetURL)
	if dest == "" {
		return false, 0
	}
	if tcAddr, ok := strings.CutPrefix(dest, "tailcat://"); ok {
		probeCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
		defer cancel()
		lease, err := AcquireTailcat(probeCtx, keyFile, tcAddr)
		if err != nil {
			return false, 0
		}
		defer lease.Release()
		res, err := lease.Client.Ping(probeCtx)
		if err != nil {
			lease.Invalidate()
			return false, 0
		}
		return true, res.Latency
	}
	return probeTCP(ctx, dest, 1500*time.Millisecond)
}

// SendFilesOptions configures a Drop file transfer over LAN HTTP or Tailcat P2P.
type SendFilesOptions struct {
	KeyFile         string
	DeviceName      string
	TargetURL       string
	LANAddr         string
	TailcatAddr     string
	PairToken       string
	Self            SelfAnnounce
	PeerName        string
	Paths           []string
	Sources         []drop.SendSource
	Pause           *drop.PauseController
	OnProgress      func(drop.TransferProgress)
	OnRouteResolved func(PeerCheckOutcome)
}

// SendFiles sends files, folders, or custom sources with live progress and pause/resume support.
// When LANAddr/TailcatAddr are supplied, verifies online + mutual pairing status first and picks
// the optimal route (LAN fast-path -> Tailcat fallback).
func SendFiles(ctx context.Context, opts SendFilesOptions) error {
	targetURL := opts.TargetURL
	resolved := false
	if opts.LANAddr != "" || opts.TailcatAddr != "" {
		outcome := ResolveAndVerifyPeer(ctx, opts.KeyFile, PeerRoute{
			LANAddr:     opts.LANAddr,
			TailcatAddr: opts.TailcatAddr,
			PairToken:   opts.PairToken,
		}, opts.Self)
		if opts.OnRouteResolved != nil {
			opts.OnRouteResolved(outcome)
		}
		resolved = true
		switch outcome.Status {
		case PeerStatusUnpaired:
			return drop.ErrUnpaired
		case PeerStatusOffline:
			return errors.New("设备离线或未开启接收服务")
		default:
			targetURL = outcome.ActiveURL
		}
	}

	attempt := func() (bool, error) {
		d, err := dialDrop(ctx, opts.KeyFile, targetURL, 0)
		if err != nil {
			return false, err
		}
		defer d.cleanup()
		if !resolved && opts.OnRouteResolved != nil {
			rk := "lan"
			if strings.HasPrefix(NormalizeAddr(targetURL), "tailcat://") {
				rk = "tailcat"
			}
			opts.OnRouteResolved(PeerCheckOutcome{
				Status:      PeerStatusOnline,
				ActiveURL:   targetURL,
				RouteKind:   rk,
				ConnSummary: d.connSummary,
			})
		}
		var madeProgress atomic.Bool
		err = drop.SendWithOptions(ctx, drop.SendOptions{
			Client:     d.client,
			BaseURL:    d.baseURL,
			SenderName: opts.DeviceName,
			PeerName:   opts.PeerName,
			PairToken:  opts.PairToken,
			Paths:      opts.Paths,
			Sources:    opts.Sources,
			Pause:      opts.Pause,
			OnProgress: func(p drop.TransferProgress) {
				if p.BytesDone > 0 {
					madeProgress.Store(true)
				}
				if opts.OnProgress != nil {
					opts.OnProgress(p)
				}
			},
		})
		if err != nil && d.reused && !madeProgress.Load() && ctx.Err() == nil && !errors.Is(err, drop.ErrUnpaired) && !strings.Contains(err.Error(), "drop rejected:") {
			d.invalidate()
			return true, err
		}
		return false, err
	}
	retry, err := attempt()
	if err != nil && retry {
		_, err = attempt()
	}
	return err
}

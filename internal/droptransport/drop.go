package droptransport

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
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

	lanDropNegativeTTL        = 25 * time.Second
	lanHappyEyeballsHeadStart = 350 * time.Millisecond
	lanTailcatGraceWait       = 450 * time.Millisecond
)

var (
	lanDropNegCacheMu sync.Mutex
	lanDropNegCache   = map[string]time.Time{}

	// sharedLANTransport reuses warm keep-alive TCP connections across pre-send
	// /v1/pair/check and subsequent /v1/offer, /v1/upload, and /v1/text calls,
	// with 256 KiB socket buffers for multi-gigabit LAN throughput.
	sharedLANTransport = &http.Transport{
		MaxIdleConns:          16,
		MaxIdleConnsPerHost:   8,
		IdleConnTimeout:       30 * time.Second,
		ResponseHeaderTimeout: 30 * time.Second,
		WriteBufferSize:       256 * 1024,
		ReadBufferSize:        256 * 1024,
		ForceAttemptHTTP2:     false,
	}

	// allowLoopbackFreshLANForTest permits unit tests to exercise Tailcat -> freshLAN
	// upgrade against 127.0.0.1 loopback listeners. Always false in production.
	allowLoopbackFreshLANForTest bool
)

// ResetLANDropCache clears all cached negative LAN reachability entries for Drop
// and closes idle LAN HTTP sockets (e.g. on OS network change or manual peer refresh).
func ResetLANDropCache() {
	lanDropNegCacheMu.Lock()
	clear(lanDropNegCache)
	lanDropNegCacheMu.Unlock()
	sharedLANTransport.CloseIdleConnections()
}

// ClearLANDropNegativeCache removes a single LAN endpoint from the negative cache
// (e.g. when LAN multicast discovery hears a beacon from that peer).
func ClearLANDropNegativeCache(lanAddr string) {
	key := strings.TrimRight(strings.TrimSpace(lanAddr), "/")
	if key == "" {
		return
	}
	lanDropNegCacheMu.Lock()
	delete(lanDropNegCache, key)
	lanDropNegCacheMu.Unlock()
}

func isLANDropNegCached(lanAddr string) bool {
	key := strings.TrimRight(strings.TrimSpace(lanAddr), "/")
	if key == "" {
		return false
	}
	now := time.Now()
	lanDropNegCacheMu.Lock()
	exp, ok := lanDropNegCache[key]
	if ok && !now.Before(exp) {
		delete(lanDropNegCache, key)
		ok = false
	}
	lanDropNegCacheMu.Unlock()
	return ok
}

func markLANDropNegCached(lanAddr string) {
	key := strings.TrimRight(strings.TrimSpace(lanAddr), "/")
	if key == "" {
		return
	}
	lanDropNegCacheMu.Lock()
	if len(lanDropNegCache) > 128 {
		clear(lanDropNegCache)
	}
	lanDropNegCache[key] = time.Now().Add(lanDropNegativeTTL)
	lanDropNegCacheMu.Unlock()
}

// NormalizeAddr trims whitespace and prepends "tailcat://" when given a bare
// Tailcat address ("tc...") without a scheme.
func NormalizeAddr(raw string) string {
	return drop.NormalizeAddr(raw)
}

// SplitRouteAddrs normalizes optional LAN and Tailcat endpoints, falling back to
// classifying addr when neither explicit endpoint is provided.
func SplitRouteAddrs(addr, lanAddr, tailcatAddr string) (lan, tc string) {
	lan = strings.TrimSpace(lanAddr)
	tc = NormalizeAddr(tailcatAddr)
	if lan == "" && tc == "" {
		norm := NormalizeAddr(addr)
		if strings.HasPrefix(norm, "tailcat://") {
			tc = norm
		} else {
			lan = norm
		}
	}
	return lan, tc
}

// PeerRoute holds all known endpoints and optional mutual pairing credentials for one device.
type PeerRoute struct {
	NodeKey     string
	LANAddr     string
	TailcatAddr string
	PairToken   string
	DERPNodes   []drop.DERPNode
}

// SelfAnnounce carries our own current endpoints when checking pairing status so the peer
// can refresh our latest NodeKey, LAN/hotspot IPs, Tailcat address, and backup DERP list seamlessly.
type SelfAnnounce struct {
	DeviceName string
	NodeKey    string
	LANURL     string
	LANURLs    []string
	TailcatURL string
	DERPNodes  []drop.DERPNode
}

// AllLANURLs returns our primary LANURL combined with any additional LANURLs.
func (s SelfAnnounce) AllLANURLs() []string {
	if len(s.LANURLs) == 0 && strings.TrimSpace(s.LANURL) == "" {
		return nil
	}
	out := make([]string, 0, 1+len(s.LANURLs))
	if u := strings.TrimSpace(s.LANURL); u != "" {
		out = append(out, u)
	}
	out = append(out, s.LANURLs...)
	return out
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
	PeerNodeKey    string
	PeerLANURL     string
	PeerLANURLs    []string
	PeerTailcatURL string
	PeerDERPNodes  []drop.DERPNode
}

// FormatLogSummary returns a concise human-readable route label (including the active
// LAN URL when sending over LAN) shared by desktop GUI and mobile send logs.
func (o PeerCheckOutcome) FormatLogSummary() string {
	desc := strings.TrimSpace(o.ConnSummary)
	if desc == "" {
		switch o.RouteKind {
		case "lan":
			desc = "局域网直连"
		case "tailcat":
			desc = "Tailcat 跨网"
		}
	}
	if o.RouteKind == "lan" && o.ActiveURL != "" && !strings.Contains(desc, o.ActiveURL) {
		desc += " (" + o.ActiveURL + ")"
	}
	return desc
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
			MaxIdleConns:          4,
			MaxIdleConnsPerHost:   4,
			IdleConnTimeout:       30 * time.Second,
			ResponseHeaderTimeout: 30 * time.Second,
			WriteBufferSize:       128 * 1024,
			ReadBufferSize:        128 * 1024,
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
	return &dialedDrop{
		client:      &http.Client{Timeout: timeout, Transport: sharedLANTransport},
		baseURL:     destURL,
		connSummary: "局域网直连",
		invalidate:  func() { sharedLANTransport.CloseIdleConnections() },
		cleanup:     func() {},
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
		PeerNodeKey:    self.NodeKey,
		PeerLANURL:     self.LANURL,
		PeerLANURLs:    self.LANURLs,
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
	// Preserve the verified reachable lanAddr (e.g. a Personal Hotspot IP) as
	// PeerLANURL so multi-homed peers do not overwrite it with an unreachable primary IP.
	verifiedLAN := strings.TrimSpace(lanAddr)
	if verifiedLAN == "" {
		verifiedLAN = strings.TrimSpace(res.LANURL)
	}
	return PeerCheckOutcome{
		Status:         PeerStatusOnline,
		ActiveURL:      lanAddr,
		RouteKind:      "lan",
		ConnSummary:    fmt.Sprintf("局域网直连 (%dms)", lat.Milliseconds()),
		Latency:        lat,
		PeerName:       res.DeviceName,
		PeerNodeKey:    res.NodeKey,
		PeerLANURL:     verifiedLAN,
		PeerLANURLs:    res.LANURLs,
		PeerTailcatURL: res.TailcatURL,
		PeerDERPNodes:  res.DERPNodes,
	}, true
}

func tryLANRoute(ctx context.Context, keyFile, lanAddr, token string, self SelfAnnounce, timeout time.Duration) (PeerCheckOutcome, bool) {
	if token != "" {
		return tryLANPairCheck(ctx, keyFile, lanAddr, token, self, timeout)
	}
	tcpTimeout := min(timeout, 900*time.Millisecond)
	if ok, lat := probeTCP(ctx, lanAddr, tcpTimeout); ok {
		return PeerCheckOutcome{
			Status:      PeerStatusOnline,
			ActiveURL:   lanAddr,
			RouteKind:   "lan",
			ConnSummary: fmt.Sprintf("局域网直连 (%dms)", lat.Milliseconds()),
			Latency:     lat,
		}, true
	}
	return PeerCheckOutcome{}, false
}

func isUsableFreshLAN(freshLAN, triedLAN string) bool {
	norm := strings.TrimRight(strings.TrimSpace(freshLAN), "/")
	tried := strings.TrimRight(strings.TrimSpace(triedLAN), "/")
	if norm == "" || norm == tried {
		return false
	}
	if !allowLoopbackFreshLANForTest && isLoopbackHTTPURL(norm) {
		return false
	}
	return true
}

func collectFreshLANCandidates(primary string, extras []string, triedLAN string, self SelfAnnounce) []string {
	raw := make([]string, 0, 1+len(extras))
	raw = append(raw, primary)
	raw = append(raw, extras...)
	sorted := drop.SortLANURLsByLocalAffinity(raw, self.AllLANURLs())
	out := make([]string, 0, len(sorted))
	for _, cand := range sorted {
		if !isUsableFreshLAN(cand, triedLAN) {
			continue
		}
		out = append(out, cand)
		if len(out) >= 4 {
			break
		}
	}
	return out
}

func probeFreshLANCandidates(ctx context.Context, keyFile string, candidates []string, token string, self SelfAnnounce, timeout time.Duration) (PeerCheckOutcome, bool) {
	if len(candidates) == 0 {
		return PeerCheckOutcome{}, false
	}
	if len(candidates) == 1 {
		cand := candidates[0]
		if lanOut, ok := tryLANPairCheck(ctx, keyFile, cand, token, self, timeout); ok && lanOut.Status == PeerStatusOnline {
			ClearLANDropNegativeCache(cand)
			return lanOut, true
		}
		markLANDropNegCached(cand)
		return PeerCheckOutcome{}, false
	}

	probeCtx, cancelProbe := context.WithTimeout(ctx, timeout)
	defer cancelProbe()

	type probeRes struct {
		cand string
		out  PeerCheckOutcome
		ok   bool
	}
	ch := make(chan probeRes, len(candidates))
	for _, cand := range candidates {
		go func(addr string) {
			out, ok := tryLANPairCheck(probeCtx, keyFile, addr, token, self, timeout)
			ch <- probeRes{cand: addr, out: out, ok: ok && out.Status == PeerStatusOnline}
		}(cand)
	}

	failed := make([]string, 0, len(candidates))
	for range candidates {
		select {
		case r := <-ch:
			if r.ok {
				cancelProbe()
				ClearLANDropNegativeCache(r.cand)
				return r.out, true
			}
			failed = append(failed, r.cand)
		case <-ctx.Done():
			cancelProbe()
			return PeerCheckOutcome{}, false
		}
	}
	for _, cand := range failed {
		markLANDropNegCached(cand)
	}
	return PeerCheckOutcome{}, false
}

func tryTailcatRoute(ctx context.Context, keyFile, tcAddr, triedLAN, token string, self SelfAnnounce, routeDERPs []drop.DERPNode) PeerCheckOutcome {
	candidates := buildTailcatCandidates(tcAddr, self.DERPNodes, routeDERPs)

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
					PeerNodeKey:    self.NodeKey,
					PeerLANURL:     self.LANURL,
					PeerLANURLs:    self.LANURLs,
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
				freshCandidates := collectFreshLANCandidates(freshLAN, res.LANURLs, triedLAN, self)
				if lanOut, ok := probeFreshLANCandidates(ctx, keyFile, freshCandidates, token, self, 900*time.Millisecond); ok {
					if lanOut.PeerTailcatURL == "" {
						lanOut.PeerTailcatURL = peerTC
					}
					if lanOut.PeerNodeKey == "" {
						lanOut.PeerNodeKey = res.NodeKey
					}
					if len(lanOut.PeerDERPNodes) == 0 {
						lanOut.PeerDERPNodes = res.DERPNodes
					}
					if len(lanOut.PeerLANURLs) == 0 {
						lanOut.PeerLANURLs = res.LANURLs
					}
					return lanOut, false
				}
				bestLAN := drop.PickBestLANURLForLocal(append([]string{freshLAN}, res.LANURLs...), self.AllLANURLs())
				return PeerCheckOutcome{
					Status:         PeerStatusOnline,
					ActiveURL:      candTC,
					RouteKind:      "tailcat",
					ConnSummary:    cs,
					Latency:        time.Since(start),
					PeerName:       res.DeviceName,
					PeerNodeKey:    res.NodeKey,
					PeerLANURL:     bestLAN,
					PeerLANURLs:    res.LANURLs,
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
	return PeerCheckOutcome{Status: PeerStatusOffline}
}

// ResolveAndVerifyPeer implements Strategy B smart routing + Happy Eyeballs + pre-send verification:
//  1. Tries LAN HTTP fast-path first (350ms head start when dual-path, zero Tailcat work on same LAN).
//  2. Uses a short 25s negative cache for unreachable LAN endpoints so off-LAN sends pay 0ms overhead.
//  3. Launches Tailcat in parallel after the head start and grants LAN a 450ms grace window if Tailcat wins first.
//  4. When Tailcat returns a refreshed PeerLANURL different from the previously tried LANAddr,
//     immediately probes that fresh LAN endpoint so transfers upgrade to LAN without waiting.
//  5. When PairToken is present, calls POST /v1/pair/check to verify mutual trust and detect
//     remote removal (Status="unpaired") while refreshing NodeKey/LAN/Tailcat/DERP metadata.
func ResolveAndVerifyPeer(ctx context.Context, keyFile string, route PeerRoute, self SelfAnnounce) PeerCheckOutcome {
	lanAddr := strings.TrimSpace(route.LANAddr)
	tcAddr := NormalizeAddr(route.TailcatAddr)
	token := strings.TrimSpace(route.PairToken)

	// Single-path fast cases.
	if lanAddr != "" && tcAddr == "" {
		if out, ok := tryLANRoute(ctx, keyFile, lanAddr, token, self, 1200*time.Millisecond); ok {
			ClearLANDropNegativeCache(lanAddr)
			return out
		}
		markLANDropNegCached(lanAddr)
		return PeerCheckOutcome{Status: PeerStatusOffline}
	}
	if lanAddr == "" && tcAddr != "" {
		return tryTailcatRoute(ctx, keyFile, tcAddr, "", token, self, route.DERPNodes)
	}
	if lanAddr == "" && tcAddr == "" {
		return PeerCheckOutcome{Status: PeerStatusOffline}
	}

	// Dual-path: skip straight to Tailcat when this LAN endpoint recently failed (short negative cache).
	if isLANDropNegCached(lanAddr) {
		return tryTailcatRoute(ctx, keyFile, tcAddr, lanAddr, token, self, route.DERPNodes)
	}

	// Dual-path Happy Eyeballs: give LAN a head start, then race Tailcat in parallel.
	raceCtx, cancelRace := context.WithCancel(ctx)
	defer cancelRace()

	lanCh := make(chan PeerCheckOutcome, 1)
	go func() {
		if out, ok := tryLANRoute(raceCtx, keyFile, lanAddr, token, self, 1200*time.Millisecond); ok {
			lanCh <- out
			return
		}
		lanCh <- PeerCheckOutcome{Status: PeerStatusOffline}
	}()

	headStart := time.NewTimer(lanHappyEyeballsHeadStart)
	defer headStart.Stop()

	lanDone := false
	select {
	case lanOut := <-lanCh:
		lanDone = true
		if lanOut.Status != PeerStatusOffline {
			ClearLANDropNegativeCache(lanAddr)
			return lanOut
		}
		markLANDropNegCached(lanAddr)
		return tryTailcatRoute(ctx, keyFile, tcAddr, lanAddr, token, self, route.DERPNodes)
	case <-headStart.C:
	case <-ctx.Done():
		return PeerCheckOutcome{Status: PeerStatusOffline}
	}

	tcCh := make(chan PeerCheckOutcome, 1)
	go func() {
		tcCh <- tryTailcatRoute(raceCtx, keyFile, tcAddr, lanAddr, token, self, route.DERPNodes)
	}()

	for {
		if !lanDone {
			select {
			case lanOut := <-lanCh:
				lanDone = true
				if lanOut.Status != PeerStatusOffline {
					ClearLANDropNegativeCache(lanAddr)
					cancelRace()
					return lanOut
				}
				markLANDropNegCached(lanAddr)
			case tcOut := <-tcCh:
				if tcOut.Status == PeerStatusOffline {
					// Tailcat failed; wait for the in-flight LAN probe to finish.
					select {
					case lanOut := <-lanCh:
						if lanOut.Status != PeerStatusOffline {
							ClearLANDropNegativeCache(lanAddr)
							return lanOut
						}
						markLANDropNegCached(lanAddr)
					case <-ctx.Done():
					}
					return PeerCheckOutcome{Status: PeerStatusOffline}
				}
				if tcOut.RouteKind == "lan" || tcOut.Status == PeerStatusUnpaired {
					cancelRace()
					return tcOut
				}
				// Tailcat returned online while LAN is still in-flight: give LAN a tiny grace window
				// so slightly congested Wi-Fi still prefers direct LAN.
				grace := time.NewTimer(lanTailcatGraceWait)
				select {
				case lanOut := <-lanCh:
					grace.Stop()
					if lanOut.Status != PeerStatusOffline {
						ClearLANDropNegativeCache(lanAddr)
						cancelRace()
						return lanOut
					}
					markLANDropNegCached(lanAddr)
					cancelRace()
					return tcOut
				case <-grace.C:
					markLANDropNegCached(lanAddr)
					cancelRace()
					return tcOut
				case <-ctx.Done():
					grace.Stop()
					return PeerCheckOutcome{Status: PeerStatusOffline}
				}
			case <-ctx.Done():
				return PeerCheckOutcome{Status: PeerStatusOffline}
			}
		} else {
			select {
			case tcOut := <-tcCh:
				return tcOut
			case <-ctx.Done():
				return PeerCheckOutcome{Status: PeerStatusOffline}
			}
		}
	}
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
	NodeKey         string
	LANAddr         string
	TailcatAddr     string
	PairToken       string
	DERPNodes       []drop.DERPNode
	Self            SelfAnnounce
	Text            string
	OnRouteResolved func(PeerCheckOutcome)
}

func resolveSendTarget(
	ctx context.Context,
	keyFile, fallbackURL string,
	route PeerRoute,
	self SelfAnnounce,
	onRoute func(PeerCheckOutcome),
) (targetURL string, outcome PeerCheckOutcome, resolved bool, err error) {
	if route.LANAddr == "" && route.TailcatAddr == "" {
		return fallbackURL, PeerCheckOutcome{}, false, nil
	}
	outcome = ResolveAndVerifyPeer(ctx, keyFile, route, self)
	if onRoute != nil {
		onRoute(outcome)
	}
	switch outcome.Status {
	case PeerStatusUnpaired:
		return "", outcome, true, drop.ErrUnpaired
	case PeerStatusOffline:
		return "", outcome, true, errors.New("设备离线或未开启接收服务")
	default:
		return outcome.ActiveURL, outcome, true, nil
	}
}

func emitUnresolvedRoute(targetURL, connSummary string, onRoute func(PeerCheckOutcome)) {
	if onRoute == nil {
		return
	}
	rk := "lan"
	if strings.HasPrefix(NormalizeAddr(targetURL), "tailcat://") {
		rk = "tailcat"
	}
	onRoute(PeerCheckOutcome{
		Status:      PeerStatusOnline,
		ActiveURL:   targetURL,
		RouteKind:   rk,
		ConnSummary: connSummary,
	})
}

// SendTextWithRoute verifies reachability/pairing and picks LAN fast-path or Tailcat P2P before sending text.
func SendTextWithRoute(ctx context.Context, opts SendTextOptions) error {
	route := PeerRoute{
		NodeKey:     opts.NodeKey,
		LANAddr:     strings.TrimSpace(opts.LANAddr),
		TailcatAddr: NormalizeAddr(opts.TailcatAddr),
		PairToken:   strings.TrimSpace(opts.PairToken),
		DERPNodes:   opts.DERPNodes,
	}
	targetURL, _, resolved, err := resolveSendTarget(ctx, opts.KeyFile, opts.TargetURL, route, opts.Self, opts.OnRouteResolved)
	if err != nil {
		return err
	}

	attempt := func() (bool, error) {
		d, err := dialDrop(ctx, opts.KeyFile, targetURL, 30*time.Second)
		if err != nil {
			return false, err
		}
		defer d.cleanup()
		if !resolved {
			emitUnresolvedRoute(targetURL, d.connSummary, opts.OnRouteResolved)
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
	NodeKey         string
	LANAddr         string
	TailcatAddr     string
	PairToken       string
	DERPNodes       []drop.DERPNode
	Self            SelfAnnounce
	PeerName        string
	Paths           []string
	Sources         []drop.SendSource
	Pause           *drop.PauseController
	OnProgress      func(drop.TransferProgress)
	OnRouteResolved func(PeerCheckOutcome)
	BackupTask      string
	ConflictMode    string
	MaxVersions     int
	SkipSameSize    bool
	OnSkipped       func(relPaths []string)
	OnFileDone      func(relPath string)
}

// SendFiles sends files, folders, or custom sources with live progress and pause/resume support.
// When LANAddr/TailcatAddr are supplied, verifies online + mutual pairing status first, picks
// the optimal route (LAN fast-path -> Tailcat fallback), and supports mid-transfer cross-route
// resume (LAN <-> Tailcat) while preserving the receiver session token.
func SendFiles(ctx context.Context, opts SendFilesOptions) error {
	targetURL := opts.TargetURL
	resolved := false
	curRoute := PeerRoute{
		NodeKey:     opts.NodeKey,
		LANAddr:     strings.TrimSpace(opts.LANAddr),
		TailcatAddr: NormalizeAddr(opts.TailcatAddr),
		PairToken:   strings.TrimSpace(opts.PairToken),
		DERPNodes:   opts.DERPNodes,
	}
	curRouteKind := "lan"
	if strings.HasPrefix(NormalizeAddr(targetURL), "tailcat://") {
		curRouteKind = "tailcat"
	}
	var routeMu sync.Mutex

	updateRouteState := func(outcome PeerCheckOutcome) {
		routeMu.Lock()
		if outcome.RouteKind != "" {
			curRouteKind = outcome.RouteKind
		}
		if outcome.PeerLANURL != "" && (allowLoopbackFreshLANForTest || !isLoopbackHTTPURL(outcome.PeerLANURL)) {
			curRoute.LANAddr = strings.TrimSpace(outcome.PeerLANURL)
		}
		if outcome.PeerTailcatURL != "" {
			curRoute.TailcatAddr = NormalizeAddr(outcome.PeerTailcatURL)
		}
		if outcome.PeerNodeKey != "" {
			curRoute.NodeKey = strings.TrimSpace(outcome.PeerNodeKey)
		}
		if len(outcome.PeerDERPNodes) > 0 {
			curRoute.DERPNodes = outcome.PeerDERPNodes
		}
		routeMu.Unlock()
	}

	hasDualRoute := curRoute.LANAddr != "" || curRoute.TailcatAddr != ""
	var (
		outcome PeerCheckOutcome
		err     error
	)
	targetURL, outcome, resolved, err = resolveSendTarget(ctx, opts.KeyFile, targetURL, curRoute, opts.Self, opts.OnRouteResolved)
	if resolved {
		updateRouteState(outcome)
	}
	if err != nil {
		return err
	}

	attempt := func() (bool, error) {
		d, err := dialDrop(ctx, opts.KeyFile, targetURL, 0)
		if err != nil {
			return false, err
		}
		defer d.cleanup()
		if !resolved {
			emitUnresolvedRoute(targetURL, d.connSummary, opts.OnRouteResolved)
		}

		var rebindFn func(rctx context.Context, reason string) (*http.Client, string, func(), error)
		var upgradeCheckFn func() bool
		if hasDualRoute {
			var activeInvalidate = d.invalidate
			commitRebind := func(rctx context.Context, out PeerCheckOutcome) (*http.Client, string, func(), error) {
				newD, derr := dialDrop(rctx, opts.KeyFile, out.ActiveURL, 0)
				if derr != nil {
					return nil, "", nil, derr
				}
				routeMu.Lock()
				activeInvalidate = newD.invalidate
				routeMu.Unlock()
				updateRouteState(out)
				if opts.OnRouteResolved != nil {
					opts.OnRouteResolved(out)
				}
				return newD.client, newD.baseURL, newD.cleanup, nil
			}
			rebindFn = func(rctx context.Context, reason string) (*http.Client, string, func(), error) {
				routeMu.Lock()
				r := curRoute
				rk := curRouteKind
				inv := activeInvalidate
				routeMu.Unlock()

				if reason == "upgrade" {
					if rk != "tailcat" || r.LANAddr == "" || isLANDropNegCached(r.LANAddr) {
						return nil, "", nil, nil
					}
					lanOut, ok := tryLANRoute(rctx, opts.KeyFile, r.LANAddr, r.PairToken, opts.Self, 700*time.Millisecond)
					if !ok || lanOut.Status != PeerStatusOnline {
						markLANDropNegCached(r.LANAddr)
						return nil, "", nil, nil
					}
					ClearLANDropNegativeCache(r.LANAddr)
					return commitRebind(rctx, lanOut)
				}

				// reason == "retry": transport broke mid-transfer -> mark failed route and re-resolve.
				if rk == "lan" && r.LANAddr != "" {
					markLANDropNegCached(r.LANAddr)
				} else if rk == "tailcat" {
					if inv != nil {
						inv()
					}
					if r.LANAddr != "" {
						ClearLANDropNegativeCache(r.LANAddr)
					}
				}
				out := ResolveAndVerifyPeer(rctx, opts.KeyFile, r, opts.Self)
				if out.Status != PeerStatusOnline || out.ActiveURL == "" {
					return nil, "", nil, errors.New("rebind route unreachable")
				}
				return commitRebind(rctx, out)
			}
			upgradeCheckFn = func() bool {
				routeMu.Lock()
				rk := curRouteKind
				lan := curRoute.LANAddr
				routeMu.Unlock()
				return rk == "tailcat" && lan != "" && !isLANDropNegCached(lan)
			}
		}

		concurrency := 4
		routeMu.Lock()
		if curRouteKind == "tailcat" {
			concurrency = 2
		}
		routeMu.Unlock()

		var madeProgress atomic.Bool
		err = drop.SendWithOptions(ctx, drop.SendOptions{
			Client:       d.client,
			BaseURL:      d.baseURL,
			SenderName:   opts.DeviceName,
			PeerName:     opts.PeerName,
			PairToken:    opts.PairToken,
			Paths:        opts.Paths,
			Sources:      opts.Sources,
			Concurrency:  concurrency,
			Pause:        opts.Pause,
			BackupTask:   opts.BackupTask,
			ConflictMode: opts.ConflictMode,
			MaxVersions:  opts.MaxVersions,
			SkipSameSize: opts.SkipSameSize,
			OnSkipped:    opts.OnSkipped,
			OnFileDone:   opts.OnFileDone,
			OnProgress: func(p drop.TransferProgress) {
				if p.BytesDone > 0 {
					madeProgress.Store(true)
				}
				if opts.OnProgress != nil {
					opts.OnProgress(p)
				}
			},
			RebindTransport:           rebindFn,
			ShouldUpgradeBetweenFiles: upgradeCheckFn,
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

// BackupControlOptions configures a Strategy B request to list or prune remote backup versions.
type BackupControlOptions struct {
	KeyFile         string
	TargetURL       string
	NodeKey         string
	LANAddr         string
	TailcatAddr     string
	PairToken       string
	DERPNodes       []drop.DERPNode
	Self            SelfAnnounce
	OnRouteResolved func(PeerCheckOutcome)
}

func runWithDropRoute[T any](ctx context.Context, opts BackupControlOptions, fn func(client *http.Client, baseURL string) (T, error)) (T, error) {
	var zero T
	route := PeerRoute{
		NodeKey:     opts.NodeKey,
		LANAddr:     strings.TrimSpace(opts.LANAddr),
		TailcatAddr: NormalizeAddr(opts.TailcatAddr),
		PairToken:   strings.TrimSpace(opts.PairToken),
		DERPNodes:   opts.DERPNodes,
	}
	targetURL, _, resolved, err := resolveSendTarget(ctx, opts.KeyFile, opts.TargetURL, route, opts.Self, opts.OnRouteResolved)
	if err != nil {
		return zero, err
	}

	attempt := func() (T, bool, error) {
		d, derr := dialDrop(ctx, opts.KeyFile, targetURL, 30*time.Second)
		if derr != nil {
			return zero, false, derr
		}
		defer d.cleanup()
		if !resolved {
			emitUnresolvedRoute(targetURL, d.connSummary, opts.OnRouteResolved)
		}
		res, ferr := fn(d.client, d.baseURL)
		if ferr != nil && d.reused && ctx.Err() == nil && !errors.Is(ferr, drop.ErrUnpaired) {
			d.invalidate()
			return zero, true, ferr
		}
		return res, false, ferr
	}
	res, retry, err := attempt()
	if err != nil && retry {
		res, _, err = attempt()
	}
	return res, err
}

// ListBackupVersions queries archived versions of a backup task on a remote peer via Strategy B.
func ListBackupVersions(ctx context.Context, opts BackupControlOptions, task string) (drop.BackupVersionsResponse, error) {
	return runWithDropRoute(ctx, opts, func(client *http.Client, baseURL string) (drop.BackupVersionsResponse, error) {
		return drop.ListBackupVersions(ctx, client, baseURL, opts.PairToken, task)
	})
}

// PruneBackupVersions removes archived versions of a backup task on a remote peer via Strategy B.
func PruneBackupVersions(ctx context.Context, opts BackupControlOptions, req drop.BackupPruneRequest) (drop.BackupPruneResponse, error) {
	return runWithDropRoute(ctx, opts, func(client *http.Client, baseURL string) (drop.BackupPruneResponse, error) {
		return drop.PruneBackupVersions(ctx, client, baseURL, opts.PairToken, req)
	})
}

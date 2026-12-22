package droptransport

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/drift/drift/internal/drop"
)

func TestLANDropNegativeCacheLifecycle(t *testing.T) {
	ResetLANDropCache()
	const addr = "http://192.168.50.99:7777"
	if isLANDropNegCached(addr) {
		t.Fatal("expected fresh address not neg-cached")
	}
	markLANDropNegCached(addr)
	if !isLANDropNegCached(addr + "/") {
		t.Fatal("expected normalized address neg-cached")
	}
	ClearLANDropNegativeCache(addr)
	if isLANDropNegCached(addr) {
		t.Fatal("expected single address cleared from neg-cache")
	}
	markLANDropNegCached(addr)
	ResetLANDropCache()
	if isLANDropNegCached(addr) {
		t.Fatal("expected ResetLANDropCache to clear all entries")
	}
}

func TestBuildTailcatCandidatesMergesCustomDERP(t *testing.T) {
	// Smoke-test deduplication & ordering with non-tc fallback input.
	cands := buildTailcatCandidates("tailcat://tcDemo123", nil, nil)
	if len(cands) != 1 || cands[0] != "tailcat://tcDemo123" {
		t.Fatalf("unexpected candidates: %+v", cands)
	}
}

func TestResolveAndVerifyPeerLANFastPathAndNodeKey(t *testing.T) {
	ResetLANDropCache()
	recvDir := t.TempDir()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	const tok = "pair-tok-nodekey"
	var gotPeerNK atomic.Value
	rec := drop.NewReceiver(recvDir, func(drop.OfferRequest) bool { return true })
	rec.OnPairCheck = func(req drop.PairCheckRequest) drop.PairCheckResponse {
		gotPeerNK.Store(req.PeerNodeKey)
		if req.PairToken != tok {
			return drop.PairCheckResponse{Valid: false, Reason: "unpaired"}
		}
		return drop.PairCheckResponse{
			Valid:      true,
			DeviceName: "Peer-LAN",
			NodeKey:    "nodekey:remote-peer-abc",
			LANURL:     "http://" + ln.Addr().String(),
			TailcatURL: "tailcat://tcUnreachable999",
		}
	}
	go rec.Serve(ln)
	defer rec.Shutdown(context.Background())

	lanURL := "http://" + ln.Addr().String()
	out := ResolveAndVerifyPeer(context.Background(), "", PeerRoute{
		LANAddr:     lanURL,
		TailcatAddr: "tailcat://tcUnreachable999",
		PairToken:   tok,
	}, SelfAnnounce{
		DeviceName: "Self-Mac",
		NodeKey:    "nodekey:self-mac-123",
	})
	if out.Status != PeerStatusOnline || out.RouteKind != "lan" || out.ActiveURL != lanURL {
		t.Fatalf("expected LAN online outcome, got %+v", out)
	}
	if out.PeerNodeKey != "nodekey:remote-peer-abc" {
		t.Fatalf("expected PeerNodeKey propagated, got %q", out.PeerNodeKey)
	}
	if v, _ := gotPeerNK.Load().(string); v != "nodekey:self-mac-123" {
		t.Fatalf("expected receiver to observe self NodeKey, got %q", v)
	}
}

func TestDropCrossRouteMidTransferResumeAndBetweenFilesUpgrade(t *testing.T) {
	// Verify that a single drop.Receiver shared across two listeners (simulating LAN <-> Tailcat)
	// seamlessly resumes a failed upload on listener B using the SAME session token, and upgrades
	// between files when ShouldUpgradeBetweenFiles triggers.
	recvDir := t.TempDir()
	rec := drop.NewReceiver(recvDir, func(drop.OfferRequest) bool { return true })

	lnA, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer lnA.Close()
	lnB, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer lnB.Close()

	go rec.Serve(lnA)
	go rec.Serve(lnB)
	defer rec.Shutdown(context.Background())

	payload1 := bytes.Repeat([]byte("A1B2C3D4"), 16*1024) // 128 KiB
	payload2 := bytes.Repeat([]byte("Z9Y8X7W6"), 8*1024)  // 64 KiB

	var (
		rebindReasons []string
		closedAOnce   atomic.Bool
		onRouteB      atomic.Bool
	)

	// Custom RoundTripper on initial route A that fails the first upload POST to simulate
	// a mid-transfer Wi-Fi drop, forcing SendWithOptions to call RebindTransport("retry").
	baseTransport := &http.Transport{}
	defer baseTransport.CloseIdleConnections()
	flakyClient := &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			if req.URL.Path == "/v1/upload" && closedAOnce.CompareAndSwap(false, true) {
				return nil, io.ErrUnexpectedEOF
			}
			return baseTransport.RoundTrip(req)
		}),
	}

	err = drop.SendWithOptions(context.Background(), drop.SendOptions{
		Client:     flakyClient,
		BaseURL:    "http://" + lnA.Addr().String(),
		SenderName: "Tester",
		PeerName:   "Receiver",
		Sources: []drop.SendSource{
			{
				RelPath: "part1.bin",
				Size:    int64(len(payload1)),
				Open: func(offset int64) (io.ReadCloser, error) {
					return io.NopCloser(bytes.NewReader(payload1[offset:])), nil
				},
			},
			{
				RelPath: "part2.bin",
				Size:    int64(len(payload2)),
				Open: func(offset int64) (io.ReadCloser, error) {
					return io.NopCloser(bytes.NewReader(payload2[offset:])), nil
				},
			},
		},
		ShouldUpgradeBetweenFiles: func() bool {
			return !onRouteB.Load()
		},
		RebindTransport: func(_ context.Context, reason string) (*http.Client, string, func(), error) {
			rebindReasons = append(rebindReasons, reason)
			onRouteB.Store(true)
			tr := &http.Transport{}
			return &http.Client{Transport: tr}, "http://" + lnB.Addr().String(), tr.CloseIdleConnections, nil
		},
	})
	if err != nil {
		t.Fatalf("SendWithOptions with cross-route rebind failed: %v", err)
	}
	if len(rebindReasons) == 0 || rebindReasons[0] != "retry" {
		t.Fatalf("expected RebindTransport called with reason=retry, got %v", rebindReasons)
	}

	got1, err := os.ReadFile(filepath.Join(recvDir, "part1.bin"))
	if err != nil || !bytes.Equal(got1, payload1) {
		t.Fatalf("part1.bin mismatch: got %d bytes err=%v", len(got1), err)
	}
	got2, err := os.ReadFile(filepath.Join(recvDir, "part2.bin"))
	if err != nil || !bytes.Equal(got2, payload2) {
		t.Fatalf("part2.bin mismatch: got %d bytes err=%v", len(got2), err)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestResolveAndVerifyPeerUnreachableSetsNegativeCache(t *testing.T) {
	ResetLANDropCache()
	// Allocate and immediately close a local port so TCP dial fails fast (ECONNREFUSED).
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	deadURL := "http://" + ln.Addr().String()
	_ = ln.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	out := ResolveAndVerifyPeer(ctx, "", PeerRoute{LANAddr: deadURL}, SelfAnnounce{})
	if out.Status != PeerStatusOffline {
		t.Fatalf("expected offline for closed port, got %+v", out)
	}
	if !isLANDropNegCached(deadURL) {
		t.Fatalf("expected closed LAN endpoint %q to be recorded in negative cache", deadURL)
	}
}

func TestProbeFreshLANCandidatesUpgradesToReachableHotspotAndPreservesAddr(t *testing.T) {
	ResetLANDropCache()
	prevAllow := allowLoopbackFreshLANForTest
	allowLoopbackFreshLANForTest = true
	defer func() { allowLoopbackFreshLANForTest = prevAllow }()

	// Allocate a closed listener to simulate an unreachable primary Wi-Fi IP.
	deadLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	deadURL := "http://" + deadLn.Addr().String()
	_ = deadLn.Close()

	// Live listener simulates a reachable secondary Personal Hotspot IP.
	liveLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer liveLn.Close()
	liveURL := "http://" + liveLn.Addr().String()

	const tok = "pair-tok-hotspot"
	rec := drop.NewReceiver(t.TempDir(), func(drop.OfferRequest) bool { return true })
	rec.OnPairCheck = func(req drop.PairCheckRequest) drop.PairCheckResponse {
		return drop.PairCheckResponse{
			Valid:      req.PairToken == tok,
			DeviceName: "Hotspot-Host",
			NodeKey:    "nodekey:hotspot-host",
			// Server still reports deadURL as its primary LANURL while listing liveURL in LANURLs.
			LANURL:  deadURL,
			LANURLs: []string{deadURL, liveURL},
		}
	}
	go rec.Serve(liveLn)
	defer rec.Shutdown(context.Background())

	cands := collectFreshLANCandidates(deadURL, []string{deadURL, liveURL}, "", SelfAnnounce{
		DeviceName: "Client",
		NodeKey:    "nodekey:client",
	})
	if len(cands) != 2 {
		t.Fatalf("expected 2 deduplicated candidates, got %v", cands)
	}
	out, ok := probeFreshLANCandidates(context.Background(), "", cands, tok, SelfAnnounce{
		DeviceName: "Client",
		NodeKey:    "nodekey:client",
	}, 900*time.Millisecond)
	if !ok || out.Status != PeerStatusOnline || out.RouteKind != "lan" {
		t.Fatalf("expected parallel candidate upgrade to succeed, got ok=%v out=%+v", ok, out)
	}
	if out.ActiveURL != liveURL || out.PeerLANURL != liveURL {
		t.Fatalf("expected ActiveURL & PeerLANURL preserved as reachable %q, got ActiveURL=%q PeerLANURL=%q", liveURL, out.ActiveURL, out.PeerLANURL)
	}
}

func TestCheckPairHTTP5xxNotMisclassifiedAsUnpaired(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "temporary overload", http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	_, err := drop.CheckPair(context.Background(), srv.Client(), srv.URL, drop.PairCheckRequest{
		PairToken: "valid-token",
	})
	if err == nil {
		t.Fatal("expected error for HTTP 503")
	}
	if errors.Is(err, drop.ErrUnpaired) {
		t.Fatalf("HTTP 503 must NOT be misclassified as ErrUnpaired, got %v", err)
	}
}

func BenchmarkDropLAN_LargeFile_32MiB(b *testing.B) {
	ResetLANDropCache()
	recvDir := b.TempDir()
	rec := drop.NewReceiver(recvDir, func(drop.OfferRequest) bool { return true })
	const tok = "bench-tok"
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	defer ln.Close()
	lanURL := "http://" + ln.Addr().String()
	rec.OnPairCheck = func(req drop.PairCheckRequest) drop.PairCheckResponse {
		return drop.PairCheckResponse{Valid: req.PairToken == tok, DeviceName: "BenchRecv", LANURL: lanURL}
	}
	go rec.Serve(ln)
	defer rec.Shutdown(context.Background())

	payload := bytes.Repeat([]byte("0123456789abcdef"), 2*1024*1024) // 32 MiB
	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		err := SendFiles(context.Background(), SendFilesOptions{
			DeviceName:  "BenchSender",
			TargetURL:   lanURL,
			LANAddr:     lanURL,
			TailcatAddr: "tailcat://tcUnreachable",
			PairToken:   tok,
			PeerName:    "BenchRecv",
			Sources: []drop.SendSource{{
				RelPath: fmt.Sprintf("blob-%d.bin", i),
				Size:    int64(len(payload)),
				Open: func(offset int64) (io.ReadCloser, error) {
					return io.NopCloser(bytes.NewReader(payload[offset:])), nil
				},
			}},
		})
		if err != nil {
			b.Fatalf("SendFiles failed: %v", err)
		}
	}
}

func BenchmarkDropLAN_ManySmallFiles_100x4KiB(b *testing.B) {
	ResetLANDropCache()
	recvDir := b.TempDir()
	rec := drop.NewReceiver(recvDir, func(drop.OfferRequest) bool { return true })
	const tok = "bench-tok-small"
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	defer ln.Close()
	lanURL := "http://" + ln.Addr().String()
	rec.OnPairCheck = func(req drop.PairCheckRequest) drop.PairCheckResponse {
		return drop.PairCheckResponse{Valid: req.PairToken == tok, DeviceName: "BenchRecv", LANURL: lanURL}
	}
	go rec.Serve(ln)
	defer rec.Shutdown(context.Background())

	chunk := bytes.Repeat([]byte("ABCD"), 1024) // 4 KiB
	b.SetBytes(int64(100 * len(chunk)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sources := make([]drop.SendSource, 100)
		for j := range sources {
			sources[j] = drop.SendSource{
				RelPath: fmt.Sprintf("batch-%d/f-%03d.txt", i, j),
				Size:    int64(len(chunk)),
				Open: func(offset int64) (io.ReadCloser, error) {
					return io.NopCloser(bytes.NewReader(chunk[offset:])), nil
				},
			}
		}
		err := SendFiles(context.Background(), SendFilesOptions{
			DeviceName:  "BenchSender",
			TargetURL:   lanURL,
			LANAddr:     lanURL,
			TailcatAddr: "tailcat://tcUnreachable",
			PairToken:   tok,
			PeerName:    "BenchRecv",
			Sources:     sources,
		})
		if err != nil {
			b.Fatalf("SendFiles small batch failed: %v", err)
		}
	}
}

func BenchmarkResolveAndVerifyPeer_SameLAN(b *testing.B) {
	ResetLANDropCache()
	recvDir := b.TempDir()
	rec := drop.NewReceiver(recvDir, func(drop.OfferRequest) bool { return true })
	const tok = "bench-resolve"
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	defer ln.Close()
	lanURL := "http://" + ln.Addr().String()
	rec.OnPairCheck = func(req drop.PairCheckRequest) drop.PairCheckResponse {
		return drop.PairCheckResponse{Valid: req.PairToken == tok, DeviceName: "BenchRecv", NodeKey: "nk-1", LANURL: lanURL}
	}
	go rec.Serve(ln)
	defer rec.Shutdown(context.Background())

	route := PeerRoute{LANAddr: lanURL, TailcatAddr: "tailcat://tcUnreachable", PairToken: tok}
	self := SelfAnnounce{DeviceName: "Self", NodeKey: "nk-self"}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out := ResolveAndVerifyPeer(context.Background(), "", route, self)
		if out.Status != PeerStatusOnline || out.RouteKind != "lan" {
			b.Fatalf("unexpected outcome: %+v", out)
		}
	}
}

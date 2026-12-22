package dropengine

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/drift/drift/internal/drop"
	"github.com/drift/drift/internal/droptransport"
	"github.com/drift/drift/internal/tunnel"
	"github.com/tailscale/tailcat"
)

func TestPairRegistryIssuePairCheckAndRevocation(t *testing.T) {
	reg := NewPairRegistry()
	code := reg.IssueCode(5 * time.Minute)
	if code == "" || reg.ActiveQRCode() != code {
		t.Fatalf("expected active code %q, got %q", code, reg.ActiveQRCode())
	}

	self := droptransport.SelfAnnounce{
		DeviceName: "Mac-Host",
		NodeKey:    "nodekey:mac-host-001",
		LANURL:     "http://192.168.1.10:7777",
		TailcatURL: "tailcat://tcHost123",
		DERPNodes:  []drop.DERPNode{{Name: "HK", Host: "derp.example.com", DERPPort: 443}},
	}

	var paired TrustedPeer
	resp := reg.HandlePairRequest(drop.PairRequest{
		PairCode:       code,
		PairToken:      "tok-1",
		PeerName:       "Android",
		PeerNodeKey:    "nodekey:android-001",
		PeerLANURL:     "http://192.168.1.20:7777",
		PeerTailcatURL: "tcAndroid111",
		DERPNodes:      []drop.DERPNode{{Name: "SG", Host: "sg.example.com", DERPPort: 443}},
	}, self, func(p TrustedPeer) { paired = p })
	if !resp.Accepted || resp.DeviceName != "Mac-Host" || resp.NodeKey != "nodekey:mac-host-001" || len(resp.DERPNodes) != 1 {
		t.Fatalf("unexpected PairResponse: %+v", resp)
	}
	if paired.Addr != "tailcat://tcAndroid111" || paired.NodeKey != "nodekey:android-001" || paired.LANAddr != "http://192.168.1.20:7777" || reg.ActiveQRCode() != "" {
		t.Fatalf("unexpected paired peer=%+v activeQR=%q", paired, reg.ActiveQRCode())
	}

	// One-time code cannot be reused.
	replay := reg.HandlePairRequest(drop.PairRequest{
		PairCode:   code,
		PairToken:  "tok-2",
		PeerLANURL: "http://192.168.1.30:7777",
	}, self, nil)
	if replay.Accepted {
		t.Fatalf("expected replayed pair code rejected")
	}

	// PairCheck updates peer metadata when changed.
	var updated TrustedPeer
	chk := reg.HandlePairCheck(drop.PairCheckRequest{
		PairToken:      "tok-1",
		PeerName:       "Android-Renamed",
		PeerLANURL:     "http://192.168.1.25:7777",
		PeerTailcatURL: "tcAndroid222",
	}, self, func(p TrustedPeer) { updated = p })
	if !chk.Valid || updated.Name != "Android-Renamed" || updated.Addr != "tailcat://tcAndroid222" {
		t.Fatalf("unexpected PairCheck outcome: chk=%+v updated=%+v", chk, updated)
	}

	// Removing peer via SetTrusted immediately revokes token.
	reg.SetTrusted(nil)
	revoked := reg.HandlePairCheck(drop.PairCheckRequest{PairToken: "tok-1"}, self, nil)
	if revoked.Valid || revoked.Reason != "unpaired" {
		t.Fatalf("expected unpaired after revocation, got %+v", revoked)
	}
}

func TestPairRegistryHotspotMultiLANAffinity(t *testing.T) {
	reg := NewPairRegistry()
	code := reg.IssueCode(5 * time.Minute)

	self := droptransport.SelfAnnounce{
		DeviceName: "Android-Hotspot",
		NodeKey:    "nodekey:android-ap",
		LANURL:     "http://10.0.0.5:7777",
		LANURLs:    []string{"http://10.0.0.5:7777", "http://192.168.43.1:7777"},
		TailcatURL: "tailcat://tcAndroidAP",
	}

	var paired TrustedPeer
	resp := reg.HandlePairRequest(drop.PairRequest{
		PairCode:       code,
		PairToken:      "tok-ap",
		PeerName:       "MacBook",
		PeerNodeKey:    "nodekey:macbook",
		PeerLANURL:     "http://192.168.1.50:7777",
		PeerLANURLs:    []string{"http://192.168.1.50:7777", "http://192.168.43.20:7777"},
		PeerTailcatURL: "tcMacBook",
	}, self, func(p TrustedPeer) { paired = p })
	if !resp.Accepted || len(resp.LANURLs) != 2 {
		t.Fatalf("expected PairResponse with both LANURLs, got %+v", resp)
	}
	if paired.LANAddr != "http://192.168.43.20:7777" {
		t.Fatalf("expected paired peer LANAddr selected on shared hotspot subnet 192.168.43.20, got %q", paired.LANAddr)
	}

	var updated TrustedPeer
	chk := reg.HandlePairCheck(drop.PairCheckRequest{
		PairToken:   "tok-ap",
		PeerLANURL:  "http://192.168.1.50:7777",
		PeerLANURLs: []string{"http://192.168.1.50:7777", "http://192.168.43.21:7777"},
	}, self, func(p TrustedPeer) { updated = p })
	if !chk.Valid || len(chk.LANURLs) != 2 || updated.LANAddr != "http://192.168.43.21:7777" {
		t.Fatalf("expected PairCheck to propagate LANURLs and update hotspot IP, chk=%+v updated=%+v", chk, updated)
	}
}

func TestFanOutByTransportPreservesOrderAndSerializesTailcat(t *testing.T) {
	type item struct {
		id string
		tc bool
	}
	items := []item{
		{id: "lan-1", tc: false},
		{id: "tc-1", tc: true},
		{id: "lan-2", tc: false},
		{id: "tc-2", tc: true},
		{id: "tc-3", tc: true},
	}

	var activeTC atomic.Int32
	var maxTC atomic.Int32
	results := FanOutByTransport(items, func(it item) bool { return it.tc }, func(it item) string {
		if it.tc {
			cur := activeTC.Add(1)
			for {
				prev := maxTC.Load()
				if cur <= prev || maxTC.CompareAndSwap(prev, cur) {
					break
				}
			}
			time.Sleep(15 * time.Millisecond)
			activeTC.Add(-1)
		}
		return "ok:" + it.id
	})

	if maxTC.Load() != 1 {
		t.Fatalf("expected Tailcat tasks strictly serialized (max concurrency 1), got %d", maxTC.Load())
	}
	if len(results) != len(items) {
		t.Fatalf("expected %d results, got %d", len(items), len(results))
	}
	for i, it := range items {
		if results[i] != "ok:"+it.id {
			t.Fatalf("result[%d] = %q, want %q", i, results[i], "ok:"+it.id)
		}
	}
}

func TestHostLANAndTailcatLifecycle(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	readyCh := make(chan HostState, 8)
	var stopCount atomic.Int32
	host := NewHost(ctx, HostCallbacks{
		OnOffer: func(drop.OfferRequest) bool { return true },
		OnStateChanged: func(st HostState) {
			select {
			case readyCh <- st:
			default:
			}
		},
		OnReceiverStop: func() { stopCount.Add(1) },
	})

	recvDir := t.TempDir()
	st, err := host.StartLAN(LANConfig{
		Port:           0,
		ReceiveDir:     recvDir,
		EnableAnnounce: false,
		DeviceName:     "test-host",
		LANHost:        "127.0.0.1",
	})
	if err != nil {
		t.Fatalf("StartLAN failed: %v", err)
	}
	if !st.LANRunning || st.LANPort <= 0 || !host.IsLANRunning() {
		t.Fatalf("unexpected LAN state: %+v", st)
	}

	if err := host.StartTailcat(TailcatConfig{
		ReceiveDir: recvDir,
		StartServerFn: func(context.Context, tunnel.DropServerOptions) (*tunnel.DropServer, error) {
			return &tunnel.DropServer{Addr: tailcat.Addr("tcHostUnitTest")}, nil
		},
	}); err != nil {
		t.Fatalf("StartTailcat failed: %v", err)
	}

	deadline := time.After(3 * time.Second)
	for {
		cur := host.State()
		if cur.TailcatRunning && cur.TailcatURL == "tailcat://tcHostUnitTest" {
			break
		}
		select {
		case <-readyCh:
		case <-deadline:
			t.Fatalf("timed out waiting for Tailcat host ready, state=%+v", host.State())
		}
	}

	if !host.StopLAN() {
		t.Fatal("expected StopLAN to return true")
	}
	if stopCount.Load() != 0 {
		t.Fatal("receiver should stay alive while Tailcat is still running")
	}
	if !host.StopTailcat() {
		t.Fatal("expected StopTailcat to return true")
	}
	host.Wait()
	if stopCount.Load() != 1 {
		t.Fatalf("expected shared receiver shut down once after both listeners stopped, got %d", stopCount.Load())
	}
}

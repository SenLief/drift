package tunnel

import (
	"context"
	"encoding/binary"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"

	"github.com/tailscale/tailcat"
	"go4.org/mem"
	"tailscale.com/derp"
	"tailscale.com/tailcfg"
	"tailscale.com/types/key"
)

// startMockDERPServer starts an in-process TLS server speaking the real DERP
// Upgrade + ServerKey/ClientInfo/ServerInfo + Ping/Pong wire protocol.
func startMockDERPServer(t *testing.T) *httptest.Server {
	t.Helper()
	srvKey := key.NewNode()
	return httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.EqualFold(r.Header.Get("Upgrade"), "derp") {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		hj, ok := w.(http.Hijacker)
		if !ok {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		conn, brw, err := hj.Hijack()
		if err != nil {
			return
		}
		defer conn.Close()

		_, _ = brw.WriteString("HTTP/1.1 101 Switching Protocols\r\nUpgrade: derp\r\nConnection: Upgrade\r\n\r\n")
		// 1. FrameServerKey: Magic ("DERP🔑") + 32-byte server pubkey.
		var srvKeyPayload [40]byte
		copy(srvKeyPayload[:8], derp.Magic)
		pub := srvKey.Public().Raw32()
		copy(srvKeyPayload[8:], pub[:])
		writeMockFrame := func(typ byte, payload []byte) error {
			var hdr [5]byte
			hdr[0] = typ
			binary.BigEndian.PutUint32(hdr[1:], uint32(len(payload)))
			if _, err := brw.Write(hdr[:]); err != nil {
				return err
			}
			if _, err := brw.Write(payload); err != nil {
				return err
			}
			return brw.Flush()
		}
		if err := writeMockFrame(byte(derp.FrameServerKey), srvKeyPayload[:]); err != nil {
			return
		}
		// 2. Read FrameClientInfo: 32-byte client pubkey + sealed client info.
		var hdr [5]byte
		if _, err := io.ReadFull(brw, hdr[:]); err != nil || hdr[0] != byte(derp.FrameClientInfo) {
			return
		}
		n := binary.BigEndian.Uint32(hdr[1:])
		ciBuf := make([]byte, n)
		if _, err := io.ReadFull(brw, ciBuf); err != nil || len(ciBuf) < 32 {
			return
		}
		// 3. Send FrameServerInfo (encrypted "{}").
		cPub := key.NodePublicFromRaw32(mem.B(ciBuf[:32]))
		sealed := srvKey.SealTo(cPub, []byte("{}"))
		if err := writeMockFrame(byte(derp.FrameServerInfo), sealed); err != nil {
			return
		}
		// 4. Reply to FramePing with FramePong.
		for {
			if _, err := io.ReadFull(brw, hdr[:]); err != nil {
				return
			}
			plen := binary.BigEndian.Uint32(hdr[1:])
			pbuf := make([]byte, plen)
			if _, err := io.ReadFull(brw, pbuf); err != nil {
				return
			}
			if hdr[0] == byte(derp.FramePing) {
				_ = writeMockFrame(byte(derp.FramePong), pbuf)
				return
			}
		}
	}))
}

func TestNormalizeDERPNodeAndCompactRegion(t *testing.T) {
	n, ok := NormalizeDERPNode(CustomDERPNode{
		Name: " 香港-1 ",
		Host: "https://derp1.example.com:8443/derp",
	})
	if !ok {
		t.Fatal("expected valid normalized DERP node")
	}
	if n.Host != "derp1.example.com" || n.DERPPort != 8443 || n.STUNPort != 3478 || n.Name != "香港-1" {
		t.Fatalf("unexpected normalized node: %+v", n)
	}

	reg, err := NodeToDERPRegion(CustomDERPNode{Host: "derp.example.com", DERPPort: 443, STUNPort: 3478}, 900)
	if err != nil {
		t.Fatalf("NodeToDERPRegion failed: %v", err)
	}
	if reg.RegionName != "" || reg.RegionCode != "" {
		t.Fatalf("expected stripped cosmetic fields, got %+v", reg)
	}
	if reg.Nodes[0].DERPPort != 0 || reg.Nodes[0].STUNPort != 0 {
		t.Fatalf("expected default ports omitted for compact tc encoding, got %+v", reg.Nodes[0])
	}
}

func TestRewriteTailcatAddrRegionAndBuildBackupAddrs(t *testing.T) {
	priv := key.NewNode()
	disco := key.NewDisco()
	var psk tailcat.PresharedKey
	for i := range psk {
		psk[i] = byte(i + 1)
	}
	reg1, err := NodeToDERPRegion(CustomDERPNode{Host: "derp1.example.com", DERPPort: 443}, 900)
	if err != nil {
		t.Fatal(err)
	}
	origCI := tailcat.ConnInfo{
		ServerPublic:      tailcat.NodePublic{NodePublic: priv.Public()},
		ServerDiscoPublic: tailcat.DiscoPublic{DiscoPublic: disco.Public()},
		PresharedKey:      psk,
		Region:            []*tailcfg.DERPRegion{reg1},
	}
	origAddr := "tailcat://" + string(origCI.Addr())

	backups := BuildBackupTailcatAddrs(origAddr, []CustomDERPNode{
		{Name: "primary-dup", Host: "derp1.example.com", DERPPort: 443},
		{Name: "disabled", Host: "derp-off.example.com", DERPPort: 443, Disabled: true},
		{Name: "backup-2", Host: "derp2.example.com", DERPPort: 8443},
		{Name: "backup-3", Host: "derp3.example.com", DERPPort: 443},
	})
	if len(backups) != 2 {
		t.Fatalf("expected 2 unique backup addresses, got %d: %v", len(backups), backups)
	}

	parsed2, err := tailcat.ParseAddr(tailcat.Addr(strings.TrimPrefix(backups[0], "tailcat://")))
	if err != nil {
		t.Fatalf("ParseAddr backup[0] failed: %v", err)
	}
	if parsed2.ServerPublic != origCI.ServerPublic || parsed2.ServerDiscoPublic != origCI.ServerDiscoPublic || parsed2.PresharedKey != origCI.PresharedKey {
		t.Fatalf("identity fields mutated during region rewrite")
	}
	if len(parsed2.Region) != 1 || len(parsed2.Region[0].Nodes) != 1 || parsed2.Region[0].Nodes[0].HostName != "derp2.example.com" || parsed2.Region[0].Nodes[0].DERPPort != 8443 {
		t.Fatalf("unexpected rewritten region: %+v", parsed2.Region)
	}
}

func TestSelectBestDERPRegionDisabledAndFallback(t *testing.T) {
	ctx := context.Background()
	sel, err := SelectBestDERPRegion(ctx, CustomDERPConfig{Enabled: false, Nodes: []CustomDERPNode{{Host: "derp1.example.com"}}})
	if err != nil || sel.Region != nil {
		t.Fatalf("disabled custom DERP should return nil region, got %+v err=%v", sel, err)
	}

	// Start a real in-process DERP TLS server acting as a healthy custom DERP target.
	ts := startMockDERPServer(t)
	defer ts.Close()
	u, _ := url.Parse(ts.URL)
	port, _ := strconv.Atoi(u.Port())

	// Also start a plain HTTP 200 TLS server (simulating HAProxy HTTP mode blocking Upgrade: derp).
	plainTS := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer plainTS.Close()
	pu, _ := url.Parse(plainTS.URL)
	plainPort, _ := strconv.Atoi(pu.Port())
	if plainRes := ProbeDERPNode(ctx, CustomDERPNode{Host: pu.Hostname(), DERPPort: plainPort, InsecureForTests: true}); plainRes.OK {
		t.Fatalf("plain HTTP 200 server without Upgrade: derp must NOT pass ProbeDERPNode, got %+v", plainRes)
	}

	sel2, err := SelectBestDERPRegion(ctx, CustomDERPConfig{
		Enabled:          true,
		FallbackToPublic: true,
		Nodes: []CustomDERPNode{
			{Name: "dead", Host: "127.0.0.1", DERPPort: 1, InsecureForTests: true},
			{Name: "local-ok", Host: u.Hostname(), DERPPort: port, InsecureForTests: true},
		},
	})
	if err != nil {
		t.Fatalf("SelectBestDERPRegion failed: %v", err)
	}
	if sel2.FellBackToPublic || sel2.Region == nil || sel2.Region.Nodes[0].DERPPort != port {
		t.Fatalf("expected healthy local-ok node to be selected, got %+v", sel2)
	}

	sel3, err := SelectBestDERPRegion(ctx, CustomDERPConfig{
		Enabled:          true,
		FallbackToPublic: true,
		Nodes: []CustomDERPNode{
			{Name: "dead", Host: "127.0.0.1", DERPPort: 1, InsecureForTests: true},
		},
	})
	if err != nil || !sel3.FellBackToPublic || sel3.Region != nil {
		t.Fatalf("expected fallback to public DERP when all custom nodes fail, got %+v err=%v", sel3, err)
	}
}

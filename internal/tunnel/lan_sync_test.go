package tunnel

import (
	"context"
	"errors"
	"io"
	"net"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/tailscale/tailcat"
	"tailscale.com/types/key"
)

func mustTailcatNodePublic(t *testing.T, pub key.NodePublic) tailcat.NodePublic {
	t.Helper()
	b, err := pub.MarshalText()
	if err != nil {
		t.Fatal(err)
	}
	var out tailcat.NodePublic
	if err := out.UnmarshalText(b); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestLANSyncMutualAuthAndAllowPeers(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	tmp := t.TempDir()
	srvPK, err := LoadOrCreateKey(filepath.Join(tmp, "srv_key.json"))
	if err != nil {
		t.Fatal(err)
	}
	srvPSK, err := srvPK.PSK()
	if err != nil {
		t.Fatal(err)
	}

	allowedKeyFile := filepath.Join(tmp, "cli_allowed.json")
	allowedPK, err := LoadOrCreateKey(allowedKeyFile)
	if err != nil {
		t.Fatal(err)
	}
	deniedKeyFile := filepath.Join(tmp, "cli_denied.json")
	if _, err := LoadOrCreateKey(deniedKeyFile); err != nil {
		t.Fatal(err)
	}

	var allowSet tailcat.KeySet
	allowSet.Add(allowedPK.NodeKey.Public())

	lanSrv, err := StartLANSyncServer(ctx, LANSyncServerOptions{
		Port:         0,
		PrivateKey:   srvPK.NodeKey,
		PresharedKey: srvPSK,
		AllowClient:  allowSet.Contains,
		Handlers: map[uint16]func(net.Conn){
			7778: func(c net.Conn) {
				defer c.Close()
				_, _ = io.Copy(c, c)
			},
		},
	})
	if err != nil {
		t.Fatalf("StartLANSyncServer failed: %v", err)
	}
	defer lanSrv.Close()

	lanAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(lanSrv.Port()))
	srvPubTC := mustTailcatNodePublic(t, srvPK.NodeKey.Public())
	validTC := string((&tailcat.ConnInfo{
		ServerPublic: srvPubTC,
		PresharedKey: srvPSK,
		RegionID:     1,
	}).Addr())

	// 1. Allowed client probe & authenticated echo succeed in milliseconds.
	rtt, err := ProbeLANSync(ctx, allowedKeyFile, validTC, lanAddr)
	if err != nil {
		t.Fatalf("ProbeLANSync failed: %v", err)
	}
	if rtt < 0 || rtt > 2*time.Second {
		t.Fatalf("unexpected probe RTT: %v", rtt)
	}

	conn, _, err := DialLANSync(ctx, allowedKeyFile, validTC, lanAddr, 7778)
	if err != nil {
		t.Fatalf("DialLANSync failed: %v", err)
	}
	msg := "hello-lan-direct-sync"
	if _, err := conn.Write([]byte(msg)); err != nil {
		t.Fatal(err)
	}
	_ = conn.(*net.TCPConn).CloseWrite()
	got, err := io.ReadAll(conn)
	_ = conn.Close()
	if err != nil || string(got) != msg {
		t.Fatalf("echo mismatch: got %q err=%v", string(got), err)
	}

	// 2. Unauthorized client (not in allow_peers) is rejected.
	if _, err := ProbeLANSync(ctx, deniedKeyFile, validTC, lanAddr); !errors.Is(err, ErrLANSyncDenied) {
		t.Fatalf("expected ErrLANSyncDenied for non-allowlisted client, got %v", err)
	}

	// 3. Wrong PSK in tc... address is rejected.
	wrongPSKTC := string((&tailcat.ConnInfo{
		ServerPublic: srvPubTC,
		PresharedKey: tailcat.NewPresharedKey(),
		RegionID:     1,
	}).Addr())
	if _, err := ProbeLANSync(ctx, allowedKeyFile, wrongPSKTC, lanAddr); !errors.Is(err, ErrLANSyncDenied) {
		t.Fatalf("expected ErrLANSyncDenied for wrong PSK, got %v", err)
	}

	// 4. Wrong ServerPublic fails mutual auth (cannot decrypt/open server box).
	wrongSrvTC := string((&tailcat.ConnInfo{
		ServerPublic: mustTailcatNodePublic(t, key.NewNode().Public()),
		PresharedKey: srvPSK,
		RegionID:     1,
	}).Addr())
	if _, err := ProbeLANSync(ctx, allowedKeyFile, wrongSrvTC, lanAddr); err == nil {
		t.Fatal("expected error for wrong ServerPublic")
	}
}

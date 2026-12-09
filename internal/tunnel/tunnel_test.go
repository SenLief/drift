package tunnel

import (
	"context"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestLoadOrCreateKeyPersistenceAndCorruptionProtection(t *testing.T) {
	tmp := t.TempDir()
	keyPath := filepath.Join(tmp, "keys", "tailcat_key.json")

	pk1, err := LoadOrCreateKey(keyPath)
	if err != nil {
		t.Fatalf("first LoadOrCreateKey: %v", err)
	}
	if pk1.NodeKey.IsZero() || pk1.PresharedKey == "" {
		t.Fatalf("expected non-zero key and preshared key, got %+v", pk1)
	}

	pk2, err := LoadOrCreateKey(keyPath)
	if err != nil {
		t.Fatalf("second LoadOrCreateKey: %v", err)
	}
	if pk1.NodeKey.Public() != pk2.NodeKey.Public() || pk1.PresharedKey != pk2.PresharedKey {
		t.Fatalf("persisted key mismatch across reloads")
	}

	// Corrupted key file must return an error instead of being silently overwritten.
	if err := os.WriteFile(keyPath, []byte("{corrupted"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadOrCreateKey(keyPath); err == nil {
		t.Fatal("expected error for corrupted key file")
	}
}

func TestParseDERPRegion(t *testing.T) {
	if r, err := ParseDERPRegion(""); err != nil || r != nil {
		t.Fatalf("expected nil for empty DERP JSON, got r=%v err=%v", r, err)
	}
	regionJSON := `{"RegionID":900,"RegionCode":"custom","RegionName":"Custom","Nodes":[{"Name":"900a","RegionID":900,"HostName":"derp.example.com"}]}`
	r, err := ParseDERPRegion(regionJSON)
	if err != nil || r == nil || r.RegionID != 900 {
		t.Fatalf("unexpected region parse result: r=%+v err=%v", r, err)
	}
	mapJSON := `{"Regions":{"901":{"RegionID":901,"RegionCode":"m","Nodes":[{"Name":"901a","RegionID":901,"HostName":"derp2.example.com"}]}}}`
	r2, err := ParseDERPRegion(mapJSON)
	if err != nil || r2 == nil || r2.RegionID != 901 {
		t.Fatalf("unexpected derp map parse result: r=%+v err=%v", r2, err)
	}
}

func TestForwarderBidirectionalAndCleanShutdown(t *testing.T) {
	echoLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer echoLn.Close()
	go func() {
		for {
			c, err := echoLn.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				_, _ = io.Copy(conn, conn)
			}(c)
		}
	}()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	fwd, err := NewForwarder(ctx, func(dctx context.Context) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(dctx, "tcp", echoLn.Addr().String())
	})
	if err != nil {
		t.Fatal(err)
	}

	c, err := net.Dial("tcp", fwd.Addr())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Write([]byte("ping")); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 4)
	if _, err := io.ReadFull(c, buf); err != nil {
		t.Fatal(err)
	}
	if string(buf) != "ping" {
		t.Fatalf("expected ping, got %q", string(buf))
	}

	// Closing forwarder while connection is still open must complete promptly without deadlock.
	done := make(chan error, 1)
	go func() {
		done <- fwd.Close()
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("forwarder close error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("forwarder Close timed out (potential deadlock)")
	}
	_ = c.Close()
	// Double close must be safe.
	if err := fwd.Close(); err != nil {
		t.Fatalf("second close failed: %v", err)
	}
}

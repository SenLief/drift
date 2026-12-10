package syncrpc

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestCleanSubpathTraversalRejected(t *testing.T) {
	bad := []string{
		"..",
		"../secret",
		"proj/../../etc",
		"/proj/../secret",
		"proj\\sub",
		"proj\x00evil",
	}
	for _, p := range bad {
		if _, err := CleanSubpath(p); err == nil {
			t.Fatalf("CleanSubpath(%q) should fail, got nil", p)
		}
	}
	good := map[string]string{
		"":           ".",
		".":          ".",
		"/":          ".",
		"proj":       "proj",
		"/proj/sub/": "proj/sub",
	}
	for in, want := range good {
		got, err := CleanSubpath(in)
		if err != nil || got != want {
			t.Fatalf("CleanSubpath(%q) = (%q, %v), want (%q, nil)", in, got, err, want)
		}
	}
}

func TestServerAccessModesAndSymlinkSubpathEscape(t *testing.T) {
	ctx := context.Background()
	outerDir := t.TempDir()
	dataDir := filepath.Join(outerDir, "data")
	secretDir := filepath.Join(outerDir, "secret")
	if err := os.MkdirAll(filepath.Join(dataDir, "proj"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(secretDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(secretDir, "passwd.txt"), []byte("secret"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dataDir, "proj", "ok.txt"), []byte("ok"), 0o644); err != nil {
		t.Fatal(err)
	}
	// Symlink inside dataDir pointing outside dataDir.
	if err := os.Symlink(secretDir, filepath.Join(dataDir, "escape_link")); err != nil {
		t.Fatal(err)
	}

	// 1. Write-only mode must deny capabilities manifest_v1 and return 403 on manifest.
	woSrv := NewServer(dataDir, AccessWO)
	woTS := httptest.NewServer(woSrv.Handler())
	defer woTS.Close()

	woCli := NewClient(ClientOptions{
		BaseURL:      woTS.URL,
		ProbeTimeout: time.Second,
	})
	defer woCli.Close()
	if woCli.SupportsManifest(ctx) {
		t.Fatalf("AccessWO server must not advertise manifest_v1")
	}
	if _, err := woCli.FetchManifest(ctx, "proj"); !errors.Is(err, ErrAccessDenied) {
		t.Fatalf("AccessWO FetchManifest err = %v, want ErrAccessDenied", err)
	}

	// 2. RO/RW mode allows valid subpath but rejects ../ and symlink escape subpath.
	rwSrv := NewServer(dataDir, AccessRW)
	rwTS := httptest.NewServer(rwSrv.Handler())
	defer rwTS.Close()

	rwCli := NewClient(ClientOptions{
		BaseURL:         rwTS.URL,
		ProbeTimeout:    time.Second,
		ManifestTimeout: 5 * time.Second,
	})
	defer rwCli.Close()

	if !rwCli.SupportsManifest(ctx) {
		t.Fatalf("AccessRW server should support manifest_v1")
	}
	res, err := rwCli.FetchManifest(ctx, "proj")
	if err != nil {
		t.Fatalf("valid subpath failed: %v", err)
	}
	if len(res.Files) != 1 || res.Files[0].Rel != "ok.txt" {
		t.Fatalf("unexpected files: %+v", res.Files)
	}
	if _, err := rwCli.FetchManifest(ctx, "../secret"); err == nil {
		t.Fatalf("expected ../secret to be rejected")
	}
	if _, err := rwCli.FetchManifest(ctx, "escape_link"); err == nil {
		t.Fatalf("expected symlink escape subpath to be rejected")
	}
}

func TestTruncatedManifestStreamReturnsIncompleteError(t *testing.T) {
	ctx := context.Background()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/capabilities" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"protocol_version":1,"features":["manifest_v1"]}`))
			return
		}
		// Write header + 1 entry, then hijack and hard-close without done trailer!
		hj, ok := w.(http.Hijacker)
		if !ok {
			http.Error(w, "no hijack", 500)
			return
		}
		conn, buf, err := hj.Hijack()
		if err != nil {
			return
		}
		_, _ = buf.WriteString("HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nConnection: close\r\n\r\n")
		_, _ = buf.WriteString(`{"h":{}}` + "\n")
		_, _ = buf.WriteString(`{"e":{"rel":"a.txt","size":5,"mtime_sec":1700000000}}` + "\n")
		_ = buf.Flush()
		_ = conn.Close()
	}))
	defer ts.Close()

	cli := NewClient(ClientOptions{
		BaseURL:         ts.URL,
		ProbeTimeout:    time.Second,
		ManifestTimeout: 5 * time.Second,
	})
	defer cli.Close()

	_, err := cli.FetchManifest(ctx, "proj")
	if !errors.Is(err, ErrIncompleteStream) {
		t.Fatalf("expected ErrIncompleteStream on mid-stream disconnect, got %v", err)
	}
}

func TestProbeTimeoutAndCaching(t *testing.T) {
	ctx := context.Background()
	// Dialer that hangs until context deadline.
	var dialCount int
	cli := NewClient(ClientOptions{
		DialContext: func(dctx context.Context, _, _ string) (net.Conn, error) {
			dialCount++
			<-dctx.Done()
			return nil, dctx.Err()
		},
		ProbeTimeout: 80 * time.Millisecond,
	})
	defer cli.Close()

	t0 := time.Now()
	if cli.SupportsManifest(ctx) {
		t.Fatalf("expected false on probe timeout")
	}
	if time.Since(t0) > 500*time.Millisecond {
		t.Fatalf("probe took too long: %v", time.Since(t0))
	}
	// Second call must hit cache without dialing again.
	if cli.SupportsManifest(ctx) {
		t.Fatalf("expected cached false")
	}
	if dialCount != 1 {
		t.Fatalf("expected 1 dial (cached), got %d", dialCount)
	}
}

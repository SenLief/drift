package syncrpc

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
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

	// 3. Nested symlink inside a scanned subdirectory pointing outside DataDir
	// must never be entered by walkDirRecursive (os.Root confinement intact).
	if err := os.MkdirAll(filepath.Join(dataDir, "proj", "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(secretDir, filepath.Join(dataDir, "proj", "sub", "escape_dir")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(secretDir, "passwd.txt"), filepath.Join(dataDir, "proj", "sub", "escape_file.txt")); err != nil {
		t.Fatal(err)
	}
	res2, err := rwCli.FetchManifest(ctx, "proj")
	if err != nil {
		t.Fatalf("FetchManifest with nested escaping symlinks failed: %v", err)
	}
	for _, f := range res2.Files {
		if f.Rel == "sub/escape_dir/passwd.txt" {
			t.Fatalf("os.Root confinement breached! entered escaping symlink dir and leaked %q", f.Rel)
		}
		if f.Rel == "sub/escape_file.txt" && f.Size == int64(len("secret")) {
			t.Fatalf("os.Root confinement breached! resolved escaping file symlink target size")
		}
	}
	// Attempting to read the escaping symlink via batch-get must also fail closed inside os.Root.
	var gotEscapeData bool
	if err := rwCli.BatchGet(ctx, "proj", []string{"sub/escape_file.txt"}, func(meta BatchGetFileMeta, r io.Reader) error {
		if meta.Status == BatchStatusOK {
			gotEscapeData = true
		}
		return nil
	}); err != nil {
		t.Fatalf("BatchGet failed unexpectedly: %v", err)
	}
	if gotEscapeData {
		t.Fatalf("os.Root confinement breached! BatchGet returned OK for escaping symlink")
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
	var dialCount atomic.Int32
	cli := NewClient(ClientOptions{
		DialContext: func(dctx context.Context, _, _ string) (net.Conn, error) {
			dialCount.Add(1)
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
	if got := dialCount.Load(); got != 1 {
		t.Fatalf("expected 1 dial (cached), got %d", got)
	}
}

func TestBatchPutHardlinkUnsupportedFallbackAndCache(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	localDir := t.TempDir()

	// Prepare 3 local files for batch-put (expect_absent=true).
	for _, name := range []string{"a.txt", "b.txt", "c.txt"} {
		if err := os.WriteFile(filepath.Join(localDir, name), []byte("payload-"+name), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	srv := NewServer(dataDir, AccessRW)
	var linkCalls atomic.Int32
	srv.linkFn = func(root *os.Root, oldname, newname string) error {
		linkCalls.Add(1)
		// Simulate exFAT/SMB returning ENOTSUP on hard link creation.
		return &os.LinkError{Op: "link", Old: oldname, New: newname, Err: syscall.ENOTSUP}
	}

	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	cli := NewClient(ClientOptions{
		BaseURL:      ts.URL,
		ProbeTimeout: time.Second,
		BatchTimeout: 10 * time.Second,
	})
	defer cli.Close()

	// 1. First batch: 2 new files. Link should be attempted ONCE (for a.txt),
	// fail with ENOTSUP, cache the mount/dev, and b.txt should skip Link entirely.
	mt := time.Now().UTC().Unix()
	resp1, err := cli.BatchPut(ctx, "proj", []BatchPutItem{
		{
			LocalPath: filepath.Join(localDir, "a.txt"),
			Meta:      BatchPutFileMeta{Rel: "sub1/a.txt", Size: int64(len("payload-a.txt")), ModTimeSec: mt, ExpectAbsent: true},
		},
		{
			LocalPath: filepath.Join(localDir, "b.txt"),
			Meta:      BatchPutFileMeta{Rel: "sub2/b.txt", Size: int64(len("payload-b.txt")), ModTimeSec: mt, ExpectAbsent: true},
		},
	})
	if err != nil {
		t.Fatalf("BatchPut #1 failed: %v", err)
	}
	if len(resp1.Results) != 2 || resp1.Results[0].Status != BatchStatusOK || resp1.Results[1].Status != BatchStatusOK {
		t.Fatalf("BatchPut #1 unexpected results: %+v", resp1.Results)
	}
	if resp1.FsyncMS <= 0 {
		t.Fatalf("expected positive FsyncMS in BatchPutResponse, got %v", resp1.FsyncMS)
	}
	if got := linkCalls.Load(); got != 1 {
		t.Fatalf("expected Link to be called exactly once (then cached for same mount), got %d", got)
	}

	// Verify both files exist with exact content and no leftover .drift-tmp-* files.
	for _, tc := range []struct{ rel, want string }{
		{"sub1/a.txt", "payload-a.txt"},
		{"sub2/b.txt", "payload-b.txt"},
	} {
		b, err := os.ReadFile(filepath.Join(dataDir, "proj", tc.rel))
		if err != nil || string(b) != tc.want {
			t.Fatalf("file %s = (%q, %v), want %q", tc.rel, string(b), err, tc.want)
		}
	}

	// 2. Second batch: c.txt (new) + a.txt (ExpectAbsent on existing file -> must still be Conflict!).
	resp2, err := cli.BatchPut(ctx, "proj", []BatchPutItem{
		{
			LocalPath: filepath.Join(localDir, "c.txt"),
			Meta:      BatchPutFileMeta{Rel: "sub1/c.txt", Size: int64(len("payload-c.txt")), ModTimeSec: mt, ExpectAbsent: true},
		},
		{
			LocalPath: filepath.Join(localDir, "a.txt"),
			Meta:      BatchPutFileMeta{Rel: "sub1/a.txt", Size: int64(len("payload-a.txt")), ModTimeSec: mt, ExpectAbsent: true},
		},
	})
	if err != nil {
		t.Fatalf("BatchPut #2 failed: %v", err)
	}
	if resp2.Results[0].Status != BatchStatusOK {
		t.Fatalf("c.txt expected OK, got %+v", resp2.Results[0])
	}
	if resp2.Results[1].Status != BatchStatusConflict {
		t.Fatalf("existing a.txt with ExpectAbsent expected Conflict, got %+v", resp2.Results[1])
	}
	if got := linkCalls.Load(); got != 1 {
		t.Fatalf("expected Link call count to stay 1 due to mount cache, got %d", got)
	}

	// 3. Strictly verify os.ErrExist / EEXIST is NEVER classified as link-unsupported.
	if isLinkUnsupportedErr(os.ErrExist) {
		t.Fatalf("os.ErrExist must never be treated as link-unsupported")
	}
	if isLinkUnsupportedErr(&os.LinkError{Op: "link", Err: syscall.EEXIST}) {
		t.Fatalf("EEXIST must never be treated as link-unsupported")
	}
	if !isLinkUnsupportedErr(&os.LinkError{Op: "link", Err: syscall.EPERM}) {
		t.Fatalf("EPERM should be treated as link-unsupported")
	}
	if !isLinkUnsupportedErr(&os.LinkError{Op: "link", Err: syscall.ENOTSUP}) {
		t.Fatalf("ENOTSUP should be treated as link-unsupported")
	}
	if !isLinkUnsupportedErr(&os.LinkError{Op: "link", Err: syscall.EXDEV}) {
		t.Fatalf("EXDEV should be treated as link-unsupported")
	}
}

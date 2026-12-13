//go:build diag

package remote

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"runtime/pprof"
	"testing"
	"time"

	"github.com/drift/drift/internal/syncer"
	"github.com/drift/drift/internal/syncrpc"
)

func TestProfileNoChangePollManifest(t *testing.T) {
	if os.Getenv("DRIFT_RUN_DIAG") == "" {
		t.Skip("set DRIFT_RUN_DIAG=1 to run manifest profiling harness")
	}
	ctx := context.Background()
	srvData := t.TempDir()
	projDir := filepath.Join(srvData, "prof5k")
	if err := os.MkdirAll(projDir, 0o755); err != nil {
		t.Fatal(err)
	}
	buildNestedTree(t, projDir, 200, 5000, 1024, 42)

	// Start real SyncRPC server on loopback.
	rpcSrv := syncrpc.NewServer(srvData, syncrpc.AccessRW)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = rpcSrv.Serve(ln) }()
	defer func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = rpcSrv.Shutdown(shutCtx)
		cancel()
		_ = ln.Close()
	}()

	// 1. Measure capability probe (cold vs cached) at 10ms and 80ms RTT.
	for _, rtt := range []time.Duration{10 * time.Millisecond, 80 * time.Millisecond} {
		cli := syncrpc.NewClient(syncrpc.ClientOptions{
			DialContext: func(dctx context.Context, _, _ string) (net.Conn, error) {
				var d net.Dialer
				c, err := d.DialContext(dctx, "tcp", ln.Addr().String())
				if err != nil {
					return nil, err
				}
				return newPipelinedDelayConn(c, rtt), nil
			},
		})
		t0 := time.Now()
		ok := cli.SupportsManifest(ctx)
		coldProbe := time.Since(t0)
		t1 := time.Now()
		_ = cli.SupportsManifest(ctx)
		cachedProbe := time.Since(t1)
		cli.Close()
		t.Logf("[RTT=%v] capability probe: ok=%v cold=%v cached=%v", rtt, ok, coldProbe, cachedProbe)
	}

	// 2. Measure isolated server walk vs NDJSON+gzip encode vs client decode+filter vs local snapshotFs.
	// 2a. Pure local os.Root walk (same syscalls as server walkRootManifest).
	tWalk0 := time.Now()
	var entries []syncrpc.ManifestEntry
	root, err := os.OpenRoot(projDir)
	if err != nil {
		t.Fatal(err)
	}
	var walkFn func(dir, prefix string) error
	walkFn = func(dir, prefix string) error {
		f, err := root.Open(dir)
		if err != nil {
			return err
		}
		des, err := f.ReadDir(-1)
		_ = f.Close()
		if err != nil {
			return err
		}
		for _, de := range des {
			name := de.Name()
			rel := name
			if prefix != "" {
				rel = prefix + "/" + name
			}
			info, err := root.Lstat(rel)
			if err != nil {
				return err
			}
			if info.IsDir() {
				if err := walkFn(rel, rel); err != nil {
					return err
				}
				continue
			}
			entries = append(entries, syncrpc.ManifestEntry{
				Rel:     rel,
				Size:    info.Size(),
				ModTime: info.ModTime().UTC().Unix(),
			})
		}
		return nil
	}
	if err := walkFn(".", ""); err != nil {
		t.Fatal(err)
	}
	_ = root.Close()
	serverWalkDur := time.Since(tWalk0)

	// 2b. Pure NDJSON encode + gzip compression.
	var gzBuf bytes.Buffer
	tEnc0 := time.Now()
	gzw := gzip.NewWriter(&gzBuf)
	enc := json.NewEncoder(gzw)
	enc.SetEscapeHTML(false)
	for i := range entries {
		_ = enc.Encode(entries[i])
	}
	_ = gzw.Close()
	encodeGzipDur := time.Since(tEnc0)

	// 2c. Pure client BuildFilter compile vs gunzip+JSON decode vs flt.Include.
	tBuildFlt0 := time.Now()
	flt, err := syncer.BuildFilter(projDir, true, nil)
	if err != nil {
		t.Fatal(err)
	}
	buildFilterDur := time.Since(tBuildFlt0)

	tDecOnly0 := time.Now()
	gzr, err := gzip.NewReader(bytes.NewReader(gzBuf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	dec := json.NewDecoder(gzr)
	decoded := make([]syncrpc.ManifestEntry, 0, len(entries))
	for {
		var e syncrpc.ManifestEntry
		if err := dec.Decode(&e); err != nil {
			break
		}
		decoded = append(decoded, e)
	}
	_ = gzr.Close()
	decodeOnlyDur := time.Since(tDecOnly0)

	tFilterOnly0 := time.Now()
	m := make(map[string]syncer.FileSig, len(decoded))
	for _, e := range decoded {
		if flt.Include(e.Rel, e.Size, time.Unix(e.ModTime, 0).UTC(), nil) {
			m[e.Rel] = syncer.FileSig{Size: e.Size, ModTimeSec: e.ModTime}
		}
	}
	filterOnlyDur := time.Since(tFilterOnly0)
	decodeFilterDur := decodeOnlyDur + filterOnlyDur

	// 2d. End-to-end FetchManifest at 0ms, 10ms, 80ms RTT + CPU pprof over 10 runs at 0ms.
	profPath := filepath.Join(t.TempDir(), "manifest_cpu.pprof")
	pf, err := os.Create(profPath)
	if err != nil {
		t.Fatal(err)
	}
	_ = pprof.StartCPUProfile(pf)

	cli0 := syncrpc.NewClient(syncrpc.ClientOptions{
		DialContext: func(dctx context.Context, _, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(dctx, "tcp", ln.Addr().String())
		},
	})
	_ = cli0.SupportsManifest(ctx)
	var sum0ms time.Duration
	const runs = 10
	for i := 0; i < runs; i++ {
		t0 := time.Now()
		res, err := cli0.FetchManifest(ctx, "prof5k")
		if err != nil || len(res.Files) != 5000 {
			t.Fatalf("FetchManifest(0ms) err=%v files=%d", err, len(res.Files))
		}
		sum0ms += time.Since(t0)
	}
	pprof.StopCPUProfile()
	_ = pf.Close()
	cli0.Close()

	// Also measure local snapshotFs(lfs) on the same 5,000-file tree!
	lfs, err := syncer.OpenLocalFs(ctx, projDir)
	if err != nil {
		t.Fatal(err)
	}
	defer syncer.ShutdownFs(ctx, lfs)
	tLoc0 := time.Now()
	locMap, err := listViaSnapshotFs(t, ctx, lfs, flt)
	if err != nil || len(locMap) != 5000 {
		t.Fatalf("local snapshotFs err=%v len=%d", err, len(locMap))
	}
	localSnapDur := time.Since(tLoc0)

	// End-to-end FetchManifest at 10ms and 80ms RTT (warm keep-alive).
	measureRTT := func(rtt time.Duration) time.Duration {
		cli := syncrpc.NewClient(syncrpc.ClientOptions{
			DialContext: func(dctx context.Context, _, _ string) (net.Conn, error) {
				var d net.Dialer
				c, err := d.DialContext(dctx, "tcp", ln.Addr().String())
				if err != nil {
					return nil, err
				}
				return newPipelinedDelayConn(c, rtt), nil
			},
		})
		defer cli.Close()
		_ = cli.SupportsManifest(ctx)
		// 1 warmup + 5 measured
		_, _ = cli.FetchManifest(ctx, "prof5k")
		var sum time.Duration
		for i := 0; i < 5; i++ {
			t0 := time.Now()
			if _, err := cli.FetchManifest(ctx, "prof5k"); err != nil {
				t.Fatal(err)
			}
			sum += time.Since(t0)
		}
		return sum / 5
	}
	e2e10 := measureRTT(10 * time.Millisecond)
	e2e80 := measureRTT(80 * time.Millisecond)

	t.Logf("=== 5,000-file / 200-subdir NoChangePoll Breakdown ===")
	t.Logf("  Server pure os.Root walk+Lstat : %v (%d entries)", serverWalkDur, len(entries))
	t.Logf("  Server NDJSON + gzip encode    : %v (gzip size = %d bytes = %.1f KiB)", encodeGzipDur, gzBuf.Len(), float64(gzBuf.Len())/1024)
	t.Logf("  Client BuildFilter compile     : %v", buildFilterDur)
	t.Logf("  Client gunzip + JSON decode    : %v (decoded = %d)", decodeOnlyDur, len(decoded))
	t.Logf("  Client flt.Include x5000 + map : %v (kept = %d)", filterOnlyDur, len(m))
	t.Logf("  Client decode + filter total   : %v", decodeFilterDur)
	t.Logf("  Client local snapshotFs(lfs)   : %v", localSnapDur)
	t.Logf("  FetchManifest E2E (0ms RTT)    : %v (avg of %d)", sum0ms/runs, runs)
	t.Logf("  FetchManifest E2E (10ms RTT)   : %v (avg of 5)", e2e10)
	t.Logf("  FetchManifest E2E (80ms RTT)   : %v (avg of 5)", e2e80)
	t.Logf("  CPU profile saved to           : %s", profPath)
}

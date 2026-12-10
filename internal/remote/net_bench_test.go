package remote

import (
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/drift/drift/internal/syncer"
	"github.com/drift/drift/internal/syncrpc"
	"github.com/drift/drift/internal/tunnel"
	"github.com/rclone/rclone/fs"
	"github.com/tailscale/tailcat"
)

type delayedChunk struct {
	data      []byte
	deliverAt time.Time
}

// pipelinedDelayConn wraps a net.Conn and injects a true propagation delay (oneWay = rtt/2)
// in each direction using timestamped FIFO queues. Unlike naive time.Sleep inside Write,
// pipelined packets (such as SFTP concurrency=64 reads or 16 concurrent directory listings)
// fly in-flight concurrently, faithfully modeling a real TCP link with RTT = 2*oneWay.
type pipelinedDelayConn struct {
	net.Conn
	oneWay time.Duration

	wCh       chan delayedChunk
	wErr      error
	wDone     chan struct{}
	wClose    sync.Once
	wStopCh   chan struct{}

	rMu    sync.Mutex
	rCh    chan delayedChunk
	rBuf   []byte
	rErr   error
	rDone  chan struct{}
}

func newPipelinedDelayConn(c net.Conn, rtt time.Duration) net.Conn {
	oneWay := rtt / 2
	if oneWay <= 0 {
		return c
	}
	dc := &pipelinedDelayConn{
		Conn:    c,
		oneWay:  oneWay,
		wCh:     make(chan delayedChunk, 4096),
		wDone:   make(chan struct{}),
		wStopCh: make(chan struct{}),
		rCh:     make(chan delayedChunk, 4096),
		rDone:   make(chan struct{}),
	}
	go dc.writeLoop()
	go dc.readLoop()
	return dc
}

func sleepUntil(target time.Time, stop <-chan struct{}) bool {
	d := time.Until(target)
	if d <= 0 {
		return true
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-stop:
		return false
	}
}

func (d *pipelinedDelayConn) writeLoop() {
	defer close(d.wDone)
	for {
		select {
		case ch, ok := <-d.wCh:
			if !ok {
				return
			}
			if !sleepUntil(ch.deliverAt, d.wStopCh) {
				return
			}
			if _, err := d.Conn.Write(ch.data); err != nil {
				d.wErr = err
				return
			}
		case <-d.wStopCh:
			return
		}
	}
}

func (d *pipelinedDelayConn) readLoop() {
	defer close(d.rDone)
	defer close(d.rCh)
	buf := make([]byte, 32*1024)
	for {
		n, err := d.Conn.Read(buf)
		if n > 0 {
			cp := make([]byte, n)
			copy(cp, buf[:n])
			select {
			case d.rCh <- delayedChunk{data: cp, deliverAt: time.Now().Add(d.oneWay)}:
			case <-d.wStopCh:
				return
			}
		}
		if err != nil {
			d.rErr = err
			return
		}
	}
}

func (d *pipelinedDelayConn) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	select {
	case <-d.wDone:
		if d.wErr != nil {
			return 0, d.wErr
		}
		return 0, net.ErrClosed
	default:
	}
	cp := make([]byte, len(p))
	copy(cp, p)
	select {
	case d.wCh <- delayedChunk{data: cp, deliverAt: time.Now().Add(d.oneWay)}:
		return len(p), nil
	case <-d.wDone:
		if d.wErr != nil {
			return 0, d.wErr
		}
		return 0, net.ErrClosed
	case <-d.wStopCh:
		return 0, net.ErrClosed
	}
}

func (d *pipelinedDelayConn) Read(p []byte) (int, error) {
	d.rMu.Lock()
	defer d.rMu.Unlock()
	if len(d.rBuf) > 0 {
		n := copy(p, d.rBuf)
		d.rBuf = d.rBuf[n:]
		return n, nil
	}
	ch, ok := <-d.rCh
	if !ok {
		if d.rErr != nil {
			return 0, d.rErr
		}
		return 0, io.EOF
	}
	if !sleepUntil(ch.deliverAt, d.wStopCh) {
		return 0, net.ErrClosed
	}
	n := copy(p, ch.data)
	if n < len(ch.data) {
		d.rBuf = ch.data[n:]
	}
	return n, nil
}

func (d *pipelinedDelayConn) Close() error {
	d.wClose.Do(func() {
		close(d.wStopCh)
	})
	return d.Conn.Close()
}

func TestPipelinedDelayConnRTT(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	// Echo server on c2
	go func() {
		buf := make([]byte, 64)
		for {
			n, err := c2.Read(buf)
			if err != nil {
				return
			}
			if _, err := c2.Write(buf[:n]); err != nil {
				return
			}
		}
	}()

	const targetRTT = 40 * time.Millisecond
	dc := newPipelinedDelayConn(c1, targetRTT)
	defer dc.Close()

	// Single request-response should take ~targetRTT.
	t0 := time.Now()
	if _, err := dc.Write([]byte("ping")); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 4)
	if _, err := io.ReadFull(dc, buf); err != nil {
		t.Fatal(err)
	}
	rtt := time.Since(t0)
	if rtt < targetRTT-5*time.Millisecond || rtt > targetRTT+25*time.Millisecond {
		t.Fatalf("measured RTT = %v, want ~%v", rtt, targetRTT)
	}

	// 10 pipelined writes should complete in ~1 RTT, NOT 10 RTTs.
	t1 := time.Now()
	for i := 0; i < 10; i++ {
		if _, err := dc.Write([]byte("abcd")); err != nil {
			t.Fatal(err)
		}
	}
	all := make([]byte, 40)
	if _, err := io.ReadFull(dc, all); err != nil {
		t.Fatal(err)
	}
	pipeDur := time.Since(t1)
	if pipeDur > 3*targetRTT {
		t.Fatalf("pipelined 10 packets took %v (> 3*RTT); writes must not serialize RTT", pipeDur)
	}
}

// tailcatSFTPHarness runs a real local tailcat.Server SFTP FileService and lets
// callers open rclone SFTP sessions over a forwarder with configurable RTT injection.
type tailcatSFTPHarness struct {
	srvData string
	ln      net.Listener
}

func startTailcatSFTPHarness(tb testing.TB) *tailcatSFTPHarness {
	tb.Helper()
	srvData := tb.TempDir()
	var srv tailcat.Server
	sshHandler := srv.SSHConnHandler(tailcat.SSHOptions{
		Files: &tailcat.FileService{
			Dir:  srvData,
			Mode: tailcat.FileServeRW,
		},
	})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatal(err)
	}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go sshHandler(c)
		}
	}()
	tb.Cleanup(func() { _ = ln.Close() })
	return &tailcatSFTPHarness{srvData: srvData, ln: ln}
}

func (h *tailcatSFTPHarness) openFsWithTarget(tb testing.TB, ctx context.Context, remoteSubpath string, rtt time.Duration, disableMT bool) (fs.Fs, func()) {
	tb.Helper()
	fwd, err := tunnel.NewForwarder(ctx, func(dctx context.Context) (net.Conn, error) {
		var d net.Dialer
		conn, derr := d.DialContext(dctx, "tcp", h.ln.Addr().String())
		if derr != nil {
			return nil, derr
		}
		return newPipelinedDelayConn(conn, rtt), nil
	})
	if err != nil {
		tb.Fatal(err)
	}
	rfs, err := syncer.OpenSFTPFs(ctx, syncer.SFTPTarget{
		RemoteName:               "remote",
		HostPort:                 fwd.Addr(),
		User:                     "drift",
		RemotePath:               remoteSubpath,
		DisableMultithreadUpload: disableMT,
		EnableMultithreadUpload:  !disableMT,
	})
	if err != nil {
		_ = fwd.Close()
		tb.Fatalf("OpenSFTPFs failed: %v", err)
	}
	cleanup := func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		syncer.ShutdownFs(shutCtx, rfs)
		cancel()
		_ = fwd.Close()
	}
	return rfs, cleanup
}

func (h *tailcatSFTPHarness) openFs(tb testing.TB, ctx context.Context, remoteSubpath string, rtt time.Duration) (fs.Fs, func()) {
	return h.openFsWithTarget(tb, ctx, remoteSubpath, rtt, false)
}

func buildNestedTree(tb testing.TB, dir string, subdirs, fileCount, fileSize int, seed uint64) []string {
	tb.Helper()
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	buf := make([]byte, fileSize)
	dirPaths := make([]string, subdirs)
	for i := 0; i < subdirs; i++ {
		// Create a 2-level nested tree (e.g., 200 subdirs -> g00..g19 / sub00..sub09)
		relDir := filepath.Join(fmt.Sprintf("g%02d", i/10), fmt.Sprintf("sub%03d", i))
		fullDir := filepath.Join(dir, relDir)
		if err := os.MkdirAll(fullDir, 0o755); err != nil {
			tb.Fatal(err)
		}
		dirPaths[i] = relDir
	}
	paths := make([]string, 0, fileCount)
	for i := 0; i < fileCount; i++ {
		for off := 0; off < len(buf); off += 8 {
			v := rng.Uint64()
			end := min(off+8, len(buf))
			for j := off; j < end; j++ {
				buf[j] = byte(v)
				v >>= 8
			}
		}
		rel := filepath.Join(dirPaths[i%subdirs], fmt.Sprintf("f_%05d.bin", i))
		full := filepath.Join(dir, rel)
		if err := os.WriteFile(full, buf, 0o644); err != nil {
			tb.Fatal(err)
		}
		paths = append(paths, full)
	}
	return paths
}

func mutateNetBenchFiles(tb testing.TB, paths []string, deltaCount, fileSize int, iter int) {
	tb.Helper()
	rng := rand.New(rand.NewPCG(uint64(iter+777), 1234567))
	buf := make([]byte, fileSize)
	ts := time.Now().Add(time.Duration(iter+2) * 2 * time.Second)
	for i := 0; i < deltaCount && i < len(paths); i++ {
		idx := (iter*deltaCount + i) % len(paths)
		for off := 0; off < len(buf); off += 8 {
			v := rng.Uint64()
			end := min(off+8, len(buf))
			for j := off; j < end; j++ {
				buf[j] = byte(v)
				v >>= 8
			}
		}
		if err := os.WriteFile(paths[idx], buf, 0o644); err != nil {
			tb.Fatal(err)
		}
		if err := os.Chtimes(paths[idx], ts, ts); err != nil {
			tb.Fatal(err)
		}
	}
}

type netBenchCase struct {
	name       string
	subdirs    int
	fileCount  int
	fileSize   int
	deltaFiles int
	action     string // "drive" or "push"
}

var netBenchCases = []netBenchCase{
	// 1. Many small files (100 x 4 KiB across 10 subdirs)
	{name: "ManySmallFiles_Drive", subdirs: 10, fileCount: 100, fileSize: 4 * 1024, action: "drive"},
	{name: "ManySmallFiles_Push", subdirs: 10, fileCount: 100, fileSize: 4 * 1024, action: "push"},
	// 2. Few large files (4 x 16 MiB = 64 MiB)
	{name: "FewLargeFiles_Drive", subdirs: 1, fileCount: 4, fileSize: 16 * 1024 * 1024, action: "drive"},
	{name: "FewLargeFiles_Push", subdirs: 1, fileCount: 4, fileSize: 16 * 1024 * 1024, action: "push"},
	// 3. Deep directory tree incremental (200 subdirs, 5,000 small files, mutate only 5)
	{name: "DeepTreeIncremental_Drive", subdirs: 200, fileCount: 5000, fileSize: 1024, deltaFiles: 5, action: "drive"},
	{name: "DeepTreeIncremental_Push", subdirs: 200, fileCount: 5000, fileSize: 1024, deltaFiles: 5, action: "push"},
}

var benchRunSeq atomic.Uint64

func runTailcatSFTPBench(b *testing.B, rtt time.Duration, connLabel string) {
	harness := startTailcatSFTPHarness(b)

	for _, tc := range netBenchCases {
		tc := tc
		b.Run(tc.name, func(b *testing.B) {
			ctx := context.Background()
			runID := benchRunSeq.Add(1)

			// For incremental deep-tree benchmark, build the 5,000-file baseline once over 0ms SFTP
			// outside the timer, then mutate 5 files per iteration and measure incremental sync over target RTT.
			var (
				incLocalDir string
				incPaths    []string
				incSubpath  string
			)
			if tc.deltaFiles > 0 {
				incLocalDir = b.TempDir()
				incSubpath = fmt.Sprintf("inc_%s_%d_%d", tc.name, rtt.Milliseconds(), runID)
				incPaths = buildNestedTree(b, incLocalDir, tc.subdirs, tc.fileCount, tc.fileSize, 42)
				fastFs, fastCleanup := harness.openFs(b, ctx, incSubpath, 0)
				baseOpts := syncer.SyncOptions{
					ProjectName: tc.name,
					DeviceName:  "bench-host",
					LocalDir:    incLocalDir,
					RemoteFs:    fastFs,
					IgnoreGit:   true,
				}
				if tc.action == "push" {
					if _, err := syncer.Push(ctx, baseOpts); err != nil {
						fastCleanup()
						b.Fatalf("baseline Push failed: %v", err)
					}
				} else {
					if _, err := syncer.DriveSync(ctx, baseOpts); err != nil {
						fastCleanup()
						b.Fatalf("baseline DriveSync failed: %v", err)
					}
				}
				fastCleanup()
			}

			var (
				totalScan     time.Duration
				totalCompare  time.Duration
				totalTransfer time.Duration
				totalCommit   time.Duration
				totalWall     time.Duration
				totalBytes    int64
			)

			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				var (
					localDir      string
					remoteSubpath string
				)
				if tc.deltaFiles > 0 {
					localDir = incLocalDir
					remoteSubpath = incSubpath
					mutateNetBenchFiles(b, incPaths, tc.deltaFiles, tc.fileSize, i)
				} else {
					localDir = b.TempDir()
					remoteSubpath = fmt.Sprintf("full_%s_%d_%d_%d", tc.name, rtt.Milliseconds(), runID, i)
					buildNestedTree(b, localDir, tc.subdirs, tc.fileCount, tc.fileSize, 100+uint64(i))
				}

				rfs, cleanup := harness.openFs(b, ctx, remoteSubpath, rtt)
				var measured syncer.SyncMetrics
				opts := syncer.SyncOptions{
					ProjectName: tc.name,
					DeviceName:  "bench-host",
					LocalDir:    localDir,
					RemoteFs:    rfs,
					IgnoreGit:   true,
					ConnSummary: connLabel,
					OnMetrics:   func(m syncer.SyncMetrics) { measured = m },
				}

				b.StartTimer()
				if tc.action == "push" {
					if _, err := syncer.Push(ctx, opts); err != nil {
						b.StopTimer()
						cleanup()
						b.Fatalf("Push(%s) failed: %v", tc.name, err)
					}
				} else {
					if _, err := syncer.DriveSync(ctx, opts); err != nil {
						b.StopTimer()
						cleanup()
						b.Fatalf("DriveSync(%s) failed: %v", tc.name, err)
					}
				}
				b.StopTimer()
				cleanup()

				totalScan += measured.Stages.Scan
				totalCompare += measured.Stages.Compare
				totalTransfer += measured.Stages.Transfer
				totalCommit += measured.Stages.Commit
				totalWall += measured.Stages.Total
				totalBytes += measured.BytesTransferred
			}

			n := float64(b.N)
			b.ReportMetric(float64(totalScan.Microseconds())/1000.0/n, "scan_ms/op")
			b.ReportMetric(float64(totalCompare.Microseconds())/1000.0/n, "compare_ms/op")
			b.ReportMetric(float64(totalTransfer.Microseconds())/1000.0/n, "transfer_ms/op")
			b.ReportMetric(float64(totalCommit.Microseconds())/1000.0/n, "commit_ms/op")
			if totalWall > 0 {
				b.ReportMetric(float64(totalScan)/float64(totalWall)*100.0, "scan_pct")
				b.ReportMetric(float64(totalBytes)/(1024*1024)/totalWall.Seconds(), "MiB/s")
			}
		})
	}
}

// BenchmarkTailcatSFTP_RTT10ms simulates direct P2P Tailcat + SFTP (~10ms RTT).
func BenchmarkTailcatSFTP_RTT10ms(b *testing.B) {
	runTailcatSFTPBench(b, 10*time.Millisecond, "P2P 直连 127.0.0.1 (10ms)")
}

// BenchmarkTailcatSFTP_RTT80ms simulates DERP-relayed Tailcat + SFTP (~80ms RTT).
func BenchmarkTailcatSFTP_RTT80ms(b *testing.B) {
	runTailcatSFTPBench(b, 80*time.Millisecond, "DERP-sim 中继 (80ms)")
}

// BenchmarkTailcatSFTP_Phase1Manifest benchmarks DeepTreeIncremental_Drive
// (200 subdirs, 5,000 small files, mutate 5) over real Tailcat SFTP + SyncRPC
// with RTT injection (DRIFT_BENCH_RTT_MS=10 or 80, DRIFT_BENCH_USE_MANIFEST=0 or 1).
func BenchmarkTailcatSFTP_Phase1Manifest(b *testing.B) {
	rttMS := 10
	if raw := os.Getenv("DRIFT_BENCH_RTT_MS"); raw != "" {
		if v, err := strconv.Atoi(raw); err == nil && v >= 0 {
			rttMS = v
		}
	}
	useManifest := os.Getenv("DRIFT_BENCH_USE_MANIFEST") == "1"
	rtt := time.Duration(rttMS) * time.Millisecond

	harness := startTailcatSFTPHarness(b)

	// Start real SyncRPC server on loopback TCP (dialed through the same pipelinedDelayConn RTT).
	var rpcLn net.Listener
	if useManifest {
		rpcSrv := syncrpc.NewServer(harness.srvData, syncrpc.AccessRW)
		var err error
		rpcLn, err = net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			b.Fatal(err)
		}
		go func() { _ = rpcSrv.Serve(rpcLn) }()
		b.Cleanup(func() {
			shutCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_ = rpcSrv.Shutdown(shutCtx)
			cancel()
			_ = rpcLn.Close()
		})
	}

	b.Run("DeepTreeIncremental_Drive", func(b *testing.B) {
		ctx := context.Background()
		runID := benchRunSeq.Add(1)
		localDir := b.TempDir()
		subpath := fmt.Sprintf("p2_deep_%d_%v_%d", rttMS, useManifest, runID)
		paths := buildNestedTree(b, localDir, 200, 5000, 1024, 42)

		// Establish 5,000-file synced baseline over 0ms SFTP outside timer.
		fastFs, fastCleanup := harness.openFs(b, ctx, subpath, 0)
		if _, err := syncer.DriveSync(ctx, syncer.SyncOptions{
			ProjectName: "DeepTreeIncremental_Drive",
			DeviceName:  "bench-host",
			LocalDir:    localDir,
			RemoteFs:    fastFs,
			IgnoreGit:   true,
		}); err != nil {
			fastCleanup()
			b.Fatalf("baseline DriveSync failed: %v", err)
		}
		fastCleanup()

		// Open long-lived SFTP + SyncRPC session over target RTT (matching Drive daemon reuse).
		rfs, cleanup := harness.openFs(b, ctx, subpath, rtt)
		defer cleanup()

		var rpcCli *syncrpc.Client
		if useManifest {
			rpcCli = syncrpc.NewClient(syncrpc.ClientOptions{
				DialContext: func(dctx context.Context, _, _ string) (net.Conn, error) {
					var d net.Dialer
					c, err := d.DialContext(dctx, "tcp", rpcLn.Addr().String())
					if err != nil {
						return nil, err
					}
					return newPipelinedDelayConn(c, rtt), nil
				},
			})
			defer rpcCli.Close()
			// Warm capability probe once per session (matching Drive session caching).
			if !rpcCli.SupportsManifest(ctx) {
				b.Fatalf("expected SyncRPC manifest capability")
			}
		}

		var (
			totalScan     time.Duration
			totalCompare  time.Duration
			totalTransfer time.Duration
			totalCommit   time.Duration
			totalWall     time.Duration
		)

		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			mutateNetBenchFiles(b, paths, 5, 1024, i)
			var measured syncer.SyncMetrics
			opts := syncer.SyncOptions{
				ProjectName:   "DeepTreeIncremental_Drive",
				DeviceName:    "bench-host",
				LocalDir:      localDir,
				RemoteFs:      rfs,
				RemoteSubpath: subpath,
				SyncRPC:       rpcCli,
				IgnoreGit:     true,
				ConnSummary:   fmt.Sprintf("Tailcat (%dms)", rttMS),
				OnMetrics:     func(m syncer.SyncMetrics) { measured = m },
			}
			b.StartTimer()
			if _, err := syncer.DriveSync(ctx, opts); err != nil {
				b.StopTimer()
				b.Fatalf("DriveSync failed: %v", err)
			}
			b.StopTimer()

			if useManifest && measured.RemoteScanSource != "manifest" {
				b.Fatalf("expected RemoteScanSource=manifest, got %q", measured.RemoteScanSource)
			}
			totalScan += measured.Stages.Scan
			totalCompare += measured.Stages.Compare
			totalTransfer += measured.Stages.Transfer
			totalCommit += measured.Stages.Commit
			totalWall += measured.Stages.Total
		}

		n := float64(b.N)
		b.ReportMetric(float64(totalScan.Microseconds())/1000.0/n, "scan_ms/op")
		b.ReportMetric(float64(totalCompare.Microseconds())/1000.0/n, "compare_ms/op")
		b.ReportMetric(float64(totalTransfer.Microseconds())/1000.0/n, "transfer_ms/op")
		b.ReportMetric(float64(totalCommit.Microseconds())/1000.0/n, "commit_ms/op")
		if totalWall > 0 {
			b.ReportMetric(float64(totalScan)/float64(totalWall)*100.0, "scan_pct")
		}
	})

	// Warm daemon cache: SFTP connection pool is already warm across polls (typical daemon steady-state).
	b.Run("DeepTreeIncremental_Drive_WarmDaemon", func(b *testing.B) {
		ctx := context.Background()
		runID := benchRunSeq.Add(1)
		localDir := b.TempDir()
		subpath := fmt.Sprintf("p2_warm_%d_%v_%d", rttMS, useManifest, runID)
		paths := buildNestedTree(b, localDir, 200, 5000, 1024, 42)

		fastFs, fastCleanup := harness.openFs(b, ctx, subpath, 0)
		if _, err := syncer.DriveSync(ctx, syncer.SyncOptions{
			ProjectName: "DeepTreeIncremental_Drive_WarmDaemon",
			DeviceName:  "bench-host",
			LocalDir:    localDir,
			RemoteFs:    fastFs,
			IgnoreGit:   true,
		}); err != nil {
			fastCleanup()
			b.Fatalf("baseline DriveSync failed: %v", err)
		}
		fastCleanup()

		rfs, cleanup := harness.openFs(b, ctx, subpath, rtt)
		defer cleanup()

		var rpcCli *syncrpc.Client
		if useManifest {
			rpcCli = syncrpc.NewClient(syncrpc.ClientOptions{
				DialContext: func(dctx context.Context, _, _ string) (net.Conn, error) {
					var d net.Dialer
					c, err := d.DialContext(dctx, "tcp", rpcLn.Addr().String())
					if err != nil {
						return nil, err
					}
					return newPipelinedDelayConn(c, rtt), nil
				},
			})
			defer rpcCli.Close()
			if !rpcCli.SupportsManifest(ctx) {
				b.Fatalf("expected SyncRPC manifest capability")
			}
		}

		// Warm up the cached rclone SFTP connection pool with one prior 5-file incremental pass
		// (outside timer), reflecting steady-state daemon polling across idle_timeout.
		mutateNetBenchFiles(b, paths, 5, 1024, 999)
		if _, err := syncer.DriveSync(ctx, syncer.SyncOptions{
			ProjectName:   "DeepTreeIncremental_Drive_WarmDaemon",
			DeviceName:    "bench-host",
			LocalDir:      localDir,
			RemoteFs:      rfs,
			RemoteSubpath: subpath,
			SyncRPC:       rpcCli,
			IgnoreGit:     true,
		}); err != nil {
			b.Fatalf("warmup DriveSync failed: %v", err)
		}

		var (
			totalScan     time.Duration
			totalCompare  time.Duration
			totalTransfer time.Duration
			totalCommit   time.Duration
			totalWall     time.Duration
		)

		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			mutateNetBenchFiles(b, paths, 5, 1024, i)
			var measured syncer.SyncMetrics
			opts := syncer.SyncOptions{
				ProjectName:   "DeepTreeIncremental_Drive_WarmDaemon",
				DeviceName:    "bench-host",
				LocalDir:      localDir,
				RemoteFs:      rfs,
				RemoteSubpath: subpath,
				SyncRPC:       rpcCli,
				IgnoreGit:     true,
				ConnSummary:   fmt.Sprintf("Tailcat (%dms)", rttMS),
				OnMetrics:     func(m syncer.SyncMetrics) { measured = m },
			}
			b.StartTimer()
			if _, err := syncer.DriveSync(ctx, opts); err != nil {
				b.StopTimer()
				b.Fatalf("DriveSync failed: %v", err)
			}
			b.StopTimer()

			totalScan += measured.Stages.Scan
			totalCompare += measured.Stages.Compare
			totalTransfer += measured.Stages.Transfer
			totalCommit += measured.Stages.Commit
			totalWall += measured.Stages.Total
		}

		n := float64(b.N)
		b.ReportMetric(float64(totalScan.Microseconds())/1000.0/n, "scan_ms/op")
		b.ReportMetric(float64(totalCompare.Microseconds())/1000.0/n, "compare_ms/op")
		b.ReportMetric(float64(totalTransfer.Microseconds())/1000.0/n, "transfer_ms/op")
		b.ReportMetric(float64(totalCommit.Microseconds())/1000.0/n, "commit_ms/op")
		if totalWall > 0 {
			b.ReportMetric(float64(totalScan)/float64(totalWall)*100.0, "scan_pct")
		}
	})

	// NoChangePoll: 5,000 files across 200 subdirs with 0 remote/local changes (Phase 3 ETag baseline).
	// Uses lazy OpenRemoteFs so manifest path opens 0 SFTP connections.
	b.Run("NoChangePoll", func(b *testing.B) {
		ctx := context.Background()
		runID := benchRunSeq.Add(1)
		localDir := b.TempDir()
		subpath := fmt.Sprintf("p2_noop_%d_%v_%d", rttMS, useManifest, runID)
		buildNestedTree(b, localDir, 200, 5000, 1024, 42)

		fastFs, fastCleanup := harness.openFs(b, ctx, subpath, 0)
		if _, err := syncer.DriveSync(ctx, syncer.SyncOptions{
			ProjectName: "NoChangePoll",
			DeviceName:  "bench-host",
			LocalDir:    localDir,
			RemoteFs:    fastFs,
			IgnoreGit:   true,
		}); err != nil {
			fastCleanup()
			b.Fatalf("baseline DriveSync failed: %v", err)
		}
		fastCleanup()

		var rpcCli *syncrpc.Client
		if useManifest {
			rpcCli = syncrpc.NewClient(syncrpc.ClientOptions{
				DialContext: func(dctx context.Context, _, _ string) (net.Conn, error) {
					var d net.Dialer
					c, err := d.DialContext(dctx, "tcp", rpcLn.Addr().String())
					if err != nil {
						return nil, err
					}
					return newPipelinedDelayConn(c, rtt), nil
				},
			})
			defer rpcCli.Close()
			if !rpcCli.SupportsManifest(ctx) {
				b.Fatalf("expected SyncRPC manifest capability")
			}
		}

		var (
			cachedFs      fs.Fs
			cachedCleanup func()
		)
		defer func() {
			if cachedCleanup != nil {
				cachedCleanup()
			}
		}()

		var (
			totalScan   time.Duration
			totalCommit time.Duration
			totalWall   time.Duration
		)

		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var measured syncer.SyncMetrics
			opts := syncer.SyncOptions{
				ProjectName:   "NoChangePoll",
				DeviceName:    "bench-host",
				LocalDir:      localDir,
				RemoteSubpath: subpath,
				SyncRPC:       rpcCli,
				IgnoreGit:     true,
				ConnSummary:   fmt.Sprintf("Tailcat (%dms)", rttMS),
				OpenRemoteFs: func(octx context.Context) (fs.Fs, error) {
					if cachedFs == nil {
						cachedFs, cachedCleanup = harness.openFs(b, octx, subpath, rtt)
					}
					return cachedFs, nil
				},
				OnMetrics: func(m syncer.SyncMetrics) { measured = m },
			}
			if _, err := syncer.DriveSync(ctx, opts); err != nil {
				b.Fatalf("NoChangePoll DriveSync failed: %v", err)
			}
			totalScan += measured.Stages.Scan
			totalCommit += measured.Stages.Commit
			totalWall += measured.Stages.Total
		}

		n := float64(b.N)
		b.ReportMetric(float64(totalScan.Microseconds())/1000.0/n, "scan_ms/op")
		b.ReportMetric(float64(totalCommit.Microseconds())/1000.0/n, "commit_ms/op")
		if totalWall > 0 {
			b.ReportMetric(float64(totalScan)/float64(totalWall)*100.0, "scan_pct")
		}
	})
}

// BenchmarkTailcatSFTP_Phase2Batch compares ManySmallFiles_Drive (100x4KiB) and
// DeepTreeIncremental_Drive (200 subdirs, 5000 files, 5 mutated) across:
//   - DRIFT_BENCH_MODE=sftp          (baseline: SFTP scan + SFTP transfer)
//   - DRIFT_BENCH_MODE=batch_fsync   (Phase 2 production: Manifest + BatchPut + fsync)
//   - DRIFT_BENCH_MODE=batch_nofsync (Phase 2 with SkipFsync=true to measure fsync cost)
//   - DRIFT_BENCH_RTT_MS=10 or 80
func BenchmarkTailcatSFTP_Phase2Batch(b *testing.B) {
	rttMS := 10
	if raw := os.Getenv("DRIFT_BENCH_RTT_MS"); raw != "" {
		if v, err := strconv.Atoi(raw); err == nil && v >= 0 {
			rttMS = v
		}
	}
	mode := os.Getenv("DRIFT_BENCH_MODE")
	if mode == "" {
		mode = "batch_fsync"
	}
	useRPC := mode != "sftp"
	skipFsync := mode == "batch_nofsync"
	rtt := time.Duration(rttMS) * time.Millisecond

	harness := startTailcatSFTPHarness(b)
	var rpcLn net.Listener
	if useRPC {
		rpcSrv := syncrpc.NewServer(harness.srvData, syncrpc.AccessRW)
		rpcSrv.SkipFsync = skipFsync
		var err error
		rpcLn, err = net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			b.Fatal(err)
		}
		go func() { _ = rpcSrv.Serve(rpcLn) }()
		b.Cleanup(func() {
			shutCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_ = rpcSrv.Shutdown(shutCtx)
			cancel()
			_ = rpcLn.Close()
		})
	}

	openRPC := func(ctx context.Context) *syncrpc.Client {
		if !useRPC {
			return nil
		}
		cli := syncrpc.NewClient(syncrpc.ClientOptions{
			DialContext: func(dctx context.Context, _, _ string) (net.Conn, error) {
				var d net.Dialer
				c, err := d.DialContext(dctx, "tcp", rpcLn.Addr().String())
				if err != nil {
					return nil, err
				}
				return newPipelinedDelayConn(c, rtt), nil
			},
		})
		if !cli.SupportsBatchPut(ctx) {
			b.Fatalf("expected SyncRPC batch_put_v1 capability")
		}
		return cli
	}

	b.Run("ManySmallFiles_Drive", func(b *testing.B) {
		ctx := context.Background()
		runID := benchRunSeq.Add(1)
		rpcCli := openRPC(ctx)
		if rpcCli != nil {
			defer rpcCli.Close()
		}

		var (
			totalScan     time.Duration
			totalTransfer time.Duration
			totalCommit   time.Duration
		)
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			localDir := b.TempDir()
			subpath := fmt.Sprintf("p2_many_%s_%d_%d_%d", mode, rttMS, runID, i)
			buildNestedTree(b, localDir, 10, 100, 4*1024, 100+uint64(i))

			var (
				rfs     fs.Fs
				cleanup func()
			)
			if !useRPC {
				rfs, cleanup = harness.openFs(b, ctx, subpath, rtt)
			}
			var measured syncer.SyncMetrics
			opts := syncer.SyncOptions{
				ProjectName:   "ManySmallFiles_Drive",
				DeviceName:    "bench-host",
				LocalDir:      localDir,
				RemoteFs:      rfs,
				RemoteSubpath: subpath,
				SyncRPC:       rpcCli,
				IgnoreGit:     true,
				OpenRemoteFs: func(octx context.Context) (fs.Fs, error) {
					if rfs == nil {
						rfs, cleanup = harness.openFs(b, octx, subpath, rtt)
					}
					return rfs, nil
				},
				OnMetrics: func(m syncer.SyncMetrics) { measured = m },
			}
			b.StartTimer()
			if _, err := syncer.DriveSync(ctx, opts); err != nil {
				b.StopTimer()
				if cleanup != nil {
					cleanup()
				}
				b.Fatalf("DriveSync failed: %v", err)
			}
			b.StopTimer()
			if cleanup != nil {
				cleanup()
			}
			totalScan += measured.Stages.Scan
			totalTransfer += measured.Stages.Transfer
			totalCommit += measured.Stages.Commit
		}
		n := float64(b.N)
		b.ReportMetric(float64(totalScan.Microseconds())/1000.0/n, "scan_ms/op")
		b.ReportMetric(float64(totalTransfer.Microseconds())/1000.0/n, "transfer_ms/op")
		b.ReportMetric(float64(totalCommit.Microseconds())/1000.0/n, "commit_ms/op")
	})

	b.Run("DeepTreeIncremental_Drive", func(b *testing.B) {
		ctx := context.Background()
		runID := benchRunSeq.Add(1)
		localDir := b.TempDir()
		subpath := fmt.Sprintf("p2_deep_%s_%d_%d", mode, rttMS, runID)
		paths := buildNestedTree(b, localDir, 200, 5000, 1024, 42)

		// Establish 5,000-file synced baseline over 0ms SFTP outside timer.
		fastFs, fastCleanup := harness.openFs(b, ctx, subpath, 0)
		if _, err := syncer.DriveSync(ctx, syncer.SyncOptions{
			ProjectName: "DeepTreeIncremental_Drive",
			DeviceName:  "bench-host",
			LocalDir:    localDir,
			RemoteFs:    fastFs,
			IgnoreGit:   true,
		}); err != nil {
			fastCleanup()
			b.Fatalf("baseline DriveSync failed: %v", err)
		}
		fastCleanup()

		rpcCli := openRPC(ctx)
		if rpcCli != nil {
			defer rpcCli.Close()
		}
		var (
			rfs     fs.Fs
			cleanup func()
		)
		if !useRPC {
			rfs, cleanup = harness.openFs(b, ctx, subpath, rtt)
			defer cleanup()
		}

		var (
			totalScan     time.Duration
			totalTransfer time.Duration
			totalCommit   time.Duration
		)
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			mutateNetBenchFiles(b, paths, 5, 1024, i)
			var measured syncer.SyncMetrics
			opts := syncer.SyncOptions{
				ProjectName:   "DeepTreeIncremental_Drive",
				DeviceName:    "bench-host",
				LocalDir:      localDir,
				RemoteFs:      rfs,
				RemoteSubpath: subpath,
				SyncRPC:       rpcCli,
				IgnoreGit:     true,
				OpenRemoteFs: func(octx context.Context) (fs.Fs, error) {
					if rfs == nil {
						rfs, cleanup = harness.openFs(b, octx, subpath, rtt)
					}
					return rfs, nil
				},
				OnMetrics: func(m syncer.SyncMetrics) { measured = m },
			}
			b.StartTimer()
			if _, err := syncer.DriveSync(ctx, opts); err != nil {
				b.StopTimer()
				b.Fatalf("DriveSync failed: %v", err)
			}
			b.StopTimer()
			totalScan += measured.Stages.Scan
			totalTransfer += measured.Stages.Transfer
			totalCommit += measured.Stages.Commit
		}
		if useRPC && cleanup != nil {
			cleanup()
		}
		n := float64(b.N)
		b.ReportMetric(float64(totalScan.Microseconds())/1000.0/n, "scan_ms/op")
		b.ReportMetric(float64(totalTransfer.Microseconds())/1000.0/n, "transfer_ms/op")
		b.ReportMetric(float64(totalCommit.Microseconds())/1000.0/n, "commit_ms/op")
	})
}

// BenchmarkTailcatSFTP_LargeVariants compares large-file upload configurations
// (16MiB, 4x16MiB, 128MiB) controlled by env vars for clean benchstat comparison:
//   - DRIFT_BENCH_VARIANT: "baseline" (default), "v1" (multithread_upload=false), "v2" (cutoff=64M, chunk=16M, wbuf=2M)
//   - DRIFT_BENCH_RTT_MS:  "10" (default) or "80"
func BenchmarkTailcatSFTP_LargeVariants(b *testing.B) {
	variant := os.Getenv("DRIFT_BENCH_VARIANT")
	if variant == "" {
		variant = "baseline"
	}
	rttMS := 10
	if raw := os.Getenv("DRIFT_BENCH_RTT_MS"); raw != "" {
		if v, err := strconv.Atoi(raw); err == nil && v >= 0 {
			rttMS = v
		}
	}
	rtt := time.Duration(rttMS) * time.Millisecond
	harness := startTailcatSFTPHarness(b)

	scenarios := []struct {
		name      string
		fileCount int
		fileSize  int
	}{
		{name: "Single_16MiB", fileCount: 1, fileSize: 16 * 1024 * 1024},
		{name: "Batch_4x16MiB", fileCount: 4, fileSize: 16 * 1024 * 1024},
		{name: "Single_128MiB", fileCount: 1, fileSize: 128 * 1024 * 1024},
	}

	// Pre-build source files once per scenario outside timed iterations to avoid disk-write noise.
	srcDirs := make(map[string]string, len(scenarios))
	for _, sc := range scenarios {
		dir := b.TempDir()
		buildNestedTree(b, dir, 1, sc.fileCount, sc.fileSize, 2026)
		srcDirs[sc.name] = dir
	}

	for _, sc := range scenarios {
		sc := sc
		b.Run(sc.name, func(b *testing.B) {
			ctx := context.Background()
			runID := benchRunSeq.Add(1)
			localDir := srcDirs[sc.name]

			var (
				totalTransfer time.Duration
				totalWall     time.Duration
				totalBytes    int64
			)

			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				// Clear local DriveState between runs so each iteration performs a clean full upload.
				_ = os.RemoveAll(filepath.Join(localDir, ".drift"))
				remoteSubpath := fmt.Sprintf("lv_%s_%s_%d_%d_%d", variant, sc.name, rttMS, runID, i)

				var (
					disableMT bool
					cutoff    fs.SizeSuffix
					chunkSize fs.SizeSuffix
					wBufSize  fs.SizeSuffix
				)
				switch variant {
				case "v1":
					disableMT = true
				case "v2":
					cutoff = 64 * fs.Mebi
					chunkSize = 16 * fs.Mebi
					wBufSize = 2 * fs.Mebi
				default: // baseline: multithread_upload=true, cutoff=16MiB, default chunk=64MiB, default wbuf=128KiB
					cutoff = 16 * fs.Mebi
				}

				rfs, cleanup := harness.openFsWithTarget(b, ctx, remoteSubpath, rtt, disableMT)
				var measured syncer.SyncMetrics
				opts := syncer.SyncOptions{
					ProjectName:                sc.name,
					DeviceName:                 "bench-host",
					LocalDir:                   localDir,
					RemoteFs:                   rfs,
					IgnoreGit:                  true,
					MultiThreadCutoff:          cutoff,
					MultiThreadChunkSize:       chunkSize,
					MultiThreadWriteBufferSize: wBufSize,
					ConnSummary:                fmt.Sprintf("Tailcat (%dms)", rttMS),
					OnMetrics:                  func(m syncer.SyncMetrics) { measured = m },
				}

				b.StartTimer()
				if _, err := syncer.DriveSync(ctx, opts); err != nil {
					b.StopTimer()
					cleanup()
					b.Fatalf("DriveSync(%s/%s) failed: %v", variant, sc.name, err)
				}
				b.StopTimer()
				cleanup()
				// Reclaim remote disk space immediately (128MiB x 6 runs would otherwise use ~768MiB in tmp).
				_ = os.RemoveAll(filepath.Join(harness.srvData, remoteSubpath))

				totalTransfer += measured.Stages.Transfer
				totalWall += measured.Stages.Total
				totalBytes += measured.BytesTransferred
			}

			n := float64(b.N)
			b.ReportMetric(float64(totalTransfer.Microseconds())/1000.0/n, "transfer_ms/op")
			if totalWall > 0 {
				b.ReportMetric(float64(totalBytes)/(1024*1024)/totalWall.Seconds(), "MiB/s")
			}
		})
	}
}

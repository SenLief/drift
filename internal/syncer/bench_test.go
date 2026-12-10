package syncer

import (
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
)

// benchScenario defines a reproducible sync workload.
type benchScenario struct {
	Name        string
	FileCount   int
	FileSize    int
	Subdirs     int
	DeltaFiles  int // >0 means pre-sync baseline, then mutate DeltaFiles and measure incremental sync
	Action      string
	ConnSummary string
}

var defaultBenchScenarios = []benchScenario{
	// 1. Many small files (1,000 x 4 KiB = 4 MiB across 10 subdirs)
	{Name: "ManySmallFiles_Push", FileCount: 1000, FileSize: 4 * 1024, Subdirs: 10, Action: "push", ConnSummary: "本地目录"},
	{Name: "ManySmallFiles_Drive", FileCount: 1000, FileSize: 4 * 1024, Subdirs: 10, Action: "drive", ConnSummary: "本地目录"},
	// 2. Few large files (4 x 16 MiB = 64 MiB, hitting multiThreadCutoffBytes)
	{Name: "FewLargeFiles_Push", FileCount: 4, FileSize: 16 * 1024 * 1024, Subdirs: 1, Action: "push", ConnSummary: "本地目录"},
	{Name: "FewLargeFiles_Drive", FileCount: 4, FileSize: 16 * 1024 * 1024, Subdirs: 1, Action: "drive", ConnSummary: "本地目录"},
	// 3. Small incremental delta (1,000 x 4 KiB baseline, mutate only 5 files)
	{Name: "SmallIncrementalDelta_Push", FileCount: 1000, FileSize: 4 * 1024, Subdirs: 10, DeltaFiles: 5, Action: "push", ConnSummary: "本地目录"},
	{Name: "SmallIncrementalDelta_Drive", FileCount: 1000, FileSize: 4 * 1024, Subdirs: 10, DeltaFiles: 5, Action: "drive", ConnSummary: "本地目录"},
}

func populateBenchTree(tb testing.TB, dir string, count, size, subdirs int, seed uint64) []string {
	tb.Helper()
	if subdirs <= 0 {
		subdirs = 1
	}
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	buf := make([]byte, size)
	paths := make([]string, 0, count)

	for i := 0; i < subdirs; i++ {
		sub := filepath.Join(dir, fmt.Sprintf("dir_%02d", i))
		if err := os.MkdirAll(sub, 0o755); err != nil {
			tb.Fatal(err)
		}
	}
	for i := 0; i < count; i++ {
		// Fill deterministic pseudo-random data. For large files, fill in 64 KiB chunks quickly.
		for off := 0; off < len(buf); off += 8 {
			v := rng.Uint64()
			end := min(off+8, len(buf))
			for j := off; j < end; j++ {
				buf[j] = byte(v)
				v >>= 8
			}
		}
		rel := filepath.Join(fmt.Sprintf("dir_%02d", i%subdirs), fmt.Sprintf("file_%05d.bin", i))
		full := filepath.Join(dir, rel)
		if err := os.WriteFile(full, buf, 0o644); err != nil {
			tb.Fatal(err)
		}
		paths = append(paths, full)
	}
	return paths
}

func mutateBenchFiles(tb testing.TB, paths []string, deltaCount, size int) {
	tb.Helper()
	if deltaCount > len(paths) {
		deltaCount = len(paths)
	}
	rng := rand.New(rand.NewPCG(999, 12345))
	buf := make([]byte, size)
	future := time.Now().Add(2 * time.Second)
	for i := 0; i < deltaCount; i++ {
		for off := 0; off < len(buf); off += 8 {
			v := rng.Uint64()
			end := min(off+8, len(buf))
			for j := off; j < end; j++ {
				buf[j] = byte(v)
				v >>= 8
			}
		}
		if err := os.WriteFile(paths[i], buf, 0o644); err != nil {
			tb.Fatal(err)
		}
		// Ensure mtime advances past second-granularity signature in DriveState / SFTP.
		if err := os.Chtimes(paths[i], future, future); err != nil {
			tb.Fatal(err)
		}
	}
}

func runBenchScenarioOnce(tb testing.TB, sc benchScenario) SyncMetrics {
	tb.Helper()
	ctx := context.Background()
	localDir := tb.TempDir()
	remoteDir := tb.TempDir()

	paths := populateBenchTree(tb, localDir, sc.FileCount, sc.FileSize, sc.Subdirs, 42)
	rfs, err := OpenLocalFs(ctx, remoteDir)
	if err != nil {
		tb.Fatal(err)
	}
	defer ShutdownFs(ctx, rfs)

	runAction := func(onMetrics func(SyncMetrics)) {
		opts := SyncOptions{
			ProjectName: sc.Name,
			DeviceName:  "bench-host",
			LocalDir:    localDir,
			RemoteFs:    rfs,
			IgnoreGit:   true,
			ConnSummary: sc.ConnSummary,
			OnMetrics:   onMetrics,
		}
		switch sc.Action {
		case "push":
			if _, err := Push(ctx, opts); err != nil {
				tb.Fatalf("Push(%s) failed: %v", sc.Name, err)
			}
		case "drive":
			if _, err := DriveSync(ctx, opts); err != nil {
				tb.Fatalf("DriveSync(%s) failed: %v", sc.Name, err)
			}
		default:
			tb.Fatalf("unsupported action %q", sc.Action)
		}
	}

	if sc.DeltaFiles > 0 {
		// Establish synced baseline before measuring incremental delta.
		runAction(nil)
		mutateBenchFiles(tb, paths, sc.DeltaFiles, sc.FileSize)
	}

	var measured SyncMetrics
	runAction(func(m SyncMetrics) {
		measured = m
	})
	return measured
}

// BenchmarkSyncScenarios runs the 3 reproducible sync workloads (many small files,
// few large files, small incremental delta) for both Push and DriveSync, reporting
// per-stage timings and throughput via testing.B.ReportMetric.
//
// Reproduce with:
//
//	CGO_ENABLED=0 go test -bench=BenchmarkSyncScenarios -benchtime=1x -benchmem ./internal/syncer
func BenchmarkSyncScenarios(b *testing.B) {
	for _, sc := range defaultBenchScenarios {
		sc := sc
		b.Run(sc.Name, func(b *testing.B) {
			var (
				totalScan     time.Duration
				totalCompare  time.Duration
				totalTransfer time.Duration
				totalCommit   time.Duration
				totalBytes    int64
				totalWall     time.Duration
			)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				ctx := context.Background()
				localDir := b.TempDir()
				remoteDir := b.TempDir()
				paths := populateBenchTree(b, localDir, sc.FileCount, sc.FileSize, sc.Subdirs, 42+uint64(i))
				rfs, err := OpenLocalFs(ctx, remoteDir)
				if err != nil {
					b.Fatal(err)
				}
				opts := SyncOptions{
					ProjectName: sc.Name,
					DeviceName:  "bench-host",
					LocalDir:    localDir,
					RemoteFs:    rfs,
					IgnoreGit:   true,
					ConnSummary: sc.ConnSummary,
				}
				if sc.DeltaFiles > 0 {
					if sc.Action == "push" {
						if _, err := Push(ctx, opts); err != nil {
							b.Fatal(err)
						}
					} else {
						if _, err := DriveSync(ctx, opts); err != nil {
							b.Fatal(err)
						}
					}
					mutateBenchFiles(b, paths, sc.DeltaFiles, sc.FileSize)
				}

				var measured SyncMetrics
				opts.OnMetrics = func(m SyncMetrics) { measured = m }

				b.StartTimer()
				if sc.Action == "push" {
					if _, err := Push(ctx, opts); err != nil {
						b.Fatal(err)
					}
				} else {
					if _, err := DriveSync(ctx, opts); err != nil {
						b.Fatal(err)
					}
				}
				b.StopTimer()
				ShutdownFs(ctx, rfs)

				totalScan += measured.Stages.Scan
				totalCompare += measured.Stages.Compare
				totalTransfer += measured.Stages.Transfer
				totalCommit += measured.Stages.Commit
				totalBytes += measured.BytesTransferred
				totalWall += measured.Stages.Total
			}
			n := float64(b.N)
			b.ReportMetric(float64(totalScan.Microseconds())/1000.0/n, "scan_ms/op")
			b.ReportMetric(float64(totalCompare.Microseconds())/1000.0/n, "compare_ms/op")
			b.ReportMetric(float64(totalTransfer.Microseconds())/1000.0/n, "transfer_ms/op")
			b.ReportMetric(float64(totalCommit.Microseconds())/1000.0/n, "commit_ms/op")
			if totalWall > 0 {
				b.ReportMetric(float64(totalBytes)/(1024*1024)/totalWall.Seconds(), "MiB/s")
			}
		})
	}
}

// TestSyncBenchmarkScenariosReport runs all 3 reproducible benchmark scenarios once
// and logs a structured breakdown of all 4 stages so developers can compare Push vs DriveSync.
func TestSyncBenchmarkScenariosReport(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping multi-scenario benchmark report in -short mode")
	}
	for _, sc := range defaultBenchScenarios {
		m := runBenchScenarioOnce(t, sc)
		if m.Stages.Total <= 0 {
			t.Fatalf("%s: expected positive total duration", sc.Name)
		}
		if sc.DeltaFiles > 0 && m.FilesTransferred != int64(sc.DeltaFiles) {
			t.Fatalf("%s: FilesTransferred = %d, want %d", sc.Name, m.FilesTransferred, sc.DeltaFiles)
		}
		t.Log(m.String())
	}
}

// delayedFs wraps an fs.Fs and injects a fixed network RTT per RPC (List, NewObject, Put, Open, Remove)
// to deterministically simulate WAN / DERP latency (e.g., 80ms RTT) without external network jitter.
type delayedFs struct {
	fs.Fs
	rtt      time.Duration
	features *fs.Features
}

func newDelayedFs(base fs.Fs, rtt time.Duration) *delayedFs {
	d := &delayedFs{Fs: base, rtt: rtt}
	orig := *base.Features()
	origMove := orig.Move
	if origMove != nil {
		orig.Move = func(ctx context.Context, src fs.Object, remote string) (fs.Object, error) {
			if err := sleepCtx(ctx, d.rtt); err != nil {
				return nil, err
			}
			innerSrc := src
			if dobj, ok := src.(*delayedObject); ok {
				innerSrc = dobj.Object
			}
			obj, err := origMove(ctx, innerSrc, remote)
			if err != nil {
				return nil, err
			}
			return &delayedObject{Object: obj, parent: d}, nil
		}
	}
	// Disable ListR / Copy / OpenWriterAt wrappers that expect concrete *local.Object.
	orig.ListR = nil
	orig.Copy = nil
	orig.OpenWriterAt = nil
	orig.OpenChunkWriter = nil
	d.features = &orig
	return d
}

func (d *delayedFs) Features() *fs.Features { return d.features }

type delayedObject struct {
	fs.Object
	parent *delayedFs
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (d *delayedFs) List(ctx context.Context, dir string) (fs.DirEntries, error) {
	if err := sleepCtx(ctx, d.rtt); err != nil {
		return nil, err
	}
	entries, err := d.Fs.List(ctx, dir)
	if err != nil {
		return nil, err
	}
	wrapped := make(fs.DirEntries, len(entries))
	for i, e := range entries {
		if obj, ok := e.(fs.Object); ok {
			wrapped[i] = &delayedObject{Object: obj, parent: d}
		} else {
			wrapped[i] = e
		}
	}
	return wrapped, nil
}

func (d *delayedFs) NewObject(ctx context.Context, remote string) (fs.Object, error) {
	if err := sleepCtx(ctx, d.rtt); err != nil {
		return nil, err
	}
	obj, err := d.Fs.NewObject(ctx, remote)
	if err != nil {
		return nil, err
	}
	return &delayedObject{Object: obj, parent: d}, nil
}

func (d *delayedFs) Put(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) (fs.Object, error) {
	if err := sleepCtx(ctx, d.rtt); err != nil {
		return nil, err
	}
	obj, err := d.Fs.Put(ctx, in, src, options...)
	if err != nil {
		return nil, err
	}
	return &delayedObject{Object: obj, parent: d}, nil
}

func (d *delayedFs) Mkdir(ctx context.Context, dir string) error {
	if err := sleepCtx(ctx, d.rtt); err != nil {
		return err
	}
	return d.Fs.Mkdir(ctx, dir)
}

func (o *delayedObject) Fs() fs.Info { return o.parent }

func (o *delayedObject) Open(ctx context.Context, options ...fs.OpenOption) (io.ReadCloser, error) {
	if err := sleepCtx(ctx, o.parent.rtt); err != nil {
		return nil, err
	}
	return o.Object.Open(ctx, options...)
}

func (o *delayedObject) Update(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) error {
	if err := sleepCtx(ctx, o.parent.rtt); err != nil {
		return err
	}
	return o.Object.Update(ctx, in, src, options...)
}

func (o *delayedObject) Remove(ctx context.Context) error {
	if err := sleepCtx(ctx, o.parent.rtt); err != nil {
		return err
	}
	return o.Object.Remove(ctx)
}

// BenchmarkDriveSyncCompare benchmarks ManySmallFiles_Drive and FewLargeFiles_Drive
// under both local (0ms RTT) and simulated 80ms RTT backends for benchstat comparison.
//
// Example:
//
//	CGO_ENABLED=0 go test -bench=BenchmarkDriveSyncCompare -benchtime=1x -count=5 -run=^$ ./internal/syncer
func BenchmarkDriveSyncCompare(b *testing.B) {
	cases := []struct {
		name      string
		fileCount int
		fileSize  int
		subdirs   int
		rtt       time.Duration
	}{
		{name: "ManySmallFiles_Drive_Local", fileCount: 1000, fileSize: 4 * 1024, subdirs: 10, rtt: 0},
		{name: "FewLargeFiles_Drive_Local", fileCount: 4, fileSize: 16 * 1024 * 1024, subdirs: 1, rtt: 0},
		{name: "ManySmallFiles_Drive_RTT80ms", fileCount: 48, fileSize: 4 * 1024, subdirs: 6, rtt: 80 * time.Millisecond},
		{name: "FewLargeFiles_Drive_RTT80ms", fileCount: 4, fileSize: 16 * 1024 * 1024, subdirs: 1, rtt: 80 * time.Millisecond},
	}

	for _, tc := range cases {
		tc := tc
		b.Run(tc.name, func(b *testing.B) {
			var (
				totalScan     time.Duration
				totalTransfer time.Duration
				totalCommit   time.Duration
				totalBytes    int64
				totalWall     time.Duration
			)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				ctx := context.Background()
				localDir := b.TempDir()
				remoteDir := b.TempDir()
				populateBenchTree(b, localDir, tc.fileCount, tc.fileSize, tc.subdirs, 100+uint64(i))
				rawRemote, err := OpenLocalFs(ctx, remoteDir)
				if err != nil {
					b.Fatal(err)
				}
				var rfs fs.Fs = rawRemote
				connSummary := "本地目录"
				if tc.rtt > 0 {
					rfs = newDelayedFs(rawRemote, tc.rtt)
					connSummary = fmt.Sprintf("DERP-sim 中继 (%dms)", tc.rtt.Milliseconds())
				}

				var measured SyncMetrics
				opts := SyncOptions{
					ProjectName: tc.name,
					DeviceName:  "bench-host",
					LocalDir:    localDir,
					RemoteFs:    rfs,
					IgnoreGit:   true,
					ConnSummary: connSummary,
					OnMetrics:   func(m SyncMetrics) { measured = m },
				}

				b.StartTimer()
				if _, err := DriveSync(ctx, opts); err != nil {
					b.Fatal(err)
				}
				b.StopTimer()
				ShutdownFs(ctx, rawRemote)

				totalScan += measured.Stages.Scan
				totalTransfer += measured.Stages.Transfer
				totalCommit += measured.Stages.Commit
				totalBytes += measured.BytesTransferred
				totalWall += measured.Stages.Total
			}
			n := float64(b.N)
			b.ReportMetric(float64(totalScan.Microseconds())/1000.0/n, "scan_ms/op")
			b.ReportMetric(float64(totalTransfer.Microseconds())/1000.0/n, "transfer_ms/op")
			b.ReportMetric(float64(totalCommit.Microseconds())/1000.0/n, "commit_ms/op")
			if totalWall > 0 {
				b.ReportMetric(float64(totalBytes)/(1024*1024)/totalWall.Seconds(), "MiB/s")
			}
		})
	}
}

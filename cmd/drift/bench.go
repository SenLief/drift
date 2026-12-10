package main

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/drift/drift/internal/config"
	"github.com/drift/drift/internal/remote"
	"github.com/drift/drift/internal/syncer"
	"github.com/drift/drift/internal/version"
	"github.com/rclone/rclone/fs/operations"
	"github.com/spf13/cobra"
)

type benchRow struct {
	Name    string
	Metrics syncer.SyncMetrics
}

func newBenchCommand(cfgPath *string) *cobra.Command {
	var (
		remotePeer string
		subpath    string
		keep       bool
		skip128M   bool
		transfers  int
	)
	cmd := &cobra.Command{
		Use:   "bench",
		Short: "Run real-device sync performance benchmark suite against configured remote",
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := config.Load(*cfgPath)
			if err != nil {
				return err
			}
			if strings.TrimSpace(remotePeer) != "" {
				cfg.Server.RemotePeer = strings.TrimSpace(remotePeer)
			}
			if transfers > 0 {
				cfg.Drive.Transfers = transfers
			}

			ctx, stop := signalContext()
			defer stop()

			prefix := strings.Trim(strings.TrimSpace(subpath), "/")
			if prefix == "" {
				prefix = fmt.Sprintf("_drift_bench_%d", time.Now().Unix())
			}

			localBase, err := os.MkdirTemp("", "drift-bench-*")
			if err != nil {
				return fmt.Errorf("create local temp dir: %w", err)
			}
			if !keep {
				defer os.RemoveAll(localBase)
			}

			fmt.Printf("Drift Real-Device Benchmark (%s)\n", version.Full())
			fmt.Printf("Remote subpath: %s\n", prefix)

			// Probe connection mode, SyncRPC capabilities, and RTT using a base session.
			baseProj := config.ProjectConfig{
				Name:          "bench-probe",
				LocalPath:     localBase,
				RemoteSubpath: prefix,
			}
			probeSess, err := remote.OpenProjectDrive(ctx, cfg, baseProj)
			if err != nil {
				return fmt.Errorf("connect remote: %w", err)
			}
			defer func() {
				if !keep {
					cleanupBenchRemote(cfg, probeSess, prefix)
				}
				probeSess.Cleanup()
			}()

			fmt.Printf("Connection    : %s (mode=%s, retries=%d)\n", probeSess.ConnSummary, probeSess.ConnMode, probeSess.ConnectRetries)
			if probeSess.SyncRPC != nil {
				hasManifest := probeSess.SyncRPC.SupportsManifest(ctx)
				hasBatchPut := probeSess.SyncRPC.SupportsBatchPut(ctx)
				hasBatchGet := probeSess.SyncRPC.SupportsBatchGet(ctx)
				hasBatchDel := probeSess.SyncRPC.SupportsBatchDelete(ctx)
				fmt.Printf("SyncRPC       : manifest=%v batch_put=%v batch_get=%v batch_del=%v\n",
					hasManifest, hasBatchPut, hasBatchGet, hasBatchDel)
				if rtts, rerr := measureSyncRPCRTT(ctx, probeSess, 5); rerr == nil && len(rtts) > 0 {
					fmt.Printf("Measured RTT  : min=%.2fms median=%.2fms max=%.2fms (n=%d via /v1/capabilities)\n",
						msOf(rtts[0]), msOf(rtts[len(rtts)/2]), msOf(rtts[len(rtts)-1]), len(rtts))
				} else if rerr != nil {
					fmt.Printf("Measured RTT  : unavailable (%v)\n", rerr)
				}
			} else {
				fmt.Printf("SyncRPC       : disabled (local backend)\n")
				fmt.Printf("Measured RTT  : <local>\n")
			}
			fmt.Println()

			runScenario := func(name, relSubpath, localDir string, prepare func() error) (benchRow, error) {
				if prepare != nil {
					if err := prepare(); err != nil {
						return benchRow{}, fmt.Errorf("%s prepare: %w", name, err)
					}
				}
				proj := config.ProjectConfig{
					Name:          name,
					LocalPath:     localDir,
					RemoteSubpath: prefix + "/" + relSubpath,
					IgnoreGit:     true,
				}
				sess, err := remote.OpenProjectDrive(ctx, cfg, proj)
				if err != nil {
					return benchRow{}, fmt.Errorf("%s open session: %w", name, err)
				}
				defer sess.Cleanup()

				var captured syncer.SyncMetrics
				opts := syncer.SyncOptions{
					ProjectName:        proj.Name,
					DeviceName:         cfg.DeviceName,
					LocalDir:           localDir,
					RemoteFs:           sess.RemoteFs,
					OpenRemoteFs:       sess.OpenRemoteFs,
					RemoteSubpath:      proj.RemoteSubpath,
					SyncRPC:            sess.SyncRPC,
					IgnoreGit:          true,
					Transfers:          cfg.Drive.Transfers,
					Checkers:           cfg.Drive.Checkers,
					MultiThreadStreams: cfg.Drive.MultiThreadStreams,
					MaxDeleteRatio:     cfg.Drive.MaxDeleteRatio,
					MaxDeleteCount:     cfg.Drive.MaxDeleteCount,
					ConnSummary:        sess.ConnSummary,
					ConnectRetries:     sess.ConnectRetries,
					OnMetrics: func(m syncer.SyncMetrics) {
						captured = m
					},
				}
				if _, err := syncer.DriveSync(ctx, opts); err != nil {
					return benchRow{}, fmt.Errorf("%s sync: %w", name, err)
				}
				return benchRow{Name: name, Metrics: captured}, nil
			}

			var rows []benchRow
			rng := rand.New(rand.NewSource(42))

			// 1. Single 16MiB file
			fmt.Println("Running [1/5] Single_16MiB ...")
			dir16 := filepath.Join(localBase, "single_16m")
			row, err := runScenario("Single_16MiB", "single_16m", dir16, func() error {
				return writeBenchRandomFile(filepath.Join(dir16, "file_16m.bin"), 16*1024*1024, rng)
			})
			if err != nil {
				return err
			}
			rows = append(rows, row)

			// 2. Single 128MiB file
			if !skip128M {
				fmt.Println("Running [2/5] Single_128MiB ...")
				dir128 := filepath.Join(localBase, "single_128m")
				row, err = runScenario("Single_128MiB", "single_128m", dir128, func() error {
					return writeBenchRandomFile(filepath.Join(dir128, "file_128m.bin"), 128*1024*1024, rng)
				})
				if err != nil {
					return err
				}
				rows = append(rows, row)
			} else {
				fmt.Println("Skipping [2/5] Single_128MiB (--skip-128m)")
			}

			// 3. 100 x 4KiB small files full upload
			fmt.Println("Running [3/5] ManySmallFiles_100x4KiB ...")
			dirSmall := filepath.Join(localBase, "small_100x4k")
			row, err = runScenario("ManySmallFiles_100x4KiB", "small_100x4k", dirSmall, func() error {
				return writeBenchSmallTree(dirSmall, 10, 10, 4*1024, rng)
			})
			if err != nil {
				return err
			}
			rows = append(rows, row)

			// 4. 5,000 files (200 subdirs x 25 x 1KiB), mutate 5 -> Incremental DriveSync
			fmt.Println("Preparing [4/5] DeepTreeIncremental_5000_d5 (seeding 5,000 files baseline) ...")
			dirDeep := filepath.Join(localBase, "deep_5000")
			if err := writeBenchDeepTree(dirDeep, 200, 25, 1024, rng); err != nil {
				return fmt.Errorf("seed deep tree: %w", err)
			}
			seedRow, err := runScenario("DeepTree_Seed_5000", "deep_5000", dirDeep, nil)
			if err != nil {
				return err
			}
			fmt.Printf("  baseline seeded in %.1fms (server_fsync=%.1fms)\n",
				msOf(seedRow.Metrics.Stages.Total), msOf(seedRow.Metrics.ServerFsync))

			fmt.Println("Running [4/5] DeepTreeIncremental_5000_d5 ...")
			row, err = runScenario("DeepTreeIncremental_5000_d5", "deep_5000", dirDeep, func() error {
				now := time.Now().Add(2 * time.Second)
				for i := 0; i < 5; i++ {
					p := filepath.Join(dirDeep, fmt.Sprintf("g%02d", i/10), fmt.Sprintf("sub%03d", i), "f_00000.bin")
					data := make([]byte, 1024+i*17)
					rng.Read(data)
					if err := os.WriteFile(p, data, 0o644); err != nil {
						return err
					}
					_ = os.Chtimes(p, now, now)
				}
				return nil
			})
			if err != nil {
				return err
			}
			rows = append(rows, row)

			// 5. NoChangePoll on the same 5,000-file tree
			fmt.Println("Running [5/5] NoChangePoll_5000 ...")
			row, err = runScenario("NoChangePoll_5000", "deep_5000", dirDeep, nil)
			if err != nil {
				return err
			}
			rows = append(rows, row)

			printBenchTable(rows, seedRow.Metrics.ServerFsync)
			return nil
		},
	}

	cmd.Flags().StringVar(&remotePeer, "remote", "", "override remote Tailcat peer address (empty uses config)")
	cmd.Flags().StringVar(&subpath, "subpath", "", "remote temporary subpath (default _drift_bench_<unix>)")
	cmd.Flags().BoolVar(&keep, "keep", false, "keep temporary local and remote benchmark directories")
	cmd.Flags().BoolVar(&skip128M, "skip-128m", false, "skip 128MiB single-file scenario")
	cmd.Flags().IntVar(&transfers, "transfers", 0, "override concurrent transfer workers (default from config)")
	return cmd
}

func measureSyncRPCRTT(ctx context.Context, sess *remote.Session, n int) ([]time.Duration, error) {
	if sess == nil || sess.SyncRPC == nil {
		return nil, fmt.Errorf("syncrpc unavailable")
	}
	// Warm up keep-alive connection.
	if _, err := sess.SyncRPC.Ping(ctx); err != nil {
		return nil, err
	}
	rtts := make([]time.Duration, 0, n)
	for i := 0; i < n; i++ {
		d, err := sess.SyncRPC.Ping(ctx)
		if err != nil {
			return nil, err
		}
		rtts = append(rtts, d)
	}
	slices.Sort(rtts)
	return rtts, nil
}

func cleanupBenchRemote(cfg *config.Config, sess *remote.Session, prefix string) {
	if strings.TrimSpace(cfg.Server.RemotePeer) == "" {
		_ = os.RemoveAll(filepath.Join(cfg.Server.DataDir, filepath.FromSlash(prefix)))
		return
	}
	if sess == nil {
		return
	}
	cctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	rfs := sess.RemoteFs
	if rfs == nil && sess.OpenRemoteFs != nil {
		var err error
		rfs, err = sess.OpenRemoteFs(cctx)
		if err != nil {
			return
		}
	}
	if rfs != nil {
		_ = operations.Purge(cctx, rfs, "")
	}
}

func writeBenchRandomFile(dst string, size int64, rng *rand.Rand) error {
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	f, err := os.Create(dst)
	if err != nil {
		return err
	}
	defer f.Close()
	buf := make([]byte, 256*1024)
	var rem int64 = size
	for rem > 0 {
		n := int64(len(buf))
		if rem < n {
			n = rem
		}
		rng.Read(buf[:n])
		if _, err := f.Write(buf[:n]); err != nil {
			return err
		}
		rem -= n
	}
	return f.Close()
}

func writeBenchSmallTree(root string, dirs, filesPerDir, fileSize int, rng *rand.Rand) error {
	buf := make([]byte, fileSize)
	for d := 0; d < dirs; d++ {
		dir := filepath.Join(root, fmt.Sprintf("d%02d", d))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
		for f := 0; f < filesPerDir; f++ {
			rng.Read(buf)
			if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("f_%03d.bin", f)), buf, 0o644); err != nil {
				return err
			}
		}
	}
	return nil
}

func writeBenchDeepTree(root string, subdirs, filesPerDir, fileSize int, rng *rand.Rand) error {
	buf := make([]byte, fileSize)
	for d := 0; d < subdirs; d++ {
		dir := filepath.Join(root, fmt.Sprintf("g%02d", d/10), fmt.Sprintf("sub%03d", d))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
		for f := 0; f < filesPerDir; f++ {
			rng.Read(buf)
			if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("f_%05d.bin", f)), buf, 0o644); err != nil {
				return err
			}
		}
	}
	return nil
}

func msOf(d time.Duration) float64 {
	return float64(d) / float64(time.Millisecond)
}

func printBenchTable(rows []benchRow, seedFsync time.Duration) {
	fmt.Println()
	fmt.Printf("%-28s | %9s | %8s | %8s | %9s | %8s | %6s | %11s | %-11s | %11s\n",
		"Scenario", "Total", "Scan", "Compare", "Transfer", "Commit", "Scan%", "Rate", "ScanSrc", "ServerFsync")
	fmt.Println(strings.Repeat("-", 132))

	var totalFsync time.Duration
	for _, r := range rows {
		m := r.Metrics
		totalFsync += m.ServerFsync
		scanPct := 0.0
		if m.Stages.Total > 0 {
			scanPct = float64(m.Stages.Scan) / float64(m.Stages.Total) * 100
		}
		rateStr := "-"
		if m.TransferSpeedBPS > 0 {
			rateStr = fmt.Sprintf("%.2f MiB/s", m.TransferSpeedBPS/(1024*1024))
		}
		scanSrc := m.RemoteScanSource
		if scanSrc == "" {
			scanSrc = "snapshot_fs"
		}
		fmt.Printf("%-28s | %7.1fms | %6.1fms | %6.2fms | %7.1fms | %6.1fms | %5.1f%% | %11s | %-11s | %9.2fms\n",
			r.Name,
			msOf(m.Stages.Total),
			msOf(m.Stages.Scan),
			msOf(m.Stages.Compare),
			msOf(m.Stages.Transfer),
			msOf(m.Stages.Commit),
			scanPct,
			rateStr,
			scanSrc,
			msOf(m.ServerFsync),
		)
	}
	fmt.Println(strings.Repeat("-", 132))
	fmt.Printf("Total Server fsync (measured scenarios): %.2fms (plus 5,000-file seed fsync: %.2fms, grand total: %.2fms)\n",
		msOf(totalFsync), msOf(seedFsync), msOf(totalFsync+seedFsync))
}

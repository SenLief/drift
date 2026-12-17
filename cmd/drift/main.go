package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/drift/drift/internal/config"
	"github.com/drift/drift/internal/drop"
	"github.com/drift/drift/internal/droptransport"
	"github.com/drift/drift/internal/fsutil"
	"github.com/drift/drift/internal/mcpserver"
	"github.com/drift/drift/internal/remote"
	"github.com/drift/drift/internal/syncer"
	"github.com/drift/drift/internal/syncrpc"
	"github.com/drift/drift/internal/tunnel"
	"github.com/drift/drift/internal/version"
	"github.com/drift/drift/internal/watcher"
	"github.com/spf13/cobra"
	"tailscale.com/tailcfg"
)

func resolveServerDERPRegion(ctx context.Context, sc config.ServerConfig) (*tailcfg.DERPRegion, error) {
	sel, err := tunnel.SelectBestDERPRegion(ctx, tunnel.CustomDERPConfig{
		Enabled:          sc.EffectiveUseCustomDERP(),
		FallbackToPublic: sc.DERPFallbackPublic,
		Nodes:            sc.CustomDERPNodes,
		LegacyMapJSON:    sc.DERPMapJSON,
	})
	if err != nil {
		return nil, err
	}
	if sel.Warning != "" {
		fmt.Fprintf(os.Stderr, "[DERP] %s\n", sel.Warning)
	}
	return sel.Region, nil
}

func signalContext() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
}

func main() {
	fsutil.TuneMemory(160)
	defer remote.ClosePool()

	var cfgPath string
	var profileDir string
	var stopProfile func()

	root := &cobra.Command{
		Use:     "drift",
		Short:   "Drift - Pure-Go P2P file sync, auto-sync drive & LAN/cross-network drop",
		Version: version.Full(),
		PersistentPreRunE: func(cmd *cobra.Command, args []string) error {
			if !cmd.Flags().Changed("profile") {
				return nil
			}
			dir := strings.TrimSpace(profileDir)
			if dir == "" {
				dir = "profiles"
			}
			stop, err := startProfiling(dir, cmd.Name())
			if err != nil {
				return err
			}
			stopProfile = stop
			return nil
		},
	}
	root.PersistentFlags().StringVarP(&cfgPath, "config", "c", config.DefaultConfigPath(), "path to drift.yaml")
	root.PersistentFlags().StringVar(&profileDir, "profile", "", "write CPU and heap pprof profiles to directory (default ./profiles when passed without value)")
	if f := root.PersistentFlags().Lookup("profile"); f != nil {
		f.NoOptDefVal = "profiles"
	}

	versionCmd := &cobra.Command{
		Use:   "version",
		Short: "Print the Drift version",
		Run: func(cmd *cobra.Command, args []string) {
			fmt.Printf("drift %s\n", version.Full())
		},
	}
	root.AddCommand(versionCmd)

	var forceInit bool
	initCmd := &cobra.Command{
		Use:   "init",
		Short: "Create default configuration file",
		RunE: func(cmd *cobra.Command, args []string) error {
			if !forceInit {
				if _, err := os.Stat(cfgPath); err == nil {
					return fmt.Errorf("config already exists at %s (use --force to overwrite)", cfgPath)
				}
			}
			cfg := config.DefaultConfig()
			if err := config.Save(cfgPath, cfg); err != nil {
				return err
			}
			fmt.Println("Initialized config at:", cfgPath)
			return nil
		},
	}
	initCmd.Flags().BoolVar(&forceInit, "force", false, "overwrite existing config file")
	root.AddCommand(initCmd)

	var disableDrop bool
	serveCmd := &cobra.Command{
		Use:   "serve",
		Short: "Start NAS / headless Tailcat SFTP & Drop server",
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := config.Load(cfgPath)
			if err != nil {
				return err
			}
			ctx, stop := signalContext()
			defer stop()

			region, err := resolveServerDERPRegion(ctx, cfg.Server)
			if err != nil {
				return err
			}

			extraTCP := map[uint16]func(net.Conn){}
			syncRPCLn := drop.NewChanListener()
			syncRPCSrv := syncrpc.NewServer(cfg.Server.DataDir, syncrpc.AccessRW)
			extraTCP[syncrpc.VirtualPort] = syncRPCLn.Enqueue

			var dropLn *drop.ChanListener
			var lanDropLn net.Listener
			var lanDropAddr string
			var lanDropDiscCancel context.CancelFunc
			var rec *drop.Receiver
			if !disableDrop {
				dropLn = drop.NewChanListener()
				rec = drop.NewReceiver(cfg.Drop.ReceiveDir, func(o drop.OfferRequest) bool {
					if o.BackupTask != "" {
						fmt.Printf("Incoming backup %q from %s (%d files)\n", o.BackupTask, o.SenderName, len(o.Files))
					} else if o.Text != "" {
						fmt.Printf("Incoming Tailcat text from %s (%d bytes)\n", o.SenderName, len(o.Text))
					} else {
						fmt.Printf("Incoming Tailcat drop from %s (%d files) -> %s\n", o.SenderName, len(o.Files), cfg.Drop.ReceiveDir)
					}
					return true
				})
				backupDir := strings.TrimSpace(cfg.Drop.BackupDir)
				if backupDir == "" {
					backupDir = filepath.Join(cfg.Server.DataDir, "_backups")
				}
				rec.SetBackupDir(backupDir)
				rec.OnReceived = func(savedPath string) {
					fmt.Println("Received drop file:", savedPath)
				}
				rec.OnBackupReceived = func(ev drop.BackupReceiveEvent) {
					fmt.Printf("Received backup [%s] from %s: +%d files (%d skipped) -> %s\n",
						ev.Task, ev.SenderName, ev.ReceivedCount, ev.SkippedCount, ev.LocalDir)
				}
				rec.OnTextReceived = func(senderName, text string) {
					fmt.Printf("Received text from %s:\n%s\n", senderName, text)
				}
				extraTCP[drop.VirtualPort] = dropLn.Enqueue
			}

			lanPort := cfg.Server.LANPort
			if lanPort == 0 {
				lanPort = tunnel.DefaultLANSyncPort
			}
			srv, err := tunnel.StartSFTPServer(ctx, tunnel.SFTPServerOptions{
				KeyFile:          cfg.Server.KeyFile,
				DataDir:          cfg.Server.DataDir,
				AllowPeers:       cfg.Server.AllowPeers,
				PresharedKey:     cfg.Server.Preshared,
				Region:           region,
				ExtraTCP:         extraTCP,
				EnableLAN:        lanPort >= 0,
				LANPort:          lanPort,
				LANMulticastAddr: cfg.Drop.MulticastAddr,
			})
			if err != nil {
				_ = syncRPCLn.Close()
				if dropLn != nil {
					_ = dropLn.Close()
				}
				return err
			}

			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				_ = syncRPCSrv.Serve(syncRPCLn)
			}()
			if rec != nil && dropLn != nil {
				wg.Add(1)
				go func() {
					defer wg.Done()
					_ = rec.Serve(dropLn)
				}()
				if cfg.Drop.EnableLAN {
					port := cfg.Drop.Port
					if port <= 0 {
						port = config.DefaultDropPort
					}
					ln, lerr := net.Listen("tcp", fmt.Sprintf(":%d", port))
					if lerr != nil {
						fmt.Fprintf(os.Stderr, "[LAN Drop] listen :%d failed: %v\n", port, lerr)
					} else {
						lanDropLn = ln
						wg.Add(1)
						go func() {
							defer wg.Done()
							_ = rec.Serve(ln)
						}()
						discCtx, discCancel := context.WithCancel(ctx)
						lanDropDiscCancel = discCancel
						localIP := "127.0.0.1"
						if ips := drop.LocalLANIPs(); len(ips) > 0 {
							localIP = ips[0]
						}
						lanDropAddr = fmt.Sprintf("http://%s:%d", localIP, port)
						disc := drop.NewDiscovery(drop.PeerInfo{
							DeviceName: cfg.DeviceName,
							NodeKey:    srv.PubKey.String(),
							LANAddr:    localIP,
							Port:       port,
						}, cfg.Drop.MulticastAddr)
						wg.Add(1)
						go func() {
							defer wg.Done()
							_ = disc.Run(discCtx)
						}()
					}
				}
			}

			fmt.Printf("Drift SFTP Server %s listening.\n", version.Full())
			fmt.Println("Node Public Key:", srv.PubKey.String())
			fmt.Println("Tailcat Address:", srv.Addr)
			if srv.LANAddr != "" {
				fmt.Println("LAN Sync Address:", srv.LANAddr)
			} else if srv.LANWarn != "" {
				fmt.Fprintf(os.Stderr, "[LAN Sync] disabled: %s\n", srv.LANWarn)
			}
			if !disableDrop && rec != nil {
				fmt.Println("Tailcat Drop Dir:", cfg.Drop.ReceiveDir)
				fmt.Println("Backup Root Dir:", rec.BackupDir)
				if lanDropAddr != "" {
					fmt.Println("LAN Drop Address:", lanDropAddr)
				}
			}
			<-ctx.Done()

			if lanDropDiscCancel != nil {
				lanDropDiscCancel()
			}
			if lanDropLn != nil {
				_ = lanDropLn.Close()
			}
			shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = syncRPCSrv.Shutdown(shutCtx)
			if rec != nil {
				_ = rec.Shutdown(shutCtx)
			}
			cancel()
			_ = syncRPCLn.Close()
			if dropLn != nil {
				_ = dropLn.Close()
			}
			_ = srv.Close()
			wg.Wait()
			return nil
		},
	}
	serveCmd.Flags().BoolVar(&disableDrop, "disable-drop", false, "disable incoming Tailcat Drop receiver on virtual port 7777")
	root.AddCommand(serveCmd)

	var forcePush bool
	pushCmd := &cobra.Command{
		Use:   "push <project>",
		Short: "Manually push a project to remote with revision lock",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return runManualSync(cfgPath, args[0], "push", forcePush)
		},
	}
	pushCmd.Flags().BoolVar(&forcePush, "force", false, "override remote revision lock")
	root.AddCommand(pushCmd)

	var forcePull bool
	pullCmd := &cobra.Command{
		Use:   "pull <project>",
		Short: "Manually pull a project from remote (with local overwrite protection)",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return runManualSync(cfgPath, args[0], "pull", forcePull)
		},
	}
	pullCmd.Flags().BoolVar(&forcePull, "force", false, "overwrite newer local files without warning")
	root.AddCommand(pullCmd)

	var forceDrive bool
	driveCmd := &cobra.Command{
		Use:   "drive <project>",
		Short: "Run a single 3-way bidirectional sync drive pass",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return runManualSync(cfgPath, args[0], "drive", forceDrive)
		},
	}
	driveCmd.Flags().BoolVar(&forceDrive, "force", false, "bypass mass-delete or missing-remote-root safety guard")
	root.AddCommand(driveCmd)
	root.AddCommand(newBenchCommand(&cfgPath))

	root.AddCommand(&cobra.Command{
		Use:   "daemon",
		Short: "Run continuous Sync Drive daemon for all projects with mode=drive",
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := config.Load(cfgPath)
			if err != nil {
				return err
			}
			ctx, stop := signalContext()
			defer stop()

			var driveProjects []config.ProjectConfig
			for _, p := range cfg.Projects {
				if p.Mode == config.ModeDrive && !p.Paused {
					driveProjects = append(driveProjects, p)
				}
			}
			if len(driveProjects) == 0 {
				fmt.Println("No projects with mode=drive configured.")
				return nil
			}

			notifyChs := make([]chan struct{}, len(driveProjects))
			var wg sync.WaitGroup
			for i, proj := range driveProjects {
				ch := make(chan struct{}, 1)
				notifyChs[i] = ch
				wg.Add(1)
				go func(p config.ProjectConfig, lanNotify <-chan struct{}) {
					defer wg.Done()
					runDriveWorker(ctx, cfg, p, lanNotify)
				}(proj, ch)
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				tunnel.WatchLANIPChanges(ctx, 5*time.Second, func(_, next []string) {
					remote.ResetLANSyncCache()
					droptransport.ResetLANDropCache()
					droptransport.EvictIdle()
					for _, ch := range notifyChs {
						select {
						case ch <- struct{}{}:
						default:
						}
					}
					fmt.Printf("[Net] LAN interface changed (%s), triggered LAN route re-check\n", strings.Join(next, ","))
				})
			}()
			fmt.Printf("Drift Drive daemon running for %d project(s). Press Ctrl+C to stop.\n", len(driveProjects))
			<-ctx.Done()
			wg.Wait()
			return nil
		},
	})

	root.AddCommand(&cobra.Command{
		Use:   "remote-ls",
		Short: "Discover existing synced projects on the configured central server",
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := config.Load(cfgPath)
			if err != nil {
				return err
			}
			ctx, stop := signalContext()
			defer stop()
			projs, err := remote.DiscoverRemoteProjects(ctx, cfg)
			if err != nil {
				return err
			}
			if len(projs) == 0 {
				fmt.Println("No remote projects found.")
				return nil
			}
			for _, p := range projs {
				if p.Revision > 0 {
					fmt.Printf("- %s (v%d, last=%s, updated=%s)\n", p.Subpath, p.Revision, p.LastDevice, p.UpdatedAt)
				} else {
					fmt.Printf("- %s\n", p.Subpath)
				}
			}
			return nil
		},
	})

	dropCmd := &cobra.Command{Use: "drop", Short: "LAN & Tailcat P2P file drop"}
	var dropServeTailcat bool
	dropServeCmd := &cobra.Command{
		Use:   "serve",
		Short: "Listen for incoming LAN/Tailcat file drops",
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := config.Load(cfgPath)
			if err != nil {
				return err
			}
			ctx, stop := signalContext()
			defer stop()

			ln, err := net.Listen("tcp", fmt.Sprintf(":%d", cfg.Drop.Port))
			if err != nil {
				return err
			}
			rec := drop.NewReceiver(cfg.Drop.ReceiveDir, func(o drop.OfferRequest) bool {
				if o.Text != "" {
					fmt.Printf("Incoming text from %s (%d bytes)\n", o.SenderName, len(o.Text))
				} else {
					fmt.Printf("Incoming drop from %s (%d files)\n", o.SenderName, len(o.Files))
				}
				return true
			})
			rec.OnReceived = func(savedPath string) {
				fmt.Println("Saved:", savedPath)
			}
			rec.OnTextReceived = func(senderName, text string) {
				fmt.Printf("Received text from %s:\n%s\n", senderName, text)
			}

			var wg sync.WaitGroup
			var tcDropSrv *tunnel.DropServer
			var tcLn *drop.ChanListener
			if dropServeTailcat || cfg.Drop.EnableTailcat {
				region, err := resolveServerDERPRegion(ctx, cfg.Server)
				if err != nil {
					_ = ln.Close()
					return err
				}
				tcLn = drop.NewChanListener()
				tcDropSrv, err = tunnel.StartDropServer(ctx, tunnel.DropServerOptions{
					KeyFile:      tunnel.DropKeyFile(cfg.Server.KeyFile),
					AllowPeers:   cfg.Server.AllowPeers,
					PresharedKey: cfg.Server.Preshared,
					Region:       region,
					VirtualPort:  drop.VirtualPort,
					OnConn:       tcLn.Enqueue,
				})
				if err != nil {
					_ = tcLn.Close()
					_ = ln.Close()
					return fmt.Errorf("start tailcat drop receiver: %w", err)
				}
				fmt.Printf("Drop Tailcat P2P listening on tailcat://%s\n", tcDropSrv.Addr)
				wg.Add(1)
				go func() {
					defer wg.Done()
					if err := rec.Serve(tcLn); err != nil && !errors.Is(err, http.ErrServerClosed) && !errors.Is(err, net.ErrClosed) {
						fmt.Fprintf(os.Stderr, "Tailcat drop serve error: %v\n", err)
					}
				}()
			}

			if cfg.Drop.EnableLAN {
				nodeKey := cfg.DeviceName
				if pk, err := tunnel.LoadOrCreateKey(cfg.Server.KeyFile); err == nil {
					nodeKey = pk.NodeKey.Public().String()
				}
				disc := drop.NewDiscovery(drop.PeerInfo{
					DeviceName: cfg.DeviceName,
					NodeKey:    nodeKey,
					Port:       cfg.Drop.Port,
				}, cfg.Drop.MulticastAddr)
				wg.Add(1)
				go func() {
					defer wg.Done()
					if err := disc.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
						fmt.Fprintf(os.Stderr, "LAN discovery error: %v\n", err)
					}
				}()
			}

			wg.Add(1)
			go func() {
				defer wg.Done()
				<-ctx.Done()
				if tcLn != nil {
					_ = tcLn.Close()
				}
				if tcDropSrv != nil {
					_ = tcDropSrv.Close()
				}
				shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				_ = rec.Shutdown(shutCtx)
			}()

			fmt.Printf("Drop receiver listening on :%d -> %s\n", cfg.Drop.Port, cfg.Drop.ReceiveDir)
			err = rec.Serve(ln)
			wg.Wait()
			if errors.Is(err, http.ErrServerClosed) {
				return nil
			}
			return err
		},
	}
	dropServeCmd.Flags().BoolVar(&dropServeTailcat, "tailcat", false, "also expose P2P Tailcat receiver (prints tailcat://tc... address)")
	dropCmd.AddCommand(dropServeCmd)

	var targetURL string
	sendCmd := &cobra.Command{
		Use:   "send <path...>",
		Short: "Send files or folders to a peer (saved peer name, http://host:port, or tailcat://<addr>)",
		Args:  cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := config.Load(cfgPath)
			if err != nil {
				cfg = config.DefaultConfig()
			}
			ctx, stop := signalContext()
			defer stop()
			route, _, label, matched := remote.ResolveDropTarget(cfg, targetURL)
			if matched || route.PairToken != "" || (route.LANAddr != "" && route.TailcatAddr != "") {
				return remote.SendDropFilesRoute(ctx, cfg, route, label, args, nil)
			}
			return remote.SendDrop(ctx, cfg, targetURL, args)
		},
	}
	sendCmd.Flags().StringVar(&targetURL, "to", "http://127.0.0.1:7777", "recipient peer name, base URL, or tailcat://<addr>")
	dropCmd.AddCommand(sendCmd)

	var textTargetURL string
	textCmd := &cobra.Command{
		Use:   "text <message...>",
		Short: "Send a text snippet to a peer (saved peer name, http://host:port, or tailcat://<addr>)",
		Args:  cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := config.Load(cfgPath)
			if err != nil {
				cfg = config.DefaultConfig()
			}
			ctx, stop := signalContext()
			defer stop()
			route, _, _, matched := remote.ResolveDropTarget(cfg, textTargetURL)
			if matched || route.PairToken != "" || (route.LANAddr != "" && route.TailcatAddr != "") {
				return remote.SendDropTextRoute(ctx, cfg, route, strings.Join(args, " "), nil)
			}
			return remote.SendDropText(ctx, cfg, textTargetURL, strings.Join(args, " "))
		},
	}
	textCmd.Flags().StringVar(&textTargetURL, "to", "http://127.0.0.1:7777", "recipient peer name, base URL, or tailcat://<addr>")
	dropCmd.AddCommand(textCmd)
	root.AddCommand(dropCmd)
	root.AddCommand(newBackupCommand(&cfgPath))

	var mcpAPIKey string
	mcpCmd := &cobra.Command{
		Use:   "mcp",
		Short: "Run Drift as a key-authenticated stdio MCP Server for AI agents",
		RunE: func(cmd *cobra.Command, args []string) error {
			// Keep stdout strictly reserved for JSON-RPC 2.0 MCP frames.
			log.SetOutput(os.Stderr)
			key := strings.TrimSpace(mcpAPIKey)
			if key == "" {
				key = mcpserver.ResolveEnvAPIKey()
			}
			ctx, stop := signalContext()
			defer stop()
			return mcpserver.NewWithKey(cfgPath, key).ServeStdio(ctx, os.Stdin, os.Stdout)
		},
	}
	mcpCmd.Flags().StringVar(&mcpAPIKey, "api-key", "", "MCP secret key (defaults to DRIFT_MCP_KEY env var)")
	mcpCmd.AddCommand(&cobra.Command{
		Use:   "config",
		Short: "Ensure an MCP secret key exists and print ready-to-paste mcpServers JSON",
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := config.Load(cfgPath)
			if err != nil {
				cfg = config.DefaultConfig()
			}
			key, _, err := config.EnsureMCPKey(cfgPath, cfg)
			if err != nil {
				return err
			}
			fmt.Println(mcpserver.ConfigSnippetJSON("", key))
			return nil
		},
	})
	mcpCmd.AddCommand(&cobra.Command{
		Use:   "keygen",
		Short: "Generate or rotate the MCP secret key (revokes previous key immediately)",
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := config.Load(cfgPath)
			if err != nil {
				cfg = config.DefaultConfig()
			}
			key, err := config.GenerateMCPKey()
			if err != nil {
				return err
			}
			cfg.MCP.APIKey = key
			if err := config.Save(cfgPath, cfg); err != nil {
				return err
			}
			fmt.Println("Generated new MCP API key in", cfgPath)
			fmt.Println(mcpserver.ConfigSnippetJSON("", key))
			return nil
		},
	})
	root.AddCommand(mcpCmd)

	err := root.Execute()
	if stopProfile != nil {
		stopProfile()
	}
	if err != nil {
		os.Exit(1)
	}
}

func startProfiling(dir, cmdName string) (func(), error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create profile dir %q: %w", dir, err)
	}
	ts := time.Now().Format("20060102-150405")
	safeCmd := strings.NewReplacer(" ", "_", "/", "_").Replace(cmdName)
	if safeCmd == "" {
		safeCmd = "drift"
	}
	cpuPath := filepath.Join(dir, fmt.Sprintf("cpu-%s-%s.pprof", safeCmd, ts))
	heapPath := filepath.Join(dir, fmt.Sprintf("heap-%s-%s.pprof", safeCmd, ts))

	cpuFile, err := os.Create(cpuPath)
	if err != nil {
		return nil, fmt.Errorf("create CPU profile %q: %w", cpuPath, err)
	}
	if err := pprof.StartCPUProfile(cpuFile); err != nil {
		_ = cpuFile.Close()
		return nil, fmt.Errorf("start CPU profile: %w", err)
	}

	var once sync.Once
	return func() {
		once.Do(func() {
			pprof.StopCPUProfile()
			_ = cpuFile.Close()
			fmt.Fprintf(os.Stderr, "[profile] CPU  -> %s\n", cpuPath)

			runtime.GC()
			heapFile, err := os.Create(heapPath)
			if err != nil {
				fmt.Fprintf(os.Stderr, "[profile] heap error: %v\n", err)
				return
			}
			if err := pprof.WriteHeapProfile(heapFile); err != nil {
				fmt.Fprintf(os.Stderr, "[profile] write heap error: %v\n", err)
			}
			_ = heapFile.Close()
			fmt.Fprintf(os.Stderr, "[profile] Heap -> %s\n", heapPath)
		})
	}, nil
}

func runDriveWorker(ctx context.Context, cfg *config.Config, proj config.ProjectConfig, lanNotify <-chan struct{}) {
	backoff := 2 * time.Second
	for {
		sess, err := remote.OpenProjectDrive(ctx, cfg, proj)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			fmt.Fprintf(os.Stderr, "[%s] remote connect error: %v (retrying in %s)\n", proj.Name, err, backoff)
			t := time.NewTimer(backoff)
			select {
			case <-t.C:
				backoff = min(backoff*2, 60*time.Second)
				continue
			case <-ctx.Done():
				t.Stop()
				return
			}
		}

		backoff = 2 * time.Second
		if sess.ConnSummary != "" {
			fmt.Printf("[%s] connected via %s\n", proj.Name, sess.ConnSummary)
		}
		syncOpts := remote.BuildSyncOptions(cfg, proj, sess, false)
		syncOpts.OnMetrics = func(m syncer.SyncMetrics) {
			fmt.Printf("[%s] %s\n", proj.Name, m.String())
		}
		wOpts := watcher.Options{
			SyncOpts:     syncOpts,
			Debounce:     time.Duration(cfg.Drive.DebounceMs) * time.Millisecond,
			PollInterval: time.Duration(cfg.Drive.PollIntervalSec) * time.Second,
			OnEvent:      func(msg string) { fmt.Printf("[%s] %s\n", proj.Name, msg) },
		}
		if sess.ConnMode != syncer.ConnModeLAN && strings.TrimSpace(cfg.Server.RemotePeer) != "" {
			wOpts.LANUpgradeCheck = func(pctx context.Context) bool {
				return remote.ProbeLANSyncAvailable(pctx, cfg)
			}
			wOpts.LANUpgradeNotify = lanNotify
		}
		w := watcher.New(wOpts)
		runErr := w.Run(ctx)
		sess.Cleanup()
		if ctx.Err() != nil {
			return
		}
		if errors.Is(runErr, watcher.ErrUpgradeToLAN) {
			backoff = 2 * time.Second
			continue
		}
		if runErr != nil {
			fmt.Fprintf(os.Stderr, "[%s] watcher stopped: %v (restarting in %s)\n", proj.Name, runErr, backoff)
			t := time.NewTimer(backoff)
			select {
			case <-t.C:
				backoff = min(backoff*2, 60*time.Second)
			case <-ctx.Done():
				t.Stop()
				return
			}
		}
	}
}

func runManualSync(cfgPath, project, action string, force bool) error {
	cfg, err := config.Load(cfgPath)
	if err != nil {
		return err
	}
	proj, err := cfg.FindProject(project)
	if err != nil {
		return err
	}
	ctx, stop := signalContext()
	defer stop()

	var (
		sess *remote.Session
	)
	if action == "drive" {
		sess, err = remote.OpenProjectDrive(ctx, cfg, *proj)
	} else {
		sess, err = remote.OpenProject(ctx, cfg, *proj, action == "push")
	}
	if err != nil {
		return err
	}
	defer sess.Cleanup()

	opts := remote.BuildSyncOptions(cfg, *proj, sess, force)
	opts.OnMetrics = func(m syncer.SyncMetrics) {
		fmt.Println(m.String())
	}
	switch action {
	case "push":
		m, err := syncer.Push(ctx, opts)
		if err != nil {
			return err
		}
		fmt.Printf("Pushed %s -> rev %d\n", proj.Name, m.Revision)
	case "pull":
		m, err := syncer.Pull(ctx, opts)
		if err != nil {
			return err
		}
		fmt.Printf("Pulled %s <- rev %d\n", proj.Name, m.Revision)
	case "drive":
		s, err := syncer.DriveSync(ctx, opts)
		if err != nil {
			return err
		}
		fmt.Printf("DriveSync %s: up=%d down=%d delLoc=%d delRem=%d conflicts=%d\n",
			proj.Name, s.Uploaded, s.Downloaded, s.DeletedLoc, s.DeletedRem, len(s.Conflicts))
	default:
		return fmt.Errorf("unknown sync action %q", action)
	}
	return nil
}

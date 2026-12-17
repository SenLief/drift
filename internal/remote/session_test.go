package remote

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/drift/drift/internal/config"
	"github.com/drift/drift/internal/drop"
	"github.com/drift/drift/internal/syncer"
	"github.com/drift/drift/internal/syncrpc"
	"github.com/drift/drift/internal/tunnel"
	"github.com/rclone/rclone/fs"
	"github.com/tailscale/tailcat"
)

func TestTailcatSSHHandlerWithRcloneSFTP(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	tmp := t.TempDir()
	srvData := filepath.Join(tmp, "srv-data")
	locA := filepath.Join(tmp, "locA")
	locB := filepath.Join(tmp, "locB")
	if err := os.MkdirAll(srvData, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(locA, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(locB, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(locA, "hello.txt"), []byte("hello over ssh+sftp"), 0o644); err != nil {
		t.Fatal(err)
	}
	// Regression test: files larger than 128 KiB must survive both Push and Pull
	// without SFTP concurrent-read truncation against tailcat's pkg/sftp RequestServer.
	largePayload := make([]byte, 256*1024+123)
	for i := range largePayload {
		largePayload[i] = byte((i*31 + 17) & 0xff)
	}
	if err := os.WriteFile(filepath.Join(locA, "large.bin"), largePayload, 0o644); err != nil {
		t.Fatal(err)
	}

	var srv tailcat.Server
	sshHandler := srv.SSHConnHandler(tailcat.SSHOptions{
		Files: &tailcat.FileService{
			Dir:  srvData,
			Mode: tailcat.FileServeRW,
		},
	})

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go sshHandler(c)
		}
	}()

	fwd, err := tunnel.NewForwarder(ctx, func(dctx context.Context) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(dctx, "tcp", ln.Addr().String())
	})
	if err != nil {
		t.Fatal(err)
	}
	defer fwd.Close()

	rfs, err := syncer.OpenSFTPFs(ctx, syncer.SFTPTarget{
		RemoteName: "remote",
		HostPort:   fwd.Addr(),
		User:       "drift",
		RemotePath: "demo",
	})
	if err != nil {
		t.Fatalf("OpenSFTPFs failed: %v", err)
	}
	defer syncer.ShutdownFs(ctx, rfs)

	meta, err := syncer.Push(ctx, syncer.SyncOptions{
		ProjectName: "demo",
		DeviceName:  "test-mac",
		LocalDir:    locA,
		RemoteFs:    rfs,
	})
	if err != nil {
		t.Fatalf("Push failed: %v", err)
	}
	if meta.Revision != 1 {
		t.Fatalf("expected rev 1, got %d", meta.Revision)
	}
	b, err := os.ReadFile(filepath.Join(srvData, "demo", "hello.txt"))
	if err != nil || string(b) != "hello over ssh+sftp" {
		t.Fatalf("server file mismatch: %q err=%v", string(b), err)
	}
	srvLarge, err := os.ReadFile(filepath.Join(srvData, "demo", "large.bin"))
	if err != nil || !bytes.Equal(srvLarge, largePayload) {
		t.Fatalf("server large.bin mismatch: got %d bytes, want %d bytes, err=%v", len(srvLarge), len(largePayload), err)
	}

	pullMeta, err := syncer.Pull(ctx, syncer.SyncOptions{
		ProjectName: "demo",
		DeviceName:  "test-mac-b",
		LocalDir:    locB,
		RemoteFs:    rfs,
		Force:       true,
	})
	if err != nil {
		t.Fatalf("Pull failed: %v", err)
	}
	if pullMeta.Revision != 1 {
		t.Fatalf("expected pulled rev 1, got %d", pullMeta.Revision)
	}
	pulledLarge, err := os.ReadFile(filepath.Join(locB, "large.bin"))
	if err != nil || !bytes.Equal(pulledLarge, largePayload) {
		t.Fatalf("pulled large.bin mismatch: got %d bytes, want %d bytes, err=%v", len(pulledLarge), len(largePayload), err)
	}
}

func TestDiscoverRemoteProjects(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	dataDir := filepath.Join(tmp, "data")
	_ = os.MkdirAll(filepath.Join(dataDir, "alpha", ".drift"), 0o755)
	_ = os.WriteFile(filepath.Join(dataDir, "alpha", ".drift", "meta.json"),
		[]byte(`{"revision":3,"last_device":"mac-b","updated_at":"2026-12-09T20:00:00Z"}`), 0o644)
	_ = os.MkdirAll(filepath.Join(dataDir, "beta"), 0o755)
	_ = os.MkdirAll(filepath.Join(dataDir, "_snapshots", "alpha"), 0o755)
	_ = os.MkdirAll(filepath.Join(dataDir, "_drop"), 0o755)
	_ = os.MkdirAll(filepath.Join(dataDir, ".hidden"), 0o755)

	cfg := config.DefaultConfig()
	cfg.Server.DataDir = dataDir

	found, err := DiscoverRemoteProjects(ctx, cfg)
	if err != nil {
		t.Fatalf("DiscoverRemoteProjects failed: %v", err)
	}
	if len(found) != 2 || found[0].Subpath != "alpha" || found[0].Revision != 3 || found[0].LastDevice != "mac-b" || found[1].Subpath != "beta" {
		t.Fatalf("unexpected discovered remote projects: %+v", found)
	}
}

func TestOpenProjectAndDriveLANFirst(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ResetLANSyncCache()

	tmp := t.TempDir()
	srvData := filepath.Join(tmp, "srv-data")
	locDir := filepath.Join(tmp, "client-proj")
	if err := os.MkdirAll(srvData, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(locDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(locDir, "hello.txt"), []byte("hello lan direct sync"), 0o644); err != nil {
		t.Fatal(err)
	}

	srvPK, err := tunnel.LoadOrCreateKey(filepath.Join(tmp, "srv_key.json"))
	if err != nil {
		t.Fatal(err)
	}
	srvPSK, err := srvPK.PSK()
	if err != nil {
		t.Fatal(err)
	}
	cliKeyFile := filepath.Join(tmp, "cli_key.json")
	if _, err := tunnel.LoadOrCreateKey(cliKeyFile); err != nil {
		t.Fatal(err)
	}

	tcSrv := &tailcat.Server{
		Key:          srvPK.NodeKey,
		PresharedKey: srvPSK,
	}
	sshHandler := tcSrv.SSHConnHandler(tailcat.SSHOptions{
		Files: &tailcat.FileService{
			Dir:  srvData,
			Mode: tailcat.FileServeRW,
		},
	})
	syncRPCLn := drop.NewChanListener()
	syncRPCSrv := syncrpc.NewServer(srvData, syncrpc.AccessRW)
	go func() { _ = syncRPCSrv.Serve(syncRPCLn) }()
	defer syncRPCLn.Close()

	lanSrv, err := tunnel.StartLANSyncServer(ctx, tunnel.LANSyncServerOptions{
		Port:         0,
		PrivateKey:   srvPK.NodeKey,
		PresharedKey: srvPSK,
		Handlers: map[uint16]func(net.Conn){
			tunnel.SFTPPort:     sshHandler,
			syncrpc.VirtualPort: syncRPCLn.Enqueue,
		},
	})
	if err != nil {
		t.Fatalf("StartLANSyncServer failed: %v", err)
	}
	defer lanSrv.Close()

	pubText, err := srvPK.NodeKey.Public().MarshalText()
	if err != nil {
		t.Fatal(err)
	}
	var srvPubTC tailcat.NodePublic
	if err := srvPubTC.UnmarshalText(pubText); err != nil {
		t.Fatal(err)
	}
	remoteTC := string((&tailcat.ConnInfo{
		ServerPublic: srvPubTC,
		PresharedKey: srvPSK,
		RegionID:     1,
	}).Addr())

	cfg := config.DefaultConfig()
	cfg.DeviceName = "mac-lan"
	cfg.Server.KeyFile = cliKeyFile
	cfg.Server.RemotePeer = remoteTC
	cfg.Server.RemoteLANAddr = net.JoinHostPort("127.0.0.1", strconv.Itoa(lanSrv.Port()))
	cfg.Server.SSHUser = "drift"

	proj := config.ProjectConfig{
		Name:          "demo",
		LocalPath:     locDir,
		RemoteSubpath: "demo",
		Mode:          config.ModeDrive,
		IgnoreGit:     true,
	}

	// 1. Push via LAN direct SFTP (bypassing Tailcat completely).
	sess, err := OpenProject(ctx, cfg, proj, false)
	if err != nil {
		t.Fatalf("OpenProject LAN-first failed: %v", err)
	}
	if sess.ConnMode != syncer.ConnModeLAN || !strings.Contains(sess.ConnSummary, "局域网直连") {
		sess.Cleanup()
		t.Fatalf("expected LAN direct session, got mode=%v summary=%q", sess.ConnMode, sess.ConnSummary)
	}
	meta, err := syncer.Push(ctx, BuildSyncOptions(cfg, proj, sess, false))
	sess.Cleanup()
	if err != nil {
		t.Fatalf("Push over LAN failed: %v", err)
	}
	if meta.Revision != 1 {
		t.Fatalf("expected rev 1, got %d", meta.Revision)
	}
	got, err := os.ReadFile(filepath.Join(srvData, "demo", "hello.txt"))
	if err != nil || string(got) != "hello lan direct sync" {
		t.Fatalf("server file mismatch: got %q err=%v", string(got), err)
	}

	// 2. DriveSync via LAN direct SyncRPC (Manifest + BatchPut) + lazy SFTP.
	if err := os.WriteFile(filepath.Join(locDir, "note.txt"), []byte("batch rpc over lan"), 0o644); err != nil {
		t.Fatal(err)
	}
	driveSess, err := OpenProjectDrive(ctx, cfg, proj)
	if err != nil {
		t.Fatalf("OpenProjectDrive LAN-first failed: %v", err)
	}
	if driveSess.ConnMode != syncer.ConnModeLAN || !strings.Contains(driveSess.ConnSummary, "局域网直连") {
		driveSess.Cleanup()
		t.Fatalf("expected LAN direct drive session, got mode=%v summary=%q", driveSess.ConnMode, driveSess.ConnSummary)
	}
	sum, err := syncer.DriveSync(ctx, BuildSyncOptions(cfg, proj, driveSess, false))
	driveSess.Cleanup()
	if err != nil {
		t.Fatalf("DriveSync over LAN failed: %v", err)
	}
	if sum.Uploaded < 1 {
		t.Fatalf("expected at least 1 uploaded file via LAN DriveSync, got %+v", sum)
	}
	gotNote, err := os.ReadFile(filepath.Join(srvData, "demo", "note.txt"))
	if err != nil || string(gotNote) != "batch rpc over lan" {
		t.Fatalf("server note.txt mismatch: got %q err=%v", string(gotNote), err)
	}

	// 3. DiscoverRemoteProjects also works via LAN direct.
	found, err := DiscoverRemoteProjects(ctx, cfg)
	if err != nil {
		t.Fatalf("DiscoverRemoteProjects over LAN failed: %v", err)
	}
	if len(found) != 1 || found[0].Subpath != "demo" || found[0].Revision != 1 {
		t.Fatalf("unexpected discovered projects over LAN: %+v", found)
	}
}

func TestLANSyncExplicitAddrNegativeCache(t *testing.T) {
	ResetLANSyncCache()
	cfg := config.DefaultConfig()
	cfg.Server.RemoteLANAddr = "192.0.2.1:7778"

	addr1, key1 := resolveLANSyncCandidate(context.Background(), cfg)
	if addr1 != "192.0.2.1:7778" || key1 == "" {
		t.Fatalf("expected explicit addr on first lookup, got addr=%q key=%q", addr1, key1)
	}
	invalidateLANSyncCache(key1)

	addr2, _ := resolveLANSyncCandidate(context.Background(), cfg)
	if addr2 != "" {
		t.Fatalf("expected negative-cached empty addr on second lookup, got %q", addr2)
	}
}

func TestBuildSyncOptionsLANMultiThreadAndLargeFilePush(t *testing.T) {
	cfg := config.DefaultConfig()
	proj := config.ProjectConfig{Name: "demo", LocalPath: t.TempDir(), RemoteSubpath: "demo"}

	lanOpts := BuildSyncOptions(cfg, proj, &Session{ConnMode: syncer.ConnModeLAN}, false)
	if lanOpts.MultiThreadCutoff != 8*fs.Mebi || lanOpts.MultiThreadChunkSize != 4*fs.Mebi {
		t.Fatalf("expected LAN multi-thread cutoff=8MiB chunk=4MiB, got cutoff=%v chunk=%v", lanOpts.MultiThreadCutoff, lanOpts.MultiThreadChunkSize)
	}
	p2pOpts := BuildSyncOptions(cfg, proj, &Session{ConnMode: syncer.ConnModeP2P}, false)
	if p2pOpts.MultiThreadCutoff != 0 || p2pOpts.MultiThreadChunkSize != 0 {
		t.Fatalf("expected Tailcat P2P to keep default multi-thread cutoff, got cutoff=%v chunk=%v", p2pOpts.MultiThreadCutoff, p2pOpts.MultiThreadChunkSize)
	}

	// Verify real 10 MiB multi-thread upload over authenticated LAN direct SFTP.
	ResetLANSyncCache()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	tmp := t.TempDir()
	srvData := filepath.Join(tmp, "srv-data")
	locDir := filepath.Join(tmp, "local-proj")
	if err := os.MkdirAll(srvData, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(locDir, 0o755); err != nil {
		t.Fatal(err)
	}
	payload := make([]byte, 10<<20)
	if _, err := rand.Read(payload); err != nil {
		t.Fatal(err)
	}
	wantSum := sha256.Sum256(payload)
	if err := os.WriteFile(filepath.Join(locDir, "large.bin"), payload, 0o644); err != nil {
		t.Fatal(err)
	}

	srvKeyFile := filepath.Join(tmp, "srv_key.json")
	cliKeyFile := filepath.Join(tmp, "cli_key.json")
	srvKey, err := tunnel.LoadOrCreateKey(srvKeyFile)
	if err != nil {
		t.Fatal(err)
	}
	psk, err := srvKey.PSK()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tunnel.LoadOrCreateKey(cliKeyFile); err != nil {
		t.Fatal(err)
	}

	tcSrv := &tailcat.Server{
		Key:          srvKey.NodeKey,
		PresharedKey: psk,
	}
	sshHandler := tcSrv.SSHConnHandler(tailcat.SSHOptions{
		Files: &tailcat.FileService{
			Dir:  srvData,
			Mode: tailcat.FileServeRW,
		},
	})
	syncRPCLn := drop.NewChanListener()
	syncRPCSrv := syncrpc.NewServer(srvData, syncrpc.AccessRW)
	go func() { _ = syncRPCSrv.Serve(syncRPCLn) }()
	defer syncRPCLn.Close()

	lanSrv, err := tunnel.StartLANSyncServer(ctx, tunnel.LANSyncServerOptions{
		Port:         0,
		PrivateKey:   srvKey.NodeKey,
		PresharedKey: psk,
		Handlers: map[uint16]func(net.Conn){
			tunnel.SFTPPort:     sshHandler,
			syncrpc.VirtualPort: syncRPCLn.Enqueue,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer lanSrv.Close()

	pubText, err := srvKey.NodeKey.Public().MarshalText()
	if err != nil {
		t.Fatal(err)
	}
	var srvPubTC tailcat.NodePublic
	if err := srvPubTC.UnmarshalText(pubText); err != nil {
		t.Fatal(err)
	}
	remoteTC := string((&tailcat.ConnInfo{
		ServerPublic: srvPubTC,
		PresharedKey: psk,
		RegionID:     1,
	}).Addr())

	runCfg := config.DefaultConfig()
	runCfg.DeviceName = "lan-mt-client"
	runCfg.Server.KeyFile = cliKeyFile
	runCfg.Server.RemotePeer = remoteTC
	runCfg.Server.RemoteLANAddr = net.JoinHostPort("127.0.0.1", strconv.Itoa(lanSrv.Port()))
	runCfg.Server.SSHUser = "drift"
	runProj := config.ProjectConfig{Name: "demo", LocalPath: locDir, RemoteSubpath: "demo"}

	sess, err := OpenProject(ctx, runCfg, runProj, false)
	if err != nil {
		t.Fatalf("OpenProject LAN failed: %v", err)
	}
	defer sess.Cleanup()

	if _, err := syncer.Push(ctx, BuildSyncOptions(runCfg, runProj, sess, false)); err != nil {
		t.Fatalf("Push 10 MiB over LAN multithread SFTP failed: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(srvData, "demo", "large.bin"))
	if err != nil {
		t.Fatalf("read pushed file: %v", err)
	}
	if sha256.Sum256(got) != wantSum {
		t.Fatalf("LAN multithread SFTP 10 MiB SHA-256 mismatch (len=%d want=%d)", len(got), len(payload))
	}
}

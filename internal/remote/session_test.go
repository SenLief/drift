package remote

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/drift/drift/internal/config"
	"github.com/drift/drift/internal/syncer"
	"github.com/drift/drift/internal/tunnel"
	"github.com/tailscale/tailcat"
)

func TestTailcatSSHHandlerWithRcloneSFTP(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	tmp := t.TempDir()
	srvData := filepath.Join(tmp, "srv-data")
	locA := filepath.Join(tmp, "locA")
	if err := os.MkdirAll(srvData, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(locA, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(locA, "hello.txt"), []byte("hello over ssh+sftp"), 0o644); err != nil {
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
		User:       "agsync",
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
}

func TestDiscoverRemoteProjects(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	dataDir := filepath.Join(tmp, "data")
	_ = os.MkdirAll(filepath.Join(dataDir, "alpha", ".agsync"), 0o755)
	_ = os.WriteFile(filepath.Join(dataDir, "alpha", ".agsync", "meta.json"),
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

package remote

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/drift/drift/internal/config"
	"github.com/drift/drift/internal/drop"
	"github.com/drift/drift/internal/syncer"
	"github.com/drift/drift/internal/tunnel"
	"github.com/rclone/rclone/fs"
)

// Session holds an opened remote filesystem (local directory or Tailcat SFTP),
// an optional snapshot filesystem for Push backups, connection metadata, and Cleanup.
type Session struct {
	RemoteFs    fs.Fs
	SnapFs      fs.Fs
	ConnSummary string
	Cleanup     func()
}

// OpenProject opens the remote filesystem for proj based on cfg.Server settings.
// When withSnapshot is true, it also opens a server-side snapshot directory at
// _snapshots/<project>/<timestamp> on the same remote.
func OpenProject(ctx context.Context, cfg *config.Config, proj config.ProjectConfig, withSnapshot bool) (*Session, error) {
	if strings.TrimSpace(cfg.Server.RemotePeer) == "" {
		dir := filepath.Join(cfg.Server.DataDir, proj.RemoteSubpath)
		rfs, err := syncer.OpenLocalFs(ctx, dir)
		if err != nil {
			return nil, err
		}
		var snapFs fs.Fs
		if withSnapshot {
			snapDir := filepath.Join(cfg.Server.DataDir, filepath.FromSlash(syncer.SnapshotSubpath(proj.Name, time.Now())))
			snapFs, err = syncer.OpenLocalFs(ctx, snapDir)
			if err != nil {
				return nil, err
			}
		}
		return &Session{
			RemoteFs:    rfs,
			SnapFs:      snapFs,
			ConnSummary: "本地目录",
			Cleanup:     func() {},
		}, nil
	}

	openTailcatSFTP := func() (*Session, bool, error) {
		lease, err := acquireTailcat(ctx, cfg.Server.KeyFile, cfg.Server.RemotePeer)
		if err != nil {
			return nil, false, err
		}

		fwd, err := tunnel.NewForwarder(ctx, func(dctx context.Context) (net.Conn, error) {
			conn, derr := lease.cli.DialTCPPort(dctx, tunnel.SFTPPort)
			if derr != nil && dctx.Err() == nil {
				lease.invalidate()
			}
			return conn, derr
		})
		if err != nil {
			lease.release()
			return nil, lease.reused, err
		}

		target := syncer.SFTPTarget{
			RemoteName:    "remote",
			HostPort:      fwd.Addr(),
			User:          cfg.Server.SSHUser,
			SSHPrivateKey: cfg.Server.SSHKeyFile,
			RemotePath:    proj.RemoteSubpath,
		}
		rfs, err := syncer.OpenSFTPFs(ctx, target)
		if err != nil {
			dialErr := fwd.LastError()
			_ = fwd.Close()
			if lease.reused && ctx.Err() == nil {
				lease.invalidate()
			}
			lease.release()
			if dialErr != nil {
				return nil, lease.reused, fmt.Errorf("tailcat dial port %d failed: %w (sftp: %v)", tunnel.SFTPPort, dialErr, err)
			}
			return nil, lease.reused, err
		}

		var snapFs fs.Fs
		if withSnapshot {
			snapTarget := target
			snapTarget.RemotePath = syncer.SnapshotSubpath(proj.Name, time.Now())
			snapFs, err = syncer.OpenSFTPFs(ctx, snapTarget)
			if err != nil {
				shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				syncer.ShutdownFs(shutCtx, rfs)
				cancel()
				_ = fwd.Close()
				if lease.reused && ctx.Err() == nil {
					lease.invalidate()
				}
				lease.release()
				return nil, lease.reused, err
			}
		}

		return &Session{
			RemoteFs:    rfs,
			SnapFs:      snapFs,
			ConnSummary: lease.connSummary,
			Cleanup: func() {
				shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				defer cancel()
				syncer.ShutdownFs(shutCtx, snapFs)
				syncer.ShutdownFs(shutCtx, rfs)
				_ = fwd.Close()
				lease.release()
			},
		}, lease.reused, nil
	}

	sess, reused, err := openTailcatSFTP()
	if err != nil && reused && ctx.Err() == nil {
		// Cached tunnel went stale (e.g., sleep/wake or network switch); transparently retry once with a fresh tunnel.
		sess, _, err = openTailcatSFTP()
	}
	return sess, err
}

// RemoteProjectInfo describes a top-level synced project discovered on the central server.
type RemoteProjectInfo struct {
	Subpath    string
	Revision   int64
	LastDevice string
	UpdatedAt  string
}

func isSystemRemoteDir(name string) bool {
	if name == "" || strings.HasPrefix(name, ".") {
		return true
	}
	switch name {
	case "_snapshots", "_drop":
		return true
	default:
		return false
	}
}

func readRemoteSubMeta(ctx context.Context, root fs.Fs, subpath string) *syncer.ProjectMeta {
	obj, err := root.NewObject(ctx, path.Join(subpath, syncer.MetaRelPath))
	if err != nil {
		obj, err = root.NewObject(ctx, path.Join(subpath, syncer.LegacyMetaRelPath))
		if err != nil {
			return nil
		}
	}
	rc, err := obj.Open(ctx)
	if err != nil {
		return nil
	}
	defer rc.Close()
	b, err := io.ReadAll(io.LimitReader(rc, 64*1024))
	if err != nil {
		return nil
	}
	var m syncer.ProjectMeta
	if err := json.Unmarshal(b, &m); err != nil {
		return nil
	}
	return &m
}

// DiscoverRemoteProjects lists top-level project directories on the configured central
// server (Tailcat SFTP or local DataDir) so secondary clients can link to existing projects.
func DiscoverRemoteProjects(ctx context.Context, cfg *config.Config) ([]RemoteProjectInfo, error) {
	sess, err := OpenProject(ctx, cfg, config.ProjectConfig{Name: "root", RemoteSubpath: ""}, false)
	if err != nil {
		return nil, err
	}
	defer sess.Cleanup()

	entries, err := sess.RemoteFs.List(ctx, "")
	if errors.Is(err, fs.ErrorDirNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}

	out := make([]RemoteProjectInfo, 0, len(entries))
	for _, ent := range entries {
		dir, ok := ent.(fs.Directory)
		if !ok {
			continue
		}
		name := strings.Trim(strings.TrimPrefix(dir.Remote(), "/"), "/")
		if isSystemRemoteDir(name) || strings.Contains(name, "/") {
			continue
		}
		info := RemoteProjectInfo{Subpath: name}
		if m := readRemoteSubMeta(ctx, sess.RemoteFs, name); m != nil {
			info.Revision = m.Revision
			info.LastDevice = m.LastDevice
			info.UpdatedAt = m.UpdatedAt
		}
		out = append(out, info)
	}
	slices.SortFunc(out, func(a, b RemoteProjectInfo) int {
		return cmp.Compare(strings.ToLower(a.Subpath), strings.ToLower(b.Subpath))
	})
	return out, nil
}

// dialDropClient resolves a direct HTTP URL or pooled Tailcat peer transport for Drop operations.
func dialDropClient(ctx context.Context, cfg *config.Config, targetURL string, timeout time.Duration) (*http.Client, string, func(), error) {
	destURL := config.NormalizeDropAddr(targetURL)
	if tcAddr, ok := strings.CutPrefix(destURL, "tailcat://"); ok {
		lease, err := acquireTailcat(ctx, cfg.Server.KeyFile, tcAddr)
		if err != nil {
			return nil, "", nil, fmt.Errorf("tailcat peer unreachable: %w", err)
		}
		tr := &http.Transport{
			MaxIdleConns:          2,
			IdleConnTimeout:       30 * time.Second,
			ResponseHeaderTimeout: 30 * time.Second,
			ForceAttemptHTTP2:     false,
			DialContext: func(dctx context.Context, _, _ string) (net.Conn, error) {
				conn, derr := lease.cli.DialTCPPort(dctx, drop.VirtualPort)
				if derr != nil && dctx.Err() == nil {
					lease.invalidate()
				}
				return conn, derr
			},
		}
		cleanup := func() {
			tr.CloseIdleConnections()
			lease.release()
		}
		return &http.Client{Timeout: timeout, Transport: tr}, "http://tailcat.local", cleanup, nil
	}
	tr := &http.Transport{
		MaxIdleConns:          2,
		IdleConnTimeout:       30 * time.Second,
		ResponseHeaderTimeout: 30 * time.Second,
		ForceAttemptHTTP2:     false,
	}
	return &http.Client{Timeout: timeout, Transport: tr}, destURL, tr.CloseIdleConnections, nil
}

// SendDropText sends a UTF-8 text snippet to either a direct HTTP base URL
// or a Tailcat peer address (tailcat://<addr> or bare tc...) over virtual port 7777.
func SendDropText(ctx context.Context, cfg *config.Config, targetURL, text string) error {
	client, destURL, cleanup, err := dialDropClient(ctx, cfg, targetURL, 30*time.Second)
	if err != nil {
		return err
	}
	defer cleanup()
	return drop.SendText(ctx, client, destURL, cfg.DeviceName, text)
}

// SendDrop sends files or folders to either a direct HTTP base URL (http://host:port)
// or a Tailcat peer address (tailcat://<addr>) over virtual port 7777.
func SendDrop(ctx context.Context, cfg *config.Config, targetURL string, paths []string) error {
	return SendDropWithOptions(ctx, cfg, targetURL, targetURL, paths, nil, nil)
}

// ProbeDropPeer performs a lightweight reachability check for a saved Drop peer
// (TCP connect for http(s)://, or pooled Tailcat Ping for tailcat://).
func ProbeDropPeer(ctx context.Context, cfg *config.Config, targetURL string) (bool, time.Duration) {
	dest := config.NormalizeDropAddr(targetURL)
	if dest == "" {
		return false, 0
	}
	if tcAddr, ok := strings.CutPrefix(dest, "tailcat://"); ok {
		probeCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
		defer cancel()
		lease, err := acquireTailcat(probeCtx, cfg.Server.KeyFile, tcAddr)
		if err != nil {
			return false, 0
		}
		defer lease.release()
		res, err := lease.cli.Ping(probeCtx)
		if err != nil {
			lease.invalidate()
			return false, 0
		}
		return true, res.Latency
	}
	u, err := url.Parse(dest)
	if err != nil || u.Host == "" {
		return false, 0
	}
	hostPort := u.Host
	if _, _, err := net.SplitHostPort(hostPort); err != nil {
		if u.Scheme == "https" {
			hostPort = net.JoinHostPort(hostPort, "443")
		} else {
			hostPort = net.JoinHostPort(hostPort, "80")
		}
	}
	dialCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer cancel()
	start := time.Now()
	conn, err := (&net.Dialer{}).DialContext(dialCtx, "tcp", hostPort)
	if err != nil {
		return false, 0
	}
	_ = conn.Close()
	return true, time.Since(start)
}

// SendDropWithOptions sends files or folders with live progress and pause/resume support.
func SendDropWithOptions(ctx context.Context, cfg *config.Config, targetURL, peerName string, paths []string, pause *drop.PauseController, onProgress func(drop.TransferProgress)) error {
	client, destURL, cleanup, err := dialDropClient(ctx, cfg, targetURL, 0)
	if err != nil {
		return err
	}
	defer cleanup()
	return drop.SendWithOptions(ctx, drop.SendOptions{
		Client:     client,
		BaseURL:    destURL,
		SenderName: cfg.DeviceName,
		PeerName:   peerName,
		Paths:      paths,
		Pause:      pause,
		OnProgress: onProgress,
	})
}

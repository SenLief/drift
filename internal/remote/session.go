package remote

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/drift/drift/internal/config"
	"github.com/drift/drift/internal/drop"
	"github.com/drift/drift/internal/droptransport"
	"github.com/drift/drift/internal/syncer"
	"github.com/drift/drift/internal/syncrpc"
	"github.com/drift/drift/internal/tunnel"
	"github.com/rclone/rclone/fs"
)

// Session holds an opened remote filesystem (local directory or Tailcat SFTP),
// an optional snapshot filesystem for Push backups, connection metadata, and Cleanup.
type Session struct {
	RemoteFs       fs.Fs
	OpenRemoteFs   func(ctx context.Context) (fs.Fs, error)
	SnapFs         fs.Fs
	SyncRPC        *syncrpc.Client
	ConnSummary    string
	ConnMode       syncer.ConnMode
	ConnectRetries int
	Cleanup        func()
}

// OpenProject opens the remote filesystem for proj based on cfg.Server settings.
// When withSnapshot is true, it also opens a server-side snapshot directory at
// _snapshots/<project>/<timestamp> on the same remote.
func OpenProject(ctx context.Context, cfg *config.Config, proj config.ProjectConfig, withSnapshot bool) (*Session, error) {
	return openProjectInternal(ctx, cfg, proj, withSnapshot, false)
}

// OpenProjectDrive opens a Drive session that lazily initializes the SFTP
// connection only when transfer/delete work is needed (or when Manifest RPC is
// unavailable), and caches the rclone SFTP handle across daemon polls with
// configurable idle timeout.
func OpenProjectDrive(ctx context.Context, cfg *config.Config, proj config.ProjectConfig) (*Session, error) {
	return openProjectInternal(ctx, cfg, proj, false, true)
}

type lanCacheEntry struct {
	addr      string // empty means negative cache (not on same LAN)
	expiresAt time.Time
}

var (
	lanSyncCacheMu sync.Mutex
	lanSyncCache   = map[string]lanCacheEntry{}
)

const (
	lanCachePositiveTTL = 5 * time.Minute
	lanCacheNegativeTTL = 60 * time.Second // > DefaultPollIntervalSec (45s) so off-LAN polls pay 0ms overhead while recovering quickly
	lanProbeTimeout     = 1200 * time.Millisecond
	lanDiscoverWindow   = 600 * time.Millisecond
)

// ResetLANSyncCache clears the cached LAN sync discovery map (useful on network switch or tests).
func ResetLANSyncCache() {
	lanSyncCacheMu.Lock()
	clear(lanSyncCache)
	lanSyncCacheMu.Unlock()
}

// ProbeLANSyncAvailable actively checks (bypassing any negative cache) whether
// the configured NAS is currently reachable via authenticated LAN direct TCP.
// When reachable, it refreshes the positive LAN cache so an immediate reopen
// hits the cached LAN endpoint with zero extra discovery overhead.
func ProbeLANSyncAvailable(ctx context.Context, cfg *config.Config) bool {
	if cfg == nil || strings.TrimSpace(cfg.Server.RemotePeer) == "" {
		return false
	}
	var (
		addr     string
		cacheKey string
	)
	if explicit := tunnel.NormalizeLANSyncAddr(cfg.Server.RemoteLANAddr); explicit != "" {
		addr = explicit
		cacheKey = "explicit:" + explicit
	} else {
		serverPub, _, err := tunnel.ParseTailcatServerIdentity(cfg.Server.RemotePeer)
		if err != nil {
			return false
		}
		cacheKey = "disc:" + serverPub.String()
		found, derr := tunnel.DiscoverLANSyncServer(ctx, serverPub, cfg.Drop.MulticastAddr, lanDiscoverWindow)
		if derr != nil || found == "" {
			invalidateLANSyncCache(cacheKey)
			return false
		}
		addr = found
	}

	probeCtx, cancel := context.WithTimeout(ctx, lanProbeTimeout)
	defer cancel()
	if _, err := tunnel.ProbeLANSync(probeCtx, cfg.Server.KeyFile, cfg.Server.RemotePeer, addr); err != nil {
		invalidateLANSyncCache(cacheKey)
		return false
	}
	lanSyncCacheMu.Lock()
	lanSyncCache[cacheKey] = lanCacheEntry{addr: addr, expiresAt: time.Now().Add(lanCachePositiveTTL)}
	lanSyncCacheMu.Unlock()
	return true
}

func resolveLANSyncCandidate(ctx context.Context, cfg *config.Config) (addr string, cacheKey string) {
	now := time.Now()
	if explicit := tunnel.NormalizeLANSyncAddr(cfg.Server.RemoteLANAddr); explicit != "" {
		cacheKey = "explicit:" + explicit
		lanSyncCacheMu.Lock()
		if ent, ok := lanSyncCache[cacheKey]; ok && now.Before(ent.expiresAt) {
			lanSyncCacheMu.Unlock()
			return ent.addr, cacheKey
		}
		lanSyncCacheMu.Unlock()
		return explicit, cacheKey
	}

	serverPub, _, err := tunnel.ParseTailcatServerIdentity(cfg.Server.RemotePeer)
	if err != nil {
		return "", ""
	}
	cacheKey = "disc:" + serverPub.String()
	lanSyncCacheMu.Lock()
	if ent, ok := lanSyncCache[cacheKey]; ok && now.Before(ent.expiresAt) {
		lanSyncCacheMu.Unlock()
		return ent.addr, cacheKey
	}
	lanSyncCacheMu.Unlock()

	found, derr := tunnel.DiscoverLANSyncServer(ctx, serverPub, cfg.Drop.MulticastAddr, lanDiscoverWindow)
	lanSyncCacheMu.Lock()
	if derr == nil && found != "" {
		lanSyncCache[cacheKey] = lanCacheEntry{addr: found, expiresAt: time.Now().Add(lanCachePositiveTTL)}
	} else {
		lanSyncCache[cacheKey] = lanCacheEntry{addr: "", expiresAt: time.Now().Add(lanCacheNegativeTTL)}
	}
	lanSyncCacheMu.Unlock()
	return found, cacheKey
}

func invalidateLANSyncCache(cacheKey string) {
	if cacheKey == "" {
		return
	}
	lanSyncCacheMu.Lock()
	lanSyncCache[cacheKey] = lanCacheEntry{addr: "", expiresAt: time.Now().Add(lanCacheNegativeTTL)}
	lanSyncCacheMu.Unlock()
}

func openSessionViaDialer(
	ctx context.Context,
	cfg *config.Config,
	proj config.ProjectConfig,
	withSnapshot, lazySFTP bool,
	connSummary string,
	connMode syncer.ConnMode,
	dialPort func(ctx context.Context, port uint16) (net.Conn, error),
	onCleanup func(),
) (*Session, error) {
	fwd, err := tunnel.NewForwarder(ctx, func(dctx context.Context) (net.Conn, error) {
		return dialPort(dctx, tunnel.SFTPPort)
	})
	if err != nil {
		if onCleanup != nil {
			onCleanup()
		}
		return nil, err
	}

	idleTimeout := time.Duration(cfg.Drive.SFTPIdleTimeoutSec) * time.Second
	// Over OS-kernel LAN direct TCP (no Tailcat user-space netstack), allow rclone
	// multithread SFTP uploads so large files saturate jittery Wi-Fi across 4 streams;
	// over Tailcat P2P/DERP keep multithread_upload disabled per GR-SFTP-CHUNK-32K.
	useLANMultithreadUpload := connMode == syncer.ConnModeLAN
	target := syncer.SFTPTarget{
		RemoteName:               "remote",
		HostPort:                 fwd.Addr(),
		User:                     cfg.Server.SSHUser,
		SSHPrivateKey:            cfg.Server.SSHKeyFile,
		RemotePath:               proj.RemoteSubpath,
		IdleTimeout:              idleTimeout,
		DisableMultithreadUpload: !useLANMultithreadUpload,
		EnableMultithreadUpload:  useLANMultithreadUpload,
	}
	rpcClient := syncrpc.NewClient(syncrpc.ClientOptions{
		DialContext: func(dctx context.Context, _, _ string) (net.Conn, error) {
			return dialPort(dctx, syncrpc.VirtualPort)
		},
		ProbeTimeout:    time.Duration(cfg.Drive.ProbeTimeoutMs) * time.Millisecond,
		ManifestTimeout: time.Duration(cfg.Drive.ManifestTimeoutSec) * time.Second,
	})

	if lazySFTP && !withSnapshot {
		var (
			rfsMu  sync.Mutex
			cached fs.Fs
		)
		opener := func(octx context.Context) (fs.Fs, error) {
			rfsMu.Lock()
			defer rfsMu.Unlock()
			if cached != nil {
				return cached, nil
			}
			r, oerr := syncer.OpenSFTPFs(octx, target)
			if oerr != nil {
				if dialErr := fwd.LastError(); dialErr != nil {
					return nil, fmt.Errorf("dial port %d failed: %w (sftp: %v)", tunnel.SFTPPort, dialErr, oerr)
				}
				return nil, oerr
			}
			cached = r
			return cached, nil
		}
		return &Session{
			OpenRemoteFs: opener,
			SyncRPC:      rpcClient,
			ConnSummary:  connSummary,
			ConnMode:     connMode,
			Cleanup: func() {
				rpcClient.Close()
				rfsMu.Lock()
				r := cached
				rfsMu.Unlock()
				if r != nil {
					shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
					syncer.ShutdownFs(shutCtx, r)
					cancel()
				}
				_ = fwd.Close()
				if onCleanup != nil {
					onCleanup()
				}
			},
		}, nil
	}

	rfs, err := syncer.OpenSFTPFs(ctx, target)
	if err != nil {
		rpcClient.Close()
		dialErr := fwd.LastError()
		_ = fwd.Close()
		if onCleanup != nil {
			onCleanup()
		}
		if dialErr != nil {
			return nil, fmt.Errorf("dial port %d failed: %w (sftp: %v)", tunnel.SFTPPort, dialErr, err)
		}
		return nil, err
	}

	var snapFs fs.Fs
	if withSnapshot {
		snapTarget := target
		snapTarget.RemotePath = syncer.SnapshotSubpath(proj.Name, time.Now())
		snapFs, err = syncer.OpenSFTPFs(ctx, snapTarget)
		if err != nil {
			rpcClient.Close()
			shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			syncer.ShutdownFs(shutCtx, rfs)
			cancel()
			_ = fwd.Close()
			if onCleanup != nil {
				onCleanup()
			}
			return nil, err
		}
	}

	return &Session{
		RemoteFs:    rfs,
		SnapFs:      snapFs,
		SyncRPC:     rpcClient,
		ConnSummary: connSummary,
		ConnMode:    connMode,
		Cleanup: func() {
			rpcClient.Close()
			shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			syncer.ShutdownFs(shutCtx, snapFs)
			syncer.ShutdownFs(shutCtx, rfs)
			_ = fwd.Close()
			if onCleanup != nil {
				onCleanup()
			}
		},
	}, nil
}

func openProjectInternal(ctx context.Context, cfg *config.Config, proj config.ProjectConfig, withSnapshot, lazySFTP bool) (*Session, error) {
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
			ConnMode:    syncer.ConnModeLocal,
			Cleanup:     func() {},
		}, nil
	}

	// Strategy B (LAN-first -> Tailcat fallback): try authenticated LAN direct TCP first
	// (either configured Server.RemoteLANAddr or multicast-discovered NAS matching ServerPublic).
	if lanAddr, cacheKey := resolveLANSyncCandidate(ctx, cfg); lanAddr != "" {
		probeCtx, cancel := context.WithTimeout(ctx, lanProbeTimeout)
		rtt, perr := tunnel.ProbeLANSync(probeCtx, cfg.Server.KeyFile, cfg.Server.RemotePeer, lanAddr)
		cancel()
		if perr == nil {
			summary := fmt.Sprintf("局域网直连 (%dms)", rtt.Milliseconds())
			lanSess, lerr := openSessionViaDialer(
				ctx, cfg, proj, withSnapshot, lazySFTP,
				summary, syncer.ConnModeLAN,
				func(dctx context.Context, port uint16) (net.Conn, error) {
					conn, _, derr := tunnel.DialLANSync(dctx, cfg.Server.KeyFile, cfg.Server.RemotePeer, lanAddr, port)
					return conn, derr
				},
				nil,
			)
			if lerr == nil {
				return lanSess, nil
			}
		}
		invalidateLANSyncCache(cacheKey)
	}

	// Fallback: Tailcat WireGuard P2P / custom DERP tunnel.
	openTailcatSFTP := func() (*Session, bool, error) {
		lease, err := droptransport.AcquireTailcat(ctx, cfg.Server.KeyFile, cfg.Server.RemotePeer)
		if err != nil {
			return nil, false, err
		}
		sess, err := openSessionViaDialer(
			ctx, cfg, proj, withSnapshot, lazySFTP,
			lease.ConnSummary, syncer.ClassifyConnMode(lease.ConnSummary),
			func(dctx context.Context, port uint16) (net.Conn, error) {
				conn, derr := lease.Client.DialTCPPort(dctx, port)
				if derr != nil && dctx.Err() == nil {
					lease.Invalidate()
				}
				return conn, derr
			},
			func() {
				lease.Release()
			},
		)
		if err != nil {
			if lease.Reused && ctx.Err() == nil {
				lease.Invalidate()
			}
			return nil, lease.Reused, err
		}
		return sess, lease.Reused, nil
	}

	sess, reused, err := openTailcatSFTP()
	if err != nil && reused && ctx.Err() == nil {
		// Cached tunnel went stale (e.g., sleep/wake or network switch); transparently retry once with a fresh tunnel.
		sess, _, err = openTailcatSFTP()
		if sess != nil {
			sess.ConnectRetries = 1
		}
	}
	return sess, err
}

// BuildSyncOptions constructs canonical syncer.SyncOptions from config, project, and an open Session
// so CLI, GUI, and MCP callers stay consistent (SyncRPC, lazy SFTP opener, delete guards, concurrency).
func BuildSyncOptions(cfg *config.Config, proj config.ProjectConfig, sess *Session, force bool) syncer.SyncOptions {
	opts := syncer.SyncOptions{
		ProjectName:        proj.Name,
		DeviceName:         cfg.DeviceName,
		LocalDir:           proj.LocalPath,
		RemoteFs:           sess.RemoteFs,
		OpenRemoteFs:       sess.OpenRemoteFs,
		RemoteSubpath:      proj.RemoteSubpath,
		SyncRPC:            sess.SyncRPC,
		SnapshotRoot:       sess.SnapFs,
		IgnoreGit:          proj.IgnoreGit,
		ExtraIgnores:       proj.ExtraIgnores,
		Force:              force,
		Transfers:          cfg.Drive.Transfers,
		Checkers:           cfg.Drive.Checkers,
		MultiThreadStreams: cfg.Drive.MultiThreadStreams,
		MaxDeleteRatio:     cfg.Drive.MaxDeleteRatio,
		MaxDeleteCount:     cfg.Drive.MaxDeleteCount,
		ConnSummary:        sess.ConnSummary,
		ConnectRetries:     sess.ConnectRetries,
	}
	// On LAN direct TCP, lower the multi-thread threshold to 8 MiB (4 MiB chunks)
	// so medium-large files also benefit from 4 parallel streams on jittery Wi-Fi.
	if sess.ConnMode == syncer.ConnModeLAN {
		opts.MultiThreadCutoff = 8 * fs.Mebi
		opts.MultiThreadChunkSize = 4 * fs.Mebi
	}
	return opts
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
		return nil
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

// BuildSelfDropAnnounce constructs a lightweight SelfAnnounce from cfg for CLI / MCP
// callers so remote peers can still recognize our NodeKey and custom DERP nodes.
func BuildSelfDropAnnounce(cfg *config.Config) droptransport.SelfAnnounce {
	var nodeKey string
	if cfg.Server.KeyFile != "" {
		if pk, err := tunnel.LoadOrCreateKey(cfg.Server.KeyFile); err == nil {
			nodeKey = pk.NodeKey.Public().String()
		}
	}
	var derpNodes []drop.DERPNode
	if cfg.Server.EffectiveUseCustomDERP() {
		derpNodes = tunnel.EnabledDERPNodes(cfg.Server.CustomDERPNodes)
	}
	return droptransport.SelfAnnounce{
		DeviceName: cfg.DeviceName,
		NodeKey:    nodeKey,
		DERPNodes:  derpNodes,
	}
}

// ResolveDropTarget resolves a peer name, NodeKey, or direct URL against cfg.Drop.SavedPeers
// into a full dual-path PeerRoute (LAN + Tailcat + PairToken + DERPNodes) so CLI and MCP
// callers automatically benefit from Strategy B (LAN-first -> Tailcat fallback).
func ResolveDropTarget(cfg *config.Config, raw string) (route droptransport.PeerRoute, primaryAddr string, label string, matched bool) {
	q := strings.TrimSpace(raw)
	norm := config.NormalizeDropAddr(q)
	if cfg != nil {
		for _, sp := range cfg.Drop.SavedPeers {
			spPrimary := sp.PrimaryAddr()
			spLAN := sp.EffectiveLANAddr()
			spTC := sp.EffectiveTailcatAddr()
			if strings.EqualFold(sp.Name, q) ||
				(sp.NodeKey != "" && sp.NodeKey == q) ||
				spPrimary == norm ||
				(spLAN != "" && (spLAN == q || spLAN == norm)) ||
				(spTC != "" && spTC == norm) {
				return droptransport.PeerRoute{
					NodeKey:     sp.NodeKey,
					LANAddr:     spLAN,
					TailcatAddr: spTC,
					PairToken:   sp.PairToken,
					DERPNodes:   sp.DERPNodes,
				}, spPrimary, sp.Name, true
			}
		}
	}
	lan, tc := droptransport.SplitRouteAddrs(norm, "", "")
	return droptransport.PeerRoute{LANAddr: lan, TailcatAddr: tc}, norm, q, false
}

// VerifyDropPeerRoute verifies reachability and mutual pairing for a SavedPeer using Strategy B.
func VerifyDropPeerRoute(ctx context.Context, cfg *config.Config, sp config.SavedPeer) droptransport.PeerCheckOutcome {
	return droptransport.ResolveAndVerifyPeer(ctx, cfg.Server.KeyFile, droptransport.PeerRoute{
		NodeKey:     sp.NodeKey,
		LANAddr:     sp.EffectiveLANAddr(),
		TailcatAddr: sp.EffectiveTailcatAddr(),
		PairToken:   sp.PairToken,
		DERPNodes:   sp.DERPNodes,
	}, BuildSelfDropAnnounce(cfg))
}

// SendDropFilesRoute sends files or folders via Strategy B (LAN-first -> Tailcat fallback)
// with full PairToken, DERPNodes, and cross-route mid-transfer resume support.
func SendDropFilesRoute(ctx context.Context, cfg *config.Config, route droptransport.PeerRoute, peerName string, paths []string, onRoute func(droptransport.PeerCheckOutcome)) error {
	targetURL := route.TailcatAddr
	if targetURL == "" {
		targetURL = route.LANAddr
	}
	return droptransport.SendFiles(ctx, droptransport.SendFilesOptions{
		KeyFile:         cfg.Server.KeyFile,
		DeviceName:      cfg.DeviceName,
		TargetURL:       targetURL,
		NodeKey:         route.NodeKey,
		LANAddr:         route.LANAddr,
		TailcatAddr:     route.TailcatAddr,
		PairToken:       route.PairToken,
		DERPNodes:       route.DERPNodes,
		Self:            BuildSelfDropAnnounce(cfg),
		PeerName:        peerName,
		Paths:           paths,
		OnRouteResolved: onRoute,
	})
}

// SendDropTextRoute sends a UTF-8 text snippet via Strategy B (LAN-first -> Tailcat fallback)
// with full PairToken and DERPNodes support.
func SendDropTextRoute(ctx context.Context, cfg *config.Config, route droptransport.PeerRoute, text string, onRoute func(droptransport.PeerCheckOutcome)) error {
	targetURL := route.TailcatAddr
	if targetURL == "" {
		targetURL = route.LANAddr
	}
	return droptransport.SendTextWithRoute(ctx, droptransport.SendTextOptions{
		KeyFile:         cfg.Server.KeyFile,
		DeviceName:      cfg.DeviceName,
		TargetURL:       targetURL,
		NodeKey:         route.NodeKey,
		LANAddr:         route.LANAddr,
		TailcatAddr:     route.TailcatAddr,
		PairToken:       route.PairToken,
		DERPNodes:       route.DERPNodes,
		Self:            BuildSelfDropAnnounce(cfg),
		Text:            text,
		OnRouteResolved: onRoute,
	})
}

// SendDropText sends a UTF-8 text snippet to either a direct HTTP base URL
// or a Tailcat peer address (tailcat://<addr> or bare tc...) over virtual port 7777.
func SendDropText(ctx context.Context, cfg *config.Config, targetURL, text string) error {
	return droptransport.SendText(ctx, cfg.Server.KeyFile, cfg.DeviceName, targetURL, text)
}

// SendDrop sends files or folders to either a direct HTTP base URL (http://host:port)
// or a Tailcat peer address (tailcat://<addr>) over virtual port 7777.
func SendDrop(ctx context.Context, cfg *config.Config, targetURL string, paths []string) error {
	return SendDropWithOptions(ctx, cfg, targetURL, targetURL, paths, nil, nil)
}

// ProbeDropPeer performs a lightweight reachability check for a saved Drop peer
// (TCP connect for http(s)://, or pooled Tailcat Ping for tailcat://).
func ProbeDropPeer(ctx context.Context, cfg *config.Config, targetURL string) (bool, time.Duration) {
	return droptransport.ProbePeer(ctx, cfg.Server.KeyFile, targetURL)
}

// SendDropWithOptions sends files or folders with live progress and pause/resume support.
func SendDropWithOptions(ctx context.Context, cfg *config.Config, targetURL, peerName string, paths []string, pause *drop.PauseController, onProgress func(drop.TransferProgress)) error {
	return droptransport.SendFiles(ctx, droptransport.SendFilesOptions{
		KeyFile:    cfg.Server.KeyFile,
		DeviceName: cfg.DeviceName,
		TargetURL:  targetURL,
		PeerName:   peerName,
		Paths:      paths,
		Pause:      pause,
		OnProgress: onProgress,
	})
}

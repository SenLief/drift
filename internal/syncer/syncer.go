package syncer

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path"
	"path/filepath"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"github.com/drift/drift/internal/syncrpc"
	_ "github.com/rclone/rclone/backend/local"
	_ "github.com/rclone/rclone/backend/sftp"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/accounting"
	"github.com/rclone/rclone/fs/cache"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/fs/config/obscure"
	"github.com/rclone/rclone/fs/filter"
	rcloneSync "github.com/rclone/rclone/fs/sync"
)

const (
	DefaultTransfers                  = 8
	DefaultCheckers                   = 16
	DefaultMultiThreadStreams         = 4
	multiThreadCutoffBytes            = 64 * fs.Mebi
	defaultMultiThreadChunkSize       = 16 * fs.Mebi
	defaultMultiThreadWriteBufferSize = 2 * fs.Mebi
	defaultTransferBufferSize         = 2 * fs.Mebi
)

type SFTPTarget struct {
	RemoteName               string
	HostPort                 string
	User                     string
	SSHPrivateKey            string
	RemotePath               string
	IdleTimeout              time.Duration
	// DisableMultithreadUpload is kept for compatibility; OpenSFTPFs now disables
	// multithread_upload by default (P1 Variant 1: sftp.File.ReadFrom streaming)
	// unless EnableMultithreadUpload is explicitly set (e.g. for A/B benchmarks).
	DisableMultithreadUpload bool
	EnableMultithreadUpload  bool
}

// SyncProgress reports live transfer progress for Push, Pull, and DriveSync.
type SyncProgress struct {
	BytesDone  int64
	BytesTotal int64
	FilesDone  int64
	FilesTotal int64
	SpeedBPS   float64
	Percent    float64 // 0..1
}

type SyncOptions struct {
	ProjectName        string
	DeviceName         string
	LocalDir           string
	RemoteFs                   fs.Fs
	OpenRemoteFs               func(ctx context.Context) (fs.Fs, error) // Optional lazy opener (used when RemoteFs is nil)
	RemoteSubpath              string
	SyncRPC                    *syncrpc.Client
	SnapshotRoot               fs.Fs
	IgnoreGit                  bool
	ExtraIgnores               []string
	Force                      bool
	Transfers                  int
	Checkers                   int
	MultiThreadStreams         int
	MultiThreadCutoff          fs.SizeSuffix
	MultiThreadChunkSize       fs.SizeSuffix
	MultiThreadWriteBufferSize fs.SizeSuffix
	MaxDeleteRatio             float64 // Default 0.30 (30%); <0 disables ratio guard
	MaxDeleteCount             int     // Default 50; <0 disables count guard
	OnProgress                 func(SyncProgress)
	ConnSummary                string
	ConnectRetries             int
	OnMetrics                  func(SyncMetrics)
}

func sanitizePathSegment(s string) string {
	s = strings.TrimSpace(s)
	repl := strings.NewReplacer("/", "_", "\\", "_", ":", "_", "..", "_")
	s = repl.Replace(s)
	if s == "" || s == "." {
		return "default"
	}
	return s
}

// SnapshotSubpath returns the server-side snapshot directory path for a push.
func SnapshotSubpath(project string, ts time.Time) string {
	return path.Join("_snapshots", sanitizePathSegment(project), ts.UTC().Format("20060102-150405"))
}

func OpenLocalFs(ctx context.Context, dir string) (fs.Fs, error) {
	if strings.TrimSpace(dir) == "" {
		return nil, errors.New("local directory must not be empty")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return fs.NewFs(ctx, dir)
}

func OpenSFTPFs(ctx context.Context, target SFTPTarget) (fs.Fs, error) {
	host, port, err := net.SplitHostPort(target.HostPort)
	if err != nil {
		return nil, fmt.Errorf("split host:port %q: %w", target.HostPort, err)
	}
	reg, err := fs.Find("sftp")
	if err != nil {
		return nil, err
	}
	remoteName := strings.TrimSpace(target.RemoteName)
	if remoteName == "" {
		remoteName = "remote"
	}
	idleTimeout := "5m"
	if target.IdleTimeout > 0 {
		idleTimeout = target.IdleTimeout.String()
	}
	m := configmap.Simple{
		"host":              host,
		"port":              port,
		"user":              target.User,
		"subsystem":         "sftp",
		"shell_type":        "none",
		"disable_hashcheck": "true",
		"known_hosts_file":  "none",
		// Keep chunk_size at the RFC / pkg/sftp RequestServer maxTxPacket limit (32 KiB).
		// tailcat's rooted FileService runs pkg/sftp.NewRequestServer, which clamps every
		// SSH_FXP_READ reply to 32 KiB; requesting >32 KiB chunks causes pkg/sftp's
		// concurrent reader to see short reads on files >chunk_size and truncate downloads.
		// Compensate with concurrency=64 (rclone default) to keep a 2 MiB in-flight window.
		"chunk_size":         "32k",
		"concurrency":        "64",
		"idle_timeout":       idleTimeout,
		// P1 Variant 1: disable rclone multithread_upload by default so all SFTP
		// uploads use sftp.File.ReadFrom's pipelined window over one SFTP session
		// instead of spawning 4 parallel SSH sessions inside Tailcat's netstack.
		"multithread_upload": "false",
	}
	if target.EnableMultithreadUpload && !target.DisableMultithreadUpload {
		m["multithread_upload"] = "true"
	}
	if target.SSHPrivateKey != "" {
		m["key_file"] = target.SSHPrivateKey
	} else {
		m["pass"] = obscure.MustObscure("tailcat")
	}
	cfg := fs.ConfigMap(reg.Prefix, reg.Options, remoteName, m)
	cleanPath := strings.TrimPrefix(path.Clean("/"+filepath.ToSlash(target.RemotePath)), "/")
	if cleanPath == "." {
		cleanPath = ""
	}
	f, err := reg.NewFs(ctx, remoteName, cleanPath, cfg)
	if err != nil {
		return nil, err
	}
	// Pre-warm rclone sftp.(*Fs).Hashes() before concurrent operations.Copy workers
	// fan out; rclone v1.76 lazily initializes its hash set without a mutex.
	_ = f.Hashes()
	return f, nil
}

// ShutdownFs gracefully closes backend resources (such as SFTP connection pools) if supported.
func ShutdownFs(ctx context.Context, f fs.Fs) {
	if f == nil {
		return
	}
	if sh, ok := f.(fs.Shutdowner); ok {
		_ = sh.Shutdown(ctx)
	}
}

func LocalTrashDir(project string) (string, error) {
	base, err := os.UserCacheDir()
	if err != nil {
		base = os.TempDir()
	}
	ts := time.Now().UTC().Format("20060102-150405")
	dir := filepath.Join(base, "drift", "trash", sanitizePathSegment(project), ts)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	return dir, nil
}

func extractInt64(v any) int64 {
	switch n := v.(type) {
	case int64:
		return n
	case int:
		return int64(n)
	case float64:
		return int64(n)
	default:
		return 0
	}
}

func extractFloat64(v any) float64 {
	switch n := v.(type) {
	case float64:
		return n
	case int64:
		return float64(n)
	case int:
		return float64(n)
	default:
		return 0
	}
}

func snapshotStats(st *accounting.StatsInfo) SyncProgress {
	params, err := st.RemoteStats(true)
	if err != nil {
		return SyncProgress{}
	}
	done := extractInt64(params["bytes"])
	total := extractInt64(params["totalBytes"])
	filesDone := extractInt64(params["transfers"])
	filesTotal := extractInt64(params["totalTransfers"])
	speed := extractFloat64(params["speed"])
	var pct float64
	if total > 0 {
		pct = min(max(float64(done)/float64(total), 0), 1)
	} else if filesTotal > 0 {
		pct = min(max(float64(filesDone)/float64(filesTotal), 0), 1)
	}
	return SyncProgress{
		BytesDone:  done,
		BytesTotal: total,
		FilesDone:  filesDone,
		FilesTotal: filesTotal,
		SpeedBPS:   speed,
		Percent:    pct,
	}
}

// prepareSync validates common SyncOptions, opens the local Fs, attaches filter,
// multi-threading config, and an isolated per-project stats tracker to ctx.
func prepareSync(ctx context.Context, opts SyncOptions) (context.Context, *fs.ConfigInfo, fs.Fs, *accounting.StatsInfo, func(), error) {
	if opts.RemoteFs == nil && opts.OpenRemoteFs == nil {
		return nil, nil, nil, nil, nil, errors.New("remote fs must not be nil")
	}
	lfs, err := OpenLocalFs(ctx, opts.LocalDir)
	if err != nil {
		return nil, nil, nil, nil, nil, err
	}
	flt, err := BuildFilter(opts.LocalDir, opts.IgnoreGit, opts.ExtraIgnores)
	if err != nil {
		return nil, nil, nil, nil, nil, err
	}
	sctx := filter.ReplaceConfig(ctx, flt)
	sctx, ci := fs.AddConfig(sctx)

	transfers := opts.Transfers
	if transfers <= 0 {
		transfers = DefaultTransfers
	}
	checkers := opts.Checkers
	if checkers <= 0 {
		checkers = DefaultCheckers
	}
	mtStreams := opts.MultiThreadStreams
	if mtStreams <= 0 {
		mtStreams = DefaultMultiThreadStreams
	}
	ci.Transfers = transfers
	ci.Checkers = checkers
	ci.MultiThreadStreams = mtStreams
	ci.MultiThreadSet = true
	if opts.MultiThreadCutoff > 0 {
		ci.MultiThreadCutoff = opts.MultiThreadCutoff
	} else {
		ci.MultiThreadCutoff = multiThreadCutoffBytes
	}
	if opts.MultiThreadChunkSize > 0 {
		ci.MultiThreadChunkSize = opts.MultiThreadChunkSize
	} else {
		ci.MultiThreadChunkSize = defaultMultiThreadChunkSize
	}
	if opts.MultiThreadWriteBufferSize > 0 {
		ci.MultiThreadWriteBufferSize = opts.MultiThreadWriteBufferSize
	} else {
		ci.MultiThreadWriteBufferSize = defaultMultiThreadWriteBufferSize
	}
	ci.BufferSize = defaultTransferBufferSize
	ci.UseMmap = false
	ci.MaxStatsGroups = 16

	group := "drift-" + sanitizePathSegment(opts.ProjectName)
	sctx = accounting.WithStatsGroup(sctx, group)
	stats := accounting.StatsGroup(sctx, group)
	stats.ResetCounters()

	var once sync.Once
	stop := func() {
		once.Do(func() {
			stats.ResetCounters()
			stats.ResetErrors()
			ShutdownFs(context.Background(), lfs)
		})
	}
	if opts.OnProgress != nil {
		doneCh := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			tk := time.NewTicker(200 * time.Millisecond)
			defer tk.Stop()
			for {
				select {
				case <-doneCh:
					return
				case <-sctx.Done():
					return
				case <-tk.C:
					opts.OnProgress(snapshotStats(stats))
				}
			}
		}()
		stop = func() {
			once.Do(func() {
				close(doneCh)
				wg.Wait()
				opts.OnProgress(snapshotStats(stats))
				stats.ResetCounters()
				stats.ResetErrors()
				ShutdownFs(context.Background(), lfs)
			})
		}
	}
	return sctx, ci, lfs, stats, stop, nil
}

func collectRcloneMetrics(m *SyncMetrics, stats *accounting.StatsInfo, connectRetries int) {
	if stats == nil {
		m.Retries = connectRetries
		return
	}
	listed := stats.Listed(0)
	checks := stats.GetChecks()
	xfers := stats.GetTransfers()
	if listed == 0 {
		listed = max(checks, xfers)
	}
	m.FilesScanned = listed
	m.FilesCompared = checks
	m.FilesTransferred = xfers
	m.FilesDeleted = stats.GetDeletes()
	m.BytesTransferred = stats.GetBytes()
	m.Errors = stats.GetErrors()
	retries := connectRetries
	if stats.HadRetryError() {
		retries += max(int(m.Errors), 1)
	}
	m.Retries = retries
}

func Push(ctx context.Context, opts SyncOptions) (*ProjectMeta, error) {
	tStart := time.Now()
	sctx, ci, lfs, stats, stopStats, err := prepareSync(ctx, opts)
	if err != nil {
		return nil, err
	}
	defer stopStats()

	metrics := SyncMetrics{
		Action:      "push",
		Project:     opts.ProjectName,
		ConnSummary: opts.ConnSummary,
		Retries:     opts.ConnectRetries,
	}
	defer func() {
		if opts.OnMetrics != nil {
			collectRcloneMetrics(&metrics, stats, opts.ConnectRetries)
			metrics.finalize(time.Since(tStart))
			opts.OnMetrics(metrics)
		}
	}()

	preScanStart := time.Now()
	localMeta, err := ReadLocalMeta(opts.LocalDir)
	if err != nil {
		return nil, err
	}
	remoteMeta, err := ReadRemoteMeta(ctx, opts.RemoteFs)
	if err != nil {
		return nil, err
	}
	if err := CheckPushSafety(ctx, opts.RemoteFs, localMeta, remoteMeta, opts.Force); err != nil {
		return nil, err
	}
	preScanDur := time.Since(preScanStart)

	if opts.SnapshotRoot != nil {
		snapKey := fs.ConfigString(opts.SnapshotRoot)
		cache.Put(snapKey, opts.SnapshotRoot)
		defer func() {
			cache.ClearConfig(snapKey)
			cache.ClearMappingsPrefix(snapKey)
		}()
		ci.BackupDir = snapKey
	}
	defer debug.FreeOSMemory()
	obs := startRclonePhaseObserver(stats)
	syncErr := rcloneSync.Sync(sctx, opts.RemoteFs, lfs, false)
	syncScan, syncCompare, syncTransfer := obs.finish()
	metrics.Stages.Scan = preScanDur + syncScan
	metrics.Stages.Compare = syncCompare
	metrics.Stages.Transfer = syncTransfer
	if syncErr != nil {
		return nil, syncErr
	}

	commitStart := time.Now()
	nextRev := max(localMeta.Revision, remoteMeta.Revision) + 1
	newMeta := &ProjectMeta{
		Revision:   nextRev,
		LastDevice: opts.DeviceName,
		UpdatedAt:  time.Now().UTC().Format(time.RFC3339),
	}
	if err := WriteRemoteMetaSafe(ctx, opts.RemoteFs, newMeta, remoteMeta); err != nil {
		metrics.Stages.Commit = time.Since(commitStart)
		return nil, err
	}
	localCopy := *newMeta
	localCopy.SyncedAt = time.Now().UTC().Format(time.RFC3339)
	if err := WriteLocalMeta(opts.LocalDir, &localCopy); err != nil {
		metrics.Stages.Commit = time.Since(commitStart)
		return nil, err
	}
	metrics.Stages.Commit = time.Since(commitStart)
	return newMeta, nil
}

func Pull(ctx context.Context, opts SyncOptions) (*ProjectMeta, error) {
	tStart := time.Now()
	sctx, ci, lfs, stats, stopStats, err := prepareSync(ctx, opts)
	if err != nil {
		return nil, err
	}
	defer stopStats()

	metrics := SyncMetrics{
		Action:      "pull",
		Project:     opts.ProjectName,
		ConnSummary: opts.ConnSummary,
		Retries:     opts.ConnectRetries,
	}
	defer func() {
		if opts.OnMetrics != nil {
			collectRcloneMetrics(&metrics, stats, opts.ConnectRetries)
			metrics.finalize(time.Since(tStart))
			opts.OnMetrics(metrics)
		}
	}()

	preScanStart := time.Now()
	localMeta, err := ReadLocalMeta(opts.LocalDir)
	if err != nil {
		return nil, err
	}
	remoteMeta, err := ReadRemoteMeta(ctx, opts.RemoteFs)
	if err != nil {
		return nil, err
	}
	if err := CheckPullSafety(ctx, opts.LocalDir, lfs, filter.GetConfig(sctx), localMeta, remoteMeta, opts.Force); err != nil {
		return nil, err
	}
	preScanDur := time.Since(preScanStart)

	trashDir, err := LocalTrashDir(opts.ProjectName)
	if err != nil {
		return nil, err
	}
	defer func() {
		// Remove the trash directory if nothing was moved into it.
		_ = os.Remove(trashDir)
	}()
	ci.BackupDir = trashDir
	defer debug.FreeOSMemory()
	obs := startRclonePhaseObserver(stats)
	syncErr := rcloneSync.Sync(sctx, lfs, opts.RemoteFs, false)
	syncScan, syncCompare, syncTransfer := obs.finish()
	metrics.Stages.Scan = preScanDur + syncScan
	metrics.Stages.Compare = syncCompare
	metrics.Stages.Transfer = syncTransfer
	if syncErr != nil {
		return nil, syncErr
	}

	commitStart := time.Now()
	localCopy := *remoteMeta
	localCopy.SyncedAt = time.Now().UTC().Format(time.RFC3339)
	if err := WriteLocalMeta(opts.LocalDir, &localCopy); err != nil {
		metrics.Stages.Commit = time.Since(commitStart)
		return nil, err
	}
	metrics.Stages.Commit = time.Since(commitStart)
	return remoteMeta, nil
}

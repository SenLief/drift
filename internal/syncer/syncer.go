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
	DefaultTransfers          = 8
	DefaultCheckers           = 16
	DefaultMultiThreadStreams = 4
	multiThreadCutoffBytes    = 16 * fs.Mebi
	defaultTransferBufferSize = 2 * fs.Mebi
)

type SFTPTarget struct {
	RemoteName    string
	HostPort      string
	User          string
	SSHPrivateKey string
	RemotePath    string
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
	RemoteFs           fs.Fs
	SnapshotRoot       fs.Fs
	IgnoreGit          bool
	ExtraIgnores       []string
	Force              bool
	Transfers          int
	Checkers           int
	MultiThreadStreams int
	OnProgress         func(SyncProgress)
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
	m := configmap.Simple{
		"host":               host,
		"port":               port,
		"user":               target.User,
		"subsystem":          "sftp",
		"shell_type":         "none",
		"disable_hashcheck":  "true",
		"known_hosts_file":   "none",
		"chunk_size":         "128k",
		"concurrency":        "16",
		"idle_timeout":       "5m",
		"multithread_upload": "true",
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
	return reg.NewFs(ctx, remoteName, cleanPath, cfg)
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
func prepareSync(ctx context.Context, opts SyncOptions) (context.Context, *fs.ConfigInfo, fs.Fs, func(), error) {
	if opts.RemoteFs == nil {
		return nil, nil, nil, nil, errors.New("remote fs must not be nil")
	}
	lfs, err := OpenLocalFs(ctx, opts.LocalDir)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	flt, err := BuildFilter(opts.LocalDir, opts.IgnoreGit, opts.ExtraIgnores)
	if err != nil {
		return nil, nil, nil, nil, err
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
	ci.MultiThreadCutoff = multiThreadCutoffBytes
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
	return sctx, ci, lfs, stop, nil
}

func Push(ctx context.Context, opts SyncOptions) (*ProjectMeta, error) {
	sctx, ci, lfs, stopStats, err := prepareSync(ctx, opts)
	if err != nil {
		return nil, err
	}
	defer stopStats()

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
	if err := rcloneSync.Sync(sctx, opts.RemoteFs, lfs, false); err != nil {
		return nil, err
	}
	nextRev := max(localMeta.Revision, remoteMeta.Revision) + 1
	newMeta := &ProjectMeta{
		Revision:   nextRev,
		LastDevice: opts.DeviceName,
		UpdatedAt:  time.Now().UTC().Format(time.RFC3339),
	}
	if err := WriteRemoteMeta(ctx, opts.RemoteFs, newMeta); err != nil {
		return nil, err
	}
	localCopy := *newMeta
	localCopy.SyncedAt = time.Now().UTC().Format(time.RFC3339)
	if err := WriteLocalMeta(opts.LocalDir, &localCopy); err != nil {
		return nil, err
	}
	return newMeta, nil
}

func Pull(ctx context.Context, opts SyncOptions) (*ProjectMeta, error) {
	sctx, ci, lfs, stopStats, err := prepareSync(ctx, opts)
	if err != nil {
		return nil, err
	}
	defer stopStats()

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
	if err := rcloneSync.Sync(sctx, lfs, opts.RemoteFs, false); err != nil {
		return nil, err
	}
	localCopy := *remoteMeta
	localCopy.SyncedAt = time.Now().UTC().Format(time.RFC3339)
	if err := WriteLocalMeta(opts.LocalDir, &localCopy); err != nil {
		return nil, err
	}
	return remoteMeta, nil
}

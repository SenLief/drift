package remote

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/drift/drift/internal/config"
	"github.com/drift/drift/internal/drop"
	"github.com/drift/drift/internal/droptransport"
	"github.com/drift/drift/internal/fsutil"
	"github.com/drift/drift/internal/syncer"
)

const (
	backupBatchSize       = 300
	fastHashWindowBytes   = 64 * 1024
	backupStateSubdirName = "backup-state"
)

// BackupFileRecord stores lightweight metadata for one already-backed-up file.
type BackupFileRecord struct {
	Size       int64  `json:"size"`
	ModTimeSec int64  `json:"mod_time_sec"`
	FastHash   string `json:"fast_hash,omitempty"`
}

// BackupState persists incremental backup progress outside the source directory.
type BackupState struct {
	TaskName       string                      `json:"task_name"`
	LocalPath      string                      `json:"local_path"`
	Target         string                      `json:"target"`
	UpdatedAt      string                      `json:"updated_at"`
	LastScanned    int                         `json:"last_scanned"`
	LastUploaded   int                         `json:"last_uploaded"`
	LastSkipped    int                         `json:"last_skipped"`
	LastBytesSent  int64                       `json:"last_bytes_sent"`
	LastRoute      string                      `json:"last_route,omitempty"`
	LastElapsedMs  int64                       `json:"last_elapsed_ms"`
	Files          map[string]BackupFileRecord `json:"files"`
}

// BackupRunOptions configures one incremental backup execution (either a saved task
// or an ad-hoc directory backup triggered by CLI/Hook/MCP).
type BackupRunOptions struct {
	Task       config.BackupTaskConfig
	FullCheck  bool   // ignore local index and reconcile every file against receiver SkipPaths
	StateDir   string // optional override for backup state storage (defaults to os.UserCacheDir/drift/backup-state)
	Pause      *drop.PauseController
	OnProgress func(drop.TransferProgress)
	OnRoute    func(droptransport.PeerCheckOutcome)
}

// BackupRunSummary reports structured metrics for one incremental backup run.
type BackupRunSummary struct {
	TaskName      string `json:"task_name"`
	LocalPath     string `json:"local_path"`
	Target        string `json:"target"`
	ConflictMode  string `json:"conflict_mode"`
	MaxVersions   int    `json:"max_versions"`
	Scanned       int    `json:"scanned"`
	Uploaded      int    `json:"uploaded"`
	SkippedLocal  int    `json:"skipped_local"`
	SkippedRemote int    `json:"skipped_remote"`
	BytesSent     int64  `json:"bytes_sent"`
	RouteKind     string `json:"route_kind,omitempty"`
	ConnSummary   string `json:"conn_summary,omitempty"`
	ScanMs        int64  `json:"scan_ms"`
	ElapsedMs     int64  `json:"elapsed_ms"`
}

// FastFileHash computes a fast content fingerprint from file size + head 64 KiB + tail 64 KiB.
// Even multi-gigabyte videos complete in <1ms with two bounded reads.
func FastFileHash(absPath string, size int64) (string, error) {
	f, err := os.Open(absPath)
	if err != nil {
		return "", err
	}
	defer f.Close()

	h := sha256.New()
	var szBuf [8]byte
	binary.LittleEndian.PutUint64(szBuf[:], uint64(size))
	_, _ = h.Write(szBuf[:])

	if size <= 2*fastHashWindowBytes {
		if _, err := io.Copy(h, io.LimitReader(f, size)); err != nil {
			return "", err
		}
		return hex.EncodeToString(h.Sum(nil)[:16]), nil
	}
	buf := make([]byte, fastHashWindowBytes)
	n, err := io.ReadFull(f, buf)
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return "", err
	}
	_, _ = h.Write(buf[:n])

	if _, err := f.Seek(size-fastHashWindowBytes, io.SeekStart); err != nil {
		return "", err
	}
	n, err = io.ReadFull(f, buf)
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return "", err
	}
	_, _ = h.Write(buf[:n])
	return hex.EncodeToString(h.Sum(nil)[:16]), nil
}

func defaultBackupStateDir() string {
	base, err := os.UserCacheDir()
	if err != nil || strings.TrimSpace(base) == "" {
		base = os.TempDir()
	}
	return filepath.Join(base, "drift", backupStateSubdirName)
}

func backupStatePath(stateDir, taskName, absLocal, targetKey string) string {
	dir := strings.TrimSpace(stateDir)
	if dir == "" {
		dir = defaultBackupStateDir()
	}
	sum := sha256.Sum256([]byte(taskName + "\x00" + filepath.Clean(absLocal) + "\x00" + targetKey))
	safe := strings.Map(func(r rune) rune {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			return r
		}
		return '_'
	}, taskName)
	if len(safe) > 32 {
		safe = safe[:32]
	}
	return filepath.Join(dir, fmt.Sprintf("%s-%s.json", safe, hex.EncodeToString(sum[:6])))
}

func loadBackupState(path string) *BackupState {
	b, err := os.ReadFile(path)
	if err != nil {
		return &BackupState{Files: map[string]BackupFileRecord{}}
	}
	var st BackupState
	if err := json.Unmarshal(b, &st); err != nil {
		return &BackupState{Files: map[string]BackupFileRecord{}}
	}
	if st.Files == nil {
		st.Files = map[string]BackupFileRecord{}
	}
	return &st
}

func saveBackupState(path string, st *BackupState) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	return fsutil.WriteJSONAtomic(path, st, 0o600)
}

// ResolveBackupTarget resolves a backup target specification (saved peer name, NodeKey,
// URL, or empty to fall back to the configured central server.remote_peer) into a
// Strategy B PeerRoute suitable for Drop transfer and version management.
func ResolveBackupTarget(cfg *config.Config, rawTarget string) (route droptransport.PeerRoute, primaryAddr string, label string, err error) {
	q := strings.TrimSpace(rawTarget)
	if q == "" {
		if cfg == nil || strings.TrimSpace(cfg.Server.RemotePeer) == "" {
			return droptransport.PeerRoute{}, "", "", errors.New("backup target is empty and server.remote_peer is not configured")
		}
		q = config.NormalizeDropAddr(cfg.Server.RemotePeer)
	}
	route, primaryAddr, label, matched := ResolveDropTarget(cfg, q)
	if !matched && route.LANAddr == "" && route.TailcatAddr == "" {
		return droptransport.PeerRoute{}, "", "", fmt.Errorf("invalid backup target %q", rawTarget)
	}
	if label == "" {
		label = primaryAddr
	}
	return route, primaryAddr, label, nil
}

// LoadBackupTaskState loads the last persisted BackupState for a configured task (if any).
func LoadBackupTaskState(cfg *config.Config, task config.BackupTaskConfig, stateDir string) *BackupState {
	absLocal, err := filepath.Abs(strings.TrimSpace(task.LocalPath))
	if err != nil {
		return nil
	}
	_, primaryAddr, _, err := ResolveBackupTarget(cfg, task.Target)
	if err != nil {
		primaryAddr = strings.TrimSpace(task.Target)
	}
	p := backupStatePath(stateDir, task.Name, absLocal, primaryAddr)
	if _, err := os.Stat(p); err != nil {
		return nil
	}
	return loadBackupState(p)
}

type scannedBackupFile struct {
	absPath     string
	relSlash    string
	size        int64
	modTimeSec  int64
	fastHash    string
	forceUpload bool
}

func openLocalBackupFile(abs string) func(int64) (io.ReadCloser, error) {
	return func(offset int64) (io.ReadCloser, error) {
		f, err := os.Open(abs)
		if err != nil {
			return nil, err
		}
		if offset > 0 {
			if _, err := f.Seek(offset, io.SeekStart); err != nil {
				_ = f.Close()
				return nil, err
			}
		}
		return f, nil
	}
}

// RunBackup executes one incremental one-way backup run (append-only; local deletions
// are never propagated to the remote). It performs stat-only filtered scanning against
// the local state index, checks FastFileHash when mtime changed with identical size,
// uploads changed files in batches over Strategy B Drop, and updates the local state
// atomically as files complete.
func RunBackup(ctx context.Context, cfg *config.Config, opts BackupRunOptions) (BackupRunSummary, error) {
	if cfg == nil {
		return BackupRunSummary{}, errors.New("config must not be nil")
	}
	task := opts.Task
	taskName, err := drop.SanitizeBackupTask(task.Name)
	if err != nil {
		return BackupRunSummary{}, err
	}
	conflictMode, err := drop.NormalizeConflictMode(task.ConflictMode)
	if err != nil {
		return BackupRunSummary{}, err
	}
	maxVersions := task.MaxVersions
	if maxVersions == 0 {
		maxVersions = drop.DefaultBackupMaxVersions
	}

	absLocal, err := filepath.Abs(strings.TrimSpace(task.LocalPath))
	if err != nil {
		return BackupRunSummary{}, err
	}
	rootInfo, err := os.Stat(absLocal)
	if err != nil {
		return BackupRunSummary{}, fmt.Errorf("backup source %q: %w", absLocal, err)
	}

	route, primaryAddr, label, err := ResolveBackupTarget(cfg, task.Target)
	if err != nil {
		return BackupRunSummary{}, err
	}

	summary := BackupRunSummary{
		TaskName:     taskName,
		LocalPath:    absLocal,
		Target:       label,
		ConflictMode: conflictMode,
		MaxVersions:  maxVersions,
	}

	startAll := time.Now()
	stateFile := backupStatePath(opts.StateDir, taskName, absLocal, primaryAddr)
	state := loadBackupState(stateFile)
	state.TaskName = taskName
	state.LocalPath = absLocal
	state.Target = primaryAddr
	stateDirty := false

	// 1. Fast stat-only scan with directory pruning via syncer.BuildFilter.
	scanStart := time.Now()
	var candidates []scannedBackupFile
	considerFile := func(abs, relSlash string, info fs.FileInfo) error {
		summary.Scanned++
		sz := info.Size()
		mt := info.ModTime().Unix()

		if rec, ok := state.Files[relSlash]; ok {
			if !opts.FullCheck {
				if rec.Size == sz && rec.ModTimeSec == mt {
					summary.SkippedLocal++
					return nil
				}
				if rec.Size == sz && rec.ModTimeSec != mt {
					fh, ferr := FastFileHash(abs, sz)
					if ferr == nil && rec.FastHash != "" && fh == rec.FastHash {
						rec.ModTimeSec = mt
						state.Files[relSlash] = rec
						stateDirty = true
						summary.SkippedLocal++
						return nil
					}
					candidates = append(candidates, scannedBackupFile{
						absPath:     abs,
						relSlash:    relSlash,
						size:        sz,
						modTimeSec:  mt,
						fastHash:    fh,
						forceUpload: true,
					})
					return nil
				}
			} else if rec.Size == sz && rec.FastHash != "" {
				if fh, ferr := FastFileHash(abs, sz); ferr == nil && fh != rec.FastHash {
					candidates = append(candidates, scannedBackupFile{
						absPath:     abs,
						relSlash:    relSlash,
						size:        sz,
						modTimeSec:  mt,
						fastHash:    fh,
						forceUpload: true,
					})
					return nil
				}
			}
		}
		candidates = append(candidates, scannedBackupFile{
			absPath:    abs,
			relSlash:   relSlash,
			size:       sz,
			modTimeSec: mt,
		})
		return nil
	}

	if !rootInfo.IsDir() {
		if err := considerFile(absLocal, filepath.Base(absLocal), rootInfo); err != nil {
			return summary, err
		}
	} else {
		flt, err := syncer.BuildFilter(absLocal, task.IgnoreGit, task.ExtraIgnores)
		if err != nil {
			return summary, err
		}
		incDir := flt.IncludeDirectory(ctx, nil)
		err = filepath.WalkDir(absLocal, func(wp string, d fs.DirEntry, werr error) error {
			if werr != nil {
				return werr
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			if wp == absLocal {
				return nil
			}
			rel, err := filepath.Rel(absLocal, wp)
			if err != nil {
				return err
			}
			relSlash := filepath.ToSlash(rel)
			if d.IsDir() {
				if relSlash == drop.BackupVersionsDir || strings.HasPrefix(relSlash, drop.BackupVersionsDir+"/") {
					return fs.SkipDir
				}
				if ok, _ := incDir(relSlash); !ok {
					return fs.SkipDir
				}
				return nil
			}
			if !d.Type().IsRegular() {
				return nil
			}
			if !flt.IncludeRemote(relSlash) {
				return nil
			}
			info, err := d.Info()
			if err != nil {
				return err
			}
			return considerFile(wp, relSlash, info)
		})
		if err != nil {
			return summary, err
		}
	}
	summary.ScanMs = time.Since(scanStart).Milliseconds()

	if len(candidates) == 0 {
		summary.ElapsedMs = time.Since(startAll).Milliseconds()
		state.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
		state.LastScanned = summary.Scanned
		state.LastUploaded = 0
		state.LastSkipped = summary.SkippedLocal
		state.LastBytesSent = 0
		state.LastElapsedMs = summary.ElapsedMs
		if stateDirty || len(state.Files) > 0 {
			_ = saveBackupState(stateFile, state)
		}
		return summary, nil
	}

	// 2. Upload changed candidates in bounded batches over Strategy B Drop.
	var (
		stateMu       sync.Mutex
		uploadedCount int
		skippedRemote int
		bytesSent     int64
		lastOutcome   droptransport.PeerCheckOutcome
	)
	recordItem := func(f scannedBackupFile) {
		fh := f.fastHash
		if fh == "" {
			if computed, err := FastFileHash(f.absPath, f.size); err == nil {
				fh = computed
			}
		}
		stateMu.Lock()
		state.Files[f.relSlash] = BackupFileRecord{
			Size:       f.size,
			ModTimeSec: f.modTimeSec,
			FastHash:   fh,
		}
		stateDirty = true
		stateMu.Unlock()
	}

	defer func() {
		stateMu.Lock()
		defer stateMu.Unlock()
		if stateDirty {
			state.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
			state.LastScanned = summary.Scanned
			state.LastUploaded = uploadedCount
			state.LastSkipped = summary.SkippedLocal + skippedRemote
			state.LastBytesSent = bytesSent
			state.LastRoute = lastOutcome.FormatLogSummary()
			state.LastElapsedMs = time.Since(startAll).Milliseconds()
			_ = saveBackupState(stateFile, state)
		}
	}()

	targetURL := route.TailcatAddr
	if targetURL == "" {
		targetURL = route.LANAddr
	}
	selfAnn := BuildSelfDropAnnounce(cfg)
	totalCandidates := len(candidates)

	for start := 0; start < totalCandidates; start += backupBatchSize {
		end := min(start+backupBatchSize, totalCandidates)
		batch := candidates[start:end]
		batchBase := start
		byRel := make(map[string]scannedBackupFile, len(batch))
		sources := make([]drop.SendSource, 0, len(batch))
		for _, f := range batch {
			byRel[f.relSlash] = f
			sources = append(sources, drop.SendSource{
				RelPath:     f.relSlash,
				Size:        f.size,
				ModTimeSec:  f.modTimeSec,
				ForceUpload: f.forceUpload,
				Open:        openLocalBackupFile(f.absPath),
			})
		}

		var progressCb func(drop.TransferProgress)
		if opts.OnProgress != nil {
			progressCb = func(p drop.TransferProgress) {
				if totalCandidates > len(batch) {
					p.FileCount = totalCandidates
					p.FileIndex = min(batchBase+p.FileIndex, totalCandidates)
					p.Percent = min(max((float64(batchBase)+float64(len(batch))*p.Percent)/float64(totalCandidates), 0), 1)
				}
				opts.OnProgress(p)
			}
		}

		err := droptransport.SendFiles(ctx, droptransport.SendFilesOptions{
			KeyFile:      cfg.Server.KeyFile,
			DeviceName:   cfg.DeviceName,
			TargetURL:    targetURL,
			NodeKey:      route.NodeKey,
			LANAddr:      route.LANAddr,
			TailcatAddr:  route.TailcatAddr,
			PairToken:    route.PairToken,
			DERPNodes:    route.DERPNodes,
			Self:         selfAnn,
			PeerName:     label,
			Sources:      sources,
			Pause:        opts.Pause,
			BackupTask:   taskName,
			ConflictMode: conflictMode,
			MaxVersions:  maxVersions,
			SkipSameSize: opts.FullCheck && conflictMode == drop.ConflictSkip,
			OnProgress:   progressCb,
			OnRouteResolved: func(out droptransport.PeerCheckOutcome) {
				stateMu.Lock()
				lastOutcome = out
				stateMu.Unlock()
				if opts.OnRoute != nil {
					opts.OnRoute(out)
				}
			},
			OnSkipped: func(relPaths []string) {
				for _, rp := range relPaths {
					if f, ok := byRel[rp]; ok {
						recordItem(f)
						stateMu.Lock()
						skippedRemote++
						stateMu.Unlock()
					}
				}
			},
			OnFileDone: func(relPath string) {
				if f, ok := byRel[relPath]; ok {
					recordItem(f)
					stateMu.Lock()
					uploadedCount++
					bytesSent += f.size
					stateMu.Unlock()
				}
			},
		})
		if err != nil {
			stateMu.Lock()
			summary.Uploaded = uploadedCount
			summary.SkippedRemote = skippedRemote
			summary.BytesSent = bytesSent
			summary.RouteKind = lastOutcome.RouteKind
			summary.ConnSummary = lastOutcome.ConnSummary
			summary.ElapsedMs = time.Since(startAll).Milliseconds()
			stateMu.Unlock()
			return summary, err
		}
		// Persist progress after each batch so large initial backups are crash-safe.
		stateMu.Lock()
		if stateDirty {
			state.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
			_ = saveBackupState(stateFile, state)
		}
		stateMu.Unlock()
	}

	stateMu.Lock()
	summary.Uploaded = uploadedCount
	summary.SkippedRemote = skippedRemote
	summary.BytesSent = bytesSent
	summary.RouteKind = lastOutcome.RouteKind
	summary.ConnSummary = lastOutcome.ConnSummary
	summary.ElapsedMs = time.Since(startAll).Milliseconds()
	stateMu.Unlock()
	return summary, nil
}

func buildBackupControlOpts(cfg *config.Config, rawTarget string, outPtr *droptransport.PeerCheckOutcome) (droptransport.BackupControlOptions, error) {
	route, _, _, err := ResolveBackupTarget(cfg, rawTarget)
	if err != nil {
		return droptransport.BackupControlOptions{}, err
	}
	targetURL := route.TailcatAddr
	if targetURL == "" {
		targetURL = route.LANAddr
	}
	return droptransport.BackupControlOptions{
		KeyFile:     cfg.Server.KeyFile,
		TargetURL:   targetURL,
		NodeKey:     route.NodeKey,
		LANAddr:     route.LANAddr,
		TailcatAddr: route.TailcatAddr,
		PairToken:   route.PairToken,
		DERPNodes:   route.DERPNodes,
		Self:        BuildSelfDropAnnounce(cfg),
		OnRouteResolved: func(out droptransport.PeerCheckOutcome) {
			if outPtr != nil {
				*outPtr = out
			}
		},
	}, nil
}

// ListBackupVersions queries archived versions of taskName on rawTarget via Strategy B.
func ListBackupVersions(ctx context.Context, cfg *config.Config, rawTarget, taskName string) (drop.BackupVersionsResponse, droptransport.PeerCheckOutcome, error) {
	var outcome droptransport.PeerCheckOutcome
	opts, err := buildBackupControlOpts(cfg, rawTarget, &outcome)
	if err != nil {
		return drop.BackupVersionsResponse{}, droptransport.PeerCheckOutcome{}, err
	}
	res, err := droptransport.ListBackupVersions(ctx, opts, taskName)
	return res, outcome, err
}

// PruneBackupVersions removes archived versions of req.Task on rawTarget via Strategy B.
func PruneBackupVersions(ctx context.Context, cfg *config.Config, rawTarget string, req drop.BackupPruneRequest) (drop.BackupPruneResponse, droptransport.PeerCheckOutcome, error) {
	var outcome droptransport.PeerCheckOutcome
	opts, err := buildBackupControlOpts(cfg, rawTarget, &outcome)
	if err != nil {
		return drop.BackupPruneResponse{}, droptransport.PeerCheckOutcome{}, err
	}
	res, err := droptransport.PruneBackupVersions(ctx, opts, req)
	return res, outcome, err
}

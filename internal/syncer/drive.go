package syncer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/drift/drift/internal/fsutil"
	"github.com/drift/drift/internal/syncrpc"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/filter"
	"github.com/rclone/rclone/fs/operations"
	"github.com/rclone/rclone/fs/walk"
	"golang.org/x/sync/errgroup"
)

const (
	DriveStateRelPath       = ".drift/state.json"
	legacyDriveStateRelPath = ".agsync/state.json"

	DefaultMaxDeleteRatio    = 0.30
	DefaultMaxDeleteCount    = 50
	minRatioDeleteGuardCount = 10
)

// ErrRemoteRootMissing is returned when the remote project root directory does
// not exist while local DriveState already tracks previously synced files.
var ErrRemoteRootMissing = errors.New("remote project directory does not exist while local sync state is non-empty; aborting to prevent mass local deletion")

// MassDeleteError is returned when a single DriveSync pass would delete more
// files than the configured safety threshold (e.g. an unmounted/emptied remote).
type MassDeleteError struct {
	Side          string // "local" or "remote"
	DeleteCount   int
	BaselineCount int
	Ratio         float64
	MaxRatio      float64
	MaxCount      int
}

func (e *MassDeleteError) Error() string {
	return fmt.Sprintf(
		"mass delete protection triggered (%s): refusing to delete %d of %d tracked files (%.1f%%; limit: >%d or >%.0f%% with >%d files); check remote mount/directory or re-run with --force",
		e.Side, e.DeleteCount, e.BaselineCount, e.Ratio*100, e.MaxCount, e.MaxRatio*100, minRatioDeleteGuardCount,
	)
}

type FileSig struct {
	Size       int64 `json:"size"`
	ModTimeSec int64 `json:"mod_time_sec"`
}

type DriveState struct {
	Files     map[string]FileSig `json:"files"`
	UpdatedAt string             `json:"updated_at"`
}

type DriveSummary struct {
	Uploaded   int
	Downloaded int
	DeletedLoc int
	DeletedRem int
	Conflicts  []string
}

func LoadDriveState(localRoot string) (*DriveState, error) {
	p := filepath.Join(localRoot, DriveStateRelPath)
	b, err := os.ReadFile(p)
	if errors.Is(err, os.ErrNotExist) {
		b, err = os.ReadFile(filepath.Join(localRoot, legacyDriveStateRelPath))
		if errors.Is(err, os.ErrNotExist) {
			return &DriveState{Files: map[string]FileSig{}}, nil
		}
	}
	if err != nil {
		return nil, err
	}
	var st DriveState
	if err := json.Unmarshal(b, &st); err != nil {
		return nil, fmt.Errorf("parse drive state: %w", err)
	}
	if st.Files == nil {
		st.Files = map[string]FileSig{}
	}
	return &st, nil
}

func SaveDriveState(localRoot string, st *DriveState) error {
	p := filepath.Join(localRoot, DriveStateRelPath)
	st.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
	return fsutil.WriteJSONAtomic(p, st, 0o644)
}

func snapshotFs(ctx context.Context, f fs.Fs) (map[string]fs.Object, bool, error) {
	res := make(map[string]fs.Object)
	err := walk.ListR(ctx, f, "", false, -1, walk.ListObjects, func(entries fs.DirEntries) error {
		for _, e := range entries {
			if obj, ok := e.(fs.Object); ok {
				res[obj.Remote()] = obj
			}
		}
		return nil
	})
	if errors.Is(err, fs.ErrorDirNotFound) {
		return res, true, nil
	}
	return res, false, err
}

func pathInUnknownDirs(rel string, unknownDirs []string) bool {
	for _, dir := range unknownDirs {
		d := strings.Trim(dir, "/")
		if d == "" || d == "." {
			return true
		}
		if rel == d || strings.HasPrefix(rel, d+"/") {
			return true
		}
	}
	return false
}

func sigOf(ctx context.Context, obj fs.Object) FileSig {
	return FileSig{
		Size:       obj.Size(),
		ModTimeSec: obj.ModTime(ctx).UTC().Unix(),
	}
}

func backupLocalFile(localRoot, trashDir, rel string) error {
	src := filepath.Join(localRoot, filepath.FromSlash(rel))
	if _, err := os.Stat(src); errors.Is(err, os.ErrNotExist) {
		return nil
	}
	dst := filepath.Join(trashDir, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.Create(dst)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		_ = os.Remove(dst)
		return err
	}
	if err := out.Close(); err != nil {
		_ = os.Remove(dst)
		return err
	}
	return nil
}

func conflictName(rel, device string, ts time.Time) string {
	ext := filepath.Ext(rel)
	stem := strings.TrimSuffix(rel, ext)
	safeDev := strings.NewReplacer(" ", "-", "/", "-", "\\", "-", ":", "-").Replace(device)
	if safeDev == "" {
		safeDev = "device"
	}
	return fmt.Sprintf("%s.conflict-%s-%s%s", stem, safeDev, ts.UTC().Format("20060102-150405"), ext)
}

func uniqueConflictName(rel, device string, ts time.Time, occupied func(string) bool) string {
	base := conflictName(rel, device, ts)
	if !occupied(base) {
		return base
	}
	ext := filepath.Ext(base)
	stem := strings.TrimSuffix(base, ext)
	for i := 1; i < 1000; i++ {
		cand := fmt.Sprintf("%s-%d%s", stem, i, ext)
		if !occupied(cand) {
			return cand
		}
	}
	return fmt.Sprintf("%s-%d%s", stem, ts.UnixNano(), ext)
}

type driveTaskKind uint8

const (
	driveTaskUpload driveTaskKind = iota
	driveTaskDownload
	driveTaskDeleteLocal
	driveTaskDeleteRemote
	driveTaskConflict
)

// osRename is a package-level hook for os.Rename so tests can simulate
// Windows file-in-use rename failures deterministically.
var osRename = os.Rename

type driveTask struct {
	kind        driveTaskKind
	rel         string
	locObj      fs.Object
	remObj      fs.Object
	locSig      FileSig
	remSig      FileSig
	remVer      string
	inRem       bool
	hasLocal    bool
	conflictRel string
}

func DriveSync(ctx context.Context, opts SyncOptions) (*DriveSummary, error) {
	tStart := time.Now()
	sctx, ci, lfs, stats, stopStats, err := prepareSync(ctx, opts)
	if err != nil {
		return nil, err
	}
	defer stopStats()

	metrics := SyncMetrics{
		Action:      "drive",
		Project:     opts.ProjectName,
		ConnSummary: opts.ConnSummary,
		Retries:     opts.ConnectRetries,
	}
	var (
		mu        sync.Mutex
		xferBytes int64
	)
	defer func() {
		if opts.OnMetrics != nil {
			mu.Lock()
			xb := xferBytes
			mu.Unlock()
			if stats != nil {
				if sb := stats.GetBytes(); sb > xb {
					xb = sb
				}
				metrics.Errors = stats.GetErrors()
				if stats.HadRetryError() {
					metrics.Retries += max(int(metrics.Errors), 1)
				}
			}
			metrics.BytesTransferred = xb
			metrics.finalize(time.Since(tStart))
			opts.OnMetrics(metrics)
		}
	}()

	var (
		remoteFsMu   sync.Mutex
		remoteFsInst = opts.RemoteFs
	)
	ensureRemoteFs := func(rctx context.Context) (fs.Fs, error) {
		remoteFsMu.Lock()
		defer remoteFsMu.Unlock()
		if remoteFsInst != nil {
			return remoteFsInst, nil
		}
		if opts.OpenRemoteFs == nil {
			return nil, errors.New("remote fs must not be nil")
		}
		rfs, err := opts.OpenRemoteFs(rctx)
		if err != nil {
			return nil, err
		}
		remoteFsInst = rfs
		return remoteFsInst, nil
	}

	// Phase 1: Scan (load state + concurrent local & remote directory listing).
	scanStart := time.Now()
	state, err := LoadDriveState(opts.LocalDir)
	if err != nil {
		metrics.Stages.Scan = time.Since(scanStart)
		return nil, err
	}
	var (
		locMap           map[string]fs.Object
		remObjMap        map[string]fs.Object
		remSigMap        map[string]FileSig
		remVerMap        map[string]string
		remoteDirMissing bool
		unknownDirs      []string
		remoteScanSource = "snapshot_fs"
	)
	flt := filter.GetConfig(sctx)
	scanGroup, scanCtx := errgroup.WithContext(sctx)
	scanGroup.Go(func() error {
		var lerr error
		locMap, _, lerr = snapshotFs(scanCtx, lfs)
		return lerr
	})
	scanGroup.Go(func() error {
		if opts.SyncRPC != nil && opts.SyncRPC.SupportsManifest(scanCtx) {
			mres, merr := opts.SyncRPC.FetchManifest(scanCtx, opts.RemoteSubpath)
			if merr == nil {
				remoteScanSource = "manifest"
				remoteDirMissing = mres.DirMissing
				unknownDirs = mres.UnknownDirs
				remSigMap = make(map[string]FileSig, len(mres.Files))
				remVerMap = make(map[string]string, len(mres.Files))
				for _, entry := range mres.Files {
					if flt != nil && !flt.Include(entry.Rel, entry.Size, time.Unix(entry.ModTime, 0).UTC(), nil) {
						continue
					}
					remSigMap[entry.Rel] = FileSig{
						Size:       entry.Size,
						ModTimeSec: entry.ModTime,
					}
					if entry.Ver != "" {
						remVerMap[entry.Rel] = entry.Ver
					}
				}
				return nil
			}
			// Manifest RPC failed (disconnect, truncated stream, scan error, etc.) -> fall back to snapshotFs.
			if scanCtx.Err() != nil {
				return scanCtx.Err()
			}
		}
		rfs, rerr := ensureRemoteFs(scanCtx)
		if rerr != nil {
			return rerr
		}
		remObjMap, remoteDirMissing, rerr = snapshotFs(scanCtx, rfs)
		if rerr != nil {
			return rerr
		}
		remSigMap = make(map[string]FileSig, len(remObjMap))
		for k, obj := range remObjMap {
			remSigMap[k] = sigOf(scanCtx, obj)
		}
		return nil
	})
	if err := scanGroup.Wait(); err != nil {
		metrics.Stages.Scan = time.Since(scanStart)
		return nil, err
	}
	metrics.RemoteScanSource = remoteScanSource
	metrics.Stages.Scan = time.Since(scanStart)
	metrics.FilesScanned = int64(len(locMap) + len(remSigMap))

	// Guard: if remote project root vanished while we already have synced state,
	// abort instead of treating every tracked file as remotely deleted.
	if remoteDirMissing && len(state.Files) > 0 && !opts.Force {
		return nil, ErrRemoteRootMissing
	}

	// Phase 2: Compare & plan (serial, deterministic, guarantees unique paths & reserved conflict names).
	compareStart := time.Now()
	keySet := make(map[string]struct{}, len(state.Files)+len(locMap)+len(remSigMap))
	for k := range state.Files {
		keySet[k] = struct{}{}
	}
	for k := range locMap {
		keySet[k] = struct{}{}
	}
	for k := range remSigMap {
		keySet[k] = struct{}{}
	}
	keys := make([]string, 0, len(keySet))
	for k := range keySet {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	metrics.FilesCompared = int64(len(keys))

	// Start from a clone of previous state so partial progress can be persisted if a mid-sync error occurs.
	nextFiles := maps.Clone(state.Files)
	if nextFiles == nil {
		nextFiles = map[string]FileSig{}
	}
	summary := &DriveSummary{}
	stateDirty := false

	reservedConflictNames := make(map[string]struct{})
	var (
		deleteTasks []driveTask
		copyTasks   []driveTask
		delLocCount int
		delRemCount int
	)
	conflictTs := time.Now()

	for _, rel := range keys {
		baseSig, inBase := state.Files[rel]
		locObj, inLoc := locMap[rel]
		remSig, inRem := remSigMap[rel]
		var remObj fs.Object
		if remObjMap != nil {
			remObj = remObjMap[rel]
		}

		// Defensive guard: never interpret a file inside an unknown/unreadable remote directory as deleted.
		if !inRem && len(unknownDirs) > 0 && pathInUnknownDirs(rel, unknownDirs) {
			continue
		}

		var locSig FileSig
		if inLoc {
			locSig = sigOf(sctx, locObj)
		}

		locChanged := (inLoc != inBase) || (inLoc && locSig != baseSig)
		remChanged := (inRem != inBase) || (inRem && remSig != baseSig)

		switch {
		case !locChanged && !remChanged:
			if inLoc {
				nextFiles[rel] = locSig
			} else {
				delete(nextFiles, rel)
			}

		case locChanged && !remChanged:
			if inLoc {
				copyTasks = append(copyTasks, driveTask{
					kind:   driveTaskUpload,
					rel:    rel,
					locObj: locObj,
					locSig: locSig,
					remVer: remVerMap[rel],
					inRem:  inRem,
				})
			} else if inRem {
				deleteTasks = append(deleteTasks, driveTask{
					kind:   driveTaskDeleteRemote,
					rel:    rel,
					remObj: remObj,
					remVer: remVerMap[rel],
				})
				delRemCount++
			} else {
				delete(nextFiles, rel)
			}

		case !locChanged && remChanged:
			if inRem {
				copyTasks = append(copyTasks, driveTask{
					kind:     driveTaskDownload,
					rel:      rel,
					remObj:   remObj,
					locSig:   locSig,
					remSig:   remSig,
					remVer:   remVerMap[rel],
					inRem:    true,
					hasLocal: inLoc,
				})
			} else if inLoc {
				deleteTasks = append(deleteTasks, driveTask{
					kind:   driveTaskDeleteLocal,
					rel:    rel,
					locObj: locObj,
				})
				delLocCount++
			} else {
				delete(nextFiles, rel)
			}

		default:
			if inLoc && inRem && locSig == remSig {
				nextFiles[rel] = locSig
				continue
			}
			if !inLoc && !inRem {
				delete(nextFiles, rel)
				continue
			}
			if inLoc && !inRem {
				copyTasks = append(copyTasks, driveTask{
					kind:   driveTaskUpload,
					rel:    rel,
					locObj: locObj,
					locSig: locSig,
					inRem:  false,
				})
				continue
			}
			if !inLoc && inRem {
				copyTasks = append(copyTasks, driveTask{
					kind:     driveTaskDownload,
					rel:      rel,
					remObj:   remObj,
					remSig:   remSig,
					remVer:   remVerMap[rel],
					inRem:    true,
					hasLocal: false,
				})
				continue
			}

			cRel := uniqueConflictName(rel, opts.DeviceName, conflictTs, func(cand string) bool {
				_, existsLoc := locMap[cand]
				_, existsRem := remSigMap[cand]
				_, existsNext := nextFiles[cand]
				_, existsRes := reservedConflictNames[cand]
				return existsLoc || existsRem || existsNext || existsRes
			})
			reservedConflictNames[cRel] = struct{}{}
			copyTasks = append(copyTasks, driveTask{
				kind:        driveTaskConflict,
				rel:         rel,
				locObj:      locObj,
				remObj:      remObj,
				locSig:      locSig,
				remSig:      remSig,
				hasLocal:    true,
				conflictRel: cRel,
			})
		}
	}
	metrics.Stages.Compare = time.Since(compareStart)

	// Guard: mass-delete protection (applies identically to both manifest and snapshotFs paths).
	// Triggers when: delCount > maxCount OR (ratio > maxRatio AND delCount > 10).
	if !opts.Force && len(state.Files) > 0 {
		maxRatio := opts.MaxDeleteRatio
		if maxRatio == 0 {
			maxRatio = DefaultMaxDeleteRatio
		}
		maxCount := opts.MaxDeleteCount
		if maxCount == 0 {
			maxCount = DefaultMaxDeleteCount
		}
		baseCount := len(state.Files)
		exceeds := func(del int) bool {
			if maxCount > 0 && del > maxCount {
				return true
			}
			if maxRatio > 0 && del > minRatioDeleteGuardCount && float64(del)/float64(baseCount) > maxRatio {
				return true
			}
			return false
		}
		if exceeds(delLocCount) {
			return nil, &MassDeleteError{
				Side:          "local",
				DeleteCount:   delLocCount,
				BaselineCount: baseCount,
				Ratio:         float64(delLocCount) / float64(baseCount),
				MaxRatio:      maxRatio,
				MaxCount:      maxCount,
			}
		}
		if exceeds(delRemCount) {
			return nil, &MassDeleteError{
				Side:          "remote",
				DeleteCount:   delRemCount,
				BaselineCount: baseCount,
				Ratio:         float64(delRemCount) / float64(baseCount),
				MaxRatio:      maxRatio,
				MaxCount:      maxCount,
			}
		}
	}

	var (
		trashOnce sync.Once
		trashDir  string
	)
	backupLocal := func(rel string) {
		trashOnce.Do(func() {
			if dir, err := LocalTrashDir(opts.ProjectName); err == nil {
				trashDir = dir
			}
		})
		if trashDir == "" {
			return
		}
		_ = backupLocalFile(opts.LocalDir, trashDir, rel)
	}

	resolveRemoteObj := func(tctx context.Context, task driveTask) (fs.Object, error) {
		if task.remObj != nil {
			return task.remObj, nil
		}
		rfs, err := ensureRemoteFs(tctx)
		if err != nil {
			return nil, err
		}
		return rfs.NewObject(tctx, task.rel)
	}

	executeTask := func(tctx context.Context, task driveTask) error {
		if err := tctx.Err(); err != nil {
			return err
		}
		switch task.kind {
		case driveTaskUpload:
			rfs, err := ensureRemoteFs(tctx)
			if err != nil {
				return err
			}
			obj, err := operations.Copy(tctx, rfs, nil, task.rel, task.locObj)
			if err != nil {
				return err
			}
			sig := task.locSig
			if obj != nil {
				sig = sigOf(tctx, obj)
			}
			mu.Lock()
			nextFiles[task.rel] = sig
			summary.Uploaded++
			metrics.FilesTransferred++
			if task.locObj != nil && task.locObj.Size() > 0 {
				xferBytes += task.locObj.Size()
			}
			stateDirty = true
			mu.Unlock()
			return nil

		case driveTaskDownload:
			remObj, err := resolveRemoteObj(tctx, task)
			if err != nil {
				return err
			}
			if task.hasLocal {
				backupLocal(task.rel)
			}
			obj, err := operations.Copy(tctx, lfs, nil, task.rel, remObj)
			if err != nil {
				return err
			}
			sig := task.remSig
			if obj != nil {
				sig = sigOf(tctx, obj)
			}
			mu.Lock()
			nextFiles[task.rel] = sig
			summary.Downloaded++
			metrics.FilesTransferred++
			if remObj != nil && remObj.Size() > 0 {
				xferBytes += remObj.Size()
			}
			stateDirty = true
			mu.Unlock()
			return nil

		case driveTaskDeleteRemote:
			remObj, err := resolveRemoteObj(tctx, task)
			if err != nil {
				if errors.Is(err, fs.ErrorObjectNotFound) {
					mu.Lock()
					delete(nextFiles, task.rel)
					stateDirty = true
					mu.Unlock()
					return nil
				}
				return err
			}
			if err := operations.DeleteFile(tctx, remObj); err != nil {
				return err
			}
			mu.Lock()
			delete(nextFiles, task.rel)
			summary.DeletedRem++
			metrics.FilesDeleted++
			stateDirty = true
			mu.Unlock()
			return nil

		case driveTaskDeleteLocal:
			backupLocal(task.rel)
			if err := operations.DeleteFile(tctx, task.locObj); err != nil {
				return err
			}
			mu.Lock()
			delete(nextFiles, task.rel)
			summary.DeletedLoc++
			metrics.FilesDeleted++
			stateDirty = true
			mu.Unlock()
			return nil

		case driveTaskConflict:
			rfs, err := ensureRemoteFs(tctx)
			if err != nil {
				return err
			}
			remObj, err := resolveRemoteObj(tctx, task)
			if err != nil {
				return err
			}
			// Keep the 3 conflict steps strictly sequential for this path:
			// 1) Save local copy as conflictRel locally
			// 2) Upload conflictRel to remote
			// 3) Backup & overwrite local rel with remote version
			cLoc, err := operations.Copy(tctx, lfs, nil, task.conflictRel, task.locObj)
			if err != nil {
				return err
			}
			cRem, err := operations.Copy(tctx, rfs, nil, task.conflictRel, cLoc)
			if err != nil {
				return err
			}
			cSig := task.locSig
			if cRem != nil {
				cSig = sigOf(tctx, cRem)
			} else if cLoc != nil {
				cSig = sigOf(tctx, cLoc)
			}
			mu.Lock()
			nextFiles[task.conflictRel] = cSig
			metrics.FilesTransferred += 2
			if task.locObj != nil && task.locObj.Size() > 0 {
				xferBytes += task.locObj.Size() * 2
			}
			stateDirty = true
			mu.Unlock()

			backupLocal(task.rel)
			obj, err := operations.Copy(tctx, lfs, nil, task.rel, remObj)
			if err != nil {
				return err
			}
			sig := task.remSig
			if obj != nil {
				sig = sigOf(tctx, obj)
			}
			mu.Lock()
			nextFiles[task.rel] = sig
			summary.Downloaded++
			summary.Conflicts = append(summary.Conflicts, task.conflictRel)
			metrics.FilesTransferred++
			if remObj != nil && remObj.Size() > 0 {
				xferBytes += remObj.Size()
			}
			stateDirty = true
			mu.Unlock()
			return nil
		default:
			return nil
		}
	}

	maxConc := ci.Transfers
	if maxConc <= 0 {
		maxConc = DefaultTransfers
	}

	runBatch := func(tasks []driveTask) error {
		if len(tasks) == 0 {
			return nil
		}
		sem := make(chan struct{}, maxConc)
		g, gctx := errgroup.WithContext(sctx)
		for _, task := range tasks {
			task := task
			select {
			case sem <- struct{}{}:
			case <-gctx.Done():
				return g.Wait()
			}
			g.Go(func() error {
				defer func() { <-sem }()
				return executeTask(gctx, task)
			})
		}
		return g.Wait()
	}

	persistPartialOnErr := func(syncErr error) (*DriveSummary, error) {
		if stateDirty {
			c0 := time.Now()
			_ = SaveDriveState(opts.LocalDir, &DriveState{Files: nextFiles})
			metrics.Stages.Commit += time.Since(c0)
		}
		return nil, syncErr
	}

	// Phase 3: Transfer (bounded concurrency via errgroup + semaphore).
	// Mass-delete protection has already run above before any delete executes.
	// Execute deletes before copies so file<->directory path replacements stay safe.
	transferStart := time.Now()
	if len(deleteTasks) > 0 || len(copyTasks) > 0 {
		// Split deleteTasks into remote deletes (eligible for batch-delete) and local deletes.
		var (
			remDeletes []driveTask
			locDeletes []driveTask
		)
		for _, dt := range deleteTasks {
			if dt.kind == driveTaskDeleteRemote {
				remDeletes = append(remDeletes, dt)
			} else {
				locDeletes = append(locDeletes, dt)
			}
		}

		// Execute remote deletes via batch-delete if supported; otherwise SFTP.
		if len(remDeletes) > 0 {
			if opts.SyncRPC != nil && opts.SyncRPC.SupportsBatchDelete(sctx) {
				if err := runBatchDeleteRPC(sctx, opts, remDeletes, &mu, nextFiles, summary, &metrics, &stateDirty); err != nil {
					metrics.Stages.Transfer = time.Since(transferStart)
					return persistPartialOnErr(err)
				}
			} else {
				if _, err := ensureRemoteFs(sctx); err != nil {
					metrics.Stages.Transfer = time.Since(transferStart)
					return persistPartialOnErr(err)
				}
				if err := runBatch(remDeletes); err != nil {
					metrics.Stages.Transfer = time.Since(transferStart)
					return persistPartialOnErr(err)
				}
			}
		}
		if len(locDeletes) > 0 {
			if err := runBatch(locDeletes); err != nil {
				metrics.Stages.Transfer = time.Since(transferStart)
				return persistPartialOnErr(err)
			}
		}

		// Partition copyTasks into small-file batch RPC tasks (<256 KiB) and SFTP tasks.
		var (
			smallUploads   []driveTask
			smallDownloads []driveTask
			sftpCopyTasks  []driveTask
		)
		canBatchPut := opts.SyncRPC != nil && opts.SyncRPC.SupportsBatchPut(sctx)
		canBatchGet := opts.SyncRPC != nil && opts.SyncRPC.SupportsBatchGet(sctx)
		for _, ct := range copyTasks {
			switch {
			case ct.kind == driveTaskUpload && canBatchPut && ct.locObj != nil && ct.locObj.Size() < syncrpc.DefaultBatchMaxFileBytes:
				smallUploads = append(smallUploads, ct)
			case ct.kind == driveTaskDownload && canBatchGet && ct.remSig.Size < syncrpc.DefaultBatchMaxFileBytes:
				smallDownloads = append(smallDownloads, ct)
			default:
				sftpCopyTasks = append(sftpCopyTasks, ct)
			}
		}

		if len(smallUploads) > 0 {
			if err := runBatchPutRPC(sctx, opts, smallUploads, &mu, nextFiles, summary, &metrics, &xferBytes, &stateDirty); err != nil {
				metrics.Stages.Transfer = time.Since(transferStart)
				return persistPartialOnErr(err)
			}
		}
		if len(smallDownloads) > 0 {
			if err := runBatchGetRPC(sctx, opts, smallDownloads, backupLocal, &mu, nextFiles, summary, &metrics, &xferBytes, &stateDirty); err != nil {
				metrics.Stages.Transfer = time.Since(transferStart)
				return persistPartialOnErr(err)
			}
		}
		if len(sftpCopyTasks) > 0 {
			if _, err := ensureRemoteFs(sctx); err != nil {
				metrics.Stages.Transfer = time.Since(transferStart)
				return persistPartialOnErr(err)
			}
			if err := runBatch(sftpCopyTasks); err != nil {
				metrics.Stages.Transfer = time.Since(transferStart)
				return persistPartialOnErr(err)
			}
		}
	}
	metrics.Stages.Transfer = time.Since(transferStart)
	slices.Sort(summary.Conflicts)

	// Phase 4: Commit DriveState atomically.
	commitStart := time.Now()
	if err := SaveDriveState(opts.LocalDir, &DriveState{Files: nextFiles}); err != nil {
		metrics.Stages.Commit += time.Since(commitStart)
		return nil, err
	}
	metrics.Stages.Commit += time.Since(commitStart)
	return summary, nil
}

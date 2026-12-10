package syncer

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/drift/drift/internal/syncrpc"
)

func localRandomTempPath(targetPath string) string {
	var b [6]byte
	_, _ = rand.Read(b[:])
	return filepath.Join(filepath.Dir(targetPath), syncrpc.TempFilePrefix+hex.EncodeToString(b[:]))
}

func runBatchDeleteRPC(
	ctx context.Context,
	opts SyncOptions,
	tasks []driveTask,
	mu *sync.Mutex,
	nextFiles map[string]FileSig,
	summary *DriveSummary,
	metrics *SyncMetrics,
	stateDirty *bool,
) error {
	for start := 0; start < len(tasks); start += syncrpc.DefaultBatchMaxCount {
		end := min(start+syncrpc.DefaultBatchMaxCount, len(tasks))
		chunk := tasks[start:end]
		items := make([]syncrpc.BatchDeleteItem, len(chunk))
		for i, t := range chunk {
			items[i] = syncrpc.BatchDeleteItem{
				Rel:         t.rel,
				ExpectedVer: t.remVer,
				Force:       opts.Force,
			}
		}
		resp, err := opts.SyncRPC.BatchDelete(ctx, opts.RemoteSubpath, items)
		if err != nil {
			return err
		}
		var firstErr error
		mu.Lock()
		for _, r := range resp.Results {
			switch r.Status {
			case syncrpc.BatchStatusOK, syncrpc.BatchStatusNotFound:
				delete(nextFiles, r.Rel)
				summary.DeletedRem++
				metrics.FilesDeleted++
				*stateDirty = true
			case syncrpc.BatchStatusConflict:
				// Remote was modified since scan: leave nextFiles untouched so the next
				// pass performs 3-way conflict handling instead of deleting newer data.
			default:
				if firstErr == nil {
					firstErr = fmt.Errorf("batch-delete %q: %s", r.Rel, r.Error)
				}
			}
		}
		mu.Unlock()
		if firstErr != nil {
			return firstErr
		}
	}
	return nil
}

func runBatchPutRPC(
	ctx context.Context,
	opts SyncOptions,
	tasks []driveTask,
	mu *sync.Mutex,
	nextFiles map[string]FileSig,
	summary *DriveSummary,
	metrics *SyncMetrics,
	xferBytes *int64,
	stateDirty *bool,
) error {
	i := 0
	for i < len(tasks) {
		var (
			items      []syncrpc.BatchPutItem
			batchBytes int64
		)
		for i < len(tasks) && len(items) < syncrpc.DefaultBatchMaxCount {
			t := tasks[i]
			sz := t.locSig.Size
			if len(items) > 0 && batchBytes+sz > syncrpc.DefaultBatchMaxBytes {
				break
			}
			items = append(items, syncrpc.BatchPutItem{
				Meta: syncrpc.BatchPutFileMeta{
					Rel:          t.rel,
					Size:         sz,
					ModTimeSec:   t.locSig.ModTimeSec,
					ExpectAbsent: !t.inRem,
					ExpectedVer:  t.remVer,
					Force:        opts.Force,
				},
				LocalPath: filepath.Join(opts.LocalDir, filepath.FromSlash(t.rel)),
			})
			batchBytes += sz
			i++
		}

		resp, err := opts.SyncRPC.BatchPut(ctx, opts.RemoteSubpath, items)
		if err != nil {
			return err
		}

		var firstErr error
		mu.Lock()
		if resp.FsyncMS > 0 {
			metrics.ServerFsync += time.Duration(resp.FsyncMS * float64(time.Millisecond))
		}
		for _, r := range resp.Results {
			switch r.Status {
			case syncrpc.BatchStatusOK:
				nextFiles[r.Rel] = FileSig{
					Size:       r.Size,
					ModTimeSec: r.ModTimeSec,
				}
				summary.Uploaded++
				metrics.FilesTransferred++
				*xferBytes += r.Size
				*stateDirty = true
			case syncrpc.BatchStatusConflict:
				// Do not advance DriveState for conflicted files; next pass will resolve
				// via 3-way conflict copy without losing either side's edits.
			default:
				if firstErr == nil {
					firstErr = fmt.Errorf("batch-put %q: %s", r.Rel, r.Error)
				}
			}
		}
		mu.Unlock()
		if firstErr != nil {
			return firstErr
		}
	}
	return nil
}

func runBatchGetRPC(
	ctx context.Context,
	opts SyncOptions,
	tasks []driveTask,
	backupLocal func(rel string),
	mu *sync.Mutex,
	nextFiles map[string]FileSig,
	summary *DriveSummary,
	metrics *SyncMetrics,
	xferBytes *int64,
	stateDirty *bool,
) error {
	taskByRel := make(map[string]driveTask, len(tasks))
	for _, t := range tasks {
		taskByRel[t.rel] = t
	}

	i := 0
	for i < len(tasks) {
		var (
			rels       []string
			batchBytes int64
		)
		for i < len(tasks) && len(rels) < syncrpc.DefaultBatchMaxCount {
			t := tasks[i]
			sz := t.remSig.Size
			if len(rels) > 0 && batchBytes+sz > syncrpc.DefaultBatchMaxBytes {
				break
			}
			rels = append(rels, t.rel)
			batchBytes += sz
			i++
		}

		var failedFiles []error
		err := opts.SyncRPC.BatchGet(ctx, opts.RemoteSubpath, rels, func(meta syncrpc.BatchGetFileMeta, r io.Reader) error {
			if meta.Status != syncrpc.BatchStatusOK {
				failedFiles = append(failedFiles, fmt.Errorf("batch-get %q: %s (%s)", meta.Rel, meta.Status, meta.Error))
				return nil
			}
			task, ok := taskByRel[meta.Rel]
			if !ok {
				return nil
			}
			dstPath := filepath.Join(opts.LocalDir, filepath.FromSlash(meta.Rel))
			if err := os.MkdirAll(filepath.Dir(dstPath), 0o755); err != nil {
				failedFiles = append(failedFiles, fmt.Errorf("mkdir for %q: %w", meta.Rel, err))
				return nil
			}

			tmpPath := localRandomTempPath(dstPath)
			tf, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0o644)
			if err != nil {
				failedFiles = append(failedFiles, fmt.Errorf("create temp for %q: %w", meta.Rel, err))
				return nil
			}
			written, copyErr := io.CopyN(tf, r, meta.Size)
			if copyErr != nil || written != meta.Size {
				_ = tf.Close()
				_ = os.Remove(tmpPath)
				if copyErr != nil {
					return fmt.Errorf("stream read %q: %w", meta.Rel, copyErr)
				}
				return fmt.Errorf("short read for %q: got %d want %d", meta.Rel, written, meta.Size)
			}
			if syncErr := tf.Sync(); syncErr != nil {
				_ = tf.Close()
				_ = os.Remove(tmpPath)
				failedFiles = append(failedFiles, fmt.Errorf("fsync temp %q: %w", meta.Rel, syncErr))
				return nil
			}
			if closeErr := tf.Close(); closeErr != nil {
				_ = os.Remove(tmpPath)
				failedFiles = append(failedFiles, fmt.Errorf("close temp %q: %w", meta.Rel, closeErr))
				return nil
			}
			if meta.ModTimeSec > 0 {
				mt := time.Unix(meta.ModTimeSec, 0).UTC()
				if chtErr := os.Chtimes(tmpPath, mt, mt); chtErr != nil {
					_ = os.Remove(tmpPath)
					failedFiles = append(failedFiles, fmt.Errorf("chtimes temp %q: %w", meta.Rel, chtErr))
					return nil
				}
			}

			// Guard against concurrent local edits between Scan and local atomic replace.
			curInfo, lerr := os.Lstat(dstPath)
			if task.hasLocal {
				if lerr == nil {
					curSig := FileSig{Size: curInfo.Size(), ModTimeSec: curInfo.ModTime().UTC().Unix()}
					if curSig != task.locSig {
						_ = os.Remove(tmpPath)
						// Skip overwriting locally edited file; next pass will resolve conflict.
						return nil
					}
					backupLocal(meta.Rel)
				}
			} else if lerr == nil {
				// File appeared locally since scan: skip overwriting; next pass will handle conflict.
				_ = os.Remove(tmpPath)
				return nil
			}

			// Atomic replace: on Windows if target is locked by another program, Rename fails.
			// Do NOT commit this file and do NOT abort the rest of the batch; next pass retries.
			if renErr := osRename(tmpPath, dstPath); renErr != nil {
				_ = os.Remove(tmpPath)
				failedFiles = append(failedFiles, fmt.Errorf("rename %q: %w", meta.Rel, renErr))
				return nil
			}

			// Commit the ACTUAL streamed size/mtime from BatchGetFileMeta (not stale manifest values).
			mu.Lock()
			nextFiles[meta.Rel] = FileSig{
				Size:       meta.Size,
				ModTimeSec: meta.ModTimeSec,
			}
			summary.Downloaded++
			metrics.FilesTransferred++
			*xferBytes += meta.Size
			*stateDirty = true
			mu.Unlock()
			return nil
		})
		if err != nil {
			return err
		}
		if len(failedFiles) > 0 {
			return errors.Join(failedFiles...)
		}
	}
	return nil
}

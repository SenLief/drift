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
	"time"

	"github.com/drift/drift/internal/fsutil"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/operations"
	"github.com/rclone/rclone/fs/walk"
)

const (
	DriveStateRelPath       = ".drift/state.json"
	legacyDriveStateRelPath = ".agsync/state.json"
)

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

func snapshotFs(ctx context.Context, f fs.Fs) (map[string]fs.Object, error) {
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
		return res, nil
	}
	return res, err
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

func DriveSync(ctx context.Context, opts SyncOptions) (*DriveSummary, error) {
	sctx, _, lfs, stopStats, err := prepareSync(ctx, opts)
	if err != nil {
		return nil, err
	}
	defer stopStats()

	state, err := LoadDriveState(opts.LocalDir)
	if err != nil {
		return nil, err
	}
	locMap, err := snapshotFs(sctx, lfs)
	if err != nil {
		return nil, err
	}
	remMap, err := snapshotFs(sctx, opts.RemoteFs)
	if err != nil {
		return nil, err
	}

	keySet := make(map[string]struct{}, len(state.Files)+len(locMap)+len(remMap))
	for k := range state.Files {
		keySet[k] = struct{}{}
	}
	for k := range locMap {
		keySet[k] = struct{}{}
	}
	for k := range remMap {
		keySet[k] = struct{}{}
	}
	keys := make([]string, 0, len(keySet))
	for k := range keySet {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	// Start from a clone of previous state so partial progress can be persisted if a mid-sync error occurs.
	nextFiles := maps.Clone(state.Files)
	if nextFiles == nil {
		nextFiles = map[string]FileSig{}
	}
	summary := &DriveSummary{}
	stateDirty := false

	var trashDir string
	backupLocal := func(rel string) {
		if trashDir == "" {
			dir, err := LocalTrashDir(opts.ProjectName)
			if err != nil {
				return
			}
			trashDir = dir
		}
		_ = backupLocalFile(opts.LocalDir, trashDir, rel)
	}

	upload := func(rel string, locObj fs.Object, fallbackSig FileSig) error {
		obj, err := operations.Copy(sctx, opts.RemoteFs, nil, rel, locObj)
		if err != nil {
			return err
		}
		if obj != nil {
			nextFiles[rel] = sigOf(sctx, obj)
		} else {
			nextFiles[rel] = fallbackSig
		}
		summary.Uploaded++
		stateDirty = true
		return nil
	}

	download := func(rel string, remObj fs.Object, fallbackSig FileSig, hasLocal bool) error {
		if hasLocal {
			backupLocal(rel)
		}
		obj, err := operations.Copy(sctx, lfs, nil, rel, remObj)
		if err != nil {
			return err
		}
		if obj != nil {
			nextFiles[rel] = sigOf(sctx, obj)
		} else {
			nextFiles[rel] = fallbackSig
		}
		summary.Downloaded++
		stateDirty = true
		return nil
	}

	persistPartialOnErr := func(syncErr error) (*DriveSummary, error) {
		if stateDirty {
			_ = SaveDriveState(opts.LocalDir, &DriveState{Files: nextFiles})
		}
		return nil, syncErr
	}

	for _, rel := range keys {
		if err := ctx.Err(); err != nil {
			return persistPartialOnErr(err)
		}

		baseSig, inBase := state.Files[rel]
		locObj, inLoc := locMap[rel]
		remObj, inRem := remMap[rel]

		var locSig, remSig FileSig
		if inLoc {
			locSig = sigOf(sctx, locObj)
		}
		if inRem {
			remSig = sigOf(sctx, remObj)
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
				if err := upload(rel, locObj, locSig); err != nil {
					return persistPartialOnErr(err)
				}
			} else if inRem {
				if err := operations.DeleteFile(sctx, remObj); err != nil {
					return persistPartialOnErr(err)
				}
				delete(nextFiles, rel)
				summary.DeletedRem++
				stateDirty = true
			} else {
				delete(nextFiles, rel)
			}

		case !locChanged && remChanged:
			if inRem {
				if err := download(rel, remObj, remSig, inLoc); err != nil {
					return persistPartialOnErr(err)
				}
			} else if inLoc {
				backupLocal(rel)
				if err := operations.DeleteFile(sctx, locObj); err != nil {
					return persistPartialOnErr(err)
				}
				delete(nextFiles, rel)
				summary.DeletedLoc++
				stateDirty = true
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
				if err := upload(rel, locObj, locSig); err != nil {
					return persistPartialOnErr(err)
				}
				continue
			}
			if !inLoc && inRem {
				if err := download(rel, remObj, remSig, false); err != nil {
					return persistPartialOnErr(err)
				}
				continue
			}

			cRel := uniqueConflictName(rel, opts.DeviceName, time.Now(), func(cand string) bool {
				_, existsLoc := locMap[cand]
				_, existsRem := remMap[cand]
				_, existsNext := nextFiles[cand]
				return existsLoc || existsRem || existsNext
			})
			cLoc, err := operations.Copy(sctx, lfs, nil, cRel, locObj)
			if err != nil {
				return persistPartialOnErr(err)
			}
			cRem, err := operations.Copy(sctx, opts.RemoteFs, nil, cRel, cLoc)
			if err != nil {
				return persistPartialOnErr(err)
			}
			if cRem != nil {
				nextFiles[cRel] = sigOf(sctx, cRem)
			} else if cLoc != nil {
				nextFiles[cRel] = sigOf(sctx, cLoc)
			}
			stateDirty = true
			if err := download(rel, remObj, remSig, true); err != nil {
				return persistPartialOnErr(err)
			}
			summary.Conflicts = append(summary.Conflicts, cRel)
		}
	}

	if err := SaveDriveState(opts.LocalDir, &DriveState{Files: nextFiles}); err != nil {
		return nil, err
	}
	return summary, nil
}

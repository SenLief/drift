package syncer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	iofs "io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/drift/drift/internal/fsutil"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/filter"
	"github.com/rclone/rclone/fs/object"
)

const (
	MetaRelPath       = ".drift/meta.json"
	LegacyMetaRelPath = ".agsync/meta.json"
)

type ProjectMeta struct {
	Revision   int64  `json:"revision"`
	LastDevice string `json:"last_device"`
	UpdatedAt  string `json:"updated_at"`
	SyncedAt   string `json:"synced_at,omitempty"`
	Corrupted  bool   `json:"-"`
}

func parseMetaJSON(b []byte) (*ProjectMeta, error) {
	trimmed := bytes.TrimSpace(b)
	if len(trimmed) == 0 {
		return nil, io.ErrUnexpectedEOF
	}
	var m ProjectMeta
	if err := json.Unmarshal(trimmed, &m); err != nil {
		return nil, err
	}
	if m.Revision < 0 {
		return nil, fmt.Errorf("invalid negative revision %d", m.Revision)
	}
	return &m, nil
}

func ReadLocalMeta(localRoot string) (*ProjectMeta, error) {
	p := filepath.Join(localRoot, MetaRelPath)
	b, err := os.ReadFile(p)
	if err == nil {
		if m, perr := parseMetaJSON(b); perr == nil {
			return m, nil
		}
		// Primary meta.json is corrupted/truncated; try legacy fallback before degrading safely.
		if lb, lerr := os.ReadFile(filepath.Join(localRoot, LegacyMetaRelPath)); lerr == nil {
			if m, perr := parseMetaJSON(lb); perr == nil {
				return m, nil
			}
		}
		return &ProjectMeta{Revision: 0, Corrupted: true}, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	b, err = os.ReadFile(filepath.Join(localRoot, LegacyMetaRelPath))
	if errors.Is(err, os.ErrNotExist) {
		return &ProjectMeta{Revision: 0}, nil
	}
	if err != nil {
		return nil, err
	}
	m, perr := parseMetaJSON(b)
	if perr != nil {
		return &ProjectMeta{Revision: 0, Corrupted: true}, nil
	}
	return m, nil
}

func WriteLocalMeta(localRoot string, m *ProjectMeta) error {
	p := filepath.Join(localRoot, MetaRelPath)
	return fsutil.WriteJSONAtomic(p, m, 0o644)
}

func readRemoteMetaPath(ctx context.Context, rfs fs.Fs, relPath string) ([]byte, error) {
	obj, err := rfs.NewObject(ctx, relPath)
	if err != nil {
		return nil, err
	}
	rc, err := obj.Open(ctx)
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	return io.ReadAll(io.LimitReader(rc, 64*1024))
}

func ReadRemoteMeta(ctx context.Context, rfs fs.Fs) (*ProjectMeta, error) {
	b, err := readRemoteMetaPath(ctx, rfs, MetaRelPath)
	if err == nil {
		if m, perr := parseMetaJSON(b); perr == nil {
			return m, nil
		}
		// Primary remote meta.json is corrupted/truncated (e.g. interrupted inplace write);
		// try legacy path fallback, otherwise degrade safely with Corrupted=true.
		if lb, lerr := readRemoteMetaPath(ctx, rfs, LegacyMetaRelPath); lerr == nil {
			if m, perr := parseMetaJSON(lb); perr == nil {
				return m, nil
			}
		}
		return &ProjectMeta{Revision: 0, Corrupted: true}, nil
	}
	if !errors.Is(err, fs.ErrorObjectNotFound) && !errors.Is(err, fs.ErrorDirNotFound) {
		return nil, err
	}
	b, err = readRemoteMetaPath(ctx, rfs, LegacyMetaRelPath)
	if errors.Is(err, fs.ErrorObjectNotFound) || errors.Is(err, fs.ErrorDirNotFound) {
		return &ProjectMeta{Revision: 0}, nil
	}
	if err != nil {
		return nil, err
	}
	m, perr := parseMetaJSON(b)
	if perr != nil {
		return &ProjectMeta{Revision: 0, Corrupted: true}, nil
	}
	return m, nil
}

func marshalMetaJSON(m *ProjectMeta) ([]byte, error) {
	b, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return nil, err
	}
	b = append(b, '\n')
	return b, nil
}

// WriteRemoteMeta writes .drift/meta.json in-place via rfs.Put.
func WriteRemoteMeta(ctx context.Context, rfs fs.Fs, m *ProjectMeta) error {
	return WriteRemoteMetaSafe(ctx, rfs, m, nil)
}

// WriteRemoteMetaSafe writes .drift/meta.json in-place (avoiding .partial+Rename RTT overhead).
// If the in-place write fails partway, it attempts to restore prevMeta (if valid) or remove
// any truncated file so no corrupted JSON is left behind.
func WriteRemoteMetaSafe(ctx context.Context, rfs fs.Fs, m *ProjectMeta, prevMeta *ProjectMeta) error {
	b, err := marshalMetaJSON(m)
	if err != nil {
		return err
	}
	info := object.NewStaticObjectInfo(MetaRelPath, time.Now().UTC(), int64(len(b)), true, nil, rfs)
	if _, err := rfs.Put(ctx, bytes.NewReader(b), info); err != nil {
		// Best-effort rollback so a failed inplace write does not leave truncated JSON.
		rbCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if prevMeta != nil && !prevMeta.Corrupted && prevMeta.Revision > 0 {
			if pb, merr := marshalMetaJSON(prevMeta); merr == nil {
				pInfo := object.NewStaticObjectInfo(MetaRelPath, time.Now().UTC(), int64(len(pb)), true, nil, rfs)
				if _, rerr := rfs.Put(rbCtx, bytes.NewReader(pb), pInfo); rerr == nil {
					return err
				}
			}
		}
		if obj, nerr := rfs.NewObject(rbCtx, MetaRelPath); nerr == nil {
			_ = obj.Remove(rbCtx)
		}
		return err
	}
	return nil
}

// SyncConflictError indicates a Push or Pull would overwrite newer content on the
// target side unless the user pulls/pushes first or explicitly confirms --force.
type SyncConflictError struct {
	Action           string // "push" or "pull"
	LocalMeta        ProjectMeta
	RemoteMeta       ProjectMeta
	RemoteHasFiles   bool
	LocalNewerCount  int
	LocalNewerSample []string
	Reason           string
}

func (e *SyncConflictError) Error() string {
	if e.Reason != "" {
		return e.Reason
	}
	if e.Action == "pull" {
		return fmt.Sprintf("local revision (%d) or modified files would be overwritten by pull (remote v%d); push first or use --force",
			e.LocalMeta.Revision, e.RemoteMeta.Revision)
	}
	return fmt.Sprintf("remote revision (%d) is ahead of local (%d); run pull first or use --force",
		e.RemoteMeta.Revision, e.LocalMeta.Revision)
}

func CheckPushRevision(localRev, remoteRev int64, force bool) error {
	if !force && remoteRev > localRev {
		return &SyncConflictError{
			Action:     "push",
			LocalMeta:  ProjectMeta{Revision: localRev},
			RemoteMeta: ProjectMeta{Revision: remoteRev},
			Reason:     fmt.Sprintf("remote revision (%d) is ahead of local (%d); run pull first or use --force", remoteRev, localRev),
		}
	}
	return nil
}

func remoteDirHasContent(ctx context.Context, rfs fs.Fs) bool {
	entries, err := rfs.List(ctx, "")
	if err != nil {
		return false
	}
	for _, ent := range entries {
		name := strings.TrimPrefix(ent.Remote(), "/")
		if name == "" || name == ".drift" || strings.HasPrefix(name, ".drift/") || name == ".agsync" || strings.HasPrefix(name, ".agsync/") {
			continue
		}
		return true
	}
	return false
}

// CheckPushSafety prevents accidentally overwriting newer remote files on Push.
func CheckPushSafety(ctx context.Context, rfs fs.Fs, localMeta, remoteMeta *ProjectMeta, force bool) error {
	if force {
		return nil
	}
	if remoteMeta.Corrupted {
		return &SyncConflictError{
			Action:         "push",
			LocalMeta:      *localMeta,
			RemoteMeta:     *remoteMeta,
			RemoteHasFiles: remoteDirHasContent(ctx, rfs),
			Reason:         "远端 .drift/meta.json 已损坏或被截断，为防止静默覆盖请先拉取核对或使用 --force 强制推送重建元数据。",
		}
	}
	if remoteMeta.Revision > localMeta.Revision {
		who := remoteMeta.LastDevice
		if who == "" {
			who = "其他设备"
		}
		return &SyncConflictError{
			Action:     "push",
			LocalMeta:  *localMeta,
			RemoteMeta: *remoteMeta,
			Reason: fmt.Sprintf(
				"远端内容更新（v%d，由 %s 更新），高于本地版本（v%d）。请先拉取 (Pull) 或强制推送覆盖远端。",
				remoteMeta.Revision, who, localMeta.Revision,
			),
		}
	}
	if remoteMeta.Revision == localMeta.Revision && remoteMeta.Revision > 0 &&
		(remoteMeta.LastDevice != localMeta.LastDevice || remoteMeta.UpdatedAt != localMeta.UpdatedAt) {
		who := remoteMeta.LastDevice
		if who == "" {
			who = "其他设备"
		}
		return &SyncConflictError{
			Action:     "push",
			LocalMeta:  *localMeta,
			RemoteMeta: *remoteMeta,
			Reason: fmt.Sprintf(
				"远端同版本号（v%d）已被 %s 更新过，与本地基线不一致。请先拉取 (Pull) 或强制推送覆盖远端。",
				remoteMeta.Revision, who,
			),
		}
	}
	if localMeta.Revision == 0 && remoteMeta.Revision == 0 && remoteDirHasContent(ctx, rfs) {
		return &SyncConflictError{
			Action:         "push",
			LocalMeta:      *localMeta,
			RemoteMeta:     *remoteMeta,
			RemoteHasFiles: true,
			Reason:         "远端目录已存在文件，且本地尚未建立版本记录。首次直接推送会覆盖远端内容，请先拉取或强制推送。",
		}
	}
	return nil
}

// CheckPullSafety warns before Pull overwrites unpushed local modifications or a newer local revision.
func CheckPullSafety(ctx context.Context, localRoot string, lfs fs.Fs, flt *filter.Filter, localMeta, remoteMeta *ProjectMeta, force bool) error {
	if force {
		return nil
	}
	if localMeta.Revision > remoteMeta.Revision {
		return &SyncConflictError{
			Action:     "pull",
			LocalMeta:  *localMeta,
			RemoteMeta: *remoteMeta,
			Reason: fmt.Sprintf(
				"本地版本（v%d）新于远端（v%d），直接拉取会回滚本地更新。建议先推送，或确认强制覆盖拉取。",
				localMeta.Revision, remoteMeta.Revision,
			),
		}
	}

	var lastSync time.Time
	for _, ts := range []string{localMeta.SyncedAt, localMeta.UpdatedAt} {
		if ts == "" {
			continue
		}
		if t, err := time.Parse(time.RFC3339, ts); err == nil && t.After(lastSync) {
			lastSync = t
		}
	}

	var dirInclude func(string) (bool, error)
	if flt != nil && lfs != nil {
		dirInclude = flt.IncludeDirectory(ctx, lfs)
	}

	var newerCount int
	var samples []string
	_ = filepath.WalkDir(localRoot, func(p string, d iofs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		rel, err := filepath.Rel(localRoot, p)
		if err != nil || rel == "." {
			return nil
		}
		slash := filepath.ToSlash(rel)
		if slash == ".drift" || strings.HasPrefix(slash, ".drift/") || slash == ".agsync" || strings.HasPrefix(slash, ".agsync/") {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if d.IsDir() {
			if dirInclude != nil {
				if inc, derr := dirInclude(slash); derr == nil && !inc {
					return filepath.SkipDir
				}
			}
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return nil
		}
		if flt != nil && !flt.Include(slash, info.Size(), info.ModTime(), nil) {
			return nil
		}
		// Flag either: files modified after last synced timestamp, or pre-existing local files on first pull.
		isNewer := false
		if localMeta.Revision == 0 {
			isNewer = true
		} else if !lastSync.IsZero() && info.ModTime().After(lastSync.Add(2*time.Second)) {
			isNewer = true
		}
		if isNewer {
			newerCount++
			if len(samples) < 5 {
				samples = append(samples, slash)
			}
		}
		return nil
	})

	if newerCount > 0 {
		msg := fmt.Sprintf("检测到本地有 %d 个未推送的新增/修改文件（如 %s），直接拉取将覆盖本地文件。", newerCount, strings.Join(samples, "、"))
		return &SyncConflictError{
			Action:           "pull",
			LocalMeta:        *localMeta,
			RemoteMeta:       *remoteMeta,
			LocalNewerCount:  newerCount,
			LocalNewerSample: samples,
			Reason:           msg,
		}
	}
	return nil
}

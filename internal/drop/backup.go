package drop

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

const (
	BackupVersionsDir        = ".drift-versions"
	BackupIncomingMetaDir    = ".drift-incoming-meta"
	ConflictKeepVersions     = "keep_versions"
	ConflictOverwrite        = "overwrite"
	ConflictSkip             = "skip"
	DefaultBackupMaxVersions = 5

	backupVersionTSLayout = "20060102-150405"
)

// BackupReceiveEvent is emitted when an incremental backup batch completes on the receiver.
type BackupReceiveEvent struct {
	Task          string   `json:"task"`
	SenderName    string   `json:"sender_name"`
	LocalDir      string   `json:"local_dir"`
	ConflictMode  string   `json:"conflict_mode"`
	ReceivedCount int      `json:"received_count"`
	SkippedCount  int      `json:"skipped_count"`
	ReceivedBytes int64    `json:"received_bytes"`
	ReceivedFiles []string `json:"received_files,omitempty"`
	Timestamp     int64    `json:"timestamp"`
}

// IncomingBackupMeta is persisted under <BackupRoot>/.drift-incoming-meta/<task>.json
// so user backup directories stay completely clean while retaining sender/custom-dir metadata.
type IncomingBackupMeta struct {
	Task              string `json:"task"`
	SenderName        string `json:"sender_name,omitempty"`
	CustomDir         string `json:"custom_dir,omitempty"` // optional user-chosen storage directory
	ConflictMode      string `json:"conflict_mode,omitempty"`
	MaxVersions       int    `json:"max_versions,omitempty"`
	Hidden            bool   `json:"hidden,omitempty"`
	LastReceivedAt    int64  `json:"last_received_at,omitempty"`
	LastReceivedCount int    `json:"last_received_count,omitempty"`
	LastSkippedCount  int    `json:"last_skipped_count,omitempty"`
	LastReceivedBytes int64  `json:"last_received_bytes,omitempty"`
}

// LocalIncomingBackup summarizes one received backup task stored on this device.
type LocalIncomingBackup struct {
	Task              string `json:"task"`
	SenderName        string `json:"sender_name"`
	LocalDir          string `json:"local_dir"`
	IsCustomDir       bool   `json:"is_custom_dir"`
	ConflictMode      string `json:"conflict_mode"`
	FileCount         int    `json:"file_count"`
	TotalBytes        int64  `json:"total_bytes"`
	VersionCount      int    `json:"version_count"`
	VersionBytes      int64  `json:"version_bytes"`
	LastReceivedAt    int64  `json:"last_received_at"`
	LastReceivedCount int    `json:"last_received_count"`
	LastSkippedCount  int    `json:"last_skipped_count"`
}

// LocalBackupFileEntry represents one file or directory inside a local received backup task.
type LocalBackupFileEntry struct {
	Name    string `json:"name"`
	RelPath string `json:"rel_path"`
	AbsPath string `json:"abs_path"`
	IsDir   bool   `json:"is_dir"`
	Size    int64  `json:"size"`
	ModTime int64  `json:"mod_time"`
}

// BackupVersionEntry describes one archived previous version of a backed-up file.
type BackupVersionEntry struct {
	VersionPath string `json:"version_path"` // slash-separated path relative to .drift-versions/
	OrigRelPath string `json:"orig_rel_path"`
	Timestamp   string `json:"timestamp"`
	Size        int64  `json:"size"`
	ModTime     string `json:"mod_time"`
}

// BackupVersionsResponse is returned by GET /v1/backup/versions.
type BackupVersionsResponse struct {
	Task       string               `json:"task"`
	Versions   []BackupVersionEntry `json:"versions"`
	TotalBytes int64                `json:"total_bytes"`
	Count      int                  `json:"count"`
}

// BackupPruneRequest configures which archived versions to remove via POST /v1/backup/prune.
type BackupPruneRequest struct {
	Task          string   `json:"task"`
	Paths         []string `json:"paths,omitempty"`           // explicit version_path entries to delete
	KeepLast      int      `json:"keep_last,omitempty"`       // keep newest N versions per original file
	OlderThanDays int      `json:"older_than_days,omitempty"` // delete versions older than D days
	All           bool     `json:"all,omitempty"`             // delete all archived versions for task
}

// BackupPruneResponse reports how many archived versions and bytes were reclaimed.
type BackupPruneResponse struct {
	Task       string `json:"task"`
	Deleted    int    `json:"deleted"`
	FreedBytes int64  `json:"freed_bytes"`
}

// NormalizeConflictMode validates and normalizes a backup conflict policy.
func NormalizeConflictMode(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", ConflictKeepVersions:
		return ConflictKeepVersions, nil
	case ConflictOverwrite:
		return ConflictOverwrite, nil
	case ConflictSkip:
		return ConflictSkip, nil
	default:
		return "", fmt.Errorf("invalid conflict_mode %q (want %q, %q, or %q)", raw, ConflictKeepVersions, ConflictOverwrite, ConflictSkip)
	}
}

// SanitizeBackupTask validates a single-segment backup task name so it can safely
// serve as a subdirectory under the receiver's backup root.
func SanitizeBackupTask(name string) (string, error) {
	name = strings.TrimSpace(name)
	if name == "" || name == "." || name == ".." || strings.HasPrefix(name, ".") ||
		strings.ContainsRune(name, '\x00') || strings.ContainsAny(name, `/\`) {
		return "", fmt.Errorf("invalid backup task name %q", name)
	}
	return name, nil
}

// SetBackupDir safely updates BackupDir while the Receiver is live.
func (r *Receiver) SetBackupDir(backupDir string) {
	r.mu.Lock()
	r.BackupDir = strings.TrimSpace(backupDir)
	r.mu.Unlock()
}

func (r *Receiver) effectiveBackupRoot() (string, error) {
	r.mu.Lock()
	base := strings.TrimSpace(r.BackupDir)
	r.mu.Unlock()
	if base == "" {
		base = filepath.Join(r.ReceiveDir, "Backups")
	}
	return filepath.Abs(base)
}

func (r *Receiver) verifyBackupAuth(w http.ResponseWriter, req *http.Request) bool {
	if r.OnPairCheck == nil {
		return true
	}
	tok := strings.TrimSpace(req.Header.Get(PairTokenHeader))
	if tok == "" {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusForbidden)
		_ = json.NewEncoder(w).Encode(OfferResponse{Accepted: false, Reason: "unpaired"})
		return false
	}
	res := r.OnPairCheck(PairCheckRequest{PairToken: tok})
	if res.Valid {
		return true
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusForbidden)
	_ = json.NewEncoder(w).Encode(OfferResponse{Accepted: false, Reason: "unpaired"})
	return false
}

// formatVersionRelPath turns "dir/report.docx" + ts into "dir/report~20261217-170500.docx".
func formatVersionRelPath(origRel, ts string, seq int) string {
	dir := filepath.Dir(origRel)
	base := filepath.Base(origRel)
	ext := filepath.Ext(base)
	stem := strings.TrimSuffix(base, ext)
	suffix := "~" + ts
	if seq > 0 {
		suffix = fmt.Sprintf("~%s-%02d", ts, seq)
	}
	verName := stem + suffix + ext
	if dir == "." || dir == "" {
		return verName
	}
	return filepath.Join(dir, verName)
}

// parseVersionRelPath reverses formatVersionRelPath, returning (origRelSlash, ts, sortKey, ok).
// sortKey normalizes sequence numbers ("20261217-170000-00" < "20261217-170000-01") so same-second
// versions always sort strictly chronologically regardless of ASCII '.' vs '-' ordering.
func parseVersionRelPath(verRelSlash string) (origRel string, ts string, sortKey string, ok bool) {
	dir := ""
	base := verRelSlash
	if idx := strings.LastIndex(verRelSlash, "/"); idx >= 0 {
		dir = verRelSlash[:idx]
		base = verRelSlash[idx+1:]
	}
	ext := filepath.Ext(base)
	stem := strings.TrimSuffix(base, ext)
	tilde := strings.LastIndex(stem, "~")
	if tilde <= 0 {
		return "", "", "", false
	}
	origStem := stem[:tilde]
	rawTS := stem[tilde+1:]
	tsPart := rawTS
	seqPart := "00"
	if len(rawTS) > len(backupVersionTSLayout) && rawTS[len(backupVersionTSLayout)] == '-' {
		tsPart = rawTS[:len(backupVersionTSLayout)]
		seqPart = rawTS[len(backupVersionTSLayout)+1:]
	}
	if _, err := time.Parse(backupVersionTSLayout, tsPart); err != nil {
		return "", "", "", false
	}
	origBase := origStem + ext
	sortKey = tsPart + "-" + seqPart
	if dir == "" {
		return origBase, tsPart, sortKey, true
	}
	return dir + "/" + origBase, tsPart, sortKey, true
}

func replaceFileAtomic(src, dst string) error {
	if err := os.Rename(src, dst); err == nil {
		return nil
	}
	// On Windows os.Rename may fail if dst already exists; move dst aside then swap.
	tmpOld := fmt.Sprintf("%s.drift-old-%d", dst, time.Now().UnixNano())
	if err := os.Rename(dst, tmpOld); err != nil {
		return err
	}
	if err := os.Rename(src, dst); err != nil {
		_ = os.Rename(tmpOld, dst)
		return err
	}
	_ = os.Remove(tmpOld)
	return nil
}

func archiveExistingFile(taskRoot, target, rel string, now time.Time) (string, error) {
	versionsRoot := filepath.Join(taskRoot, BackupVersionsDir)
	ts := now.Format(backupVersionTSLayout)
	for seq := 0; seq < 100; seq++ {
		verRel := formatVersionRelPath(rel, ts, seq)
		verAbs := filepath.Join(versionsRoot, verRel)
		if _, err := os.Stat(verAbs); errors.Is(err, os.ErrNotExist) {
			if err := os.MkdirAll(filepath.Dir(verAbs), 0o755); err != nil {
				return "", err
			}
			if err := os.Rename(target, verAbs); err != nil {
				return "", err
			}
			return verAbs, nil
		}
	}
	return "", fmt.Errorf("too many archived versions within same second for %s", rel)
}

func pruneFileVersionsExcess(taskRoot, rel string, maxVersions int) {
	if maxVersions <= 0 {
		return
	}
	versionsRoot := filepath.Join(taskRoot, BackupVersionsDir)
	subDir := filepath.Dir(rel)
	scanDir := versionsRoot
	if subDir != "." && subDir != "" {
		scanDir = filepath.Join(versionsRoot, subDir)
	}
	dirEntries, err := os.ReadDir(scanDir)
	if err != nil || len(dirEntries) == 0 {
		return
	}
	wantOrig := filepath.ToSlash(rel)
	type verRec struct {
		absPath string
		sortKey string
	}
	var matching []verRec
	for _, de := range dirEntries {
		if de.IsDir() {
			continue
		}
		abs := filepath.Join(scanDir, de.Name())
		verRel, rerr := filepath.Rel(versionsRoot, abs)
		if rerr != nil {
			continue
		}
		origRel, _, sortKey, ok := parseVersionRelPath(filepath.ToSlash(verRel))
		if ok && origRel == wantOrig {
			matching = append(matching, verRec{absPath: abs, sortKey: sortKey})
		}
	}
	if len(matching) <= maxVersions {
		return
	}
	// Newest first so matching[maxVersions:] are strictly the oldest copies.
	slices.SortFunc(matching, func(a, b verRec) int {
		return cmp.Compare(b.sortKey, a.sortKey)
	})
	for _, old := range matching[maxVersions:] {
		_ = os.Remove(old.absPath)
	}
}

func promoteBackupFile(taskRoot, partPath, target, rel, conflictMode string, maxVersions int) (string, error) {
	fi, statErr := os.Stat(target)
	if errors.Is(statErr, os.ErrNotExist) {
		if err := os.Rename(partPath, target); err != nil {
			return "", err
		}
		return target, nil
	}
	if statErr != nil {
		return "", statErr
	}
	if fi.IsDir() {
		return "", fmt.Errorf("backup target %q is an existing directory", rel)
	}

	switch conflictMode {
	case ConflictOverwrite:
		if err := replaceFileAtomic(partPath, target); err != nil {
			return "", err
		}
		return target, nil
	case ConflictSkip, ConflictKeepVersions, "":
		// Both keep_versions and skip (when a same-name file arrives with different size)
		// preserve the previous copy inside .drift-versions before placing the new file.
		if _, err := archiveExistingFile(taskRoot, target, rel, time.Now()); err != nil {
			return "", err
		}
		if err := os.Rename(partPath, target); err != nil {
			return "", err
		}
		if maxVersions > 0 {
			pruneFileVersionsExcess(taskRoot, rel, maxVersions)
		}
		return target, nil
	default:
		return "", fmt.Errorf("unsupported conflict mode %q", conflictMode)
	}
}

func scanBackupVersions(taskRoot string) ([]BackupVersionEntry, error) {
	versionsRoot := filepath.Join(taskRoot, BackupVersionsDir)
	if _, err := os.Stat(versionsRoot); errors.Is(err, os.ErrNotExist) {
		return []BackupVersionEntry{}, nil
	}
	type sortableEntry struct {
		entry   BackupVersionEntry
		sortKey string
	}
	items := make([]sortableEntry, 0)
	err := filepath.WalkDir(versionsRoot, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil
			}
			return err
		}
		if d.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(versionsRoot, p)
		if err != nil {
			return nil
		}
		verSlash := filepath.ToSlash(rel)
		info, err := d.Info()
		if err != nil {
			return nil
		}
		origRel, ts, sortKey, ok := parseVersionRelPath(verSlash)
		if !ok {
			origRel = verSlash
			ts = info.ModTime().Format(backupVersionTSLayout)
			sortKey = ts + "-00"
		}
		items = append(items, sortableEntry{
			entry: BackupVersionEntry{
				VersionPath: verSlash,
				OrigRelPath: origRel,
				Timestamp:   ts,
				Size:        info.Size(),
				ModTime:     info.ModTime().UTC().Format(time.RFC3339),
			},
			sortKey: sortKey,
		})
		return nil
	})
	if err != nil {
		return nil, err
	}
	// Newest first (descending normalized sortKey, then VersionPath for determinism).
	slices.SortFunc(items, func(a, b sortableEntry) int {
		if c := cmp.Compare(b.sortKey, a.sortKey); c != 0 {
			return c
		}
		return cmp.Compare(b.entry.VersionPath, a.entry.VersionPath)
	})
	out := make([]BackupVersionEntry, len(items))
	for i, it := range items {
		out[i] = it.entry
	}
	return out, nil
}

func removeEmptyDirsUnder(root string) {
	var dirs []string
	_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err == nil && d.IsDir() && p != root {
			dirs = append(dirs, p)
		}
		return nil
	})
	for i := len(dirs) - 1; i >= 0; i-- {
		_ = os.Remove(dirs[i]) // only succeeds if empty
	}
}

func (r *Receiver) handleBackupVersions(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if !r.verifyBackupAuth(w, req) {
		return
	}
	task, err := SanitizeBackupTask(req.URL.Query().Get("task"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	backupRoot, err := r.effectiveBackupRoot()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	resp, err := ListLocalBackupVersions(backupRoot, task)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

func (r *Receiver) handleBackupPrune(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if !r.verifyBackupAuth(w, req) {
		return
	}
	var pr BackupPruneRequest
	if err := json.NewDecoder(io.LimitReader(req.Body, maxOfferBody)).Decode(&pr); err != nil {
		http.Error(w, "bad prune request", http.StatusBadRequest)
		return
	}
	if _, err := SanitizeBackupTask(pr.Task); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	backupRoot, err := r.effectiveBackupRoot()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	resp, err := PruneLocalBackupVersions(backupRoot, pr)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

// --- Local Incoming Backup Management Helpers (shared by Desktop GUI, CLI, MCP, and mobile/core) ---

func incomingMetaPath(backupRoot, task string) string {
	return filepath.Join(backupRoot, BackupIncomingMetaDir, task+".json")
}

func readIncomingBackupMeta(backupRoot, task string) IncomingBackupMeta {
	meta := IncomingBackupMeta{
		Task: task,
	}
	b, err := os.ReadFile(incomingMetaPath(backupRoot, task))
	if err != nil {
		return meta
	}
	_ = json.Unmarshal(b, &meta)
	meta.Task = task
	meta.CustomDir = strings.TrimSpace(meta.CustomDir)
	return meta
}

func writeIncomingBackupMeta(backupRoot string, meta IncomingBackupMeta) error {
	cleanTask, err := SanitizeBackupTask(meta.Task)
	if err != nil {
		return err
	}
	meta.Task = cleanTask
	meta.CustomDir = strings.TrimSpace(meta.CustomDir)
	metaDir := filepath.Join(backupRoot, BackupIncomingMetaDir)
	if err := os.MkdirAll(metaDir, 0o755); err != nil {
		return err
	}
	b, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		return err
	}
	tmp := incomingMetaPath(backupRoot, cleanTask) + ".tmp"
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return err
	}
	return replaceFileAtomic(tmp, incomingMetaPath(backupRoot, cleanTask))
}

func updateIncomingBackupMeta(backupRoot, task string, fn func(*IncomingBackupMeta)) (IncomingBackupMeta, error) {
	cleanTask, err := SanitizeBackupTask(task)
	if err != nil {
		return IncomingBackupMeta{}, err
	}
	meta := readIncomingBackupMeta(backupRoot, cleanTask)
	meta.Hidden = false
	fn(&meta)
	if err := writeIncomingBackupMeta(backupRoot, meta); err != nil {
		return meta, err
	}
	return meta, nil
}

// effectiveTaskDir resolves the local storage directory for an incoming backup task:
// uses the per-task CustomDir if configured, otherwise defaults to <backupRoot>/<task>.
func effectiveTaskDir(absRoot, cleanTask string) (string, IncomingBackupMeta) {
	meta := readIncomingBackupMeta(absRoot, cleanTask)
	if meta.CustomDir != "" {
		if absCustom, err := filepath.Abs(meta.CustomDir); err == nil {
			return absCustom, meta
		}
	}
	return filepath.Join(absRoot, cleanTask), meta
}

func copyFilePreservingMtime(src, dst string) error {
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	fi, err := in.Stat()
	if err != nil {
		return err
	}
	tmp := dst + ".drift-move-tmp"
	out, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, fi.Mode().Perm())
	if err != nil {
		return err
	}
	_, copyErr := io.Copy(out, in)
	closeErr := out.Close()
	if copyErr != nil {
		_ = os.Remove(tmp)
		return copyErr
	}
	if closeErr != nil {
		_ = os.Remove(tmp)
		return closeErr
	}
	_ = os.Chtimes(tmp, fi.ModTime(), fi.ModTime())
	return replaceFileAtomic(tmp, dst)
}

func moveDirContents(srcDir, dstDir string) error {
	if srcDir == dstDir {
		return nil
	}
	if _, err := os.Stat(srcDir); errors.Is(err, os.ErrNotExist) {
		return os.MkdirAll(dstDir, 0o755)
	}
	// Fast path: destination doesn't exist yet and is on the same filesystem.
	if _, err := os.Stat(dstDir); errors.Is(err, os.ErrNotExist) {
		if err := os.MkdirAll(filepath.Dir(dstDir), 0o755); err != nil {
			return err
		}
		if err := os.Rename(srcDir, dstDir); err == nil {
			return nil
		}
	}
	if err := os.MkdirAll(dstDir, 0o755); err != nil {
		return err
	}
	err := filepath.WalkDir(srcDir, func(path string, d fs.DirEntry, werr error) error {
		if werr != nil {
			return werr
		}
		rel, rerr := filepath.Rel(srcDir, path)
		if rerr != nil || rel == "." {
			return nil
		}
		target := filepath.Join(dstDir, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return err
		}
		if err := os.Rename(path, target); err == nil {
			return nil
		}
		if err := copyFilePreservingMtime(path, target); err != nil {
			return err
		}
		_ = os.Remove(path)
		return nil
	})
	if err != nil {
		return err
	}
	_ = os.RemoveAll(srcDir)
	return nil
}

// SetLocalBackupDir sets (or clears when customDir=="") a custom local storage directory
// for an incoming backup task. When moveExisting is true, existing backed-up files and
// .drift-versions are migrated to the new location.
func SetLocalBackupDir(backupRoot, task, customDir string, moveExisting bool) (string, error) {
	cleanTask, err := SanitizeBackupTask(task)
	if err != nil {
		return "", err
	}
	absRoot, err := filepath.Abs(backupRoot)
	if err != nil {
		return "", err
	}
	oldDir, _ := effectiveTaskDir(absRoot, cleanTask)
	trimmed := strings.TrimSpace(customDir)
	var newDir string
	if trimmed == "" {
		newDir = filepath.Join(absRoot, cleanTask)
	} else {
		newDir, err = filepath.Abs(trimmed)
		if err != nil {
			return "", err
		}
	}
	if newDir == filepath.Join(absRoot, cleanTask) {
		trimmed = ""
	} else {
		trimmed = newDir
	}
	if moveExisting && oldDir != newDir {
		if err := moveDirContents(oldDir, newDir); err != nil {
			return "", fmt.Errorf("move backup files: %w", err)
		}
	} else {
		if err := os.MkdirAll(newDir, 0o755); err != nil {
			return "", err
		}
	}
	_, err = updateIncomingBackupMeta(absRoot, cleanTask, func(m *IncomingBackupMeta) {
		m.CustomDir = trimmed
	})
	return newDir, err
}

// ListLocalIncomingBackups enumerates all received backup tasks (both default subdirs
// under backupRoot and tasks relocated to a custom directory).
func ListLocalIncomingBackups(backupRoot string) ([]LocalIncomingBackup, error) {
	if strings.TrimSpace(backupRoot) == "" {
		return nil, nil
	}
	absRoot, err := filepath.Abs(backupRoot)
	if err != nil {
		return nil, err
	}
	taskNames := make(map[string]struct{})
	if entries, rerr := os.ReadDir(absRoot); rerr == nil {
		for _, de := range entries {
			if !de.IsDir() || strings.HasPrefix(de.Name(), ".") {
				continue
			}
			if cleanTask, serr := SanitizeBackupTask(de.Name()); serr == nil {
				taskNames[cleanTask] = struct{}{}
			}
		}
	}
	if metaEntries, merr := os.ReadDir(filepath.Join(absRoot, BackupIncomingMetaDir)); merr == nil {
		for _, de := range metaEntries {
			if de.IsDir() || !strings.HasSuffix(de.Name(), ".json") {
				continue
			}
			rawName := strings.TrimSuffix(de.Name(), ".json")
			if cleanTask, serr := SanitizeBackupTask(rawName); serr == nil {
				taskNames[cleanTask] = struct{}{}
			}
		}
	}

	var out []LocalIncomingBackup
	for cleanTask := range taskNames {
		taskDir, meta := effectiveTaskDir(absRoot, cleanTask)
		if meta.Hidden {
			continue
		}
		var fileCount int
		var totalBytes int64
		var verCount int
		var verBytes int64
		var newestMod int64

		_ = filepath.WalkDir(taskDir, func(path string, d fs.DirEntry, werr error) error {
			if werr != nil || d.IsDir() {
				return nil
			}
			rel, rerr := filepath.Rel(taskDir, path)
			if rerr != nil {
				return nil
			}
			fi, ierr := d.Info()
			if ierr != nil {
				return nil
			}
			if isReservedBackupPath(rel) {
				verCount++
				verBytes += fi.Size()
				return nil
			}
			if strings.HasSuffix(d.Name(), ".drift-part") {
				return nil
			}
			fileCount++
			totalBytes += fi.Size()
			if mt := fi.ModTime().UnixMilli(); mt > newestMod {
				newestMod = mt
			}
			return nil
		})

		lastRecv := meta.LastReceivedAt
		if lastRecv == 0 {
			lastRecv = newestMod
		}
		out = append(out, LocalIncomingBackup{
			Task:              cleanTask,
			SenderName:        meta.SenderName,
			LocalDir:          taskDir,
			IsCustomDir:       meta.CustomDir != "",
			ConflictMode:      meta.ConflictMode,
			FileCount:         fileCount,
			TotalBytes:        totalBytes,
			VersionCount:      verCount,
			VersionBytes:      verBytes,
			LastReceivedAt:    lastRecv,
			LastReceivedCount: meta.LastReceivedCount,
			LastSkippedCount:  meta.LastSkippedCount,
		})
	}
	slices.SortFunc(out, func(a, b LocalIncomingBackup) int {
		if c := cmp.Compare(b.LastReceivedAt, a.LastReceivedAt); c != 0 {
			return c
		}
		return cmp.Compare(strings.ToLower(a.Task), strings.ToLower(b.Task))
	})
	return out, nil
}

// ListLocalBackupFiles lists files and subdirectories inside the task's effective directory,
// excluding internal .drift-versions and temporary .drift-part files.
func ListLocalBackupFiles(backupRoot, task, subDir string) ([]LocalBackupFileEntry, error) {
	cleanTask, err := SanitizeBackupTask(task)
	if err != nil {
		return nil, err
	}
	absRoot, err := filepath.Abs(backupRoot)
	if err != nil {
		return nil, err
	}
	taskRoot, _ := effectiveTaskDir(absRoot, cleanTask)
	targetDir := taskRoot
	cleanSub := strings.TrimSpace(subDir)
	if cleanSub != "" && cleanSub != "." && cleanSub != "/" {
		safeSub, serr := sanitizeRelPath(cleanSub)
		if serr != nil {
			return nil, serr
		}
		if isReservedBackupPath(safeSub) {
			return nil, errors.New("cannot browse internal versions directory")
		}
		targetDir = filepath.Join(taskRoot, safeSub)
	}
	dirEntries, err := os.ReadDir(targetDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	out := make([]LocalBackupFileEntry, 0, len(dirEntries))
	for _, de := range dirEntries {
		name := de.Name()
		if name == BackupVersionsDir || strings.HasSuffix(name, ".drift-part") {
			continue
		}
		abs := filepath.Join(targetDir, name)
		rel, rerr := filepath.Rel(taskRoot, abs)
		if rerr != nil {
			continue
		}
		fi, ierr := de.Info()
		if ierr != nil {
			continue
		}
		out = append(out, LocalBackupFileEntry{
			Name:    name,
			RelPath: filepath.ToSlash(rel),
			AbsPath: abs,
			IsDir:   de.IsDir(),
			Size:    fi.Size(),
			ModTime: fi.ModTime().UnixMilli(),
		})
	}
	slices.SortFunc(out, func(a, b LocalBackupFileEntry) int {
		if a.IsDir != b.IsDir {
			if a.IsDir {
				return -1
			}
			return 1
		}
		return cmp.Compare(strings.ToLower(a.Name), strings.ToLower(b.Name))
	})
	return out, nil
}

// ListLocalBackupVersions returns all archived .drift-versions entries for a local task.
func ListLocalBackupVersions(backupRoot, task string) (BackupVersionsResponse, error) {
	cleanTask, err := SanitizeBackupTask(task)
	if err != nil {
		return BackupVersionsResponse{}, err
	}
	absRoot, err := filepath.Abs(backupRoot)
	if err != nil {
		return BackupVersionsResponse{}, err
	}
	taskRoot, _ := effectiveTaskDir(absRoot, cleanTask)
	entries, err := scanBackupVersions(taskRoot)
	if err != nil {
		return BackupVersionsResponse{}, err
	}
	var totalBytes int64
	for _, e := range entries {
		totalBytes += e.Size
	}
	return BackupVersionsResponse{
		Task:       cleanTask,
		Versions:   entries,
		TotalBytes: totalBytes,
		Count:      len(entries),
	}, nil
}

// PruneLocalBackupVersions deletes matching archived versions under a local task.
func PruneLocalBackupVersions(backupRoot string, pr BackupPruneRequest) (BackupPruneResponse, error) {
	cleanTask, err := SanitizeBackupTask(pr.Task)
	if err != nil {
		return BackupPruneResponse{}, err
	}
	absRoot, err := filepath.Abs(backupRoot)
	if err != nil {
		return BackupPruneResponse{}, err
	}
	taskRoot, _ := effectiveTaskDir(absRoot, cleanTask)
	versionsRoot := filepath.Join(taskRoot, BackupVersionsDir)
	entries, err := scanBackupVersions(taskRoot)
	if err != nil {
		return BackupPruneResponse{}, err
	}

	toDelete := make(map[string]int64)
	if pr.All {
		for _, e := range entries {
			toDelete[e.VersionPath] = e.Size
		}
	}
	if len(pr.Paths) > 0 {
		sizeByPath := make(map[string]int64, len(entries))
		for _, e := range entries {
			sizeByPath[e.VersionPath] = e.Size
		}
		for _, rawP := range pr.Paths {
			clean, cerr := sanitizeRelPath(rawP)
			if cerr != nil {
				return BackupPruneResponse{}, cerr
			}
			slash := filepath.ToSlash(clean)
			if sz, ok := sizeByPath[slash]; ok {
				toDelete[slash] = sz
			}
		}
	}
	if pr.OlderThanDays > 0 {
		cutoff := time.Now().AddDate(0, 0, -pr.OlderThanDays)
		for _, e := range entries {
			t, terr := time.ParseInLocation(backupVersionTSLayout, e.Timestamp, time.Local)
			if terr != nil {
				t, terr = time.Parse(time.RFC3339, e.ModTime)
			}
			if terr == nil && t.Before(cutoff) {
				toDelete[e.VersionPath] = e.Size
			}
		}
	}
	if pr.KeepLast > 0 {
		perOrig := make(map[string]int)
		for _, e := range entries {
			if _, marked := toDelete[e.VersionPath]; marked {
				continue
			}
			perOrig[e.OrigRelPath]++
			if perOrig[e.OrigRelPath] > pr.KeepLast {
				toDelete[e.VersionPath] = e.Size
			}
		}
	}

	var deleted int
	var freed int64
	for verSlash, sz := range toDelete {
		target := filepath.Join(versionsRoot, filepath.FromSlash(verSlash))
		checkRel, rerr := filepath.Rel(versionsRoot, target)
		if rerr != nil || checkRel == ".." || strings.HasPrefix(checkRel, ".."+string(filepath.Separator)) {
			continue
		}
		if err := os.Remove(target); err == nil {
			deleted++
			freed += sz
		}
	}
	removeEmptyDirsUnder(versionsRoot)
	return BackupPruneResponse{
		Task:       cleanTask,
		Deleted:    deleted,
		FreedBytes: freed,
	}, nil
}

// RestoreLocalBackupVersion losslessly restores an archived version from .drift-versions
// back to its original relative path, archiving the current file first if one exists.
func RestoreLocalBackupVersion(backupRoot, task, versionPath string) (string, error) {
	cleanTask, err := SanitizeBackupTask(task)
	if err != nil {
		return "", err
	}
	cleanVer, err := sanitizeRelPath(versionPath)
	if err != nil {
		return "", err
	}
	origRelSlash, _, _, ok := parseVersionRelPath(filepath.ToSlash(cleanVer))
	if !ok {
		return "", fmt.Errorf("invalid backup version path %q", versionPath)
	}
	cleanOrig, err := sanitizeRelPath(origRelSlash)
	if err != nil || isReservedBackupPath(cleanOrig) {
		return "", fmt.Errorf("invalid target restore path %q", origRelSlash)
	}

	absRoot, err := filepath.Abs(backupRoot)
	if err != nil {
		return "", err
	}
	taskRoot, _ := effectiveTaskDir(absRoot, cleanTask)
	versionsRoot := filepath.Join(taskRoot, BackupVersionsDir)
	verAbs := filepath.Join(versionsRoot, cleanVer)
	if checkRel, rerr := filepath.Rel(versionsRoot, verAbs); rerr != nil || checkRel == ".." || strings.HasPrefix(checkRel, ".."+string(filepath.Separator)) {
		return "", errors.New("version path escapes versions root")
	}
	if _, err := os.Stat(verAbs); err != nil {
		return "", err
	}

	targetAbs := filepath.Join(taskRoot, cleanOrig)
	if err := os.MkdirAll(filepath.Dir(targetAbs), 0o755); err != nil {
		return "", err
	}
	if fi, serr := os.Stat(targetAbs); serr == nil && !fi.IsDir() {
		if _, aerr := archiveExistingFile(taskRoot, targetAbs, cleanOrig, time.Now()); aerr != nil {
			return "", fmt.Errorf("archive current file before restore: %w", aerr)
		}
	}
	if err := os.Rename(verAbs, targetAbs); err != nil {
		return "", fmt.Errorf("restore version: %w", err)
	}
	removeEmptyDirsUnder(versionsRoot)
	return origRelSlash, nil
}

// DeleteLocalBackupTask removes a received backup task record and optionally deletes its local files.
func DeleteLocalBackupTask(backupRoot, task string, deleteFiles bool) error {
	cleanTask, err := SanitizeBackupTask(task)
	if err != nil {
		return err
	}
	absRoot, err := filepath.Abs(backupRoot)
	if err != nil {
		return err
	}
	if deleteFiles {
		taskDir, _ := effectiveTaskDir(absRoot, cleanTask)
		if err := os.RemoveAll(taskDir); err != nil {
			return err
		}
		_ = os.Remove(incomingMetaPath(absRoot, cleanTask))
		return nil
	}
	meta := readIncomingBackupMeta(absRoot, cleanTask)
	meta.Hidden = true
	return writeIncomingBackupMeta(absRoot, meta)
}

// ListBackupVersions queries archived historical versions of a backup task on a Drop receiver.
func ListBackupVersions(ctx context.Context, client *http.Client, baseURL, pairToken, task string) (BackupVersionsResponse, error) {
	if client == nil {
		client = &http.Client{}
	}
	baseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if baseURL == "" {
		return BackupVersionsResponse{}, errors.New("recipient base URL must not be empty")
	}
	cleanTask, err := SanitizeBackupTask(task)
	if err != nil {
		return BackupVersionsResponse{}, err
	}
	u := fmt.Sprintf("%s/v1/backup/versions?task=%s", baseURL, url.QueryEscape(cleanTask))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return BackupVersionsResponse{}, err
	}
	if tok := strings.TrimSpace(pairToken); tok != "" {
		req.Header.Set(PairTokenHeader, tok)
	}
	resp, err := client.Do(req)
	if err != nil {
		return BackupVersionsResponse{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusForbidden {
		return BackupVersionsResponse{}, ErrUnpaired
	}
	if resp.StatusCode != http.StatusOK {
		return BackupVersionsResponse{}, fmt.Errorf("list backup versions failed: HTTP %d", resp.StatusCode)
	}
	var out BackupVersionsResponse
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(&out); err != nil {
		return BackupVersionsResponse{}, err
	}
	return out, nil
}

// PruneBackupVersions removes archived historical versions of a backup task on a Drop receiver.
func PruneBackupVersions(ctx context.Context, client *http.Client, baseURL, pairToken string, pr BackupPruneRequest) (BackupPruneResponse, error) {
	if client == nil {
		client = &http.Client{}
	}
	baseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if baseURL == "" {
		return BackupPruneResponse{}, errors.New("recipient base URL must not be empty")
	}
	cleanTask, err := SanitizeBackupTask(pr.Task)
	if err != nil {
		return BackupPruneResponse{}, err
	}
	pr.Task = cleanTask
	body, err := json.Marshal(pr)
	if err != nil {
		return BackupPruneResponse{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/v1/backup/prune", bytes.NewReader(body))
	if err != nil {
		return BackupPruneResponse{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	if tok := strings.TrimSpace(pairToken); tok != "" {
		req.Header.Set(PairTokenHeader, tok)
	}
	resp, err := client.Do(req)
	if err != nil {
		return BackupPruneResponse{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusForbidden {
		return BackupPruneResponse{}, ErrUnpaired
	}
	if resp.StatusCode != http.StatusOK {
		return BackupPruneResponse{}, fmt.Errorf("prune backup versions failed: HTTP %d", resp.StatusCode)
	}
	var out BackupPruneResponse
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxOfferBody)).Decode(&out); err != nil {
		return BackupPruneResponse{}, err
	}
	return out, nil
}

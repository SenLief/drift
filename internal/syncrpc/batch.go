package syncrpc

import (
	"bufio"
	"compress/gzip"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path"
	"strings"
	"sync"
	"time"
)

const (
	// DefaultBatchMaxFileBytes is the default file-size threshold below which
	// DriveSync routes transfers through the batched small-file RPC stream.
	DefaultBatchMaxFileBytes int64 = 256 * 1024

	// DefaultBatchMaxCount caps files per single batch RPC call.
	DefaultBatchMaxCount = 500

	// DefaultBatchMaxBytes caps total raw payload bytes per single batch RPC call.
	DefaultBatchMaxBytes int64 = 16 * 1024 * 1024

	maxFrameHeaderBytes = 64 * 1024
	fsyncWorkers        = 8
)

// BatchStatus describes the per-file outcome of a batch RPC operation.
type BatchStatus string

const (
	BatchStatusOK       BatchStatus = "ok"
	BatchStatusConflict BatchStatus = "conflict"
	BatchStatusNotFound BatchStatus = "not_found"
	BatchStatusError    BatchStatus = "error"
)

type batchPutHeader struct {
	Subpath string `json:"subpath"`
}

// BatchPutFileMeta is the per-file JSON frame header in POST /v1/sync/batch-put.
type BatchPutFileMeta struct {
	Rel          string `json:"rel"`
	Size         int64  `json:"size"`
	ModTimeSec   int64  `json:"mtime_sec"`
	ExpectAbsent bool   `json:"expect_absent,omitempty"`
	ExpectedVer  string `json:"expected_ver,omitempty"`
	Force        bool   `json:"force,omitempty"`
}

// BatchPutItem describes a local file to upload in a batch-put call.
type BatchPutItem struct {
	Meta      BatchPutFileMeta
	LocalPath string
}

// BatchFileResult is the per-file receipt returned by batch-put / batch-delete.
type BatchFileResult struct {
	Rel        string      `json:"rel"`
	Status     BatchStatus `json:"status"`
	Size       int64       `json:"size,omitempty"`
	ModTimeSec int64       `json:"mtime_sec,omitempty"`
	Ver        string      `json:"ver,omitempty"`
	CurrentVer string      `json:"current_ver,omitempty"`
	Error      string      `json:"error,omitempty"`
}

// BatchPutResponse is returned by POST /v1/sync/batch-put.
type BatchPutResponse struct {
	Results []BatchFileResult `json:"results"`
	FsyncMS float64           `json:"fsync_ms,omitempty"`
}

// BatchGetRequest is sent to POST /v1/sync/batch-get.
type BatchGetRequest struct {
	Subpath string   `json:"subpath"`
	Files   []string `json:"files"`
}

// BatchGetFileMeta is the per-file frame header streamed by POST /v1/sync/batch-get.
type BatchGetFileMeta struct {
	Rel        string      `json:"rel,omitempty"`
	Status     BatchStatus `json:"status,omitempty"`
	Size       int64       `json:"size,omitempty"`
	ModTimeSec int64       `json:"mtime_sec,omitempty"`
	Ver        string      `json:"ver,omitempty"`
	Error      string      `json:"error,omitempty"`
	Done       bool        `json:"done,omitempty"`
}

// BatchDeleteItem specifies a remote file to delete with CAS version check.
type BatchDeleteItem struct {
	Rel         string `json:"rel"`
	ExpectedVer string `json:"expected_ver,omitempty"`
	Force       bool   `json:"force,omitempty"`
}

// BatchDeleteRequest is sent to POST /v1/sync/batch-delete.
type BatchDeleteRequest struct {
	Subpath string            `json:"subpath"`
	Items   []BatchDeleteItem `json:"items"`
}

// BatchDeleteResponse is returned by POST /v1/sync/batch-delete.
type BatchDeleteResponse struct {
	Results []BatchFileResult `json:"results"`
}

func writeFrameHeader(w io.Writer, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	if len(b) > maxFrameHeaderBytes {
		return fmt.Errorf("frame header too large (%d bytes)", len(b))
	}
	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], uint32(len(b)))
	if _, err := w.Write(lenBuf[:]); err != nil {
		return err
	}
	_, err = w.Write(b)
	return err
}

func writeFrameEOF(w io.Writer) error {
	var zero [4]byte
	_, err := w.Write(zero[:])
	return err
}

// readFrameHeader reads a length-prefixed JSON header. Returns (true, nil) on
// explicit EOF sentinel (length == 0).
func readFrameHeader(r io.Reader, dst any) (bool, error) {
	var lenBuf [4]byte
	if _, err := io.ReadFull(r, lenBuf[:]); err != nil {
		return false, err
	}
	n := binary.BigEndian.Uint32(lenBuf[:])
	if n == 0 {
		return true, nil
	}
	if n > maxFrameHeaderBytes {
		return false, fmt.Errorf("frame header exceeds limit: %d", n)
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		return false, err
	}
	if err := json.Unmarshal(buf, dst); err != nil {
		return false, err
	}
	return false, nil
}

func cleanFileRel(raw string) (string, error) {
	cleaned, err := CleanSubpath(raw)
	if err != nil {
		return "", err
	}
	if cleaned == "." || cleaned == "" {
		return "", fmt.Errorf("%w: empty file path", ErrInvalidSubpath)
	}
	first := cleaned
	if idx := strings.IndexByte(cleaned, '/'); idx >= 0 {
		first = cleaned[:idx]
	}
	if first == ".drift" || first == ".agsync" {
		return "", fmt.Errorf("%w: internal metadata path not allowed", ErrInvalidSubpath)
	}
	if strings.HasPrefix(path.Base(cleaned), TempFilePrefix) {
		return "", fmt.Errorf("%w: temp file name not allowed", ErrInvalidSubpath)
	}
	return cleaned, nil
}

func randomTempName() string {
	var b [6]byte
	_, _ = rand.Read(b[:])
	return TempFilePrefix + hex.EncodeToString(b[:])
}

func ensureRootParentDirs(root *os.Root, rel string) (string, error) {
	dir := path.Dir(rel)
	if dir == "." || dir == "" {
		return ".", nil
	}
	parts := strings.Split(dir, "/")
	cur := ""
	for _, seg := range parts {
		if cur == "" {
			cur = seg
		} else {
			cur = cur + "/" + seg
		}
		if err := root.Mkdir(cur, 0o755); err != nil && !errors.Is(err, os.ErrExist) {
			return "", err
		}
	}
	return dir, nil
}

func (s *Server) openSubpathRoot(subpath string, create bool) (*os.Root, *os.Root, int, error) {
	if create {
		if err := os.MkdirAll(s.DataDir, 0o755); err != nil {
			return nil, nil, http.StatusInternalServerError, fmt.Errorf("mkdir data dir: %w", err)
		}
	}
	dataRoot, err := os.OpenRoot(s.DataDir)
	if err != nil {
		return nil, nil, http.StatusInternalServerError, fmt.Errorf("open data root: %w", err)
	}
	if subpath == "." {
		return dataRoot, dataRoot, http.StatusOK, nil
	}
	if create {
		if _, err := ensureRootParentDirs(dataRoot, subpath+"/_"); err != nil {
			_ = dataRoot.Close()
			status := http.StatusInternalServerError
			if errors.Is(err, os.ErrPermission) || strings.Contains(err.Error(), "escapes from parent") {
				status = http.StatusForbidden
			}
			return nil, nil, status, err
		}
	}
	subRoot, err := dataRoot.OpenRoot(subpath)
	if err != nil {
		_ = dataRoot.Close()
		status := http.StatusInternalServerError
		if errors.Is(err, os.ErrNotExist) {
			status = http.StatusNotFound
		} else if errors.Is(err, os.ErrPermission) || strings.Contains(err.Error(), "escapes from parent") {
			status = http.StatusForbidden
		}
		return nil, nil, status, err
	}
	return dataRoot, subRoot, http.StatusOK, nil
}

func syncRootDir(root *os.Root, dir string) {
	if dir == "" {
		dir = "."
	}
	f, err := root.Open(dir)
	if err != nil {
		return
	}
	_ = f.Sync()
	_ = f.Close()
}

func (s *Server) noLinkCacheKey(scanRoot *os.Root, subpath, parentDir string) string {
	dir := parentDir
	if dir == "" {
		dir = "."
	}
	if fi, err := scanRoot.Stat(dir); err == nil {
		if di := devInoOf(fi); di.ok {
			return fmt.Sprintf("dev:%d", di.dev)
		}
	}
	return "dir:" + s.DataDir + "/" + subpath + "/" + dir
}

func (s *Server) isHardlinkDisabled(key string) bool {
	s.noLinkMu.RLock()
	disabled := s.noLinkCache[key]
	s.noLinkMu.RUnlock()
	return disabled
}

func (s *Server) markHardlinkDisabled(key string) {
	s.noLinkMu.Lock()
	if s.noLinkCache == nil {
		s.noLinkCache = make(map[string]bool)
	}
	s.noLinkCache[key] = true
	s.noLinkMu.Unlock()
}

func (s *Server) doLink(root *os.Root, oldname, newname string) error {
	if s.linkFn != nil {
		return s.linkFn(root, oldname, newname)
	}
	return root.Link(oldname, newname)
}

type stagedPut struct {
	idx       int
	meta      BatchPutFileMeta
	rel       string
	tmpRel    string
	parentDir string
	file      *os.File
}

// handleBatchPut processes a streamed batch of small files:
//  1. Stream each file into a same-directory .drift-tmp-* staging file.
//  2. Concurrently fsync all staged temp files and apply Chtimes.
//  3. Commit each file atomically:
//     - expect_absent: os.Root.Link(tmp, target) (atomic EEXIST on race) + Remove(tmp).
//     - overwrite:     Lstat + ver CAS check + os.Root.Rename(tmp, target).
//       Note on remaining overwrite race window: POSIX rename(2) has no
//       conditional-replace flag; a microsecond TOCTOU window remains between
//       the pre-rename Lstat(ver) check and Rename(tmp, target) if another
//       local process modifies the exact same file on the server at that instant.
//  4. fsync each touched parent directory once.
func (s *Server) handleBatchPut(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if !s.writeAllowed() {
		http.Error(w, "forbidden: batch-put requires read-write access", http.StatusForbidden)
		return
	}

	var body io.Reader = r.Body
	if strings.EqualFold(r.Header.Get("Content-Encoding"), "gzip") {
		gzr, err := gzip.NewReader(r.Body)
		if err != nil {
			http.Error(w, "invalid gzip body", http.StatusBadRequest)
			return
		}
		defer gzr.Close()
		body = gzr
	}
	br := bufio.NewReaderSize(body, 64*1024)

	var hdr batchPutHeader
	eof, err := readFrameHeader(br, &hdr)
	if err != nil || eof {
		http.Error(w, "invalid batch-put header", http.StatusBadRequest)
		return
	}
	subpath, err := CleanSubpath(hdr.Subpath)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	dataRoot, scanRoot, status, err := s.openSubpathRoot(subpath, true)
	if err != nil {
		http.Error(w, err.Error(), status)
		return
	}
	defer func() {
		if scanRoot != dataRoot {
			_ = scanRoot.Close()
		}
		_ = dataRoot.Close()
	}()

	var results []BatchFileResult
	var staged []*stagedPut

	cleanupStaged := func() {
		for _, st := range staged {
			if st.file != nil {
				_ = st.file.Close()
				st.file = nil
			}
			if st.tmpRel != "" {
				_ = scanRoot.Remove(st.tmpRel)
				st.tmpRel = ""
			}
		}
	}

	streamComplete := false
	for {
		var meta BatchPutFileMeta
		isEOF, err := readFrameHeader(br, &meta)
		if err != nil {
			// Stream truncated before explicit EOF sentinel: clean up all uncommitted temp files.
			cleanupStaged()
			http.Error(w, fmt.Sprintf("truncated batch-put stream: %v", err), http.StatusBadRequest)
			return
		}
		if isEOF {
			streamComplete = true
			break
		}
		if meta.Size < 0 {
			cleanupStaged()
			http.Error(w, "negative file size", http.StatusBadRequest)
			return
		}

		idx := len(results)
		results = append(results, BatchFileResult{Rel: meta.Rel, Status: BatchStatusError})

		rel, cleanErr := cleanFileRel(meta.Rel)
		if cleanErr != nil {
			if _, derr := io.CopyN(io.Discard, br, meta.Size); derr != nil {
				cleanupStaged()
				http.Error(w, "truncated frame payload", http.StatusBadRequest)
				return
			}
			results[idx].Error = cleanErr.Error()
			continue
		}

		// Pre-stage CAS check (avoids disk write when already conflicted).
		if !meta.Force {
			curInfo, lerr := scanRoot.Lstat(rel)
			if meta.ExpectAbsent {
				if lerr == nil {
					if _, derr := io.CopyN(io.Discard, br, meta.Size); derr != nil {
						cleanupStaged()
						http.Error(w, "truncated frame payload", http.StatusBadRequest)
						return
					}
					results[idx].Status = BatchStatusConflict
					results[idx].CurrentVer = fileVersionToken(curInfo)
					results[idx].Size = curInfo.Size()
					results[idx].ModTimeSec = curInfo.ModTime().UTC().Unix()
					continue
				}
			} else if meta.ExpectedVer != "" {
				if lerr != nil || !curInfo.Mode().IsRegular() || fileVersionToken(curInfo) != meta.ExpectedVer {
					if _, derr := io.CopyN(io.Discard, br, meta.Size); derr != nil {
						cleanupStaged()
						http.Error(w, "truncated frame payload", http.StatusBadRequest)
						return
					}
					results[idx].Status = BatchStatusConflict
					if lerr == nil {
						results[idx].CurrentVer = fileVersionToken(curInfo)
						results[idx].Size = curInfo.Size()
						results[idx].ModTimeSec = curInfo.ModTime().UTC().Unix()
					}
					continue
				}
			}
		}

		parentDir, dirErr := ensureRootParentDirs(scanRoot, rel)
		if dirErr != nil {
			if _, derr := io.CopyN(io.Discard, br, meta.Size); derr != nil {
				cleanupStaged()
				http.Error(w, "truncated frame payload", http.StatusBadRequest)
				return
			}
			results[idx].Error = dirErr.Error()
			continue
		}

		tmpRel := randomTempName()
		if parentDir != "." {
			tmpRel = parentDir + "/" + tmpRel
		}
		tf, openErr := scanRoot.OpenFile(tmpRel, os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0o644)
		if openErr != nil {
			if _, derr := io.CopyN(io.Discard, br, meta.Size); derr != nil {
				cleanupStaged()
				http.Error(w, "truncated frame payload", http.StatusBadRequest)
				return
			}
			results[idx].Error = openErr.Error()
			continue
		}

		written, copyErr := io.CopyN(tf, br, meta.Size)
		if copyErr != nil || written != meta.Size {
			_ = tf.Close()
			_ = scanRoot.Remove(tmpRel)
			cleanupStaged()
			http.Error(w, fmt.Sprintf("truncated payload for %q: %v", rel, copyErr), http.StatusBadRequest)
			return
		}

		staged = append(staged, &stagedPut{
			idx:       idx,
			meta:      meta,
			rel:       rel,
			tmpRel:    tmpRel,
			parentDir: parentDir,
			file:      tf,
		})
	}
	if !streamComplete {
		cleanupStaged()
		http.Error(w, "incomplete batch-put stream", http.StatusBadRequest)
		return
	}

	// Step 2: Concurrently fsync all staged temp files, close, and set mtime.
	var fsyncDur time.Duration
	tFsyncFiles0 := time.Now()
	sem := make(chan struct{}, fsyncWorkers)
	var wg sync.WaitGroup
	syncErrs := make([]error, len(staged))
	for i, st := range staged {
		i, st := i, st
		sem <- struct{}{}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			if !s.SkipFsync {
				if err := st.file.Sync(); err != nil {
					_ = st.file.Close()
					st.file = nil
					syncErrs[i] = err
					return
				}
			}
			if err := st.file.Close(); err != nil {
				st.file = nil
				syncErrs[i] = err
				return
			}
			st.file = nil
			if st.meta.ModTimeSec > 0 {
				mt := time.Unix(st.meta.ModTimeSec, 0).UTC()
				if err := scanRoot.Chtimes(st.tmpRel, mt, mt); err != nil {
					syncErrs[i] = err
					return
				}
			}
		}()
	}
	wg.Wait()
	if !s.SkipFsync && len(staged) > 0 {
		fsyncDur += time.Since(tFsyncFiles0)
	}

	// Step 3: Commit staged files atomically (Link for new files; Lstat+Rename for overwrites
	// or when the underlying filesystem does not support hard links).
	touchedDirs := make(map[string]struct{})
	for i, st := range staged {
		if syncErrs[i] != nil {
			_ = scanRoot.Remove(st.tmpRel)
			results[st.idx].Status = BatchStatusError
			results[st.idx].Error = syncErrs[i].Error()
			continue
		}

		if st.meta.ExpectAbsent && !st.meta.Force {
			cacheKey := s.noLinkCacheKey(scanRoot, subpath, st.parentDir)
			useRenameFallback := s.isHardlinkDisabled(cacheKey)
			if !useRenameFallback {
				// Atomic create-if-not-exists via hard link inside os.Root (zero TOCTOU race).
				if err := s.doLink(scanRoot, st.tmpRel, st.rel); err != nil {
					if errors.Is(err, os.ErrExist) {
						_ = scanRoot.Remove(st.tmpRel)
						results[st.idx].Status = BatchStatusConflict
						if ci, lerr := scanRoot.Lstat(st.rel); lerr == nil {
							results[st.idx].CurrentVer = fileVersionToken(ci)
							results[st.idx].Size = ci.Size()
							results[st.idx].ModTimeSec = ci.ModTime().UTC().Unix()
						}
						continue
					}
					if isLinkUnsupportedErr(err) {
						s.markHardlinkDisabled(cacheKey)
						useRenameFallback = true
					} else {
						_ = scanRoot.Remove(st.tmpRel)
						results[st.idx].Status = BatchStatusError
						results[st.idx].Error = err.Error()
						continue
					}
				} else {
					_ = scanRoot.Remove(st.tmpRel)
				}
			}
			if useRenameFallback {
				// Durable fallback on filesystems without hardlink support (exFAT/FAT, some SMB/NFS):
				// keep the already-fsynced temp file and commit via Lstat(absent) + Rename so a power
				// loss can never leave a named-but-empty/corrupt file at st.rel (unlike O_EXCL direct write).
				if ci, lerr := scanRoot.Lstat(st.rel); lerr == nil {
					_ = scanRoot.Remove(st.tmpRel)
					results[st.idx].Status = BatchStatusConflict
					results[st.idx].CurrentVer = fileVersionToken(ci)
					results[st.idx].Size = ci.Size()
					results[st.idx].ModTimeSec = ci.ModTime().UTC().Unix()
					continue
				}
				if err := scanRoot.Rename(st.tmpRel, st.rel); err != nil {
					_ = scanRoot.Remove(st.tmpRel)
					results[st.idx].Status = BatchStatusError
					results[st.idx].Error = err.Error()
					continue
				}
			}
		} else {
			// Overwrite path: re-check ver before atomic Rename.
			// Remaining race window: a microsecond TOCTOU window exists between Lstat and
			// Rename if another local process modifies st.rel concurrently on the server.
			if !st.meta.Force && st.meta.ExpectedVer != "" {
				ci, lerr := scanRoot.Lstat(st.rel)
				if lerr != nil || !ci.Mode().IsRegular() || fileVersionToken(ci) != st.meta.ExpectedVer {
					_ = scanRoot.Remove(st.tmpRel)
					results[st.idx].Status = BatchStatusConflict
					if lerr == nil {
						results[st.idx].CurrentVer = fileVersionToken(ci)
						results[st.idx].Size = ci.Size()
						results[st.idx].ModTimeSec = ci.ModTime().UTC().Unix()
					}
					continue
				}
			}
			if err := scanRoot.Rename(st.tmpRel, st.rel); err != nil {
				_ = scanRoot.Remove(st.tmpRel)
				results[st.idx].Status = BatchStatusError
				results[st.idx].Error = err.Error()
				continue
			}
		}

		touchedDirs[st.parentDir] = struct{}{}
		finalInfo, ferr := scanRoot.Lstat(st.rel)
		results[st.idx].Status = BatchStatusOK
		if ferr == nil {
			results[st.idx].Size = finalInfo.Size()
			results[st.idx].ModTimeSec = finalInfo.ModTime().UTC().Unix()
			results[st.idx].Ver = fileVersionToken(finalInfo)
		} else {
			results[st.idx].Size = st.meta.Size
			results[st.idx].ModTimeSec = st.meta.ModTimeSec
		}
	}

	// Step 4: fsync each touched directory once.
	if !s.SkipFsync && len(touchedDirs) > 0 {
		tFsyncDirs0 := time.Now()
		for dir := range touchedDirs {
			syncRootDir(scanRoot, dir)
		}
		fsyncDur += time.Since(tFsyncDirs0)
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(BatchPutResponse{
		Results: results,
		FsyncMS: float64(fsyncDur) / float64(time.Millisecond),
	})
}

func (s *Server) handleBatchGet(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if !s.readAllowed() {
		http.Error(w, "forbidden: batch-get requires read access", http.StatusForbidden)
		return
	}

	var req BatchGetRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 4*1024*1024)).Decode(&req); err != nil {
		http.Error(w, "invalid batch-get json", http.StatusBadRequest)
		return
	}
	subpath, err := CleanSubpath(req.Subpath)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	dataRoot, scanRoot, status, err := s.openSubpathRoot(subpath, false)
	if err != nil {
		http.Error(w, err.Error(), status)
		return
	}
	defer func() {
		if scanRoot != dataRoot {
			_ = scanRoot.Close()
		}
		_ = dataRoot.Close()
	}()

	useGzip := strings.Contains(r.Header.Get("Accept-Encoding"), "gzip")
	w.Header().Set("Content-Type", "application/octet-stream")
	var out io.Writer = w
	var gzw *gzip.Writer
	if useGzip {
		w.Header().Set("Content-Encoding", "gzip")
		gzw = gzip.NewWriter(w)
		out = gzw
		defer gzw.Close()
	}
	bw := bufio.NewWriterSize(out, 64*1024)

	for _, rawRel := range req.Files {
		rel, cleanErr := cleanFileRel(rawRel)
		if cleanErr != nil {
			_ = writeFrameHeader(bw, BatchGetFileMeta{Rel: rawRel, Status: BatchStatusError, Error: cleanErr.Error()})
			continue
		}
		f, oerr := scanRoot.Open(rel)
		if oerr != nil {
			st := BatchStatusError
			if errors.Is(oerr, os.ErrNotExist) {
				st = BatchStatusNotFound
			}
			_ = writeFrameHeader(bw, BatchGetFileMeta{Rel: rel, Status: st, Error: oerr.Error()})
			continue
		}
		fi, serr := f.Stat()
		if serr != nil || !fi.Mode().IsRegular() {
			_ = f.Close()
			errMsg := "not a regular file"
			if serr != nil {
				errMsg = serr.Error()
			}
			_ = writeFrameHeader(bw, BatchGetFileMeta{Rel: rel, Status: BatchStatusError, Error: errMsg})
			continue
		}
		size := fi.Size()
		meta := BatchGetFileMeta{
			Rel:        rel,
			Status:     BatchStatusOK,
			Size:       size,
			ModTimeSec: fi.ModTime().UTC().Unix(),
			Ver:        fileVersionToken(fi),
		}
		if err := writeFrameHeader(bw, meta); err != nil {
			_ = f.Close()
			return
		}
		n, cerr := io.CopyN(bw, f, size)
		_ = f.Close()
		if cerr != nil || n != size {
			// File shrank mid-read or client disconnected: abort stream without Done trailer
			// so the client detects truncation cleanly.
			return
		}
	}

	_ = writeFrameHeader(bw, BatchGetFileMeta{Done: true})
	_ = bw.Flush()
	if gzw != nil {
		_ = gzw.Close()
	}
}

func (s *Server) handleBatchDelete(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if !s.writeAllowed() {
		http.Error(w, "forbidden: batch-delete requires read-write access", http.StatusForbidden)
		return
	}

	var req BatchDeleteRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 4*1024*1024)).Decode(&req); err != nil {
		http.Error(w, "invalid batch-delete json", http.StatusBadRequest)
		return
	}
	subpath, err := CleanSubpath(req.Subpath)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	dataRoot, scanRoot, status, err := s.openSubpathRoot(subpath, false)
	if err != nil {
		http.Error(w, err.Error(), status)
		return
	}
	defer func() {
		if scanRoot != dataRoot {
			_ = scanRoot.Close()
		}
		_ = dataRoot.Close()
	}()

	results := make([]BatchFileResult, len(req.Items))
	touchedDirs := make(map[string]struct{})
	for i, it := range req.Items {
		results[i] = BatchFileResult{Rel: it.Rel, Status: BatchStatusError}
		rel, cleanErr := cleanFileRel(it.Rel)
		if cleanErr != nil {
			results[i].Error = cleanErr.Error()
			continue
		}
		fi, lerr := scanRoot.Lstat(rel)
		if lerr != nil {
			if errors.Is(lerr, os.ErrNotExist) {
				results[i].Status = BatchStatusNotFound
				continue
			}
			results[i].Error = lerr.Error()
			continue
		}
		if fi.IsDir() {
			results[i].Status = BatchStatusConflict
			results[i].Error = "target is a directory"
			continue
		}
		if !it.Force && it.ExpectedVer != "" && fileVersionToken(fi) != it.ExpectedVer {
			results[i].Status = BatchStatusConflict
			results[i].CurrentVer = fileVersionToken(fi)
			results[i].Size = fi.Size()
			results[i].ModTimeSec = fi.ModTime().UTC().Unix()
			continue
		}
		if err := scanRoot.Remove(rel); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				results[i].Status = BatchStatusNotFound
				continue
			}
			results[i].Error = err.Error()
			continue
		}
		results[i].Status = BatchStatusOK
		touchedDirs[path.Dir(rel)] = struct{}{}
	}

	if !s.SkipFsync {
		for dir := range touchedDirs {
			syncRootDir(scanRoot, dir)
		}
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(BatchDeleteResponse{Results: results})
}

// BatchPut streams a batch of local files to POST /v1/sync/batch-put over gzip.
func (c *Client) BatchPut(ctx context.Context, subpath string, items []BatchPutItem) (*BatchPutResponse, error) {
	if c == nil {
		return nil, errors.New("syncrpc: nil client")
	}
	bctx, cancel := context.WithTimeout(ctx, c.batchTimeout)
	defer cancel()

	pr, pw := io.Pipe()
	go func() {
		gzw := gzip.NewWriter(pw)
		bw := bufio.NewWriterSize(gzw, 64*1024)
		var writeErr error
		defer func() {
			if writeErr == nil {
				writeErr = bw.Flush()
			}
			if writeErr == nil {
				writeErr = gzw.Close()
			}
			_ = pw.CloseWithError(writeErr)
		}()

		if writeErr = writeFrameHeader(bw, batchPutHeader{Subpath: subpath}); writeErr != nil {
			return
		}
		for _, it := range items {
			if err := bctx.Err(); err != nil {
				writeErr = err
				return
			}
			f, err := os.Open(it.LocalPath)
			if err != nil {
				writeErr = fmt.Errorf("open local %q: %w", it.LocalPath, err)
				return
			}
			fi, err := f.Stat()
			if err != nil {
				_ = f.Close()
				writeErr = fmt.Errorf("stat local %q: %w", it.LocalPath, err)
				return
			}
			meta := it.Meta
			meta.Size = fi.Size()
			meta.ModTimeSec = fi.ModTime().UTC().Unix()
			if writeErr = writeFrameHeader(bw, meta); writeErr != nil {
				_ = f.Close()
				return
			}
			n, cerr := io.CopyN(bw, f, meta.Size)
			_ = f.Close()
			if cerr != nil || n != meta.Size {
				writeErr = fmt.Errorf("read local %q: %w", it.LocalPath, cerr)
				return
			}
		}
		writeErr = writeFrameEOF(bw)
	}()

	req, err := http.NewRequestWithContext(bctx, http.MethodPost, c.baseURL+"/v1/sync/batch-put", pr)
	if err != nil {
		_ = pr.Close()
		return nil, err
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set("Content-Encoding", "gzip")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusForbidden {
		return nil, ErrAccessDenied
	}
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("syncrpc batch-put HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(msg)))
	}
	var out BatchPutResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, fmt.Errorf("syncrpc decode batch-put response: %w", err)
	}
	return &out, nil
}

// BatchGet requests a batch of remote files and invokes onFile for each streamed
// file with an io.Reader bounded to meta.Size. The callback MUST drain or read r
// completely (BatchGet drains any unread tail automatically).
func (c *Client) BatchGet(ctx context.Context, subpath string, files []string, onFile func(meta BatchGetFileMeta, r io.Reader) error) error {
	if c == nil {
		return errors.New("syncrpc: nil client")
	}
	bctx, cancel := context.WithTimeout(ctx, c.batchTimeout)
	defer cancel()

	reqBody, err := json.Marshal(BatchGetRequest{Subpath: subpath, Files: files})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(bctx, http.MethodPost, c.baseURL+"/v1/sync/batch-get", strings.NewReader(string(reqBody)))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept-Encoding", "gzip")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusForbidden {
		return ErrAccessDenied
	}
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("syncrpc batch-get HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(msg)))
	}

	var reader io.Reader = resp.Body
	if strings.EqualFold(resp.Header.Get("Content-Encoding"), "gzip") {
		gzr, gerr := gzip.NewReader(resp.Body)
		if gerr != nil {
			return fmt.Errorf("syncrpc batch-get gzip open: %w", gerr)
		}
		defer gzr.Close()
		reader = gzr
	}
	br := bufio.NewReaderSize(reader, 64*1024)

	sawDone := false
	for {
		var meta BatchGetFileMeta
		isEOF, err := readFrameHeader(br, &meta)
		if err != nil {
			return fmt.Errorf("syncrpc batch-get read header: %w", err)
		}
		if isEOF || meta.Done {
			sawDone = true
			break
		}
		lr := &io.LimitedReader{R: br, N: meta.Size}
		if onFile != nil {
			if err := onFile(meta, lr); err != nil {
				return err
			}
		}
		if lr.N > 0 {
			if _, derr := io.CopyN(io.Discard, lr, lr.N); derr != nil {
				return fmt.Errorf("syncrpc batch-get drain %q: %w", meta.Rel, derr)
			}
		}
	}
	if !sawDone {
		return ErrIncompleteStream
	}
	return nil
}

// BatchDelete sends a batch of CAS-checked remote file deletions.
func (c *Client) BatchDelete(ctx context.Context, subpath string, items []BatchDeleteItem) (*BatchDeleteResponse, error) {
	if c == nil {
		return nil, errors.New("syncrpc: nil client")
	}
	bctx, cancel := context.WithTimeout(ctx, c.batchTimeout)
	defer cancel()

	reqBody, err := json.Marshal(BatchDeleteRequest{Subpath: subpath, Items: items})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(bctx, http.MethodPost, c.baseURL+"/v1/sync/batch-delete", strings.NewReader(string(reqBody)))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusForbidden {
		return nil, ErrAccessDenied
	}
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("syncrpc batch-delete HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(msg)))
	}
	var out BatchDeleteResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, fmt.Errorf("syncrpc decode batch-delete response: %w", err)
	}
	return &out, nil
}

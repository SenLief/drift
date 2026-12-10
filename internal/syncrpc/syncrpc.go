// Package syncrpc provides a lightweight, zero-rclone HTTP-over-Tailcat RPC
// protocol for fast remote directory manifest scanning (and future batched
// small-file transfers). It depends only on the Go standard library and
// tailscale/tailcat types, so it can be shared cleanly with mobile/core.
package syncrpc

import (
	"bufio"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	// VirtualPort is the Tailcat virtual TCP port serving SyncRPC inside the
	// WireGuard tunnel (alongside SFTP on port 22 and Drop on port 7777).
	VirtualPort uint16 = 7778

	DefaultProbeTimeout    = 1500 * time.Millisecond
	DefaultManifestTimeout = 60 * time.Second
	DefaultBatchTimeout    = 120 * time.Second

	// TempFilePrefix marks atomic staging files that must be excluded from scans
	// and reaped if orphaned beyond StaleTempMaxAge.
	TempFilePrefix  = ".drift-tmp-"
	StaleTempMaxAge = time.Hour

	// ProtocolVersion identifies the SyncRPC wire format.
	ProtocolVersion = 1
)

// AccessMode mirrors tailcat.FileServeMode so SyncRPC enforces identical
// read/write visibility policies as the SFTP file service.
type AccessMode int

const (
	AccessRO AccessMode = iota
	AccessRW
	AccessWO
	AccessWOPlus
)

// CapabilitiesResponse is returned by GET /v1/capabilities.
type CapabilitiesResponse struct {
	ProtocolVersion int      `json:"protocol_version"`
	Features        []string `json:"features"`
	ReadOnly        bool     `json:"read_only,omitempty"`
}

// ManifestRequest is sent to POST /v1/sync/manifest.
type ManifestRequest struct {
	Subpath string `json:"subpath"`
}

// ManifestEntry describes a single file in the remote directory tree.
type ManifestEntry struct {
	Rel     string `json:"rel"`
	Size    int64  `json:"size"`
	ModTime int64  `json:"mtime_sec"`
	Ver     string `json:"ver,omitempty"`
}

// manifestLine is the NDJSON streaming frame format for /v1/sync/manifest.
// Exactly one of Header, Entry, or Trailer is set per line.
type manifestLine struct {
	Header  *manifestHeader  `json:"h,omitempty"`
	Entry   *ManifestEntry   `json:"e,omitempty"`
	Trailer *manifestTrailer `json:"t,omitempty"`
}

type manifestHeader struct {
	DirMissing bool `json:"dir_missing,omitempty"`
}

type manifestTrailer struct {
	Done        bool     `json:"done"`
	ETag        string   `json:"etag,omitempty"` // Reserved for Phase 3.
	UnknownDirs []string `json:"unknown_dirs,omitempty"`
	Error       string   `json:"error,omitempty"`
}

// ManifestResult is the parsed output returned to the caller.
type ManifestResult struct {
	Files       []ManifestEntry
	DirMissing  bool
	UnknownDirs []string
	ETag        string
}

// ErrAccessDenied indicates the server refused manifest access (e.g. write-only mode).
var ErrAccessDenied = errors.New("syncrpc: access denied")

// ErrInvalidSubpath indicates a path traversal or invalid subpath request.
var ErrInvalidSubpath = errors.New("syncrpc: invalid subpath")

// ErrIncompleteStream indicates the manifest stream ended before the done trailer.
var ErrIncompleteStream = errors.New("syncrpc: incomplete manifest stream")

// CleanSubpath validates and normalizes a project subpath relative to DataDir.
// Empty string or "." refers to the data root itself. Any "..", NUL byte, or
// backslash-escape attempt is rejected.
func CleanSubpath(raw string) (string, error) {
	if strings.ContainsRune(raw, 0) {
		return "", fmt.Errorf("%w: contains NUL byte", ErrInvalidSubpath)
	}
	if strings.Contains(raw, "\\") {
		return "", fmt.Errorf("%w: contains backslash", ErrInvalidSubpath)
	}
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == "." || trimmed == "/" {
		return ".", nil
	}
	// Reject any explicit ".." segment before cleaning.
	for _, seg := range strings.Split(trimmed, "/") {
		if seg == ".." {
			return "", fmt.Errorf("%w: parent traversal not allowed", ErrInvalidSubpath)
		}
	}
	cleaned := strings.TrimPrefix(path.Clean("/"+trimmed), "/")
	if cleaned == "" || cleaned == "." {
		return ".", nil
	}
	if cleaned == ".." || strings.HasPrefix(cleaned, "../") {
		return "", fmt.Errorf("%w: escapes root", ErrInvalidSubpath)
	}
	return cleaned, nil
}

// Server serves SyncRPC endpoints confined to DataDir via os.Root.
type Server struct {
	DataDir   string
	Mode      AccessMode
	SkipFsync bool // Test/benchmark knob only; production always keeps fsync enabled.

	mux       *http.ServeMux
	srv       *http.Server
	reapStop  chan struct{}
	reapOnce  sync.Once

	noLinkMu    sync.RWMutex
	noLinkCache map[string]bool
	linkFn      func(root *os.Root, oldname, newname string) error
}

// NewServer creates a SyncRPC HTTP server rooted at dataDir with the given AccessMode.
func NewServer(dataDir string, mode AccessMode) *Server {
	s := &Server{
		DataDir:     dataDir,
		Mode:        mode,
		mux:         http.NewServeMux(),
		reapStop:    make(chan struct{}),
		noLinkCache: make(map[string]bool),
	}
	s.mux.HandleFunc("/v1/capabilities", s.handleCapabilities)
	s.mux.HandleFunc("/v1/sync/manifest", s.handleManifest)
	s.mux.HandleFunc("/v1/sync/batch-put", s.handleBatchPut)
	s.mux.HandleFunc("/v1/sync/batch-get", s.handleBatchGet)
	s.mux.HandleFunc("/v1/sync/batch-delete", s.handleBatchDelete)
	s.srv = &http.Server{
		Handler:           s.mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	return s
}

// Handler returns the http.Handler for direct testing or embedding.
func (s *Server) Handler() http.Handler {
	return s.mux
}

// Serve accepts incoming connections from ln (typically a Tailcat ChanListener)
// and starts a background reaper for stale .drift-tmp-* files.
func (s *Server) Serve(ln net.Listener) error {
	go s.reapLoop()
	err := s.srv.Serve(ln)
	s.stopReaper()
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// Shutdown gracefully stops the HTTP server and background temp-file reaper.
func (s *Server) Shutdown(ctx context.Context) error {
	s.stopReaper()
	return s.srv.Shutdown(ctx)
}

func (s *Server) stopReaper() {
	s.reapOnce.Do(func() {
		close(s.reapStop)
	})
}

func (s *Server) reapLoop() {
	_, _ = CleanupStaleTempFiles(s.DataDir, StaleTempMaxAge)
	tk := time.NewTicker(time.Hour)
	defer tk.Stop()
	for {
		select {
		case <-s.reapStop:
			return
		case <-tk.C:
			_, _ = CleanupStaleTempFiles(s.DataDir, StaleTempMaxAge)
		}
	}
}

// CleanupStaleTempFiles removes orphaned .drift-tmp-* files older than maxAge
// under dataDir and returns the number of files removed.
func CleanupStaleTempFiles(dataDir string, maxAge time.Duration) (int, error) {
	if strings.TrimSpace(dataDir) == "" {
		return 0, nil
	}
	cutoff := time.Now().Add(-maxAge)
	removed := 0
	err := filepath.WalkDir(dataDir, func(p string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return nil
		}
		if d.IsDir() {
			return nil
		}
		if !strings.HasPrefix(d.Name(), TempFilePrefix) {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return nil
		}
		if info.ModTime().Before(cutoff) {
			if err := os.Remove(p); err == nil {
				removed++
			}
		}
		return nil
	})
	return removed, err
}

func (s *Server) readAllowed() bool {
	return s.Mode == AccessRO || s.Mode == AccessRW
}

func (s *Server) writeAllowed() bool {
	return s.Mode == AccessRW
}

func (s *Server) handleCapabilities(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var features []string
	if s.readAllowed() {
		features = append(features, "manifest_v1", "batch_get_v1")
	}
	if s.writeAllowed() {
		features = append(features, "batch_put_v1", "batch_delete_v1")
	}
	resp := CapabilitiesResponse{
		ProtocolVersion: ProtocolVersion,
		Features:        features,
		ReadOnly:        s.Mode == AccessRO,
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

func (s *Server) handleManifest(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if !s.readAllowed() {
		http.Error(w, "forbidden: manifest requires read access", http.StatusForbidden)
		return
	}

	var req ManifestRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 64*1024)).Decode(&req); err != nil {
		http.Error(w, "invalid request json", http.StatusBadRequest)
		return
	}
	subpath, err := CleanSubpath(req.Subpath)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	dataRoot, err := os.OpenRoot(s.DataDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			s.writeDirMissing(w, r)
			return
		}
		http.Error(w, fmt.Sprintf("open data root: %v", err), http.StatusInternalServerError)
		return
	}
	defer dataRoot.Close()

	var scanRoot *os.Root
	if subpath == "." {
		scanRoot = dataRoot
	} else {
		// Verify subpath exists and does not escape dataRoot (including via symlink).
		info, statErr := dataRoot.Stat(subpath)
		if statErr != nil {
			if errors.Is(statErr, os.ErrNotExist) {
				s.writeDirMissing(w, r)
				return
			}
			// EACCES or symlink escape outside dataRoot -> fail-closed.
			status := http.StatusInternalServerError
			if errors.Is(statErr, os.ErrPermission) || strings.Contains(statErr.Error(), "escapes from parent") {
				status = http.StatusForbidden
			}
			http.Error(w, fmt.Sprintf("stat subpath: %v", statErr), status)
			return
		}
		if !info.IsDir() {
			http.Error(w, "subpath is not a directory", http.StatusBadRequest)
			return
		}
		subRoot, openErr := dataRoot.OpenRoot(subpath)
		if openErr != nil {
			if errors.Is(openErr, os.ErrNotExist) {
				s.writeDirMissing(w, r)
				return
			}
			status := http.StatusInternalServerError
			if errors.Is(openErr, os.ErrPermission) || strings.Contains(openErr.Error(), "escapes from parent") {
				status = http.StatusForbidden
			}
			http.Error(w, fmt.Sprintf("open subpath root: %v", openErr), status)
			return
		}
		defer subRoot.Close()
		scanRoot = subRoot
	}

	// Stream NDJSON (+ gzip if accepted by client) so large trees do not buffer in RAM.
	useGzip := strings.Contains(r.Header.Get("Accept-Encoding"), "gzip")
	w.Header().Set("Content-Type", "application/x-ndjson; charset=utf-8")
	var out io.Writer = w
	var gzw *gzip.Writer
	if useGzip {
		w.Header().Set("Content-Encoding", "gzip")
		gzw = gzip.NewWriter(w)
		out = gzw
		defer gzw.Close()
	}
	bw := bufio.NewWriterSize(out, 32*1024)
	enc := json.NewEncoder(bw)
	enc.SetEscapeHTML(false)

	if err := enc.Encode(manifestLine{Header: &manifestHeader{}}); err != nil {
		return
	}

	var unknownDirs []string
	scanErr := walkRootManifest(r.Context(), scanRoot, func(entry ManifestEntry) error {
		return enc.Encode(manifestLine{Entry: &entry})
	}, func(unknownDir string) {
		unknownDirs = append(unknownDirs, unknownDir)
	})

	trailer := &manifestTrailer{
		Done:        scanErr == nil,
		UnknownDirs: unknownDirs,
	}
	if scanErr != nil {
		trailer.Error = scanErr.Error()
	}
	_ = enc.Encode(manifestLine{Trailer: trailer})
	_ = bw.Flush()
	if gzw != nil {
		_ = gzw.Close()
	}
}

func (s *Server) writeDirMissing(w http.ResponseWriter, r *http.Request) {
	useGzip := strings.Contains(r.Header.Get("Accept-Encoding"), "gzip")
	w.Header().Set("Content-Type", "application/x-ndjson; charset=utf-8")
	var out io.Writer = w
	var gzw *gzip.Writer
	if useGzip {
		w.Header().Set("Content-Encoding", "gzip")
		gzw = gzip.NewWriter(w)
		out = gzw
		defer gzw.Close()
	}
	enc := json.NewEncoder(out)
	_ = enc.Encode(manifestLine{Header: &manifestHeader{DirMissing: true}})
	_ = enc.Encode(manifestLine{Trailer: &manifestTrailer{Done: true}})
	if gzw != nil {
		_ = gzw.Close()
	}
}

type dirDevIno struct {
	dev uint64
	ino uint64
	ok  bool
}

func devInoOf(fi os.FileInfo) dirDevIno {
	if st, ok := fi.Sys().(*syscall.Stat_t); ok && st != nil {
		return dirDevIno{dev: uint64(st.Dev), ino: uint64(st.Ino), ok: true}
	}
	return dirDevIno{}
}

// isInternalPrunedDir prunes ONLY deterministic internal metadata directories
// at the project root (.drift and .agsync). All user-facing filtering (.git,
// .gitignore, .driftignore, extra_ignores) stays on the client via BuildFilter.
func isInternalPrunedDir(relPath string) bool {
	return relPath == ".drift" || relPath == ".agsync"
}

func walkRootManifest(ctx context.Context, scanRoot *os.Root, emit func(ManifestEntry) error, onUnknownDir func(string)) error {
	rootInfo, err := scanRoot.Stat(".")
	if err != nil {
		return err
	}
	activeAncestors := map[dirDevIno]bool{}
	if id := devInoOf(rootInfo); id.ok {
		activeAncestors[id] = true
	}
	return walkDirRecursive(ctx, scanRoot, scanRoot, "", activeAncestors, emit, onUnknownDir)
}

// walkDirRecursive opens each directory once via dirRoot.Open(".") and reads all
// FileInfo entries in a single Readdir(-1) call, eliminating O(depth) per-file
// openat/Lstat amplification while preserving full os.Root path confinement.
func walkDirRecursive(ctx context.Context, scanRoot, dirRoot *os.Root, prefix string, activeAncestors map[dirDevIno]bool, emit func(ManifestEntry) error, onUnknownDir func(string)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f, err := dirRoot.Open(".")
	if err != nil {
		return fmt.Errorf("open dir %q: %w", prefix, err)
	}
	infos, err := f.Readdir(-1)
	_ = f.Close()
	if err != nil {
		return fmt.Errorf("readdir %q: %w", prefix, err)
	}

	for _, info := range infos {
		if err := ctx.Err(); err != nil {
			return err
		}
		name := info.Name()
		if strings.HasPrefix(name, TempFilePrefix) {
			continue
		}
		rel := name
		if prefix != "" {
			rel = prefix + "/" + name
		}
		if isInternalPrunedDir(rel) {
			continue
		}

		// Mirror rclone/backend/sftp List() symlink handling:
		// Only non-regular, non-dir entries (symlinks) need a Stat against scanRoot
		// so intra-root relative symlinks (including "..") resolve identically to
		// tailcat.FileService while any symlink escaping scanRoot fails closed.
		fromSymlink := false
		if !info.Mode().IsRegular() && !info.IsDir() {
			targetInfo, serr := scanRoot.Stat(rel)
			if serr == nil {
				info = targetInfo
				fromSymlink = true
			}
			// If serr != nil (broken or escaping scanRoot), keep original Lstat info.
		}

		if info.IsDir() {
			id := devInoOf(info)
			if id.ok && activeAncestors[id] {
				// Record symlink cycle path as unknown_dir so clients never treat
				// entries underneath it as remotely deleted.
				if onUnknownDir != nil {
					onUnknownDir(filepath.ToSlash(rel))
				}
				continue
			}

			var (
				subRoot *os.Root
				oerr    error
			)
			if fromSymlink {
				subRoot, oerr = scanRoot.OpenRoot(rel)
			} else {
				subRoot, oerr = dirRoot.OpenRoot(name)
			}
			if oerr != nil {
				if errors.Is(oerr, os.ErrNotExist) {
					// Directory vanished concurrently between Readdir and OpenRoot -> skip.
					continue
				}
				return fmt.Errorf("open dir %q: %w", rel, oerr)
			}

			if id.ok {
				activeAncestors[id] = true
			}
			werr := walkDirRecursive(ctx, scanRoot, subRoot, rel, activeAncestors, emit, onUnknownDir)
			_ = subRoot.Close()
			if id.ok {
				delete(activeAncestors, id)
			}
			if werr != nil {
				return werr
			}
			continue
		}

		if err := emit(ManifestEntry{
			Rel:     filepath.ToSlash(rel),
			Size:    info.Size(),
			ModTime: info.ModTime().UTC().Unix(),
			Ver:     fileVersionToken(info),
		}); err != nil {
			return err
		}
	}
	return nil
}

// ClientOptions configures a SyncRPC HTTP client over a custom dialer (typically Tailcat).
type ClientOptions struct {
	DialContext     func(ctx context.Context, network, addr string) (net.Conn, error)
	BaseURL         string // Optional; defaults to "http://syncrpc.tailcat"
	ProbeTimeout    time.Duration
	ManifestTimeout time.Duration
	BatchTimeout    time.Duration
}

// Client invokes SyncRPC endpoints over a reusable HTTP/1.1 Keep-Alive connection.
type Client struct {
	baseURL         string
	httpClient      *http.Client
	transport       *http.Transport
	probeTimeout    time.Duration
	manifestTimeout time.Duration
	batchTimeout    time.Duration

	capMu           sync.Mutex
	capProbed       bool
	features        map[string]bool
}

// NewClient creates a SyncRPC client using the provided dialer.
func NewClient(opts ClientOptions) *Client {
	probeTO := opts.ProbeTimeout
	if probeTO <= 0 {
		probeTO = DefaultProbeTimeout
	}
	manifestTO := opts.ManifestTimeout
	if manifestTO <= 0 {
		manifestTO = DefaultManifestTimeout
	}
	batchTO := opts.BatchTimeout
	if batchTO <= 0 {
		batchTO = DefaultBatchTimeout
	}
	baseURL := strings.TrimRight(strings.TrimSpace(opts.BaseURL), "/")
	if baseURL == "" {
		baseURL = "http://syncrpc.tailcat"
	}
	tr := &http.Transport{
		DialContext:         opts.DialContext,
		MaxIdleConns:        4,
		MaxIdleConnsPerHost: 4,
		IdleConnTimeout:     5 * time.Minute,
		DisableCompression:  true, // We handle gzip explicitly on NDJSON/batch streams.
	}
	return &Client{
		baseURL:         baseURL,
		httpClient:      &http.Client{Transport: tr},
		transport:       tr,
		probeTimeout:    probeTO,
		manifestTimeout: manifestTO,
		batchTimeout:    batchTO,
	}
}

// Close releases idle keep-alive connections.
func (c *Client) Close() {
	if c != nil && c.transport != nil {
		c.transport.CloseIdleConnections()
	}
}

func (c *Client) probeCapabilities(ctx context.Context) map[string]bool {
	if c == nil {
		return nil
	}
	c.capMu.Lock()
	if c.capProbed {
		feats := c.features
		c.capMu.Unlock()
		return feats
	}
	c.capMu.Unlock()

	pctx, cancel := context.WithTimeout(ctx, c.probeTimeout)
	defer cancel()

	feats := map[string]bool{}
	req, err := http.NewRequestWithContext(pctx, http.MethodGet, c.baseURL+"/v1/capabilities", nil)
	if err == nil {
		resp, derr := c.httpClient.Do(req)
		if derr == nil {
			defer resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				var capResp CapabilitiesResponse
				if jerr := json.NewDecoder(io.LimitReader(resp.Body, 16*1024)).Decode(&capResp); jerr == nil {
					for _, f := range capResp.Features {
						feats[f] = true
					}
				}
			}
		}
	}

	c.capMu.Lock()
	c.capProbed = true
	c.features = feats
	c.capMu.Unlock()
	return feats
}

// SupportsManifest probes GET /v1/capabilities once per Client session (with
// ProbeTimeout) and caches the result.
func (c *Client) SupportsManifest(ctx context.Context) bool {
	return c.probeCapabilities(ctx)["manifest_v1"]
}

// SupportsBatchPut returns true if the server advertises batch_put_v1.
func (c *Client) SupportsBatchPut(ctx context.Context) bool {
	return c.probeCapabilities(ctx)["batch_put_v1"]
}

// SupportsBatchGet returns true if the server advertises batch_get_v1.
func (c *Client) SupportsBatchGet(ctx context.Context) bool {
	return c.probeCapabilities(ctx)["batch_get_v1"]
}

// SupportsBatchDelete returns true if the server advertises batch_delete_v1.
func (c *Client) SupportsBatchDelete(ctx context.Context) bool {
	return c.probeCapabilities(ctx)["batch_delete_v1"]
}

// Ping measures a single HTTP round-trip latency against GET /v1/capabilities
// over the client's transport (useful for real-device RTT measurement).
func (c *Client) Ping(ctx context.Context) (time.Duration, error) {
	if c == nil {
		return 0, errors.New("syncrpc: nil client")
	}
	pctx, cancel := context.WithTimeout(ctx, c.probeTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(pctx, http.MethodGet, c.baseURL+"/v1/capabilities", nil)
	if err != nil {
		return 0, err
	}
	t0 := time.Now()
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, err
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("syncrpc ping status %d", resp.StatusCode)
	}
	return time.Since(t0), nil
}

// FetchManifest requests a streamed, gzip-compressed NDJSON manifest for subpath
// using ManifestTimeout. It strictly requires the final Done=true trailer; any
// mid-stream truncation returns ErrIncompleteStream.
func (c *Client) FetchManifest(ctx context.Context, subpath string) (*ManifestResult, error) {
	if c == nil {
		return nil, errors.New("syncrpc: nil client")
	}
	mctx, cancel := context.WithTimeout(ctx, c.manifestTimeout)
	defer cancel()

	bodyBytes, err := json.Marshal(ManifestRequest{Subpath: subpath})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(mctx, http.MethodPost, c.baseURL+"/v1/sync/manifest", strings.NewReader(string(bodyBytes)))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept-Encoding", "gzip")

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
		return nil, fmt.Errorf("syncrpc manifest HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(msg)))
	}

	var reader io.Reader = resp.Body
	if strings.EqualFold(resp.Header.Get("Content-Encoding"), "gzip") {
		gzr, gerr := gzip.NewReader(resp.Body)
		if gerr != nil {
			return nil, fmt.Errorf("syncrpc gzip open: %w", gerr)
		}
		defer gzr.Close()
		reader = gzr
	}

	sc := bufio.NewScanner(reader)
	// Allow up to 1 MiB per NDJSON line for deeply nested UTF-8 paths.
	sc.Buffer(make([]byte, 64*1024), 1024*1024)

	res := &ManifestResult{}
	sawDone := false
	for sc.Scan() {
		lineBytes := sc.Bytes()
		if len(lineBytes) == 0 {
			continue
		}
		var frame manifestLine
		if err := json.Unmarshal(lineBytes, &frame); err != nil {
			return nil, fmt.Errorf("syncrpc decode frame: %w", err)
		}
		switch {
		case frame.Header != nil:
			res.DirMissing = frame.Header.DirMissing
		case frame.Entry != nil:
			res.Files = append(res.Files, *frame.Entry)
		case frame.Trailer != nil:
			res.ETag = frame.Trailer.ETag
			res.UnknownDirs = frame.Trailer.UnknownDirs
			if frame.Trailer.Error != "" {
				return nil, fmt.Errorf("syncrpc remote scan error: %s", frame.Trailer.Error)
			}
			if frame.Trailer.Done {
				sawDone = true
			}
		}
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("syncrpc stream read: %w", err)
	}
	if !sawDone {
		return nil, ErrIncompleteStream
	}
	return res, nil
}

package drop

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	VirtualPort              = 7777
	tokenTTL                 = time.Hour
	maxOfferBody             = 1 << 20 // 1 MiB
	maxActiveSessions        = 64
	maxUploadRetries         = 3
	PairTokenHeader          = "X-Drift-Pair-Token"
	parallelChunkMinFileSize = 8 << 20 // 8 MiB: split large files across parallel HTTP streams
	parallelChunkSizeMedium  = 2 << 20 // 2 MiB chunks for 8..64 MiB files
	parallelChunkSizeLarge   = 4 << 20 // 4 MiB chunks for >64 MiB files
)

// ErrUnpaired indicates the remote device is reachable, but has removed this peer's
// pairing token and requires scanning a fresh pairing QR code.
var ErrUnpaired = errors.New("peer removed pairing: please scan QR code to pair again")

// DERPNode describes a single custom DERP relay server entry shared across
// config, pairing exchange, and sender-side failover.
type DERPNode struct {
	Name             string `yaml:"name,omitempty" json:"name,omitempty"`
	Host             string `yaml:"host" json:"host"`
	DERPPort         int    `yaml:"derp_port,omitempty" json:"derp_port,omitempty"`
	STUNPort         int    `yaml:"stun_port,omitempty" json:"stun_port,omitempty"`
	IPv4             string `yaml:"ipv4,omitempty" json:"ipv4,omitempty"`
	InsecureForTests bool   `yaml:"insecure_for_tests,omitempty" json:"insecure_for_tests,omitempty"`
	Disabled         bool   `yaml:"disabled,omitempty" json:"disabled,omitempty"`
}

type PairRequest struct {
	PairCode       string     `json:"pair_code"`
	PeerName       string     `json:"peer_name"`
	PeerNodeKey    string     `json:"peer_node_key,omitempty"`
	PeerLANURL     string     `json:"peer_lan_url,omitempty"`
	PeerLANURLs    []string   `json:"peer_lan_urls,omitempty"`
	PeerTailcatURL string     `json:"peer_tailcat_url,omitempty"`
	PairToken      string     `json:"pair_token"`
	DERPNodes      []DERPNode `json:"derp_nodes,omitempty"`
}

type PairResponse struct {
	Accepted   bool       `json:"accepted"`
	Reason     string     `json:"reason,omitempty"`
	DeviceName string     `json:"device_name,omitempty"`
	NodeKey    string     `json:"node_key,omitempty"`
	LANURL     string     `json:"lan_url,omitempty"`
	LANURLs    []string   `json:"lan_urls,omitempty"`
	TailcatURL string     `json:"tailcat_url,omitempty"`
	PairToken  string     `json:"pair_token,omitempty"`
	DERPNodes  []DERPNode `json:"derp_nodes,omitempty"`
}

type PairCheckRequest struct {
	PairToken      string     `json:"pair_token"`
	PeerName       string     `json:"peer_name,omitempty"`
	PeerNodeKey    string     `json:"peer_node_key,omitempty"`
	PeerLANURL     string     `json:"peer_lan_url,omitempty"`
	PeerLANURLs    []string   `json:"peer_lan_urls,omitempty"`
	PeerTailcatURL string     `json:"peer_tailcat_url,omitempty"`
	DERPNodes      []DERPNode `json:"derp_nodes,omitempty"`
}

type PairCheckResponse struct {
	Valid      bool       `json:"valid"`
	Reason     string     `json:"reason,omitempty"`
	DeviceName string     `json:"device_name,omitempty"`
	NodeKey    string     `json:"node_key,omitempty"`
	LANURL     string     `json:"lan_url,omitempty"`
	LANURLs    []string   `json:"lan_urls,omitempty"`
	TailcatURL string     `json:"tailcat_url,omitempty"`
	DERPNodes  []DERPNode `json:"derp_nodes,omitempty"`
}

var uploadBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 256*1024)
		return &b
	},
}

type FileItem struct {
	RelPath     string `json:"rel_path"`
	Size        int64  `json:"size"`
	ModTimeSec  int64  `json:"mod_time_sec,omitempty"`
	ForceUpload bool   `json:"force_upload,omitempty"`
}

type OfferRequest struct {
	SenderName   string     `json:"sender_name"`
	Files        []FileItem `json:"files,omitempty"`
	Text         string     `json:"text,omitempty"`
	BackupTask   string     `json:"backup_task,omitempty"`   // non-empty enables incremental backup mode
	ConflictMode string     `json:"conflict_mode,omitempty"` // keep_versions (default) | overwrite | skip
	MaxVersions  int        `json:"max_versions,omitempty"`  // 0=default(5), <0=unlimited, >0=keep N versions
	SkipSameSize bool       `json:"skip_same_size,omitempty"`
}

type OfferResponse struct {
	Accepted       bool     `json:"accepted"`
	Token          string   `json:"token,omitempty"`
	Reason         string   `json:"reason,omitempty"`
	ParallelChunks bool     `json:"parallel_chunks,omitempty"`
	SkipPaths      []string `json:"skip_paths,omitempty"`
}

type TextRequest struct {
	SenderName string `json:"sender_name"`
	Text       string `json:"text"`
}

type TextResponse struct {
	Accepted bool   `json:"accepted"`
	Reason   string `json:"reason,omitempty"`
}

type uploadStatusResponse struct {
	Received  int64 `json:"received"`
	Completed bool  `json:"completed,omitempty"`
}

// TransferProgress reports live progress for either sending or receiving a Drop transfer.
type TransferProgress struct {
	Direction  string // "send" or "receive"
	PeerName   string
	BackupTask string // non-empty when transfer belongs to an incremental backup
	FileName   string
	FileIndex  int // 1-based
	FileCount  int
	BytesDone  int64
	BytesTotal int64
	SpeedBPS   float64
	Percent    float64 // 0..1
	Paused     bool
	Done       bool
}

// PauseController coordinates repeatable pause/resume cycles for a Drop transfer.
type PauseController struct {
	mu       sync.Mutex
	paused   bool
	pausedCh chan struct{} // closed while paused
	resumed  chan struct{} // closed when resumed
}

func NewPauseController() *PauseController {
	return &PauseController{
		pausedCh: make(chan struct{}),
	}
}

func (p *PauseController) Pause() {
	p.mu.Lock()
	if !p.paused {
		p.paused = true
		p.resumed = make(chan struct{})
		close(p.pausedCh)
	}
	p.mu.Unlock()
}

func (p *PauseController) Resume() {
	p.mu.Lock()
	if p.paused {
		p.paused = false
		p.pausedCh = make(chan struct{})
		close(p.resumed)
	}
	p.mu.Unlock()
}

func (p *PauseController) IsPaused() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.paused
}

func (p *PauseController) pausedNotify() <-chan struct{} {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.pausedCh
}

func (p *PauseController) Wait(ctx context.Context) error {
	for {
		p.mu.Lock()
		if !p.paused {
			p.mu.Unlock()
			return nil
		}
		ch := p.resumed
		p.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

type ChanListener struct {
	ch     chan net.Conn
	closed chan struct{}
	once   sync.Once
}

func NewChanListener() *ChanListener {
	return &ChanListener{
		ch:     make(chan net.Conn, 32),
		closed: make(chan struct{}),
	}
}

func (l *ChanListener) Enqueue(c net.Conn) {
	select {
	case <-l.closed:
		_ = c.Close()
		return
	default:
	}
	select {
	case l.ch <- c:
	case <-l.closed:
		_ = c.Close()
	}
}

func (l *ChanListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.ch:
		return c, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *ChanListener) Close() error {
	l.once.Do(func() {
		close(l.closed)
		for {
			select {
			case c := <-l.ch:
				_ = c.Close()
			default:
				return
			}
		}
	})
	return nil
}

func (l *ChanListener) Addr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: VirtualPort}
}

type parallelFileState struct {
	partPath       string
	file           *os.File
	total          int64
	completed      map[int64]int64 // chunk offset -> length (pairwise disjoint)
	bytesCommitted int64
	activeWriters  int
}

func (st *parallelFileState) chunkOverlap(offset, length int64) (exactDup bool, overlaps bool) {
	end := offset + length
	for o, l := range st.completed {
		if o == offset && l == length {
			return true, false
		}
		if offset < o+l && o < end {
			return false, true
		}
	}
	return false, false
}

type dropSession struct {
	senderName    string
	absRecv       string
	backupRoot    string
	backupTask    string
	conflictMode  string
	maxVersions   int
	skippedCount  int
	receivedFiles []string
	totalBytes    int64
	fileCount     int
	filesDone     int
	bytesDone     int64
	inFlightBytes atomic.Int64
	startTimeNano atomic.Int64
	lastEmitNano  atomic.Int64
	expiresAt     time.Time

	sessionMu   sync.RWMutex
	fileLocksMu sync.Mutex
	fileLocks   map[string]*sync.Mutex
	dirsMu      sync.Mutex
	createdDirs map[string]struct{}

	partials  map[string]string             // sanitized rel -> .drift-part abs path
	chunks    map[string]*parallelFileState // sanitized rel -> active parallel chunk state
	completed map[string]bool               // sanitized rel -> already promoted to final file
}

func (s *dropSession) lockFile(rel string) *sync.Mutex {
	s.fileLocksMu.Lock()
	mu, ok := s.fileLocks[rel]
	if !ok {
		mu = &sync.Mutex{}
		s.fileLocks[rel] = mu
	}
	s.fileLocksMu.Unlock()
	mu.Lock()
	return mu
}

func (s *dropSession) ensureDir(dir string) error {
	s.dirsMu.Lock()
	_, ok := s.createdDirs[dir]
	s.dirsMu.Unlock()
	if ok {
		return nil
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	s.dirsMu.Lock()
	s.createdDirs[dir] = struct{}{}
	s.dirsMu.Unlock()
	return nil
}

func (s *dropSession) cleanupPartials() {
	for rel, st := range s.chunks {
		if st != nil && st.file != nil {
			_ = st.file.Close()
			st.file = nil
		}
		delete(s.chunks, rel)
	}
	for rel, p := range s.partials {
		_ = os.Remove(p)
		delete(s.partials, rel)
	}
}

type Receiver struct {
	ReceiveDir       string
	BackupDir        string // optional; defaults to filepath.Join(ReceiveDir, "Backups")
	Approve          func(OfferRequest) bool
	OnBackupReceived func(BackupReceiveEvent)
	OnReceived       func(savedPath string)
	OnTextReceived   func(senderName, text string)
	OnProgress       func(TransferProgress)
	OnPairRequest    func(req PairRequest) PairResponse
	OnPairCheck      func(req PairCheckRequest) PairCheckResponse

	mu       sync.Mutex
	sessions map[string]*dropSession
	srv      *http.Server
	reapOnce sync.Once
	stopOnce sync.Once
	stopReap chan struct{}
	reapWG   sync.WaitGroup
}

func NewReceiver(receiveDir string, approve func(OfferRequest) bool) *Receiver {
	r := &Receiver{
		ReceiveDir: receiveDir,
		Approve:    approve,
		sessions:   make(map[string]*dropSession),
		stopReap:   make(chan struct{}),
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/pair", r.handlePair)
	mux.HandleFunc("/v1/pair/check", r.handlePairCheck)
	mux.HandleFunc("/v1/offer", r.handleOffer)
	mux.HandleFunc("/v1/text", r.handleText)
	mux.HandleFunc("/v1/status", r.handleStatus)
	mux.HandleFunc("/v1/upload", r.handleUpload)
	mux.HandleFunc("/v1/complete", r.handleComplete)
	mux.HandleFunc("/v1/backup/versions", r.handleBackupVersions)
	mux.HandleFunc("/v1/backup/prune", r.handleBackupPrune)
	r.srv = &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 15 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    1 << 20,
	}
	return r
}

func (r *Receiver) startReaper() {
	r.reapOnce.Do(func() {
		r.reapWG.Add(1)
		go func() {
			defer r.reapWG.Done()
			tk := time.NewTicker(5 * time.Minute)
			defer tk.Stop()
			for {
				select {
				case <-r.stopReap:
					return
				case now := <-tk.C:
					r.mu.Lock()
					r.pruneExpiredLocked(now)
					r.mu.Unlock()
				}
			}
		}()
	})
}

func (r *Receiver) Serve(ln net.Listener) error {
	r.startReaper()
	return r.srv.Serve(ln)
}

func (r *Receiver) Shutdown(ctx context.Context) error {
	r.stopOnce.Do(func() {
		close(r.stopReap)
	})
	err := r.srv.Shutdown(ctx)
	r.reapWG.Wait()
	r.mu.Lock()
	for tok, sess := range r.sessions {
		sess.cleanupPartials()
		delete(r.sessions, tok)
	}
	r.mu.Unlock()
	return err
}

func newDropToken() (string, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	return "drop-" + hex.EncodeToString(raw[:]), nil
}

func (r *Receiver) pruneExpiredLocked(now time.Time) {
	for tok, sess := range r.sessions {
		if now.After(sess.expiresAt) {
			sess.cleanupPartials()
			delete(r.sessions, tok)
		}
	}
}

func sanitizeRelPath(p string) (string, error) {
	if p == "" || strings.ContainsRune(p, '\x00') {
		return "", fmt.Errorf("invalid path %q", p)
	}
	clean := filepath.Clean(filepath.FromSlash(p))
	if filepath.IsAbs(clean) || filepath.VolumeName(clean) != "" ||
		clean == "." || clean == ".." ||
		strings.HasPrefix(clean, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("invalid path %q", p)
	}
	return clean, nil
}

// openCollisionSafeFile atomically creates a unique file using O_EXCL so concurrent
// uploads targeting the same path never race or overwrite each other.
func openCollisionSafeFile(dst string) (*os.File, string, error) {
	f, err := os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err == nil {
		return f, dst, nil
	}
	if !errors.Is(err, os.ErrExist) {
		return nil, "", err
	}
	ext := filepath.Ext(dst)
	stem := strings.TrimSuffix(dst, ext)
	for i := 1; i < 10000; i++ {
		cand := fmt.Sprintf("%s (%d)%s", stem, i, ext)
		f, err := os.OpenFile(cand, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
		if err == nil {
			return f, cand, nil
		}
		if !errors.Is(err, os.ErrExist) {
			return nil, "", err
		}
	}
	cand := fmt.Sprintf("%s (%d)%s", stem, time.Now().UnixNano(), ext)
	f, err = os.OpenFile(cand, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, "", err
	}
	return f, cand, nil
}

// promotePartialToCollisionSafe moves partPath into dst (or a collision-safe sibling)
// without overwriting any existing file.
func promotePartialToCollisionSafe(partPath, dst string) (string, error) {
	// Reserve an exclusive final path then rename atomically over it.
	placeholder, finalPath, err := openCollisionSafeFile(dst)
	if err != nil {
		return "", err
	}
	_ = placeholder.Close()
	if err := os.Rename(partPath, finalPath); err != nil {
		_ = os.Remove(finalPath)
		return "", err
	}
	return finalPath, nil
}

func isReservedBackupPath(rel string) bool {
	return rel == BackupVersionsDir || strings.HasPrefix(rel, BackupVersionsDir+string(filepath.Separator))
}

func promoteSessionFile(sess *dropSession, partPath, target, rel string, modTimeSec int64) (string, error) {
	var (
		finalPath string
		err       error
	)
	if sess.backupTask != "" {
		finalPath, err = promoteBackupFile(sess.absRecv, partPath, target, rel, sess.conflictMode, sess.maxVersions)
	} else {
		finalPath, err = promotePartialToCollisionSafe(partPath, target)
	}
	if err != nil {
		return "", err
	}
	if modTimeSec > 0 {
		mt := time.Unix(modTimeSec, 0)
		_ = os.Chtimes(finalPath, mt, mt)
	}
	return finalPath, nil
}

func (r *Receiver) verifyRequestPairToken(w http.ResponseWriter, req *http.Request) bool {
	tok := strings.TrimSpace(req.Header.Get(PairTokenHeader))
	if tok == "" || r.OnPairCheck == nil {
		return true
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

func (r *Receiver) handlePair(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if r.OnPairRequest == nil {
		http.Error(w, "pairing not supported", http.StatusNotImplemented)
		return
	}
	var pr PairRequest
	if err := json.NewDecoder(io.LimitReader(req.Body, maxOfferBody)).Decode(&pr); err != nil {
		http.Error(w, "bad pair request", http.StatusBadRequest)
		return
	}
	resp := r.OnPairRequest(pr)
	w.Header().Set("Content-Type", "application/json")
	if !resp.Accepted {
		w.WriteHeader(http.StatusForbidden)
	}
	_ = json.NewEncoder(w).Encode(resp)
}

func (r *Receiver) handlePairCheck(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var pcr PairCheckRequest
	if err := json.NewDecoder(io.LimitReader(req.Body, maxOfferBody)).Decode(&pcr); err != nil {
		http.Error(w, "bad pair check request", http.StatusBadRequest)
		return
	}
	var resp PairCheckResponse
	if r.OnPairCheck != nil {
		resp = r.OnPairCheck(pcr)
	} else {
		resp = PairCheckResponse{Valid: true}
	}
	w.Header().Set("Content-Type", "application/json")
	if !resp.Valid {
		w.WriteHeader(http.StatusForbidden)
	}
	_ = json.NewEncoder(w).Encode(resp)
}

func (r *Receiver) handleOffer(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var offer OfferRequest
	if err := json.NewDecoder(io.LimitReader(req.Body, maxOfferBody)).Decode(&offer); err != nil {
		http.Error(w, "bad offer", http.StatusBadRequest)
		return
	}
	isBackup := strings.TrimSpace(offer.BackupTask) != ""
	if isBackup {
		if !r.verifyBackupAuth(w, req) {
			return
		}
	} else {
		if !r.verifyRequestPairToken(w, req) {
			return
		}
	}

	var (
		backupRoot   string
		backupTask   string
		conflictMode string
		maxVersions  int
		absRecv      string
		err          error
	)
	if isBackup {
		backupTask, err = SanitizeBackupTask(offer.BackupTask)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		offer.BackupTask = backupTask
		conflictMode, err = NormalizeConflictMode(offer.ConflictMode)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		offer.ConflictMode = conflictMode
		switch {
		case offer.MaxVersions < 0:
			maxVersions = 0 // unlimited
		case offer.MaxVersions == 0:
			maxVersions = DefaultBackupMaxVersions
		default:
			maxVersions = offer.MaxVersions
		}
		backupRoot, err = r.effectiveBackupRoot()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
	}

	accepted := true
	if !isBackup && r.Approve != nil {
		accepted = r.Approve(offer)
	}
	w.Header().Set("Content-Type", "application/json")
	if !accepted {
		_ = json.NewEncoder(w).Encode(OfferResponse{Accepted: false, Reason: "rejected by recipient"})
		return
	}
	tok, err := newDropToken()
	if err != nil {
		http.Error(w, "token generation failed", http.StatusInternalServerError)
		return
	}
	if isBackup {
		absRecv, _ = effectiveTaskDir(backupRoot, backupTask)
	} else {
		absRecv, err = filepath.Abs(r.ReceiveDir)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
	}
	if err := os.MkdirAll(absRecv, 0o755); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	var (
		totalBytes int64
		fileCount  int
		skipPaths  []string
	)
	for _, fi := range offer.Files {
		if isBackup && !fi.ForceUpload {
			if cleanRel, rerr := sanitizeRelPath(fi.RelPath); rerr == nil && !isReservedBackupPath(cleanRel) {
				dst := filepath.Join(absRecv, cleanRel)
				if st, serr := os.Stat(dst); serr == nil && !st.IsDir() && st.Size() == fi.Size {
					same := conflictMode == ConflictSkip || offer.SkipSameSize
					if !same && fi.ModTimeSec > 0 {
						diff := st.ModTime().Unix() - fi.ModTimeSec
						if diff >= -2 && diff <= 2 {
							same = true
						}
					}
					if same {
						skipPaths = append(skipPaths, fi.RelPath)
						continue
					}
				}
			}
		}
		totalBytes += fi.Size
		fileCount++
	}
	now := time.Now()
	if isBackup {
		_, _ = updateIncomingBackupMeta(backupRoot, backupTask, func(m *IncomingBackupMeta) {
			if strings.TrimSpace(offer.SenderName) != "" {
				m.SenderName = strings.TrimSpace(offer.SenderName)
			}
			m.ConflictMode = conflictMode
			m.MaxVersions = maxVersions
			if fileCount == 0 {
				m.LastReceivedAt = now.UnixMilli()
				m.LastReceivedCount = 0
				m.LastSkippedCount = len(skipPaths)
				m.LastReceivedBytes = 0
			}
		})
	}
	r.mu.Lock()
	r.pruneExpiredLocked(now)
	if len(r.sessions) >= maxActiveSessions {
		r.mu.Unlock()
		http.Error(w, "too many active drop sessions", http.StatusTooManyRequests)
		return
	}
	r.sessions[tok] = &dropSession{
		senderName:   offer.SenderName,
		absRecv:      absRecv,
		backupRoot:   backupRoot,
		backupTask:   backupTask,
		conflictMode: conflictMode,
		maxVersions:  maxVersions,
		skippedCount: len(skipPaths),
		totalBytes:   totalBytes,
		fileCount:    fileCount,
		expiresAt:    now.Add(tokenTTL),
		fileLocks:    make(map[string]*sync.Mutex),
		createdDirs:  map[string]struct{}{absRecv: {}},
		partials:     make(map[string]string),
		chunks:       make(map[string]*parallelFileState),
		completed:    make(map[string]bool),
	}
	r.mu.Unlock()
	if isBackup && fileCount == 0 && r.OnBackupReceived != nil {
		r.OnBackupReceived(BackupReceiveEvent{
			Task:          backupTask,
			SenderName:    strings.TrimSpace(offer.SenderName),
			LocalDir:      absRecv,
			ConflictMode:  conflictMode,
			ReceivedCount: 0,
			SkippedCount:  len(skipPaths),
			ReceivedBytes: 0,
			Timestamp:     now.UnixMilli(),
		})
	}
	_ = json.NewEncoder(w).Encode(OfferResponse{
		Accepted:       true,
		Token:          tok,
		ParallelChunks: true,
		SkipPaths:      skipPaths,
	})
}

func (r *Receiver) handleStatus(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	tok := req.URL.Query().Get("token")
	rel, err := sanitizeRelPath(req.URL.Query().Get("path"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	now := time.Now()
	r.mu.Lock()
	r.pruneExpiredLocked(now)
	sess, ok := r.sessions[tok]
	r.mu.Unlock()
	if !ok {
		http.Error(w, "unauthorized token", http.StatusUnauthorized)
		return
	}
	// Serialize with any in-flight upload on the same file so an interrupted write finishes
	// closing/promoting before we report the committed offset.
	sess.sessionMu.RLock()
	fileMu := sess.lockFile(rel)
	r.mu.Lock()
	partPath := sess.partials[rel]
	done := sess.completed[rel]
	r.mu.Unlock()
	var received int64
	if !done && partPath != "" {
		if fi, err := os.Stat(partPath); err == nil {
			received = fi.Size()
		}
	}
	fileMu.Unlock()
	sess.sessionMu.RUnlock()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(uploadStatusResponse{Received: received, Completed: done})
}

func (r *Receiver) handleUpload(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	q := req.URL.Query()
	tok := q.Get("token")
	now := time.Now()
	r.mu.Lock()
	r.pruneExpiredLocked(now)
	sess, ok := r.sessions[tok]
	var senderName string
	var absRecv string
	var sessTotalBytes int64
	var sessFileCount int
	if ok {
		sess.expiresAt = now.Add(tokenTTL)
		senderName = sess.senderName
		absRecv = sess.absRecv
		sessTotalBytes = sess.totalBytes
		sessFileCount = sess.fileCount
	}
	r.mu.Unlock()
	if !ok {
		http.Error(w, "unauthorized token", http.StatusUnauthorized)
		return
	}

	rel, err := sanitizeRelPath(q.Get("path"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if sess.backupTask != "" && isReservedBackupPath(rel) {
		http.Error(w, "reserved backup versions path", http.StatusBadRequest)
		return
	}
	var modTimeSec int64
	if raw := q.Get("mtime"); raw != "" {
		if v, perr := strconv.ParseInt(raw, 10, 64); perr == nil && v > 0 {
			modTimeSec = v
		}
	}
	var offset, expectedTotal int64
	if raw := q.Get("offset"); raw != "" {
		v, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || v < 0 {
			http.Error(w, "invalid offset", http.StatusBadRequest)
			return
		}
		offset = v
	}
	if raw := q.Get("total"); raw != "" {
		v, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || v < 0 {
			http.Error(w, "invalid total", http.StatusBadRequest)
			return
		}
		expectedTotal = v
	}
	resumable := q.Has("total")
	parallelChunk := q.Get("parallel") == "1" && resumable && q.Has("length")
	var chunkLen int64
	if parallelChunk {
		v, err := strconv.ParseInt(q.Get("length"), 10, 64)
		if err != nil || v <= 0 || offset+v > expectedTotal {
			http.Error(w, "invalid chunk length", http.StatusBadRequest)
			return
		}
		chunkLen = v
	}

	if absRecv == "" {
		absRecv, err = filepath.Abs(r.ReceiveDir)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
	}
	target := filepath.Join(absRecv, rel)
	checkRel, err := filepath.Rel(absRecv, target)
	if err != nil || checkRel == ".." || strings.HasPrefix(checkRel, ".."+string(filepath.Separator)) {
		http.Error(w, "invalid target path", http.StatusBadRequest)
		return
	}
	if err := sess.ensureDir(filepath.Dir(target)); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	sess.startTimeNano.CompareAndSwap(0, time.Now().UnixNano())

	emitProgress := func(force bool, extraBase int64) {
		if r.OnProgress == nil {
			return
		}
		nowNano := time.Now().UnixNano()
		if !force {
			prev := sess.lastEmitNano.Load()
			if nowNano-prev < int64(150*time.Millisecond) {
				return
			}
			if !sess.lastEmitNano.CompareAndSwap(prev, nowNano) {
				return
			}
		} else {
			sess.lastEmitNano.Store(nowNano)
		}
		r.mu.Lock()
		baseBytes := sess.bytesDone
		filesDone := sess.filesDone
		r.mu.Unlock()
		totalDone := baseBytes + extraBase + sess.inFlightBytes.Load()
		total := sessTotalBytes
		if total < totalDone {
			total = totalDone
		}
		var speed float64
		if startNano := sess.startTimeNano.Load(); startNano > 0 {
			if elapsed := time.Since(time.Unix(0, startNano)).Seconds(); elapsed > 0.05 {
				speed = float64(totalDone) / elapsed
			}
		}
		var pct float64
		if total > 0 {
			pct = min(max(float64(totalDone)/float64(total), 0), 1)
		}
		r.OnProgress(TransferProgress{
			Direction:  "receive",
			PeerName:   senderName,
			BackupTask: sess.backupTask,
			FileName:   filepath.Base(rel),
			FileIndex:  min(filesDone+1, max(sessFileCount, 1)),
			FileCount:  max(sessFileCount, 1),
			BytesDone:  totalDone,
			BytesTotal: total,
			SpeedBPS:   speed,
			Percent:    pct,
		})
	}

	if parallelChunk {
		r.handleParallelChunkUpload(w, req, sess, rel, target, offset, chunkLen, expectedTotal, modTimeSec, func(force bool) {
			emitProgress(force, 0)
		})
		return
	}

	var (
		f        *os.File
		partPath string
	)
	sess.sessionMu.RLock()
	defer sess.sessionMu.RUnlock()
	fileMu := sess.lockFile(rel)
	defer fileMu.Unlock()

	if resumable {
		r.mu.Lock()
		alreadyDone := sess.completed[rel]
		existingPart := sess.partials[rel]
		r.mu.Unlock()

		if alreadyDone {
			_, _ = io.Copy(io.Discard, req.Body)
			w.WriteHeader(http.StatusOK)
			return
		}

		if offset > 0 {
			if existingPart == "" {
				http.Error(w, "no partial upload for offset", http.StatusConflict)
				return
			}
			fi, err := os.Stat(existingPart)
			if err != nil || fi.Size() != offset {
				http.Error(w, "offset mismatch", http.StatusConflict)
				return
			}
			f, err = os.OpenFile(existingPart, os.O_WRONLY|os.O_APPEND, 0o644)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			partPath = existingPart
		} else {
			if existingPart != "" {
				_ = os.Remove(existingPart)
			}
			f, partPath, err = openCollisionSafeFile(target + ".drift-part")
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			r.mu.Lock()
			sess.partials[rel] = partPath
			r.mu.Unlock()
		}
	} else {
		f, partPath, err = openCollisionSafeFile(target)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
	}

	written, _, copyErr := r.streamUploadBody(
		req.Body,
		-1,
		sess,
		func(p []byte, _ int64) (int, error) { return f.Write(p) },
		func() { emitProgress(false, offset) },
	)
	closeErr := f.Close()

	if copyErr != nil || closeErr != nil {
		if !resumable {
			_ = os.Remove(partPath)
		}
		// Keep .drift-part for resumable uploads so sender can resume from committed offset.
		http.Error(w, "upload interrupted", http.StatusInternalServerError)
		return
	}

	if resumable && offset+written < expectedTotal {
		// Partial chunk received (e.g., sender paused cleanly); keep staging file for resume.
		emitProgress(true, offset)
		http.Error(w, "partial upload stored for resume", http.StatusPartialContent)
		return
	}

	finalPath := partPath
	if resumable {
		finalPath, err = promoteSessionFile(sess, partPath, target, rel, modTimeSec)
		if err != nil {
			_ = os.Remove(partPath)
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		r.mu.Lock()
		delete(sess.partials, rel)
		sess.completed[rel] = true
		sess.bytesDone += expectedTotal
		sess.filesDone++
		if sess.backupTask != "" {
			sess.receivedFiles = append(sess.receivedFiles, filepath.ToSlash(rel))
		}
		r.mu.Unlock()
	} else {
		r.mu.Lock()
		sess.completed[rel] = true
		sess.bytesDone += written
		sess.filesDone++
		if sess.backupTask != "" {
			sess.receivedFiles = append(sess.receivedFiles, filepath.ToSlash(rel))
		}
		r.mu.Unlock()
	}

	emitProgress(true, 0)
	if sess.backupTask == "" && r.OnReceived != nil {
		r.OnReceived(finalPath)
	}
	w.WriteHeader(http.StatusOK)
}

func (r *Receiver) streamUploadBody(
	body io.Reader,
	maxBytes int64,
	sess *dropSession,
	writeFn func(p []byte, writtenSoFar int64) (int, error),
	emitProgress func(),
) (written int64, overflow bool, copyErr error) {
	bufPtr := uploadBufPool.Get().(*[]byte)
	buf := *bufPtr
	defer uploadBufPool.Put(bufPtr)

	var (
		trackedInFlight        int64
		lastProgressCheckBytes int64
	)
	defer func() {
		if trackedInFlight > 0 {
			sess.inFlightBytes.Add(-trackedInFlight)
		}
	}()

	for {
		nr, er := body.Read(buf)
		if nr > 0 {
			if maxBytes >= 0 && written+int64(nr) > maxBytes {
				return written, true, nil
			}
			nw, ew := writeFn(buf[:nr], written)
			if nw > 0 {
				written += int64(nw)
				trackedInFlight += int64(nw)
				sess.inFlightBytes.Add(int64(nw))
				if r.OnProgress != nil && written-lastProgressCheckBytes >= 512*1024 {
					lastProgressCheckBytes = written
					emitProgress()
				}
			}
			if ew != nil {
				return written, false, ew
			}
			if nw != nr {
				return written, false, io.ErrShortWrite
			}
		}
		if er != nil {
			if er != io.EOF {
				return written, false, er
			}
			return written, false, nil
		}
	}
}

func (r *Receiver) handleParallelChunkUpload(
	w http.ResponseWriter,
	req *http.Request,
	sess *dropSession,
	rel, target string,
	offset, chunkLen, expectedTotal, modTimeSec int64,
	emitProgress func(force bool),
) {
	sess.sessionMu.RLock()
	defer sess.sessionMu.RUnlock()

	fileMu := sess.lockFile(rel)
	r.mu.Lock()
	alreadyDone := sess.completed[rel]
	st := sess.chunks[rel]
	existingPart := sess.partials[rel]
	r.mu.Unlock()

	if alreadyDone {
		fileMu.Unlock()
		_, _ = io.Copy(io.Discard, req.Body)
		w.WriteHeader(http.StatusOK)
		return
	}

	if st == nil {
		if existingPart != "" {
			_ = os.Remove(existingPart)
		}
		fInit, partPath, err := openCollisionSafeFile(target + ".drift-part")
		if err != nil {
			fileMu.Unlock()
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if err := fInit.Truncate(expectedTotal); err != nil {
			_ = fInit.Close()
			_ = os.Remove(partPath)
			fileMu.Unlock()
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		st = &parallelFileState{
			partPath:  partPath,
			file:      fInit,
			total:     expectedTotal,
			completed: make(map[int64]int64),
		}
		r.mu.Lock()
		sess.partials[rel] = partPath
		sess.chunks[rel] = st
		r.mu.Unlock()
	}
	if st.total != expectedTotal || st.file == nil {
		fileMu.Unlock()
		http.Error(w, "total size mismatch", http.StatusConflict)
		return
	}
	if exactDup, overlaps := st.chunkOverlap(offset, chunkLen); overlaps {
		fileMu.Unlock()
		http.Error(w, "overlapping chunk range", http.StatusConflict)
		return
	} else if exactDup {
		fileMu.Unlock()
		_, _ = io.Copy(io.Discard, req.Body)
		w.WriteHeader(http.StatusOK)
		return
	}
	sharedFile := st.file
	partPath := st.partPath
	st.activeWriters++
	fileMu.Unlock()

	written, overflow, copyErr := r.streamUploadBody(
		req.Body,
		chunkLen,
		sess,
		func(p []byte, off int64) (int, error) { return sharedFile.WriteAt(p, offset+off) },
		func() { emitProgress(false) },
	)

	tryPromoteLocked := func() (string, bool, error) {
		r.mu.Lock()
		alreadyPromoted := sess.completed[rel]
		r.mu.Unlock()
		if alreadyPromoted || st.bytesCommitted != expectedTotal || st.activeWriters != 0 || st.file == nil {
			return "", false, nil
		}
		closeErr := st.file.Close()
		st.file = nil
		if closeErr != nil {
			return "", false, closeErr
		}
		fp, err := promoteSessionFile(sess, partPath, target, rel, modTimeSec)
		if err != nil {
			return "", false, err
		}
		r.mu.Lock()
		delete(sess.partials, rel)
		delete(sess.chunks, rel)
		sess.completed[rel] = true
		sess.filesDone++
		if sess.backupTask != "" {
			sess.receivedFiles = append(sess.receivedFiles, filepath.ToSlash(rel))
		}
		r.mu.Unlock()
		return fp, true, nil
	}
	notifyPromoted := func(fp string, ok bool) {
		if ok {
			emitProgress(true)
			if sess.backupTask == "" && r.OnReceived != nil {
				r.OnReceived(fp)
			}
		}
	}

	fileMu.Lock()
	st.activeWriters--
	if overflow {
		fp, promoted, _ := tryPromoteLocked()
		fileMu.Unlock()
		notifyPromoted(fp, promoted)
		http.Error(w, "chunk exceeds declared length", http.StatusBadRequest)
		return
	}
	if copyErr != nil {
		fp, promoted, _ := tryPromoteLocked()
		fileMu.Unlock()
		notifyPromoted(fp, promoted)
		http.Error(w, "upload interrupted", http.StatusInternalServerError)
		return
	}
	if written < chunkLen {
		fp, promoted, _ := tryPromoteLocked()
		fileMu.Unlock()
		if promoted {
			notifyPromoted(fp, true)
		} else {
			emitProgress(true)
		}
		http.Error(w, "partial chunk stored for retry", http.StatusPartialContent)
		return
	}

	dup, overlaps := st.chunkOverlap(offset, chunkLen)
	if overlaps {
		fp, promoted, _ := tryPromoteLocked()
		fileMu.Unlock()
		notifyPromoted(fp, promoted)
		http.Error(w, "overlapping chunk range", http.StatusConflict)
		return
	}
	if !dup {
		st.completed[offset] = chunkLen
		st.bytesCommitted += chunkLen
		r.mu.Lock()
		sess.bytesDone += chunkLen
		r.mu.Unlock()
	}

	finalPath, promoted, promoteErr := tryPromoteLocked()
	fileMu.Unlock()
	if promoteErr != nil {
		http.Error(w, promoteErr.Error(), http.StatusInternalServerError)
		return
	}

	if promoted {
		notifyPromoted(finalPath, true)
	} else {
		emitProgress(false)
	}
	w.WriteHeader(http.StatusOK)
}

func (r *Receiver) handleComplete(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	tok := req.URL.Query().Get("token")
	r.mu.Lock()
	sess, ok := r.sessions[tok]
	if ok {
		delete(r.sessions, tok)
	}
	r.mu.Unlock()
	if ok {
		// Clean up partial staging files outside r.mu so disk I/O never blocks other sessions.
		sess.sessionMu.Lock()
		sess.cleanupPartials()
		sess.sessionMu.Unlock()
		if r.OnProgress != nil {
			r.OnProgress(TransferProgress{
				Direction:  "receive",
				PeerName:   sess.senderName,
				BackupTask: sess.backupTask,
				FileIndex:  sess.filesDone,
				FileCount:  max(sess.fileCount, 1),
				BytesDone:  sess.bytesDone,
				BytesTotal: sess.totalBytes,
				Percent:    1,
				Done:       true,
			})
		}
		if sess.backupTask != "" {
			nowMs := time.Now().UnixMilli()
			if sess.backupRoot != "" {
				_, _ = updateIncomingBackupMeta(sess.backupRoot, sess.backupTask, func(m *IncomingBackupMeta) {
					if strings.TrimSpace(sess.senderName) != "" {
						m.SenderName = strings.TrimSpace(sess.senderName)
					}
					m.ConflictMode = sess.conflictMode
					m.MaxVersions = sess.maxVersions
					m.LastReceivedAt = nowMs
					m.LastReceivedCount = sess.filesDone
					m.LastSkippedCount = sess.skippedCount
					m.LastReceivedBytes = sess.bytesDone
				})
			}
			if r.OnBackupReceived != nil {
				r.OnBackupReceived(BackupReceiveEvent{
					Task:          sess.backupTask,
					SenderName:    strings.TrimSpace(sess.senderName),
					LocalDir:      sess.absRecv,
					ConflictMode:  sess.conflictMode,
					ReceivedCount: sess.filesDone,
					SkippedCount:  sess.skippedCount,
					ReceivedBytes: sess.bytesDone,
					ReceivedFiles: append([]string(nil), sess.receivedFiles...),
					Timestamp:     nowMs,
				})
			}
		}
	}
	w.WriteHeader(http.StatusOK)
}

func (r *Receiver) handleText(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if !r.verifyRequestPairToken(w, req) {
		return
	}
	var tr TextRequest
	if err := json.NewDecoder(io.LimitReader(req.Body, maxOfferBody)).Decode(&tr); err != nil {
		http.Error(w, "bad text payload", http.StatusBadRequest)
		return
	}
	if strings.TrimSpace(tr.Text) == "" {
		http.Error(w, "text must not be empty", http.StatusBadRequest)
		return
	}
	accepted := true
	if r.Approve != nil {
		accepted = r.Approve(OfferRequest{
			SenderName: tr.SenderName,
			Text:       tr.Text,
		})
	}
	w.Header().Set("Content-Type", "application/json")
	if !accepted {
		_ = json.NewEncoder(w).Encode(TextResponse{Accepted: false, Reason: "rejected by recipient"})
		return
	}
	if r.OnTextReceived != nil {
		r.OnTextReceived(tr.SenderName, tr.Text)
	}
	_ = json.NewEncoder(w).Encode(TextResponse{Accepted: true})
}

// SendPair performs a bidirectional pairing handshake against a receiver displaying a pairing QR code.
func SendPair(ctx context.Context, client *http.Client, baseURL string, pr PairRequest) (PairResponse, error) {
	if client == nil {
		client = &http.Client{}
	}
	baseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if baseURL == "" {
		return PairResponse{}, errors.New("recipient base URL must not be empty")
	}
	body, err := json.Marshal(pr)
	if err != nil {
		return PairResponse{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/v1/pair", bytes.NewReader(body))
	if err != nil {
		return PairResponse{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return PairResponse{}, err
	}
	defer resp.Body.Close()
	var out PairResponse
	_ = json.NewDecoder(io.LimitReader(resp.Body, maxOfferBody)).Decode(&out)
	if resp.StatusCode == http.StatusForbidden || !out.Accepted {
		reason := strings.TrimSpace(out.Reason)
		if reason == "" {
			reason = fmt.Sprintf("HTTP %d", resp.StatusCode)
		}
		return out, fmt.Errorf("pairing rejected: %s", reason)
	}
	if resp.StatusCode != http.StatusOK {
		return out, fmt.Errorf("pairing failed: HTTP %d", resp.StatusCode)
	}
	return out, nil
}

// CheckPair verifies that a remote device is online and has not revoked this peer's PairToken.
// Returns ErrUnpaired when the remote responds with HTTP 403 / valid=false.
func CheckPair(ctx context.Context, client *http.Client, baseURL string, pcr PairCheckRequest) (PairCheckResponse, error) {
	if client == nil {
		client = &http.Client{}
	}
	baseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if baseURL == "" {
		return PairCheckResponse{}, errors.New("recipient base URL must not be empty")
	}
	body, err := json.Marshal(pcr)
	if err != nil {
		return PairCheckResponse{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/v1/pair/check", bytes.NewReader(body))
	if err != nil {
		return PairCheckResponse{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return PairCheckResponse{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		// Backward compatibility with older Drift receivers that don't expose /v1/pair/check yet.
		return PairCheckResponse{Valid: true}, nil
	}
	var out PairCheckResponse
	_ = json.NewDecoder(io.LimitReader(resp.Body, maxOfferBody)).Decode(&out)
	if resp.StatusCode == http.StatusForbidden {
		return out, ErrUnpaired
	}
	if resp.StatusCode != http.StatusOK {
		return out, fmt.Errorf("pair check failed: HTTP %d", resp.StatusCode)
	}
	if !out.Valid {
		return out, ErrUnpaired
	}
	return out, nil
}

// SendText delivers a UTF-8 text message (e.g., URL, snippet, clipboard text) to a Drop receiver.
func SendText(ctx context.Context, client *http.Client, baseURL, senderName, text string) error {
	return SendTextWithToken(ctx, client, baseURL, senderName, text, "")
}

// SendTextWithToken delivers a UTF-8 text message with an optional mutual pairing token.
func SendTextWithToken(ctx context.Context, client *http.Client, baseURL, senderName, text, pairToken string) error {
	if client == nil {
		client = &http.Client{}
	}
	baseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if baseURL == "" {
		return errors.New("recipient base URL must not be empty")
	}
	if strings.TrimSpace(text) == "" {
		return errors.New("text must not be empty")
	}
	body, err := json.Marshal(TextRequest{
		SenderName: senderName,
		Text:       text,
	})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/v1/text", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if tok := strings.TrimSpace(pairToken); tok != "" {
		req.Header.Set(PairTokenHeader, tok)
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusForbidden {
		return ErrUnpaired
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("send text failed: HTTP %d", resp.StatusCode)
	}
	var tr TextResponse
	if err := json.NewDecoder(resp.Body).Decode(&tr); err != nil {
		return err
	}
	if !tr.Accepted {
		if tr.Reason == "unpaired" {
			return ErrUnpaired
		}
		return fmt.Errorf("drop rejected: %s", tr.Reason)
	}
	return nil
}

// SendSource describes a single file to send from a custom stream or file descriptor
// (e.g., Android content:// URI via detached FD) without requiring a filesystem path.
type SendSource struct {
	RelPath     string
	Size        int64
	ModTimeSec  int64
	ForceUpload bool
	// Open returns a reader positioned at offset (0 <= offset <= Size).
	Open func(offset int64) (io.ReadCloser, error)
}

// SendOptions configures a resumable Drop send with optional pause control and progress callbacks.
type SendOptions struct {
	Client       *http.Client
	BaseURL      string
	SenderName   string
	PeerName     string
	PairToken    string
	Paths        []string
	Sources      []SendSource
	Concurrency  int // max parallel file uploads when sending multiple files (<=1 means sequential)
	Pause        *PauseController
	OnProgress   func(TransferProgress)
	BackupTask   string // non-empty enables incremental backup mode
	ConflictMode string // keep_versions | overwrite | skip
	MaxVersions  int    // 0=default(5), <0=unlimited, >0=keep N versions
	SkipSameSize bool
	OnSkipped    func(relPaths []string)
	OnFileDone   func(relPath string)

	// RebindTransport, when non-nil, is called on transient upload failures (reason="retry")
	// or between files when ShouldUpgradeBetweenFiles returns true (reason="upgrade") so
	// callers can switch routes (e.g., LAN <-> Tailcat) while preserving the receiver session token.
	RebindTransport func(ctx context.Context, reason string) (client *http.Client, baseURL string, cleanup func(), err error)
	// ShouldUpgradeBetweenFiles, when non-nil, is queried before starting each subsequent file
	// to check whether RebindTransport(ctx, "upgrade") should attempt switching to a faster route.
	ShouldUpgradeBetweenFiles func() bool
}

func Send(ctx context.Context, client *http.Client, baseURL, senderName string, paths []string) error {
	return SendWithOptions(ctx, SendOptions{
		Client:     client,
		BaseURL:    baseURL,
		SenderName: senderName,
		Paths:      paths,
	})
}

type trackingReader struct {
	r      io.Reader
	pause  *PauseController
	onRead func(n int)
}

func (tr *trackingReader) Read(p []byte) (int, error) {
	if tr.pause != nil && tr.pause.IsPaused() {
		return 0, context.Canceled
	}
	n, err := tr.r.Read(p)
	if n > 0 && tr.onRead != nil {
		tr.onRead(n)
	}
	return n, err
}

func queryRemoteStatus(ctx context.Context, client *http.Client, baseURL, token, rel string) (uploadStatusResponse, error) {
	u := fmt.Sprintf("%s/v1/status?token=%s&path=%s", baseURL, url.QueryEscape(token), url.QueryEscape(rel))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return uploadStatusResponse{}, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return uploadStatusResponse{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return uploadStatusResponse{}, fmt.Errorf("status failed: HTTP %d", resp.StatusCode)
	}
	var st uploadStatusResponse
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		return uploadStatusResponse{}, err
	}
	return st, nil
}

func SendWithOptions(ctx context.Context, opts SendOptions) error {
	client := opts.Client
	if client == nil {
		client = &http.Client{}
	}
	baseURL := strings.TrimRight(strings.TrimSpace(opts.BaseURL), "/")
	if baseURL == "" {
		return errors.New("recipient base URL must not be empty")
	}

	type uploadEntry struct {
		rel         string
		sz          int64
		modTimeSec  int64
		forceUpload bool
		open        func(offset int64) (io.ReadCloser, error)
	}
	openPath := func(abs string) func(int64) (io.ReadCloser, error) {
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

	var entries []uploadEntry
	var totalBytes int64
	var tempCleanups []string
	defer func() {
		for _, tmpPath := range tempCleanups {
			_ = os.Remove(tmpPath)
		}
	}()
	addAppBundle := func(bundleAbs, relZip string) error {
		tmpZip, sz, err := packAppBundleToTempZip(ctx, bundleAbs)
		if err != nil {
			return err
		}
		tempCleanups = append(tempCleanups, tmpZip)
		entries = append(entries, uploadEntry{
			rel:  relZip,
			sz:   sz,
			open: openPath(tmpZip),
		})
		totalBytes += sz
		return nil
	}
	for _, s := range opts.Sources {
		cleanRel, err := sanitizeRelPath(s.RelPath)
		if err != nil {
			return err
		}
		if s.Size < 0 {
			return fmt.Errorf("invalid size %d for %q", s.Size, s.RelPath)
		}
		if s.Open == nil {
			return fmt.Errorf("nil Open func for %q", s.RelPath)
		}
		entries = append(entries, uploadEntry{
			rel:         filepath.ToSlash(cleanRel),
			sz:          s.Size,
			modTimeSec:  s.ModTimeSec,
			forceUpload: s.ForceUpload,
			open:        s.Open,
		})
		totalBytes += s.Size
	}
	for _, p := range opts.Paths {
		cleanPath := filepath.Clean(p)
		fi, err := os.Stat(cleanPath)
		if err != nil {
			return err
		}
		if !fi.IsDir() {
			entries = append(entries, uploadEntry{
				rel:        filepath.Base(cleanPath),
				sz:         fi.Size(),
				modTimeSec: fi.ModTime().Unix(),
				open:       openPath(cleanPath),
			})
			totalBytes += fi.Size()
			continue
		}
		if IsMacOSAppBundle(cleanPath) {
			if err := addAppBundle(cleanPath, filepath.Base(cleanPath)+".zip"); err != nil {
				return err
			}
			continue
		}
		baseName := filepath.Base(cleanPath)
		err = filepath.WalkDir(cleanPath, func(wp string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() {
				if wp != cleanPath && IsMacOSAppBundle(wp) {
					relSub, err := filepath.Rel(cleanPath, wp)
					if err != nil {
						return err
					}
					if err := addAppBundle(wp, filepath.ToSlash(filepath.Join(baseName, relSub))+".zip"); err != nil {
						return err
					}
					return fs.SkipDir
				}
				return nil
			}
			relSub, err := filepath.Rel(cleanPath, wp)
			if err != nil {
				return err
			}
			info, err := d.Info()
			if err != nil {
				return err
			}
			entries = append(entries, uploadEntry{
				rel:        filepath.ToSlash(filepath.Join(baseName, relSub)),
				sz:         info.Size(),
				modTimeSec: info.ModTime().Unix(),
				open:       openPath(wp),
			})
			totalBytes += info.Size()
			return nil
		})
		if err != nil {
			return err
		}
	}
	if len(entries) == 0 {
		return errors.New("no files found to send")
	}

	offer := OfferRequest{
		SenderName:   opts.SenderName,
		BackupTask:   strings.TrimSpace(opts.BackupTask),
		ConflictMode: strings.TrimSpace(opts.ConflictMode),
		MaxVersions:  opts.MaxVersions,
		SkipSameSize: opts.SkipSameSize,
	}
	for _, e := range entries {
		offer.Files = append(offer.Files, FileItem{
			RelPath:     e.rel,
			Size:        e.sz,
			ModTimeSec:  e.modTimeSec,
			ForceUpload: e.forceUpload,
		})
	}
	body, err := json.Marshal(offer)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/v1/offer", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if tok := strings.TrimSpace(opts.PairToken); tok != "" {
		req.Header.Set(PairTokenHeader, tok)
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusForbidden {
		return ErrUnpaired
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("offer failed: HTTP %d", resp.StatusCode)
	}
	var or OfferResponse
	if err := json.NewDecoder(resp.Body).Decode(&or); err != nil {
		return err
	}
	if !or.Accepted {
		if or.Reason == "unpaired" {
			return ErrUnpaired
		}
		return fmt.Errorf("drop rejected: %s", or.Reason)
	}

	if len(or.SkipPaths) > 0 {
		if opts.OnSkipped != nil {
			opts.OnSkipped(or.SkipPaths)
		}
		skipSet := make(map[string]struct{}, len(or.SkipPaths))
		for _, sp := range or.SkipPaths {
			skipSet[sp] = struct{}{}
		}
		filtered := make([]uploadEntry, 0, len(entries))
		totalBytes = 0
		for _, e := range entries {
			if _, ok := skipSet[e.rel]; ok {
				continue
			}
			filtered = append(filtered, e)
			totalBytes += e.sz
		}
		entries = filtered
	}

	var (
		connMu          sync.RWMutex
		rebindMu        sync.Mutex
		rebindGen       uint64
		reboundCleanups []func()
	)
	getConn := func() (*http.Client, string, uint64) {
		connMu.RLock()
		c, b, g := client, baseURL, rebindGen
		connMu.RUnlock()
		return c, b, g
	}
	defer func() {
		connMu.Lock()
		cleanups := reboundCleanups
		reboundCleanups = nil
		connMu.Unlock()
		for i := len(cleanups) - 1; i >= 0; i-- {
			cleanups[i]()
		}
	}()
	tryRebind := func(reason string, seenGen uint64) bool {
		if opts.RebindTransport == nil || ctx.Err() != nil {
			return false
		}
		rebindMu.Lock()
		defer rebindMu.Unlock()
		connMu.RLock()
		curGen := rebindGen
		connMu.RUnlock()
		if curGen != seenGen {
			// Another concurrent worker already rebound the transport; adopt it without re-probing.
			return true
		}
		newCli, newBase, newClean, rerr := opts.RebindTransport(ctx, reason)
		if rerr != nil || newCli == nil || strings.TrimSpace(newBase) == "" {
			if newClean != nil {
				newClean()
			}
			return false
		}
		connMu.Lock()
		client = newCli
		baseURL = strings.TrimRight(strings.TrimSpace(newBase), "/")
		if newClean != nil {
			// Defer cleanup until all concurrent upload workers finish so an in-flight
			// worker using the previous transport is never torn down mid-chunk.
			reboundCleanups = append(reboundCleanups, newClean)
		}
		rebindGen++
		connMu.Unlock()
		return true
	}

	// Ensure the server-side drop token and any partial files are released when Send finishes.
	defer func() {
		compCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		curCli, curBase, _ := getConn()
		compURL := fmt.Sprintf("%s/v1/complete?token=%s", curBase, url.QueryEscape(or.Token))
		if compReq, err := http.NewRequestWithContext(compCtx, http.MethodPost, compURL, nil); err == nil {
			if compResp, err := curCli.Do(compReq); err == nil {
				_ = compResp.Body.Close()
			}
		}
	}()

	var (
		completedBytes atomic.Int64
		inFlightBytes  atomic.Int64
		filesCompleted atomic.Int64
		lastEmitNano   atomic.Int64
		transferStart  = time.Now()
	)
	emit := func(fileName string, force bool, paused, done bool) {
		if opts.OnProgress == nil {
			return
		}
		nowNano := time.Now().UnixNano()
		if !force {
			prev := lastEmitNano.Load()
			if nowNano-prev < int64(150*time.Millisecond) {
				return
			}
			if !lastEmitNano.CompareAndSwap(prev, nowNano) {
				return
			}
		} else {
			lastEmitNano.Store(nowNano)
		}
		bytesDone := completedBytes.Load() + inFlightBytes.Load()
		if bytesDone > totalBytes && totalBytes > 0 {
			bytesDone = totalBytes
		}
		var pct float64
		if totalBytes > 0 {
			pct = min(max(float64(bytesDone)/float64(totalBytes), 0), 1)
		} else if done {
			pct = 1
		}
		var spd float64
		if !paused {
			if elapsed := time.Since(transferStart).Seconds(); elapsed > 0.05 {
				spd = float64(bytesDone) / elapsed
			}
		}
		fIdx := int(filesCompleted.Load()) + 1
		if fIdx > len(entries) {
			fIdx = len(entries)
		}
		opts.OnProgress(TransferProgress{
			Direction:  "send",
			PeerName:   opts.PeerName,
			FileName:   fileName,
			FileIndex:  fIdx,
			FileCount:  len(entries),
			BytesDone:  bytesDone,
			BytesTotal: totalBytes,
			SpeedBPS:   spd,
			Percent:    pct,
			Paused:     paused,
			Done:       done,
		})
	}

	doTrackedUploadAttempt := func(
		wctx context.Context,
		e uploadEntry,
		offset, contentLen int64,
		parallel bool,
	) (statusCode int, sent int64, connGen uint64, err error) {
		rc, err := e.open(offset)
		if err != nil {
			return 0, 0, 0, err
		}
		defer rc.Close()

		reqCtx, reqCancel := context.WithCancel(wctx)
		defer reqCancel()
		stopPauseWatch := make(chan struct{})
		defer close(stopPauseWatch)
		if opts.Pause != nil {
			pCh := opts.Pause.pausedNotify()
			go func() {
				select {
				case <-pCh:
					reqCancel()
				case <-stopPauseWatch:
				}
			}()
		}

		var bodyReader io.Reader = rc
		if parallel {
			bodyReader = io.LimitReader(rc, contentLen)
		}
		var lastCheckBytes int64
		tr := &trackingReader{
			r:     bodyReader,
			pause: opts.Pause,
			onRead: func(n int) {
				sent += int64(n)
				inFlightBytes.Add(int64(n))
				if opts.OnProgress != nil && sent-lastCheckBytes >= 256*1024 {
					lastCheckBytes = sent
					emit(filepath.Base(e.rel), false, false, false)
				}
			},
		}

		curCli, curBase, g := getConn()
		connGen = g
		var u string
		if parallel {
			u = fmt.Sprintf("%s/v1/upload?token=%s&path=%s&offset=%d&length=%d&total=%d&parallel=1",
				curBase, url.QueryEscape(or.Token), url.QueryEscape(e.rel), offset, contentLen, e.sz)
		} else {
			u = fmt.Sprintf("%s/v1/upload?token=%s&path=%s&offset=%d&total=%d",
				curBase, url.QueryEscape(or.Token), url.QueryEscape(e.rel), offset, e.sz)
		}
		if e.modTimeSec > 0 {
			u += fmt.Sprintf("&mtime=%d", e.modTimeSec)
		}
		upReq, err := http.NewRequestWithContext(reqCtx, http.MethodPost, u, tr)
		if err != nil {
			return 0, 0, connGen, err
		}
		upReq.ContentLength = contentLen

		upResp, doErr := curCli.Do(upReq)
		if sent > 0 {
			inFlightBytes.Add(-sent)
		}
		if doErr != nil {
			return 0, sent, connGen, doErr
		}
		// Drain short response bodies so HTTP/1.1 Keep-Alive sockets stay reusable across retries.
		_, _ = io.Copy(io.Discard, io.LimitReader(upResp.Body, 4096))
		_ = upResp.Body.Close()
		return upResp.StatusCode, sent, connGen, nil
	}

	retryBackoff := func(wctx context.Context, attempt int, connGen uint64) error {
		backoff := time.Duration(attempt*attempt) * 500 * time.Millisecond
		select {
		case <-time.After(backoff):
		case <-wctx.Done():
			return wctx.Err()
		}
		tryRebind("retry", connGen)
		return nil
	}

	uploadOne := func(wctx context.Context, idx int, e uploadEntry) error {
		if idx > 0 && opts.ShouldUpgradeBetweenFiles != nil && opts.ShouldUpgradeBetweenFiles() {
			_, _, g := getConn()
			tryRebind("upgrade", g)
		}
		var offset int64
		needQuery := false
		retries := 0

		for {
			if opts.Pause != nil && opts.Pause.IsPaused() {
				emit(filepath.Base(e.rel), true, true, false)
				if err := opts.Pause.Wait(wctx); err != nil {
					return err
				}
				needQuery = true
				retries = 0
			}
			if err := wctx.Err(); err != nil {
				return err
			}
			if needQuery {
				curCli, curBase, g := getConn()
				st, serr := queryRemoteStatus(wctx, curCli, curBase, or.Token, e.rel)
				if serr != nil && tryRebind("retry", g) {
					curCli, curBase, _ = getConn()
					st, serr = queryRemoteStatus(wctx, curCli, curBase, or.Token, e.rel)
				}
				if serr == nil {
					if st.Completed {
						completedBytes.Add(e.sz)
						filesCompleted.Add(1)
						if opts.OnFileDone != nil {
							opts.OnFileDone(e.rel)
						}
						emit(filepath.Base(e.rel), false, false, false)
						return nil
					}
					if st.Received >= 0 && st.Received <= e.sz {
						if st.Received > offset {
							retries = 0
						}
						offset = st.Received
					}
				}
				needQuery = false
			}

			statusCode, sentInAttempt, g, doErr := doTrackedUploadAttempt(wctx, e, offset, e.sz-offset, false)
			if doErr != nil {
				if opts.Pause != nil && opts.Pause.IsPaused() && wctx.Err() == nil {
					offset += sentInAttempt
					needQuery = true
					continue
				}
				// Auto-resume on transient transport disconnects (e.g., mobile Wi-Fi/5G flicker
				// or LAN <-> Tailcat handoff) using receiver-committed byte offset.
				if wctx.Err() == nil && retries < maxUploadRetries {
					if sentInAttempt > 0 {
						retries = 0
					}
					retries++
					if err := retryBackoff(wctx, retries, g); err != nil {
						return err
					}
					needQuery = true
					continue
				}
				return doErr
			}
			if statusCode == http.StatusOK {
				completedBytes.Add(e.sz)
				filesCompleted.Add(1)
				if opts.OnFileDone != nil {
					opts.OnFileDone(e.rel)
				}
				emit(filepath.Base(e.rel), false, false, false)
				return nil
			}
			if opts.Pause != nil && opts.Pause.IsPaused() && wctx.Err() == nil {
				offset += sentInAttempt
				needQuery = true
				continue
			}
			if statusCode == http.StatusConflict && wctx.Err() == nil && retries < maxUploadRetries {
				retries++
				needQuery = true
				continue
			}
			return fmt.Errorf("upload %s failed: HTTP %d", e.rel, statusCode)
		}
	}

	uploadChunk := func(wctx context.Context, taskIdx int, e uploadEntry, chunkOff, chunkLen int64, fileRem *atomic.Int64) error {
		if taskIdx > 0 && opts.ShouldUpgradeBetweenFiles != nil && opts.ShouldUpgradeBetweenFiles() {
			_, _, g := getConn()
			tryRebind("upgrade", g)
		}
		retries := 0
		for {
			if opts.Pause != nil && opts.Pause.IsPaused() {
				emit(filepath.Base(e.rel), true, true, false)
				if err := opts.Pause.Wait(wctx); err != nil {
					return err
				}
				retries = 0
			}
			if err := wctx.Err(); err != nil {
				return err
			}

			statusCode, _, g, doErr := doTrackedUploadAttempt(wctx, e, chunkOff, chunkLen, true)
			if doErr != nil {
				if opts.Pause != nil && opts.Pause.IsPaused() && wctx.Err() == nil {
					continue
				}
				if wctx.Err() == nil && retries < maxUploadRetries {
					retries++
					if err := retryBackoff(wctx, retries, g); err != nil {
						return err
					}
					continue
				}
				return doErr
			}
			if statusCode == http.StatusOK {
				completedBytes.Add(chunkLen)
				if fileRem.Add(-1) == 0 {
					filesCompleted.Add(1)
					if opts.OnFileDone != nil {
						opts.OnFileDone(e.rel)
					}
				}
				emit(filepath.Base(e.rel), false, false, false)
				return nil
			}
			if opts.Pause != nil && opts.Pause.IsPaused() && wctx.Err() == nil {
				continue
			}
			if (statusCode == http.StatusPartialContent || statusCode == http.StatusInternalServerError || statusCode == http.StatusServiceUnavailable) &&
				wctx.Err() == nil && retries < maxUploadRetries {
				retries++
				if err := retryBackoff(wctx, retries, g); err != nil {
					return err
				}
				continue
			}
			return fmt.Errorf("upload chunk %s@%d failed: HTTP %d", e.rel, chunkOff, statusCode)
		}
	}

	if len(entries) == 0 {
		emit("", true, false, true)
		return nil
	}

	workers := opts.Concurrency
	if workers > 8 {
		workers = 8
	}

	type sendTask struct {
		entry    uploadEntry
		isChunk  bool
		chunkOff int64
		chunkLen int64
		fileRem  *atomic.Int64
	}
	var tasks []sendTask
	if workers > 1 && or.ParallelChunks {
		for _, e := range entries {
			if e.sz >= parallelChunkMinFileSize {
				cSize := int64(parallelChunkSizeMedium)
				if e.sz > 64<<20 {
					cSize = parallelChunkSizeLarge
				}
				nChunks := (e.sz + cSize - 1) / cSize
				rem := &atomic.Int64{}
				rem.Store(nChunks)
				for off := int64(0); off < e.sz; off += cSize {
					ln := min(cSize, e.sz-off)
					tasks = append(tasks, sendTask{
						entry:    e,
						isChunk:  true,
						chunkOff: off,
						chunkLen: ln,
						fileRem:  rem,
					})
				}
				continue
			}
			tasks = append(tasks, sendTask{entry: e})
		}
	} else {
		tasks = make([]sendTask, len(entries))
		for i, e := range entries {
			tasks[i] = sendTask{entry: e}
		}
	}

	if workers <= 1 || len(tasks) <= 1 {
		for idx, t := range tasks {
			if err := uploadOne(ctx, idx, t.entry); err != nil {
				return err
			}
		}
	} else {
		if workers > len(tasks) {
			workers = len(tasks)
		}
		batchCtx, cancelBatch := context.WithCancel(ctx)
		defer cancelBatch()
		var (
			nextIdx  atomic.Int64
			firstErr error
			errOnce  sync.Once
			wg       sync.WaitGroup
		)
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					idx := int(nextIdx.Add(1) - 1)
					if idx >= len(tasks) || batchCtx.Err() != nil {
						return
					}
					t := tasks[idx]
					var err error
					if t.isChunk {
						err = uploadChunk(batchCtx, idx, t.entry, t.chunkOff, t.chunkLen, t.fileRem)
					} else {
						err = uploadOne(batchCtx, idx, t.entry)
					}
					if err != nil {
						errOnce.Do(func() {
							firstErr = err
							cancelBatch()
						})
						return
					}
				}
			}()
		}
		wg.Wait()
		if firstErr != nil {
			return firstErr
		}
	}

	emit("", true, false, true)
	return nil
}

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
	"time"
)

const (
	VirtualPort       = 7777
	tokenTTL          = time.Hour
	maxOfferBody      = 1 << 20 // 1 MiB
	maxActiveSessions = 64
	maxUploadRetries  = 3
	PairTokenHeader   = "X-Drift-Pair-Token"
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
	PeerLANURL     string     `json:"peer_lan_url,omitempty"`
	PeerTailcatURL string     `json:"peer_tailcat_url,omitempty"`
	PairToken      string     `json:"pair_token"`
	DERPNodes      []DERPNode `json:"derp_nodes,omitempty"`
}

type PairResponse struct {
	Accepted   bool       `json:"accepted"`
	Reason     string     `json:"reason,omitempty"`
	DeviceName string     `json:"device_name,omitempty"`
	LANURL     string     `json:"lan_url,omitempty"`
	TailcatURL string     `json:"tailcat_url,omitempty"`
	PairToken  string     `json:"pair_token,omitempty"`
	DERPNodes  []DERPNode `json:"derp_nodes,omitempty"`
}

type PairCheckRequest struct {
	PairToken      string     `json:"pair_token"`
	PeerName       string     `json:"peer_name,omitempty"`
	PeerLANURL     string     `json:"peer_lan_url,omitempty"`
	PeerTailcatURL string     `json:"peer_tailcat_url,omitempty"`
	DERPNodes      []DERPNode `json:"derp_nodes,omitempty"`
}

type PairCheckResponse struct {
	Valid      bool       `json:"valid"`
	Reason     string     `json:"reason,omitempty"`
	DeviceName string     `json:"device_name,omitempty"`
	LANURL     string     `json:"lan_url,omitempty"`
	TailcatURL string     `json:"tailcat_url,omitempty"`
	DERPNodes  []DERPNode `json:"derp_nodes,omitempty"`
}

var uploadBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 64*1024)
		return &b
	},
}

type FileItem struct {
	RelPath string `json:"rel_path"`
	Size    int64  `json:"size"`
}

type OfferRequest struct {
	SenderName string     `json:"sender_name"`
	Files      []FileItem `json:"files,omitempty"`
	Text       string     `json:"text,omitempty"`
}

type OfferResponse struct {
	Accepted bool   `json:"accepted"`
	Token    string `json:"token,omitempty"`
	Reason   string `json:"reason,omitempty"`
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

type dropSession struct {
	senderName string
	totalBytes int64
	fileCount  int
	filesDone  int
	bytesDone  int64
	expiresAt  time.Time
	uploadMu   sync.Mutex
	partials   map[string]string // sanitized rel -> .drift-part abs path
	completed  map[string]bool   // sanitized rel -> already promoted to final file
}

func (s *dropSession) cleanupPartials() {
	for rel, p := range s.partials {
		_ = os.Remove(p)
		delete(s.partials, rel)
	}
}

type Receiver struct {
	ReceiveDir     string
	Approve        func(OfferRequest) bool
	OnReceived     func(savedPath string)
	OnTextReceived func(senderName, text string)
	OnProgress     func(TransferProgress)
	OnPairRequest  func(req PairRequest) PairResponse
	OnPairCheck    func(req PairCheckRequest) PairCheckResponse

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
	if !r.verifyRequestPairToken(w, req) {
		return
	}
	var offer OfferRequest
	if err := json.NewDecoder(io.LimitReader(req.Body, maxOfferBody)).Decode(&offer); err != nil {
		http.Error(w, "bad offer", http.StatusBadRequest)
		return
	}
	accepted := true
	if r.Approve != nil {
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
	var totalBytes int64
	for _, fi := range offer.Files {
		totalBytes += fi.Size
	}
	now := time.Now()
	r.mu.Lock()
	r.pruneExpiredLocked(now)
	if len(r.sessions) >= maxActiveSessions {
		r.mu.Unlock()
		http.Error(w, "too many active drop sessions", http.StatusTooManyRequests)
		return
	}
	r.sessions[tok] = &dropSession{
		senderName: offer.SenderName,
		totalBytes: totalBytes,
		fileCount:  len(offer.Files),
		expiresAt:  now.Add(tokenTTL),
		partials:   make(map[string]string),
		completed:  make(map[string]bool),
	}
	r.mu.Unlock()
	_ = json.NewEncoder(w).Encode(OfferResponse{Accepted: true, Token: tok})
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
	// Serialize with any in-flight upload on this session so an interrupted write finishes
	// closing/promoting before we report the committed offset.
	sess.uploadMu.Lock()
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
	sess.uploadMu.Unlock()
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
	var sessTotalBytes int64
	var sessFileCount int
	var sessBaseBytes int64
	var sessFilesDone int
	if ok {
		sess.expiresAt = now.Add(tokenTTL)
		senderName = sess.senderName
		sessTotalBytes = sess.totalBytes
		sessFileCount = sess.fileCount
		sessBaseBytes = sess.bytesDone
		sessFilesDone = sess.filesDone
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

	absRecv, err := filepath.Abs(r.ReceiveDir)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if err := os.MkdirAll(absRecv, 0o755); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	target := filepath.Join(absRecv, rel)
	checkRel, err := filepath.Rel(absRecv, target)
	if err != nil || checkRel == ".." || strings.HasPrefix(checkRel, ".."+string(filepath.Separator)) {
		http.Error(w, "invalid target path", http.StatusBadRequest)
		return
	}
	if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	var (
		f        *os.File
		partPath string
	)
	sess.uploadMu.Lock()
	defer sess.uploadMu.Unlock()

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

	bufPtr := uploadBufPool.Get().(*[]byte)
	buf := *bufPtr
	defer uploadBufPool.Put(bufPtr)
	var written int64
	startTime := time.Now()
	lastEmit := time.Time{}

	emitProgress := func(force bool) {
		if r.OnProgress == nil {
			return
		}
		now := time.Now()
		if !force && now.Sub(lastEmit) < 150*time.Millisecond {
			return
		}
		lastEmit = now
		totalDone := sessBaseBytes + offset + written
		total := sessTotalBytes
		if total < totalDone {
			total = totalDone
		}
		elapsed := now.Sub(startTime).Seconds()
		var speed float64
		if elapsed > 0.05 {
			speed = float64(written) / elapsed
		}
		var pct float64
		if total > 0 {
			pct = min(max(float64(totalDone)/float64(total), 0), 1)
		}
		r.OnProgress(TransferProgress{
			Direction:  "receive",
			PeerName:   senderName,
			FileName:   filepath.Base(rel),
			FileIndex:  min(sessFilesDone+1, max(sessFileCount, 1)),
			FileCount:  max(sessFileCount, 1),
			BytesDone:  totalDone,
			BytesTotal: total,
			SpeedBPS:   speed,
			Percent:    pct,
		})
	}

	var copyErr error
	for {
		nr, er := req.Body.Read(buf)
		if nr > 0 {
			nw, ew := f.Write(buf[:nr])
			if nw > 0 {
				written += int64(nw)
				emitProgress(false)
			}
			if ew != nil {
				copyErr = ew
				break
			}
			if nw != nr {
				copyErr = io.ErrShortWrite
				break
			}
		}
		if er != nil {
			if er != io.EOF {
				copyErr = er
			}
			break
		}
	}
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
		emitProgress(true)
		http.Error(w, "partial upload stored for resume", http.StatusPartialContent)
		return
	}

	finalPath := partPath
	if resumable {
		finalPath, err = promotePartialToCollisionSafe(partPath, target)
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
		r.mu.Unlock()
	} else {
		r.mu.Lock()
		sess.completed[rel] = true
		sess.bytesDone += written
		sess.filesDone++
		r.mu.Unlock()
	}

	emitProgress(true)
	if r.OnReceived != nil {
		r.OnReceived(finalPath)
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
		sess.uploadMu.Lock()
		sess.cleanupPartials()
		sess.uploadMu.Unlock()
		if r.OnProgress != nil {
			r.OnProgress(TransferProgress{
				Direction:  "receive",
				PeerName:   sess.senderName,
				FileIndex:  sess.filesDone,
				FileCount:  max(sess.fileCount, 1),
				BytesDone:  sess.bytesDone,
				BytesTotal: sess.totalBytes,
				Percent:    1,
				Done:       true,
			})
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
	if resp.StatusCode == http.StatusForbidden || !out.Valid {
		return out, ErrUnpaired
	}
	if resp.StatusCode != http.StatusOK {
		return out, fmt.Errorf("pair check failed: HTTP %d", resp.StatusCode)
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
	RelPath string
	Size    int64
	// Open returns a reader positioned at offset (0 <= offset <= Size).
	Open func(offset int64) (io.ReadCloser, error)
}

// SendOptions configures a resumable Drop send with optional pause control and progress callbacks.
type SendOptions struct {
	Client     *http.Client
	BaseURL    string
	SenderName string
	PeerName   string
	PairToken  string
	Paths      []string
	Sources    []SendSource
	Pause      *PauseController
	OnProgress func(TransferProgress)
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
		rel  string
		sz   int64
		open func(offset int64) (io.ReadCloser, error)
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
			rel:  filepath.ToSlash(cleanRel),
			sz:   s.Size,
			open: s.Open,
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
				rel:  filepath.Base(cleanPath),
				sz:   fi.Size(),
				open: openPath(cleanPath),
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
				rel:  filepath.ToSlash(filepath.Join(baseName, relSub)),
				sz:   info.Size(),
				open: openPath(wp),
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

	offer := OfferRequest{SenderName: opts.SenderName}
	for _, e := range entries {
		offer.Files = append(offer.Files, FileItem{RelPath: e.rel, Size: e.sz})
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

	// Ensure the server-side drop token and any partial files are released when Send finishes.
	defer func() {
		compCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		compURL := fmt.Sprintf("%s/v1/complete?token=%s", baseURL, url.QueryEscape(or.Token))
		if compReq, err := http.NewRequestWithContext(compCtx, http.MethodPost, compURL, nil); err == nil {
			if compResp, err := client.Do(compReq); err == nil {
				_ = compResp.Body.Close()
			}
		}
	}()

	var completedBytes int64
	emit := func(idx int, fileName string, curOffset int64, speed float64, paused, done bool) {
		if opts.OnProgress == nil {
			return
		}
		bytesDone := completedBytes + curOffset
		var pct float64
		if totalBytes > 0 {
			pct = min(max(float64(bytesDone)/float64(totalBytes), 0), 1)
		} else if done {
			pct = 1
		}
		opts.OnProgress(TransferProgress{
			Direction:  "send",
			PeerName:   opts.PeerName,
			FileName:   fileName,
			FileIndex:  idx + 1,
			FileCount:  len(entries),
			BytesDone:  bytesDone,
			BytesTotal: totalBytes,
			SpeedBPS:   speed,
			Percent:    pct,
			Paused:     paused,
			Done:       done,
		})
	}

	for idx, e := range entries {
		var offset int64
		needQuery := false
		retries := 0

		for {
			if opts.Pause != nil && opts.Pause.IsPaused() {
				emit(idx, filepath.Base(e.rel), offset, 0, true, false)
				if err := opts.Pause.Wait(ctx); err != nil {
					return err
				}
				needQuery = true
				retries = 0
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			if needQuery {
				if st, err := queryRemoteStatus(ctx, client, baseURL, or.Token, e.rel); err == nil {
					if st.Completed {
						completedBytes += e.sz
						emit(idx, filepath.Base(e.rel), 0, 0, false, false)
						break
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

			rc, err := e.open(offset)
			if err != nil {
				return err
			}

			reqCtx, reqCancel := context.WithCancel(ctx)
			stopPauseWatch := make(chan struct{})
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

			var sentInAttempt int64
			attemptStart := time.Now()
			lastEmit := time.Time{}
			tr := &trackingReader{
				r:     rc,
				pause: opts.Pause,
				onRead: func(n int) {
					sentInAttempt += int64(n)
					now := time.Now()
					if now.Sub(lastEmit) >= 150*time.Millisecond {
						lastEmit = now
						elapsed := now.Sub(attemptStart).Seconds()
						var spd float64
						if elapsed > 0.05 {
							spd = float64(sentInAttempt) / elapsed
						}
						emit(idx, filepath.Base(e.rel), offset+sentInAttempt, spd, false, false)
					}
				},
			}

			u := fmt.Sprintf("%s/v1/upload?token=%s&path=%s&offset=%d&total=%d",
				baseURL, url.QueryEscape(or.Token), url.QueryEscape(e.rel), offset, e.sz)
			upReq, err := http.NewRequestWithContext(reqCtx, http.MethodPost, u, tr)
			if err != nil {
				close(stopPauseWatch)
				reqCancel()
				_ = rc.Close()
				return err
			}
			upReq.ContentLength = e.sz - offset

			upResp, doErr := client.Do(upReq)
			close(stopPauseWatch)
			reqCancel()
			_ = rc.Close()

			if doErr != nil {
				if opts.Pause != nil && opts.Pause.IsPaused() && ctx.Err() == nil {
					offset += sentInAttempt
					needQuery = true
					continue
				}
				// Auto-resume on transient transport disconnects (e.g., mobile Wi-Fi/5G flicker
				// or Tailcat DERP->P2P handoff) using receiver-committed byte offset.
				if ctx.Err() == nil && retries < maxUploadRetries {
					if sentInAttempt > 0 {
						retries = 0
					}
					retries++
					backoff := time.Duration(retries*retries) * 500 * time.Millisecond
					select {
					case <-time.After(backoff):
					case <-ctx.Done():
						return ctx.Err()
					}
					needQuery = true
					continue
				}
				return doErr
			}
			_ = upResp.Body.Close()
			if upResp.StatusCode == http.StatusOK {
				completedBytes += e.sz
				emit(idx, filepath.Base(e.rel), 0, 0, false, false)
				break
			}
			if opts.Pause != nil && opts.Pause.IsPaused() && ctx.Err() == nil {
				offset += sentInAttempt
				needQuery = true
				continue
			}
			if upResp.StatusCode == http.StatusConflict && ctx.Err() == nil && retries < maxUploadRetries {
				retries++
				needQuery = true
				continue
			}
			return fmt.Errorf("upload %s failed: HTTP %d", e.rel, upResp.StatusCode)
		}
	}

	emit(len(entries)-1, "", 0, 0, false, true)
	return nil
}

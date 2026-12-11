package driftcore

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/drift/drift/internal/drop"
	"github.com/drift/drift/internal/droptransport"
	"github.com/drift/drift/internal/fsutil"
	"github.com/drift/drift/internal/tunnel"
)

const (
	defaultMemLimitMB    = 96
	defaultIdleGraceSec  = 180
	defaultOfferTimeout  = 28 * time.Second
	defaultScanTimeoutMs = 2500
	pairCodeTTL          = 5 * time.Minute
)

type sendTask struct {
	id     string
	pause  *drop.PauseController
	cancel context.CancelFunc
}

// Engine coordinates LAN and Tailcat Quick Transfer (Drop) operations for Android and iOS.
type Engine struct {
	cfgMu   sync.RWMutex
	cfg     EngineConfig
	keyFile string
	dropKey string
	nodeKey string

	netMu       sync.RWMutex
	wifiIPv4    string
	wifiIfIndex int

	// Foreground LAN auto-discovery (active only while app is in foreground)
	fgDiscMu     sync.Mutex
	fgDiscGen    uint64
	fgDisc       *drop.Discovery
	fgDiscCancel context.CancelFunc
	fgDiscWG     sync.WaitGroup

	listener EventListener

	bgCtx    context.Context
	bgCancel context.CancelFunc
	bgWG     sync.WaitGroup

	autoAccept atomic.Bool

	// Receiver lifecycle
	recvMu        sync.Mutex
	receiver      *drop.Receiver
	lanLn         net.Listener
	lanPort       int
	lanURL        string
	lanErr        string
	lanDiscCancel context.CancelFunc
	lanWG         sync.WaitGroup

	tcGen    uint64
	tcCancel context.CancelFunc
	tcSrv    *tunnel.DropServer
	tcLn     *drop.ChanListener
	tcBusy   bool
	tcURL      string
	tcErr      string
	activeDERP string
	tcWG       sync.WaitGroup

	// Pending async offer approvals (offerID -> decision channel)
	offerMu       sync.Mutex
	pendingOffers map[string]chan bool

	// Active send tasks (taskID -> control handle)
	taskMu      sync.Mutex
	activeTasks map[string]*sendTask
	taskSeq     atomic.Uint64

	// Mutual pairing state: short-lived QR pair codes + trusted pair tokens
	pairMu       sync.Mutex
	pairCodes    map[string]time.Time       // pair_code -> expiresAt
	trustedPeers map[string]PairedPeerDTO   // pair_token -> peer

	// Injectable hooks for deterministic testing
	startTailcatFn func(context.Context, tunnel.DropServerOptions) (*tunnel.DropServer, error)
	probePeerFn    func(context.Context, string, string) (bool, time.Duration)
	verifyPeerFn   func(context.Context, string, droptransport.PeerRoute, droptransport.SelfAnnounce) droptransport.PeerCheckOutcome
	pairPeerFn     func(context.Context, string, string, string, drop.PairRequest) (drop.PairResponse, string, error)
	sendFilesFn    func(context.Context, droptransport.SendFilesOptions) error
	sendTextFn     func(context.Context, droptransport.SendTextOptions) error
}

// NewEngine initializes a mobile Drop Engine from a JSON-encoded EngineConfig.
func NewEngine(cfgJSON string, listener EventListener) (*Engine, error) {
	var cfg EngineConfig
	if err := json.Unmarshal([]byte(cfgJSON), &cfg); err != nil {
		return nil, fmt.Errorf("invalid engine config JSON: %w", err)
	}
	if err := normalizeEngineConfig(&cfg); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(cfg.DataDir, 0o700); err != nil {
		return nil, fmt.Errorf("create data dir: %w", err)
	}
	if err := os.MkdirAll(cfg.ReceiveDir, 0o755); err != nil {
		return nil, fmt.Errorf("create receive dir: %w", err)
	}

	initAndroidNetmonHook()
	fsutil.TuneMemory(int64(cfg.MemLimitMB))
	droptransport.SetPoolIdleGrace(time.Duration(cfg.IdleGraceSec) * time.Second)

	keyFile := filepath.Join(cfg.DataDir, "tailcat_key.json")
	pk, err := tunnel.LoadOrCreateKey(keyFile)
	if err != nil {
		return nil, fmt.Errorf("load or create node key: %w", err)
	}
	pubBytes, err := pk.NodeKey.Public().MarshalText()
	if err != nil {
		return nil, err
	}

	bgCtx, bgCancel := context.WithCancel(context.Background())
	e := &Engine{
		cfg:            cfg,
		keyFile:        keyFile,
		dropKey:        tunnel.DropKeyFile(keyFile),
		nodeKey:        string(pubBytes),
		listener:       listener,
		bgCtx:          bgCtx,
		bgCancel:       bgCancel,
		pendingOffers:  make(map[string]chan bool),
		activeTasks:    make(map[string]*sendTask),
		pairCodes:      make(map[string]time.Time),
		trustedPeers:   make(map[string]PairedPeerDTO),
		startTailcatFn: tunnel.StartDropServer,
		probePeerFn:    droptransport.ProbePeer,
		verifyPeerFn:   droptransport.ResolveAndVerifyPeer,
		pairPeerFn:     droptransport.PairWithPeer,
		sendFilesFn:    droptransport.SendFiles,
		sendTextFn:     droptransport.SendTextWithRoute,
	}
	e.autoAccept.Store(cfg.AutoAccept)
	return e, nil
}

func normalizeEngineConfig(cfg *EngineConfig) error {
	cfg.DataDir = strings.TrimSpace(cfg.DataDir)
	if cfg.DataDir == "" {
		return errors.New("data_dir must not be empty")
	}
	cfg.ReceiveDir = strings.TrimSpace(cfg.ReceiveDir)
	if cfg.ReceiveDir == "" {
		cfg.ReceiveDir = filepath.Join(cfg.DataDir, "incoming")
	}
	cfg.DeviceName = strings.TrimSpace(cfg.DeviceName)
	if cfg.DeviceName == "" {
		cfg.DeviceName = "Drift Mobile"
	}
	if cfg.Port <= 0 || cfg.Port > 65535 {
		cfg.Port = drop.VirtualPort
	}
	cfg.MulticastAddr = strings.TrimSpace(cfg.MulticastAddr)
	if cfg.MulticastAddr == "" {
		cfg.MulticastAddr = drop.DefaultMulticastAddr
	}
	if cfg.MemLimitMB <= 0 {
		cfg.MemLimitMB = defaultMemLimitMB
	}
	if cfg.IdleGraceSec <= 0 {
		cfg.IdleGraceSec = defaultIdleGraceSec
	}
	if cfg.OfferTimeoutMs <= 0 {
		cfg.OfferTimeoutMs = int(defaultOfferTimeout / time.Millisecond)
	}
	return nil
}

func (e *Engine) getConfig() EngineConfig {
	e.cfgMu.RLock()
	cfg := e.cfg
	cfg.AllowPeers = append([]string(nil), e.cfg.AllowPeers...)
	e.cfgMu.RUnlock()
	return cfg
}

// UpdateConfig updates runtime engine settings from JSON. Changes to Port, AllowPeers,
// PresharedKey, or DERPMapJSON apply on the next receiver start.
func (e *Engine) UpdateConfig(cfgJSON string) error {
	var next EngineConfig
	if err := json.Unmarshal([]byte(cfgJSON), &next); err != nil {
		return fmt.Errorf("invalid config JSON: %w", err)
	}
	cur := e.getConfig()
	if strings.TrimSpace(next.DataDir) == "" {
		next.DataDir = cur.DataDir
	}
	if strings.TrimSpace(next.ReceiveDir) == "" {
		next.ReceiveDir = cur.ReceiveDir
	}
	if err := normalizeEngineConfig(&next); err != nil {
		return err
	}
	if err := os.MkdirAll(next.ReceiveDir, 0o755); err != nil {
		return fmt.Errorf("create receive dir: %w", err)
	}

	e.cfgMu.Lock()
	e.cfg = next
	e.cfgMu.Unlock()
	e.autoAccept.Store(next.AutoAccept)
	droptransport.SetPoolIdleGrace(time.Duration(next.IdleGraceSec) * time.Second)
	e.emitReceiverState()
	return nil
}

// SetAutoAccept toggles automatic acceptance of incoming Drop offers without prompting.
func (e *Engine) SetAutoAccept(enabled bool) {
	e.autoAccept.Store(enabled)
	e.cfgMu.Lock()
	e.cfg.AutoAccept = enabled
	e.cfgMu.Unlock()
	e.emitReceiverState()
}

// SetDeviceName updates the display name advertised on LAN and outgoing Drop offers.
func (e *Engine) SetDeviceName(name string) {
	name = strings.TrimSpace(name)
	if name == "" {
		return
	}
	e.cfgMu.Lock()
	e.cfg.DeviceName = name
	e.cfgMu.Unlock()
	e.emitReceiverState()
}

// NodePublicKey returns the persistent primary Tailcat node public key (for peer allowlists).
func (e *Engine) NodePublicKey() string {
	return e.nodeKey
}

// DropNodePublicKey loads or creates the dedicated Tailcat Drop receiver identity and returns its public key.
func (e *Engine) DropNodePublicKey() (string, error) {
	pk, err := tunnel.LoadOrCreateKey(e.dropKey)
	if err != nil {
		return "", err
	}
	b, err := pk.NodeKey.Public().MarshalText()
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// GetReceiverState returns the current ReceiverState as JSON.
func (e *Engine) GetReceiverState() string {
	b, _ := json.Marshal(e.snapshotReceiverState())
	return string(b)
}

func (e *Engine) snapshotReceiverState() ReceiverState {
	cfg := e.getConfig()
	e.recvMu.Lock()
	lanRunning := e.lanLn != nil
	tcRunning := e.tcSrv != nil || e.tcBusy
	st := ReceiverState{
		Running:        lanRunning || tcRunning,
		LANRunning:     lanRunning,
		LANPort:        e.lanPort,
		LANURL:         e.lanURL,
		LANError:       e.lanErr,
		TailcatRunning: tcRunning,
		TailcatBusy:    e.tcBusy,
		TailcatURL:     e.tcURL,
		TailcatError:   e.tcErr,
		ActiveDERP:     e.activeDERP,
		AutoAccept:     e.autoAccept.Load(),
		DeviceName:     cfg.DeviceName,
		ReceiveDir:     cfg.ReceiveDir,
	}
	if st.LANPort == 0 {
		st.LANPort = cfg.Port
	}
	e.recvMu.Unlock()
	return st
}

func (e *Engine) emitReceiverState() {
	if e.listener == nil {
		return
	}
	b, err := json.Marshal(e.snapshotReceiverState())
	if err == nil {
		e.listener.OnReceiverStateChanged(string(b))
	}
}

func (e *Engine) emitLog(level, source, msg string) {
	if e.listener != nil {
		e.listener.OnLog(level, source, msg)
	}
}

func (e *Engine) emitProgress(ev ProgressEvent) {
	if e.listener == nil {
		return
	}
	if b, err := json.Marshal(ev); err == nil {
		e.listener.OnTransferProgress(string(b))
	}
}

func (e *Engine) resolveLANHost() string {
	e.netMu.RLock()
	wifi := strings.TrimSpace(e.wifiIPv4)
	e.netMu.RUnlock()
	if ip := net.ParseIP(wifi); ip != nil && ip.To4() != nil {
		return ip.To4().String()
	}
	if ips := drop.LocalLANIPs(); len(ips) > 0 {
		return ips[0]
	}
	return "127.0.0.1"
}

func newRandomID(prefix string) string {
	var raw [8]byte
	_, _ = rand.Read(raw[:])
	return prefix + "-" + hex.EncodeToString(raw[:])
}

func (e *Engine) ensureReceiverLocked(recvDir string) (*drop.Receiver, error) {
	if err := os.MkdirAll(recvDir, 0o755); err != nil {
		return nil, err
	}
	if e.receiver != nil {
		return e.receiver, nil
	}
	rec := drop.NewReceiver(recvDir, e.approveIncomingOffer)
	rec.OnPairRequest = e.handleIncomingPair
	rec.OnPairCheck = e.handleIncomingPairCheck
	rec.OnProgress = func(p drop.TransferProgress) {
		e.emitProgress(ProgressEvent{
			Direction:  p.Direction,
			PeerName:   p.PeerName,
			FileName:   p.FileName,
			FileIndex:  p.FileIndex,
			FileCount:  p.FileCount,
			BytesDone:  p.BytesDone,
			BytesTotal: p.BytesTotal,
			SpeedBPS:   p.SpeedBPS,
			Percent:    p.Percent,
			Paused:     p.Paused,
			Done:       p.Done,
		})
	}
	rec.OnReceived = func(savedPath string) {
		var sz int64
		if fi, err := os.Stat(savedPath); err == nil {
			sz = fi.Size()
		}
		rel := filepath.Base(savedPath)
		if r, err := filepath.Rel(recvDir, savedPath); err == nil && !strings.HasPrefix(r, "..") {
			rel = filepath.ToSlash(r)
		}
		ev := FileReceivedEvent{
			SavedPath: savedPath,
			FileName:  filepath.Base(savedPath),
			RelPath:   rel,
			Size:      sz,
			Timestamp: time.Now().UnixMilli(),
		}
		e.emitLog("ok", "Drop", "已接收文件: "+ev.FileName)
		if e.listener != nil {
			if b, err := json.Marshal(ev); err == nil {
				e.listener.OnFileReceived(string(b))
			}
		}
	}
	rec.OnTextReceived = func(senderName, text string) {
		ev := TextReceivedEvent{
			SenderName: senderName,
			Text:       text,
			Timestamp:  time.Now().UnixMilli(),
		}
		e.emitLog("ok", "Drop", fmt.Sprintf("收到来自 %s 的文本 (%d 字符)", senderName, len([]rune(text))))
		if e.listener != nil {
			if b, err := json.Marshal(ev); err == nil {
				e.listener.OnTextReceived(string(b))
			}
		}
	}
	e.receiver = rec
	return rec, nil
}

func (e *Engine) maybeShutdownReceiver() {
	e.recvMu.Lock()
	var rec *drop.Receiver
	if e.lanLn == nil && e.tcSrv == nil && e.tcCancel == nil && e.receiver != nil {
		rec = e.receiver
		e.receiver = nil
	}
	e.recvMu.Unlock()
	if rec != nil {
		shutCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = rec.Shutdown(shutCtx)
		cancel()
	}
}

func (e *Engine) approveIncomingOffer(o drop.OfferRequest) bool {
	if e.autoAccept.Load() {
		e.emitLog("info", "Drop", fmt.Sprintf("自动接收来自 %s 的传输", o.SenderName))
		return true
	}
	if e.listener == nil {
		return false
	}
	cfg := e.getConfig()
	timeout := time.Duration(cfg.OfferTimeoutMs) * time.Millisecond
	if timeout <= 0 {
		timeout = defaultOfferTimeout
	}

	offerID := newRandomID("offer")
	ev := OfferEvent{
		OfferID:    offerID,
		Kind:       "file",
		SenderName: o.SenderName,
		TimeoutSec: int(timeout / time.Second),
	}
	if o.Text != "" && len(o.Files) == 0 {
		ev.Kind = "text"
		ev.Text = o.Text
	} else {
		ev.Files = make([]OfferFileItem, 0, len(o.Files))
		for _, f := range o.Files {
			ev.Files = append(ev.Files, OfferFileItem{RelPath: f.RelPath, Size: f.Size})
			ev.TotalBytes += f.Size
		}
	}
	payload, err := json.Marshal(ev)
	if err != nil {
		return false
	}

	ch := make(chan bool, 1)
	e.offerMu.Lock()
	e.pendingOffers[offerID] = ch
	e.offerMu.Unlock()

	defer func() {
		e.offerMu.Lock()
		delete(e.pendingOffers, offerID)
		e.offerMu.Unlock()
	}()

	e.listener.OnOfferReceived(offerID, string(payload))

	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case accepted := <-ch:
		return accepted
	case <-timer.C:
		e.emitLog("info", "Drop", fmt.Sprintf("来自 %s 的接收请求已超时", o.SenderName))
		return false
	case <-e.bgCtx.Done():
		return false
	}
}

// RespondOffer resolves a pending incoming Drop offer triggered by OnOfferReceived.
// Returns true if the offer was still pending and accepted/rejected.
func (e *Engine) RespondOffer(offerID string, accepted bool) bool {
	e.offerMu.Lock()
	ch, ok := e.pendingOffers[offerID]
	if ok {
		delete(e.pendingOffers, offerID)
	}
	e.offerMu.Unlock()
	if !ok {
		return false
	}
	select {
	case ch <- accepted:
	default:
	}
	return true
}

// StartReceiver starts the unified receiver (LAN HTTP fast-path + Tailcat P2P together).
func (e *Engine) StartReceiver() error {
	lanErr := e.StartLANReceiver()
	tcErr := e.StartTailcatReceiver()
	if lanErr != nil && tcErr != nil {
		return lanErr
	}
	return nil
}

// StopReceiver stops both LAN HTTP and Tailcat P2P receivers.
func (e *Engine) StopReceiver() {
	e.StopLANReceiver()
	e.StopTailcatReceiver()
}

// SetTrustedPeers syncs the native app's saved paired peers into Go so incoming
// /v1/pair/check, /v1/offer, and /v1/text requests enforce removal immediately.
func (e *Engine) SetTrustedPeers(peersJSON string) error {
	var list []PairedPeerDTO
	if err := json.Unmarshal([]byte(peersJSON), &list); err != nil {
		return fmt.Errorf("invalid trusted peers JSON: %w", err)
	}
	m := make(map[string]PairedPeerDTO, len(list))
	for _, p := range list {
		tok := strings.TrimSpace(p.PairToken)
		if tok != "" {
			m[tok] = p
		}
	}
	e.pairMu.Lock()
	e.trustedPeers = m
	e.pairMu.Unlock()
	return nil
}

func (e *Engine) effectiveDERPConfig() tunnel.CustomDERPConfig {
	cfg := e.getConfig()
	enabled := cfg.UseCustomDERP || (len(cfg.CustomDERPNodes) == 0 && strings.TrimSpace(cfg.DERPMapJSON) != "")
	return tunnel.CustomDERPConfig{
		Enabled:          enabled,
		FallbackToPublic: cfg.DERPFallbackPublic,
		Nodes:            append([]drop.DERPNode(nil), cfg.CustomDERPNodes...),
		LegacyMapJSON:    cfg.DERPMapJSON,
	}
}

func (e *Engine) activeCustomDERPNodes() []drop.DERPNode {
	cfg := e.effectiveDERPConfig()
	if !cfg.Enabled {
		return nil
	}
	return tunnel.EnabledDERPNodes(cfg.Nodes)
}

// ProbeDERPNodes probes a JSON array of drop.DERPNode concurrently and returns JSON []tunnel.DERPProbeResult.
func (e *Engine) ProbeDERPNodes(nodesJSON string) (string, error) {
	var nodes []drop.DERPNode
	if err := json.Unmarshal([]byte(nodesJSON), &nodes); err != nil {
		return "", fmt.Errorf("invalid DERP nodes JSON: %w", err)
	}
	results := tunnel.ProbeDERPNodes(e.bgCtx, nodes)
	b, err := json.Marshal(results)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

func (e *Engine) selfAnnounce() droptransport.SelfAnnounce {
	st := e.snapshotReceiverState()
	return droptransport.SelfAnnounce{
		DeviceName: st.DeviceName,
		LANURL:     st.LANURL,
		TailcatURL: st.TailcatURL,
		DERPNodes:  e.activeCustomDERPNodes(),
	}
}

func newPairSecret(byteLen int) string {
	b := make([]byte, byteLen)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// GeneratePairingQR ensures the unified receiver is active, creates a 5-minute
// one-time pair_code, and returns JSON PairingQRDTO.
func (e *Engine) GeneratePairingQR() (string, error) {
	if err := e.StartReceiver(); err != nil {
		return "", err
	}
	// Wait briefly for Tailcat URL if it is still starting so the QR includes both LAN + Tailcat.
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		st := e.snapshotReceiverState()
		if st.TailcatURL != "" || (!st.TailcatBusy && st.TailcatError != "") {
			break
		}
		select {
		case <-e.bgCtx.Done():
			return "", e.bgCtx.Err()
		case <-time.After(150 * time.Millisecond):
		}
	}

	st := e.snapshotReceiverState()
	if st.LANURL == "" && st.TailcatURL == "" {
		return "", errors.New("接收服务尚未就绪，请稍后重试")
	}

	code := newPairSecret(8)
	now := time.Now()
	e.pairMu.Lock()
	for c, exp := range e.pairCodes {
		if now.After(exp) {
			delete(e.pairCodes, c)
		}
	}
	e.pairCodes[code] = now.Add(pairCodeTTL)
	e.pairMu.Unlock()

	payload := drop.BuildPairingQR(st.DeviceName, st.LANURL, st.TailcatURL, code)
	lanPayload := ""
	if st.LANURL != "" {
		lanPayload = drop.BuildLANPairingQR(st.DeviceName, st.LANURL, code)
	}
	out := PairingQRDTO{
		QRPayload:    payload,
		LANQRPayload: lanPayload,
		PairCode:     code,
		LANURL:       st.LANURL,
		TailcatURL:   st.TailcatURL,
		ExpiresInSec: int(pairCodeTTL / time.Second),
	}
	b, err := json.Marshal(out)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

func (e *Engine) handleIncomingPair(req drop.PairRequest) drop.PairResponse {
	code := strings.TrimSpace(req.PairCode)
	tok := strings.TrimSpace(req.PairToken)
	if code == "" || tok == "" {
		return drop.PairResponse{Accepted: false, Reason: "missing pair_code or pair_token"}
	}
	now := time.Now()
	e.pairMu.Lock()
	exp, ok := e.pairCodes[code]
	if ok {
		delete(e.pairCodes, code)
	}
	e.pairMu.Unlock()
	if !ok || now.After(exp) {
		return drop.PairResponse{Accepted: false, Reason: "配对二维码已过期，请刷新二维码重试"}
	}

	lan := strings.TrimSpace(req.PeerLANURL)
	tc := NormalizeAddr(req.PeerTailcatURL)
	primary := tc
	if primary == "" {
		primary = lan
	}
	if primary == "" {
		return drop.PairResponse{Accepted: false, Reason: "peer provided no reachable address"}
	}
	peerName := strings.TrimSpace(req.PeerName)
	if peerName == "" {
		peerName = primary
	}

	peer := PairedPeerDTO{
		Key:         primary,
		Name:        peerName,
		Addr:        primary,
		LANAddr:     lan,
		TailcatAddr: tc,
		PairToken:   tok,
		DERPNodes:   tunnel.EnabledDERPNodes(req.DERPNodes),
	}
	e.pairMu.Lock()
	e.trustedPeers[tok] = peer
	e.pairMu.Unlock()

	e.emitLog("ok", "Pair", "已与 "+peerName+" 完成双向配对")
	if e.listener != nil {
		if b, err := json.Marshal(peer); err == nil {
			e.listener.OnPeerPaired(string(b))
		}
	}

	st := e.snapshotReceiverState()
	return drop.PairResponse{
		Accepted:   true,
		DeviceName: st.DeviceName,
		LANURL:     st.LANURL,
		TailcatURL: st.TailcatURL,
		PairToken:  tok,
		DERPNodes:  e.activeCustomDERPNodes(),
	}
}

func (e *Engine) handleIncomingPairCheck(req drop.PairCheckRequest) drop.PairCheckResponse {
	tok := strings.TrimSpace(req.PairToken)
	e.pairMu.Lock()
	peer, ok := e.trustedPeers[tok]
	changed := false
	if ok {
		if n := strings.TrimSpace(req.PeerName); n != "" && n != peer.Name {
			peer.Name = n
			changed = true
		}
		if lan := strings.TrimSpace(req.PeerLANURL); lan != "" && lan != peer.LANAddr {
			peer.LANAddr = lan
			changed = true
		}
		if tc := NormalizeAddr(req.PeerTailcatURL); tc != "" && tc != peer.TailcatAddr {
			peer.TailcatAddr = tc
			peer.Addr = tc
			peer.Key = tc
			changed = true
		}
		if incomingDERP := tunnel.EnabledDERPNodes(req.DERPNodes); len(incomingDERP) > 0 && !slices.Equal(incomingDERP, peer.DERPNodes) {
			peer.DERPNodes = incomingDERP
			changed = true
		}
		if changed {
			e.trustedPeers[tok] = peer
		}
	}
	e.pairMu.Unlock()

	if !ok {
		return drop.PairCheckResponse{Valid: false, Reason: "unpaired"}
	}
	if changed && e.listener != nil {
		if b, err := json.Marshal(peer); err == nil {
			e.listener.OnPeerUpdated(string(b))
		}
	}
	st := e.snapshotReceiverState()
	return drop.PairCheckResponse{
		Valid:      true,
		DeviceName: st.DeviceName,
		LANURL:     st.LANURL,
		TailcatURL: st.TailcatURL,
		DERPNodes:  e.activeCustomDERPNodes(),
	}
}

// PairByQR parses a scanned QR code and—when a pair_code is present—performs a bidirectional
// handshake with the remote device so BOTH devices automatically save each other.
func (e *Engine) PairByQR(rawQR string) (string, error) {
	parsed, err := drop.ParsePeerQR(rawQR)
	if err != nil {
		return "", err
	}

	if parsed.PairCode == "" {
		// Legacy / non-pairing QR code: return unified peer without mutual handshake.
		primary := parsed.TailcatURL
		if primary == "" {
			primary = parsed.LANURL
		}
		name := parsed.Name
		if name == "" {
			name = primary
		}
		peer := PairedPeerDTO{
			Key:         primary,
			Name:        name,
			Addr:        primary,
			LANAddr:     parsed.LANURL,
			TailcatAddr: parsed.TailcatURL,
		}
		b, err := json.Marshal(peer)
		return string(b), err
	}

	// Ensure our own unified receiver is started so we share our LAN + Tailcat return address with the peer.
	_ = e.StartReceiver()
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		st := e.snapshotReceiverState()
		if st.TailcatURL != "" || (!st.TailcatBusy && st.TailcatError != "") {
			break
		}
		select {
		case <-e.bgCtx.Done():
			return "", e.bgCtx.Err()
		case <-time.After(150 * time.Millisecond):
		}
	}

	self := e.selfAnnounce()
	pairToken := "pair-" + newPairSecret(16)
	resp, routeKind, err := e.pairPeerFn(e.bgCtx, e.keyFile, parsed.LANURL, parsed.TailcatURL, drop.PairRequest{
		PairCode:       parsed.PairCode,
		PeerName:       self.DeviceName,
		PeerLANURL:     self.LANURL,
		PeerTailcatURL: self.TailcatURL,
		PairToken:      pairToken,
		DERPNodes:      self.DERPNodes,
	})
	if err != nil {
		return "", err
	}

	lan := strings.TrimSpace(resp.LANURL)
	if lan == "" {
		lan = parsed.LANURL
	}
	tc := NormalizeAddr(resp.TailcatURL)
	if tc == "" {
		tc = parsed.TailcatURL
	}
	primary := tc
	if primary == "" {
		primary = lan
	}
	name := strings.TrimSpace(resp.DeviceName)
	if name == "" {
		name = strings.TrimSpace(parsed.Name)
	}
	if name == "" {
		name = primary
	}
	finalTok := strings.TrimSpace(resp.PairToken)
	if finalTok == "" {
		finalTok = pairToken
	}

	peer := PairedPeerDTO{
		Key:         primary,
		Name:        name,
		Addr:        primary,
		LANAddr:     lan,
		TailcatAddr: tc,
		PairToken:   finalTok,
		DERPNodes:   tunnel.EnabledDERPNodes(resp.DERPNodes),
	}
	e.pairMu.Lock()
	e.trustedPeers[finalTok] = peer
	e.pairMu.Unlock()

	e.emitLog("ok", "Pair", fmt.Sprintf("双向配对成功: %s (通道=%s)", name, routeKind))
	b, err := json.Marshal(peer)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// VerifyPeers checks reachability and mutual pairing validity for a JSON array of PairedPeerDTO
// using Strategy B smart routing (LAN HTTP fast-path -> Tailcat P2P fallback).
func (e *Engine) VerifyPeers(peersJSON string) (string, error) {
	var peers []PairedPeerDTO
	if err := json.Unmarshal([]byte(peersJSON), &peers); err != nil {
		return "", fmt.Errorf("invalid peers JSON: %w", err)
	}
	self := e.selfAnnounce()
	results := make([]VerifyPeerResult, len(peers))

	// Check LAN-only peers concurrently; peers with Tailcat endpoints sequentially to avoid DERP self-collision.
	var (
		wg         sync.WaitGroup
		tailcatIdx []int
	)
	checkOne := func(i int, p PairedPeerDTO) {
		lan := strings.TrimSpace(p.LANAddr)
		tc := NormalizeAddr(p.TailcatAddr)
		if lan == "" && tc == "" {
			a := NormalizeAddr(p.Addr)
			if strings.HasPrefix(a, "tailcat://") {
				tc = a
			} else {
				lan = a
			}
		}
		out := e.verifyPeerFn(e.bgCtx, e.keyFile, droptransport.PeerRoute{
			LANAddr:     lan,
			TailcatAddr: tc,
			PairToken:   strings.TrimSpace(p.PairToken),
			DERPNodes:   p.DERPNodes,
		}, self)
		key := p.Key
		if key == "" {
			key = p.Addr
		}
		results[i] = VerifyPeerResult{
			Key:         key,
			Status:      out.Status,
			RouteKind:   out.RouteKind,
			ConnSummary: out.ConnSummary,
			LatencyMs:   out.Latency.Milliseconds(),
			Name:        out.PeerName,
			LANAddr:     out.PeerLANURL,
			TailcatAddr: out.PeerTailcatURL,
			DERPNodes:   out.PeerDERPNodes,
		}
	}

	for i, p := range peers {
		hasTC := strings.TrimSpace(p.TailcatAddr) != "" || strings.HasPrefix(NormalizeAddr(p.Addr), "tailcat://")
		if hasTC {
			tailcatIdx = append(tailcatIdx, i)
			continue
		}
		wg.Add(1)
		go func(idx int, peer PairedPeerDTO) {
			defer wg.Done()
			checkOne(idx, peer)
		}(i, p)
	}
	if len(tailcatIdx) > 0 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for _, idx := range tailcatIdx {
				if e.bgCtx.Err() != nil {
					return
				}
				checkOne(idx, peers[idx])
			}
		}()
	}
	wg.Wait()

	b, err := json.Marshal(results)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// StartLANReceiver starts the LAN HTTP Drop receiver and LAN multicast announcer.
func (e *Engine) StartLANReceiver() error {
	cfg := e.getConfig()

	e.recvMu.Lock()
	if e.lanLn != nil {
		e.recvMu.Unlock()
		return nil
	}
	e.lanErr = ""
	e.recvMu.Unlock()

	ln, err := net.Listen("tcp", fmt.Sprintf(":%d", cfg.Port))
	if err != nil {
		msg := fmt.Sprintf("启动局域网监听失败 (:%d): %v", cfg.Port, err)
		e.recvMu.Lock()
		e.lanErr = msg
		e.recvMu.Unlock()
		e.emitLog("err", "LAN", msg)
		e.emitReceiverState()
		return err
	}

	boundPort := cfg.Port
	if ta, ok := ln.Addr().(*net.TCPAddr); ok && ta.Port > 0 {
		boundPort = ta.Port
	}
	host := e.resolveLANHost()
	listenURL := fmt.Sprintf("http://%s:%d", host, boundPort)

	e.recvMu.Lock()
	if e.lanLn != nil {
		e.recvMu.Unlock()
		_ = ln.Close()
		return nil
	}
	rec, err := e.ensureReceiverLocked(cfg.ReceiveDir)
	if err != nil {
		e.lanErr = "创建接收目录失败: " + err.Error()
		e.recvMu.Unlock()
		_ = ln.Close()
		e.emitReceiverState()
		return err
	}
	e.lanLn = ln
	e.lanPort = boundPort
	e.lanURL = listenURL
	e.lanErr = ""
	discCtx, discCancel := context.WithCancel(e.bgCtx)
	e.lanDiscCancel = discCancel
	e.lanWG.Add(2)
	e.recvMu.Unlock()

	go e.runLANAnnouncer(discCtx, boundPort, host, cfg)

	go func() {
		defer e.lanWG.Done()
		if err := rec.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) && !errors.Is(err, net.ErrClosed) {
			e.recvMu.Lock()
			if e.lanLn == ln {
				e.lanLn = nil
				e.lanURL = ""
				e.lanErr = "局域网接收服务异常退出: " + err.Error()
			}
			e.recvMu.Unlock()
			e.emitLog("err", "LAN", "局域网接收服务异常退出: "+err.Error())
			e.emitReceiverState()
		}
	}()

	e.emitLog("ok", "LAN", fmt.Sprintf("局域网快传接收已开启: %s", listenURL))
	e.emitReceiverState()
	return nil
}

func (e *Engine) runLANAnnouncer(ctx context.Context, port int, localIP string, cfg EngineConfig) {
	defer e.lanWG.Done()
	e.netMu.RLock()
	wifiIfIdx := e.wifiIfIndex
	e.netMu.RUnlock()
	disc := drop.NewDiscovery(drop.PeerInfo{
		DeviceName: cfg.DeviceName,
		NodeKey:    e.nodeKey,
		LANAddr:    localIP,
		LANIfIndex: wifiIfIdx,
		Port:       port,
	}, cfg.MulticastAddr)
	if err := disc.Run(ctx); err != nil && ctx.Err() == nil {
		e.emitLog("err", "LAN", "局域网广播异常: "+err.Error())
	}
}

// StopLANReceiver stops the LAN HTTP Drop receiver and multicast announcer.
func (e *Engine) StopLANReceiver() {
	e.recvMu.Lock()
	ln := e.lanLn
	e.lanLn = nil
	discCancel := e.lanDiscCancel
	e.lanDiscCancel = nil
	e.lanURL = ""
	e.lanErr = ""
	e.recvMu.Unlock()

	if discCancel != nil {
		discCancel()
	}
	if ln != nil {
		_ = ln.Close()
	}
	e.lanWG.Wait()
	e.maybeShutdownReceiver()

	if ln != nil {
		e.emitLog("info", "LAN", "局域网快传接收已关闭")
	}
	e.emitReceiverState()
}

// StartTailcatReceiver asynchronously starts the cross-network Tailcat P2P Drop receiver.
// Status updates (tailcat_busy, tailcat_url, tailcat_error) are delivered via OnReceiverStateChanged.
func (e *Engine) StartTailcatReceiver() error {
	cfg := e.getConfig()
	derpCfg := e.effectiveDERPConfig()

	e.recvMu.Lock()
	if e.tcSrv != nil || e.tcBusy {
		e.recvMu.Unlock()
		return nil
	}
	rec, err := e.ensureReceiverLocked(cfg.ReceiveDir)
	if err != nil {
		e.tcErr = "创建接收目录失败: " + err.Error()
		e.recvMu.Unlock()
		e.emitReceiverState()
		return err
	}
	tcCtx, tcCancel := context.WithCancel(e.bgCtx)
	e.tcGen++
	gen := e.tcGen
	e.tcCancel = tcCancel
	tcLn := drop.NewChanListener()
	e.tcLn = tcLn
	e.tcBusy = true
	e.tcURL = ""
	e.tcErr = ""
	e.recvMu.Unlock()

	e.emitLog("info", "Tailcat", "正在启动跨网 P2P 接收服务…")
	e.emitReceiverState()

	baseOpts := tunnel.DropServerOptions{
		KeyFile:      e.dropKey,
		AllowPeers:   cfg.AllowPeers,
		PresharedKey: cfg.PresharedKey,
		VirtualPort:  drop.VirtualPort,
		OnConn:       tcLn.Enqueue,
	}

	e.bgWG.Add(1)
	go func() {
		defer e.bgWG.Done()
		sel, derr := tunnel.SelectBestDERPRegion(tcCtx, derpCfg)
		if derr != nil {
			_ = tcLn.Close()
			e.recvMu.Lock()
			stale := e.tcGen != gen
			if !stale {
				e.tcCancel = nil
				e.tcLn = nil
				e.tcBusy = false
				e.tcErr = "DERP 配置无效: " + derr.Error()
			}
			e.recvMu.Unlock()
			e.maybeShutdownReceiver()
			if !stale {
				e.emitLog("err", "Tailcat", "DERP 配置无效: "+derr.Error())
			}
			e.emitReceiverState()
			return
		}
		if sel.Warning != "" {
			e.emitLog("info", "Tailcat", sel.Warning)
		}
		opts := baseOpts
		opts.Region = sel.Region
		ds, err := e.startTailcatFn(tcCtx, opts)
		if err != nil {
			_ = tcLn.Close()
			e.recvMu.Lock()
			stale := e.tcGen != gen
			if !stale {
				e.tcCancel = nil
				e.tcLn = nil
				e.tcBusy = false
				if !errors.Is(err, context.Canceled) {
					e.tcErr = "跨网 P2P 启动失败: " + err.Error()
				}
			}
			e.recvMu.Unlock()
			e.maybeShutdownReceiver()
			if !stale && !errors.Is(err, context.Canceled) {
				e.emitLog("err", "Tailcat", "跨网 P2P 启动失败: "+err.Error())
			}
			e.emitReceiverState()
			return
		}

		e.recvMu.Lock()
		if e.tcGen != gen {
			e.recvMu.Unlock()
			_ = tcLn.Close()
			_ = ds.Close()
			e.maybeShutdownReceiver()
			return
		}
		e.tcSrv = ds
		e.tcCancel = nil
		e.tcBusy = false
		e.tcURL = "tailcat://" + string(ds.Addr)
		e.tcErr = ""
		e.activeDERP = sel.Label
		e.tcWG.Add(1)
		tcURL := e.tcURL
		e.recvMu.Unlock()

		go func() {
			defer e.tcWG.Done()
			if err := rec.Serve(tcLn); err != nil && !errors.Is(err, http.ErrServerClosed) && !errors.Is(err, net.ErrClosed) {
				e.recvMu.Lock()
				if e.tcGen == gen {
					e.tcSrv = nil
					e.tcURL = ""
					e.tcErr = "跨网接收服务异常退出: " + err.Error()
				}
				e.recvMu.Unlock()
				e.emitLog("err", "Tailcat", "跨网接收服务异常退出: "+err.Error())
				e.emitReceiverState()
			}
		}()

		e.emitLog("ok", "Tailcat", "跨网 P2P 接收已就绪: "+tcURL)
		e.emitReceiverState()
	}()
	return nil
}

// StopTailcatReceiver stops the cross-network Tailcat P2P Drop receiver.
func (e *Engine) StopTailcatReceiver() {
	e.recvMu.Lock()
	e.tcGen++
	cancel := e.tcCancel
	e.tcCancel = nil
	srv := e.tcSrv
	e.tcSrv = nil
	ln := e.tcLn
	e.tcLn = nil
	wasActive := cancel != nil || srv != nil || ln != nil || e.tcBusy
	e.tcBusy = false
	e.tcURL = ""
	e.tcErr = ""
	e.recvMu.Unlock()

	if cancel != nil {
		cancel()
	}
	if ln != nil {
		_ = ln.Close()
	}
	if srv != nil {
		_ = srv.Close()
	}
	e.tcWG.Wait()
	e.maybeShutdownReceiver()

	if wasActive {
		e.emitLog("info", "Tailcat", "跨网 P2P 接收已关闭")
	}
	e.emitReceiverState()
}

func peerInfosToDTOs(peers []drop.PeerInfo) []PeerDTO {
	dtos := make([]PeerDTO, 0, len(peers))
	for _, p := range peers {
		if p.LANAddr == "" || p.Port <= 0 {
			continue
		}
		dtos = append(dtos, PeerDTO{
			DeviceName: p.DeviceName,
			NodeKey:    p.NodeKey,
			LANAddr:    p.LANAddr,
			Port:       p.Port,
			Addr:       fmt.Sprintf("http://%s:%d", p.LANAddr, p.Port),
		})
	}
	return dtos
}

// StartLANDiscovery starts (or triggers a fresh probe on) continuous foreground LAN
// auto-discovery. Discovered and expired peers are pushed live via EventListener.OnLANPeersChanged.
// Call StopLANDiscovery when the app enters the background to avoid battery drain.
func (e *Engine) StartLANDiscovery() {
	e.fgDiscMu.Lock()
	if e.fgDisc != nil && e.fgDiscCancel != nil {
		disc := e.fgDisc
		e.fgDiscMu.Unlock()
		disc.TriggerProbe()
		return
	}
	e.startLANDiscoveryLocked()
	e.fgDiscMu.Unlock()
}

func (e *Engine) startLANDiscoveryLocked() {
	cfg := e.getConfig()
	e.netMu.RLock()
	wifiIP := e.wifiIPv4
	wifiIfIdx := e.wifiIfIndex
	e.netMu.RUnlock()

	e.fgDiscGen++
	gen := e.fgDiscGen
	discCtx, discCancel := context.WithCancel(e.bgCtx)
	disc := drop.NewDiscovery(drop.PeerInfo{
		DeviceName: cfg.DeviceName,
		NodeKey:    e.nodeKey,
		LANAddr:    wifiIP,
		LANIfIndex: wifiIfIdx,
		Port:       cfg.Port,
	}, cfg.MulticastAddr)
	disc.ProbeOnly = true
	disc.OnChange = func(peers []drop.PeerInfo) {
		e.fgDiscMu.Lock()
		stale := e.fgDiscGen != gen
		e.fgDiscMu.Unlock()
		if stale || e.listener == nil {
			return
		}
		b, err := json.Marshal(peerInfosToDTOs(peers))
		if err == nil {
			e.listener.OnLANPeersChanged(string(b))
		}
	}
	e.fgDisc = disc
	e.fgDiscCancel = discCancel
	e.fgDiscWG.Add(1)

	go func() {
		defer e.fgDiscWG.Done()
		if err := disc.Run(discCtx); err != nil && discCtx.Err() == nil && e.bgCtx.Err() == nil {
			e.fgDiscMu.Lock()
			if e.fgDiscGen == gen {
				e.fgDisc = nil
				e.fgDiscCancel = nil
			}
			e.fgDiscMu.Unlock()
			e.emitLog("err", "LAN", "局域网自动发现异常: "+err.Error())
		}
	}()
}

func (e *Engine) restartLANDiscoveryIfActive() {
	e.fgDiscMu.Lock()
	cancel := e.fgDiscCancel
	if cancel == nil {
		e.fgDiscMu.Unlock()
		return
	}
	e.fgDiscGen++
	gen := e.fgDiscGen
	e.fgDisc = nil
	e.fgDiscCancel = nil
	e.fgDiscMu.Unlock()

	cancel()
	e.fgDiscWG.Wait()

	e.fgDiscMu.Lock()
	if e.bgCtx.Err() == nil && e.fgDiscGen == gen && e.fgDiscCancel == nil {
		e.startLANDiscoveryLocked()
	}
	e.fgDiscMu.Unlock()
}

// StopLANDiscovery stops foreground LAN auto-discovery and closes its multicast socket.
func (e *Engine) StopLANDiscovery() {
	e.fgDiscMu.Lock()
	e.fgDiscGen++
	cancel := e.fgDiscCancel
	e.fgDisc = nil
	e.fgDiscCancel = nil
	e.fgDiscMu.Unlock()

	if cancel != nil {
		cancel()
	}
	e.fgDiscWG.Wait()
}

// ScanLANPeers runs an on-demand LAN multicast scan and returns a JSON array of PeerDTO.
// When foreground LAN auto-discovery is already active, it reuses that socket via TriggerProbe
// instead of binding a duplicate multicast listener.
func (e *Engine) ScanLANPeers(timeoutMs int) (string, error) {
	if timeoutMs <= 0 {
		timeoutMs = defaultScanTimeoutMs
	}
	window := time.Duration(timeoutMs) * time.Millisecond

	e.fgDiscMu.Lock()
	fg := e.fgDisc
	e.fgDiscMu.Unlock()
	if fg != nil {
		fg.TriggerProbe()
		timer := time.NewTimer(window)
		select {
		case <-e.bgCtx.Done():
			timer.Stop()
		case <-timer.C:
		}
		b, err := json.Marshal(peerInfosToDTOs(fg.Peers()))
		if err != nil {
			return "", err
		}
		return string(b), nil
	}

	cfg := e.getConfig()
	e.recvMu.Lock()
	lanRunning := e.lanLn != nil
	activePort := e.lanPort
	e.recvMu.Unlock()
	if !lanRunning {
		// Pass Port=0 so ScanOnce runs in ProbeOnly mode without falsely advertising a closed receiver.
		activePort = 0
	} else if activePort <= 0 {
		activePort = cfg.Port
	}

	e.netMu.RLock()
	wifiIP := e.wifiIPv4
	wifiIfIdx := e.wifiIfIndex
	e.netMu.RUnlock()

	peers, err := drop.ScanOnce(e.bgCtx, drop.PeerInfo{
		DeviceName: cfg.DeviceName,
		NodeKey:    e.nodeKey,
		LANAddr:    wifiIP,
		LANIfIndex: wifiIfIdx,
		Port:       activePort,
	}, cfg.MulticastAddr, window)
	if err != nil {
		return "", err
	}

	b, err := json.Marshal(peerInfosToDTOs(peers))
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// ProbePeer checks reachability of a single http:// or tailcat:// peer and returns JSON ProbeResult.
func (e *Engine) ProbePeer(addr string) string {
	norm := NormalizeAddr(addr)
	ok, lat := e.probePeerFn(e.bgCtx, e.keyFile, norm)
	b, _ := json.Marshal(ProbeResult{
		Addr:      norm,
		Online:    ok,
		LatencyMs: lat.Milliseconds(),
	})
	return string(b)
}

// ProbePeers probes a JSON string array of peer addresses: HTTP peers concurrently,
// and Tailcat peers sequentially so the primary client key never collides on DERP.
func (e *Engine) ProbePeers(addrsJSON string) (string, error) {
	var rawAddrs []string
	if err := json.Unmarshal([]byte(addrsJSON), &rawAddrs); err != nil {
		return "", fmt.Errorf("invalid addrs JSON: %w", err)
	}
	var (
		httpAddrs    []string
		tailcatAddrs []string
		seen         = make(map[string]struct{}, len(rawAddrs))
	)
	for _, raw := range rawAddrs {
		addr := NormalizeAddr(raw)
		if addr == "" {
			continue
		}
		if _, dup := seen[addr]; dup {
			continue
		}
		seen[addr] = struct{}{}
		if strings.HasPrefix(addr, "tailcat://") {
			tailcatAddrs = append(tailcatAddrs, addr)
		} else {
			httpAddrs = append(httpAddrs, addr)
		}
	}

	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		results = make([]ProbeResult, 0, len(httpAddrs)+len(tailcatAddrs))
	)
	for _, addr := range httpAddrs {
		wg.Add(1)
		go func(target string) {
			defer wg.Done()
			ok, lat := e.probePeerFn(e.bgCtx, e.keyFile, target)
			mu.Lock()
			results = append(results, ProbeResult{
				Addr:      target,
				Online:    ok,
				LatencyMs: lat.Milliseconds(),
			})
			mu.Unlock()
		}(addr)
	}
	if len(tailcatAddrs) > 0 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for _, target := range tailcatAddrs {
				if e.bgCtx.Err() != nil {
					return
				}
				ok, lat := e.probePeerFn(e.bgCtx, e.keyFile, target)
				mu.Lock()
				results = append(results, ProbeResult{
					Addr:      target,
					Online:    ok,
					LatencyMs: lat.Milliseconds(),
				})
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	b, err := json.Marshal(results)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// SendText sends a UTF-8 text snippet to one or more targets (JSON array of SendTarget)
// concurrently and returns JSON array of TargetResult.
func (e *Engine) SendText(targetsJSON string, text string) (string, error) {
	text = strings.TrimSpace(text)
	if text == "" {
		return "", errors.New("text must not be empty")
	}
	var targets []SendTarget
	if err := json.Unmarshal([]byte(targetsJSON), &targets); err != nil {
		return "", fmt.Errorf("invalid targets JSON: %w", err)
	}
	if len(targets) == 0 {
		return "", errors.New("at least one target is required")
	}

	cfg := e.getConfig()
	self := e.selfAnnounce()
	results := make([]TargetResult, len(targets))
	var wg sync.WaitGroup
	for i, tgt := range targets {
		wg.Add(1)
		go func(idx int, t SendTarget) {
			defer wg.Done()
			addr := NormalizeAddr(t.Addr)
			lan := strings.TrimSpace(t.LANAddr)
			tc := NormalizeAddr(t.TailcatAddr)
			if lan == "" && tc == "" {
				if strings.HasPrefix(addr, "tailcat://") {
					tc = addr
				} else {
					lan = addr
				}
			}
			name := strings.TrimSpace(t.Name)
			if name == "" {
				name = addr
			}
			ctx, cancel := context.WithTimeout(e.bgCtx, 35*time.Second)
			defer cancel()
			var resolvedRoute droptransport.PeerCheckOutcome
			err := e.sendTextFn(ctx, droptransport.SendTextOptions{
				KeyFile:     e.keyFile,
				DeviceName:  cfg.DeviceName,
				TargetURL:   addr,
				LANAddr:     lan,
				TailcatAddr: tc,
				PairToken:   strings.TrimSpace(t.PairToken),
				Self:        self,
				Text:        text,
				OnRouteResolved: func(out droptransport.PeerCheckOutcome) {
					resolvedRoute = out
				},
			})
			res := TargetResult{
				Name:        name,
				Addr:        addr,
				OK:          err == nil,
				Unpaired:    errors.Is(err, drop.ErrUnpaired),
				RouteKind:   resolvedRoute.RouteKind,
				ConnSummary: resolvedRoute.ConnSummary,
				LatencyMs:   resolvedRoute.Latency.Milliseconds(),
			}
			if err != nil {
				if res.Unpaired {
					res.Error = "对方已移除此设备，请重新扫码配对"
				} else {
					res.Error = err.Error()
				}
			}
			results[idx] = res
		}(i, tgt)
	}
	wg.Wait()

	b, err := json.Marshal(results)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// StartSendFiles starts an asynchronous resumable file transfer (supporting filesystem paths
// and zero-copy detached POSIX FDs, plus multi-target fan-out) and returns its taskID.
// Progress is emitted via OnTransferProgress and final outcome via OnSendFinished.
func (e *Engine) StartSendFiles(reqJSON string) (string, error) {
	var req SendFilesRequest
	if err := json.Unmarshal([]byte(reqJSON), &req); err != nil {
		return "", fmt.Errorf("invalid send request JSON: %w", err)
	}

	// Immediately wrap any passed FDs so we can close them cleanly on validation error.
	var (
		holders []*fdHolder
		sources []drop.SendSource
		paths   []string
	)
	closeHolders := func() {
		for _, h := range holders {
			_ = h.Close()
		}
	}

	for _, it := range req.Items {
		if it.FD != nil && *it.FD >= 0 {
			rel := strings.TrimSpace(it.RelPath)
			if rel == "" {
				closeHolders()
				return "", fmt.Errorf("fd item %d missing rel_path", *it.FD)
			}
			h, err := newFDHolder(*it.FD, rel, it.Size)
			if err != nil {
				closeHolders()
				return "", err
			}
			holders = append(holders, h)
			sources = append(sources, h.toSendSource())
			continue
		}
		p := strings.TrimSpace(it.Path)
		if p != "" {
			paths = append(paths, p)
		}
	}

	if len(req.Targets) == 0 {
		closeHolders()
		return "", errors.New("at least one target is required")
	}
	if len(paths) == 0 && len(sources) == 0 {
		closeHolders()
		return "", errors.New("at least one file item is required")
	}

	cfg := e.getConfig()
	taskID := fmt.Sprintf("send-%d", e.taskSeq.Add(1))
	taskCtx, taskCancel := context.WithCancel(e.bgCtx)
	pauseCtrl := drop.NewPauseController()

	task := &sendTask{
		id:     taskID,
		pause:  pauseCtrl,
		cancel: taskCancel,
	}
	e.taskMu.Lock()
	e.activeTasks[taskID] = task
	e.taskMu.Unlock()

	targets := make([]SendTarget, len(req.Targets))
	for i, t := range req.Targets {
		addr := NormalizeAddr(t.Addr)
		lan := strings.TrimSpace(t.LANAddr)
		tc := NormalizeAddr(t.TailcatAddr)
		if lan == "" && tc == "" {
			if strings.HasPrefix(addr, "tailcat://") {
				tc = addr
			} else {
				lan = addr
			}
		}
		name := strings.TrimSpace(t.Name)
		if name == "" {
			name = addr
		}
		targets[i] = SendTarget{
			Name:        name,
			Addr:        addr,
			LANAddr:     lan,
			TailcatAddr: tc,
			PairToken:   strings.TrimSpace(t.PairToken),
		}
	}
	self := e.selfAnnounce()

	e.bgWG.Add(1)
	go func() {
		defer e.bgWG.Done()
		defer closeHolders()
		defer taskCancel()
		defer func() {
			e.taskMu.Lock()
			delete(e.activeTasks, taskID)
			e.taskMu.Unlock()
		}()

		results := make([]TargetResult, len(targets))
		var wg sync.WaitGroup
		for i, tgt := range targets {
			wg.Add(1)
			go func(idx int, t SendTarget) {
				defer wg.Done()
				var resolvedRoute droptransport.PeerCheckOutcome
				err := e.sendFilesFn(taskCtx, droptransport.SendFilesOptions{
					KeyFile:     e.keyFile,
					DeviceName:  cfg.DeviceName,
					TargetURL:   t.Addr,
					LANAddr:     t.LANAddr,
					TailcatAddr: t.TailcatAddr,
					PairToken:   t.PairToken,
					Self:        self,
					PeerName:    t.Name,
					Paths:       paths,
					Sources:     sources,
					Pause:       pauseCtrl,
					OnRouteResolved: func(out droptransport.PeerCheckOutcome) {
						resolvedRoute = out
					},
					OnProgress: func(p drop.TransferProgress) {
						e.emitProgress(ProgressEvent{
							TaskID:     taskID,
							Direction:  p.Direction,
							PeerName:   p.PeerName,
							FileName:   p.FileName,
							FileIndex:  p.FileIndex,
							FileCount:  p.FileCount,
							BytesDone:  p.BytesDone,
							BytesTotal: p.BytesTotal,
							SpeedBPS:   p.SpeedBPS,
							Percent:    p.Percent,
							Paused:     p.Paused,
							Done:       p.Done,
						})
					},
				})
				res := TargetResult{
					Name:        t.Name,
					Addr:        t.Addr,
					RouteKind:   resolvedRoute.RouteKind,
					ConnSummary: resolvedRoute.ConnSummary,
					LatencyMs:   resolvedRoute.Latency.Milliseconds(),
					OK:       err == nil,
					Unpaired: errors.Is(err, drop.ErrUnpaired),
				}
				if err != nil {
					if res.Unpaired {
						res.Error = "对方已移除此设备，请重新扫码配对"
					} else {
						res.Error = err.Error()
					}
				}
				results[idx] = res
			}(i, tgt)
		}
		wg.Wait()

		ev := SendFinishedEvent{
			TaskID:   taskID,
			Canceled: errors.Is(taskCtx.Err(), context.Canceled),
			Results:  results,
		}
		if e.listener != nil {
			if b, err := json.Marshal(ev); err == nil {
				e.listener.OnSendFinished(string(b))
			}
		}
	}()

	return taskID, nil
}

// PauseSend pauses an in-flight file transfer task (supports byte-level resume).
func (e *Engine) PauseSend(taskID string) bool {
	e.taskMu.Lock()
	t, ok := e.activeTasks[taskID]
	e.taskMu.Unlock()
	if !ok {
		return false
	}
	t.pause.Pause()
	return true
}

// ResumeSend resumes a paused file transfer task from the receiver's committed byte offset.
func (e *Engine) ResumeSend(taskID string) bool {
	e.taskMu.Lock()
	t, ok := e.activeTasks[taskID]
	e.taskMu.Unlock()
	if !ok {
		return false
	}
	t.pause.Resume()
	return true
}

// CancelSend cancels an active file transfer task immediately.
func (e *Engine) CancelSend(taskID string) bool {
	e.taskMu.Lock()
	t, ok := e.activeTasks[taskID]
	e.taskMu.Unlock()
	if !ok {
		return false
	}
	t.cancel()
	return true
}

func resolveWiFiIfIndex(snap NetworkSnapshot) int {
	wifiIP := strings.TrimSpace(snap.WiFiIPv4)
	if wifiIP != "" {
		for _, ifi := range snap.Interfaces {
			if ifi.Index <= 0 {
				continue
			}
			for _, raw := range ifi.Addrs {
				host := strings.TrimSpace(strings.SplitN(raw, "/", 2)[0])
				if host == wifiIP {
					return ifi.Index
				}
			}
		}
	}
	for _, ifi := range snap.Interfaces {
		if ifi.Index <= 0 || !ifi.IsUp || ifi.Loopback || !ifi.Multicast {
			continue
		}
		lower := strings.ToLower(strings.TrimSpace(ifi.Name))
		if strings.HasPrefix(lower, "wlan") || strings.HasPrefix(lower, "wifi") || strings.HasPrefix(lower, "eth") {
			return ifi.Index
		}
	}
	return 0
}

// UpdateNetworkState pushes OS network interface / Wi-Fi IPv4 / default route changes
// from Android ConnectivityManager (or iOS NWPathMonitor) into Go & Tailscale netmon.
func (e *Engine) UpdateNetworkState(snapshotJSON string) error {
	var snap NetworkSnapshot
	if err := json.Unmarshal([]byte(snapshotJSON), &snap); err != nil {
		return fmt.Errorf("invalid network snapshot JSON: %w", err)
	}
	applyPlatformNetworkSnapshot(snap)

	wifiIP := strings.TrimSpace(snap.WiFiIPv4)
	wifiIfIdx := resolveWiFiIfIndex(snap)
	e.netMu.Lock()
	prevIP := e.wifiIPv4
	prevIfIdx := e.wifiIfIndex
	e.wifiIPv4 = wifiIP
	e.wifiIfIndex = wifiIfIdx
	e.netMu.Unlock()

	if snap.NetworkChanged {
		droptransport.EvictIdle()
		e.emitLog("info", "Net", fmt.Sprintf("网络状态变更 (if=%s wifi=%s)", snap.DefaultIfName, wifiIP))
	}

	netBindingChanged := wifiIP != prevIP || wifiIfIdx != prevIfIdx

	// If LAN receiver is active and Wi-Fi IP/interface changed, refresh displayed LAN URL and restart multicast announcer.
	if netBindingChanged {
		e.recvMu.Lock()
		lanActive := e.lanLn != nil
		port := e.lanPort
		oldCancel := e.lanDiscCancel
		if lanActive {
			host := e.resolveLANHost()
			e.lanURL = fmt.Sprintf("http://%s:%d", host, port)
			discCtx, discCancel := context.WithCancel(e.bgCtx)
			e.lanDiscCancel = discCancel
			e.lanWG.Add(1)
			cfg := e.getConfig()
			go e.runLANAnnouncer(discCtx, port, host, cfg)
		}
		e.recvMu.Unlock()
		if oldCancel != nil {
			oldCancel()
		}
		if lanActive {
			e.emitReceiverState()
		}

		// Also rebind foreground LAN auto-discovery to the new Wi-Fi interface if active.
		e.restartLANDiscoveryIfActive()
	}
	return nil
}

// TrimMemory releases idle Tailcat tunnels and asks the Go runtime to return
// unused heap pages back to the OS (invoked from Android onTrimMemory / iOS memory warnings).
func (e *Engine) TrimMemory() {
	droptransport.EvictIdle()
	debug.FreeOSMemory()
}

// Shutdown gracefully stops all receivers, cancels active sends & pending offers,
// and closes all pooled Tailcat tunnels.
func (e *Engine) Shutdown() {
	e.bgCancel()

	// Cancel all active sends
	e.taskMu.Lock()
	for _, t := range e.activeTasks {
		t.cancel()
	}
	e.taskMu.Unlock()

	// Reject any waiting offers
	e.offerMu.Lock()
	for id, ch := range e.pendingOffers {
		select {
		case ch <- false:
		default:
		}
		delete(e.pendingOffers, id)
	}
	e.offerMu.Unlock()

	e.StopLANDiscovery()
	e.StopLANReceiver()
	e.StopTailcatReceiver()
	e.bgWG.Wait()
	droptransport.ClosePool()
}

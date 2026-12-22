package driftcore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/drift/drift/internal/drop"
	"github.com/drift/drift/internal/dropengine"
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

	netMu        sync.RWMutex
	lanIPv4s     []string
	lanIfIndices []int
	lanIfAddrs   []string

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

	// Shared Drop receiver host & mutual pairing registry
	host  *dropengine.Host
	pairs *dropengine.PairRegistry

	// Pending async offer approvals (offerID -> decision channel)
	offerMu       sync.Mutex
	pendingOffers map[string]chan bool

	// Active send tasks (taskID -> control handle)
	taskMu      sync.Mutex
	activeTasks map[string]*sendTask
	taskSeq     atomic.Uint64

	// Injectable hooks for deterministic testing
	startTailcatFn func(context.Context, tunnel.DropServerOptions) (*tunnel.DropServer, error)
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
	if err := os.MkdirAll(cfg.BackupDir, 0o755); err != nil {
		return nil, fmt.Errorf("create backup dir: %w", err)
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
		pairs:          dropengine.NewPairRegistry(),
		startTailcatFn: tunnel.StartDropServer,
		verifyPeerFn:   droptransport.ResolveAndVerifyPeer,
		pairPeerFn:     droptransport.PairWithPeer,
		sendFilesFn:    droptransport.SendFiles,
		sendTextFn:     droptransport.SendTextWithRoute,
	}
	e.host = dropengine.NewHost(bgCtx, dropengine.HostCallbacks{
		OnOffer:          e.approveIncomingOffer,
		OnBackupReceived: e.onBackupReceived,
		OnProgress:       e.onReceiveProgress,
		OnReceived:       e.onFileReceived,
		OnTextReceived:   e.onTextReceived,
		OnPairRequest:    e.handleIncomingPair,
		OnPairCheck:      e.handleIncomingPairCheck,
		OnStateChanged:   func(dropengine.HostState) { e.emitReceiverState() },
		OnLog:            e.emitLog,
	})
	e.host.SetBackupDir(cfg.BackupDir)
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
	cfg.BackupDir = strings.TrimSpace(cfg.BackupDir)
	if cfg.BackupDir == "" {
		cfg.BackupDir = filepath.Join(cfg.DataDir, "backups")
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
	if strings.TrimSpace(next.BackupDir) == "" {
		next.BackupDir = cur.BackupDir
	}
	if err := normalizeEngineConfig(&next); err != nil {
		return err
	}
	if err := os.MkdirAll(next.ReceiveDir, 0o755); err != nil {
		return fmt.Errorf("create receive dir: %w", err)
	}
	if err := os.MkdirAll(next.BackupDir, 0o755); err != nil {
		return fmt.Errorf("create backup dir: %w", err)
	}

	e.cfgMu.Lock()
	e.cfg = next
	e.cfgMu.Unlock()
	e.autoAccept.Store(next.AutoAccept)
	e.host.SetBackupDir(next.BackupDir)
	droptransport.SetPoolIdleGrace(time.Duration(next.IdleGraceSec) * time.Second)
	e.emitReceiverState()
	return nil
}

// GetBackupDir returns the active local root directory for received incremental backups.
func (e *Engine) GetBackupDir() string {
	return e.getConfig().BackupDir
}

// SetAutoAccept toggles automatic acceptance of incoming Drop offers without prompting.
func (e *Engine) SetAutoAccept(enabled bool) {
	e.autoAccept.Store(enabled)
	e.cfgMu.Lock()
	e.cfg.AutoAccept = enabled
	e.cfgMu.Unlock()
	e.emitReceiverState()
}

// NodePublicKey returns the persistent primary Tailcat node public key (for peer allowlists).
func (e *Engine) NodePublicKey() string {
	return e.nodeKey
}

// GetReceiverState returns the current ReceiverState as JSON.
func (e *Engine) GetReceiverState() string {
	b, _ := json.Marshal(e.snapshotReceiverState())
	return string(b)
}

func (e *Engine) snapshotReceiverState() ReceiverState {
	cfg := e.getConfig()
	hs := e.host.State()
	tcRunning := hs.TailcatRunning || hs.TailcatBusy
	st := ReceiverState{
		Running:        hs.LANRunning || tcRunning,
		LANRunning:     hs.LANRunning,
		LANPort:        hs.LANPort,
		LANURL:         hs.LANURL,
		LANError:       hs.LANError,
		TailcatRunning: tcRunning,
		TailcatBusy:    hs.TailcatBusy,
		TailcatURL:     hs.TailcatURL,
		TailcatError:   hs.TailcatError,
		ActiveDERP:     hs.ActiveDERP,
		AutoAccept:     e.autoAccept.Load(),
		DeviceName:     cfg.DeviceName,
		ReceiveDir:     cfg.ReceiveDir,
	}
	if st.LANPort == 0 {
		st.LANPort = cfg.Port
	}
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

func (e *Engine) snapshotLANBindings() (primaryIP string, primaryIfIdx int, ips []string, ifIndices []int, ifAddrs []string) {
	e.netMu.RLock()
	ips = append([]string(nil), e.lanIPv4s...)
	ifIndices = append([]int(nil), e.lanIfIndices...)
	ifAddrs = append([]string(nil), e.lanIfAddrs...)
	e.netMu.RUnlock()
	if len(ips) > 0 {
		primaryIP = ips[0]
	}
	if len(ifIndices) > 0 {
		primaryIfIdx = ifIndices[0]
	}
	return primaryIP, primaryIfIdx, ips, ifIndices, ifAddrs
}

func (e *Engine) resolveLANHosts() []string {
	_, _, ips, _, _ := e.snapshotLANBindings()
	if len(ips) > 0 {
		return ips
	}
	if local := drop.LocalLANIPs(); len(local) > 0 {
		return local
	}
	return []string{"127.0.0.1"}
}

func newRandomID(prefix string) string {
	return prefix + "-" + dropengine.NewSecret(8)
}

func (e *Engine) onReceiveProgress(p drop.TransferProgress) {
	e.emitProgress(ProgressEvent{
		Direction:  p.Direction,
		PeerName:   p.PeerName,
		BackupTask: p.BackupTask,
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

func (e *Engine) onFileReceived(savedPath string) {
	recvDir := e.getConfig().ReceiveDir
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

func (e *Engine) onTextReceived(senderName, text string) {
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

func (e *Engine) onBackupReceived(ev drop.BackupReceiveEvent) {
	e.emitLog("ok", "Backup", fmt.Sprintf("收到来自 %s 的增量备份「%s」：新增 %d 项，跳过 %d 项", ev.SenderName, ev.Task, ev.ReceivedCount, ev.SkippedCount))
	if e.listener != nil {
		if b, err := json.Marshal(ev); err == nil {
			e.listener.OnBackupReceived(string(b))
		}
	}
}

// ListLocalIncomingBackups returns JSON []drop.LocalIncomingBackup stored on this device.
func (e *Engine) ListLocalIncomingBackups() (string, error) {
	list, err := drop.ListLocalIncomingBackups(e.getConfig().BackupDir)
	if err != nil {
		return "", err
	}
	if list == nil {
		list = []drop.LocalIncomingBackup{}
	}
	b, err := json.Marshal(list)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// ListLocalBackupFiles returns JSON []drop.LocalBackupFileEntry inside a local received backup task.
func (e *Engine) ListLocalBackupFiles(task string, subDir string) (string, error) {
	entries, err := drop.ListLocalBackupFiles(e.getConfig().BackupDir, task, subDir)
	if err != nil {
		return "", err
	}
	if entries == nil {
		entries = []drop.LocalBackupFileEntry{}
	}
	b, err := json.Marshal(entries)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// ListLocalBackupVersions returns JSON drop.BackupVersionsResponse for a local received backup task.
func (e *Engine) ListLocalBackupVersions(task string) (string, error) {
	resp, err := drop.ListLocalBackupVersions(e.getConfig().BackupDir, task)
	if err != nil {
		return "", err
	}
	b, err := json.Marshal(resp)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// PruneLocalBackupVersions deletes matching local archived versions and returns JSON drop.BackupPruneResponse.
func (e *Engine) PruneLocalBackupVersions(reqJSON string) (string, error) {
	var pr drop.BackupPruneRequest
	if err := json.Unmarshal([]byte(reqJSON), &pr); err != nil {
		return "", fmt.Errorf("invalid prune request JSON: %w", err)
	}
	resp, err := drop.PruneLocalBackupVersions(e.getConfig().BackupDir, pr)
	if err != nil {
		return "", err
	}
	b, err := json.Marshal(resp)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// RestoreLocalBackupVersion losslessly restores an archived version back to its original path,
// returning the restored relative path.
func (e *Engine) RestoreLocalBackupVersion(task string, versionPath string) (string, error) {
	return drop.RestoreLocalBackupVersion(e.getConfig().BackupDir, task, versionPath)
}

// SetLocalBackupDir sets (or resets when customDir=="") a custom local storage directory
// for an incoming backup task and optionally migrates existing files.
func (e *Engine) SetLocalBackupDir(task string, customDir string, moveExisting bool) (string, error) {
	return drop.SetLocalBackupDir(e.getConfig().BackupDir, task, customDir, moveExisting)
}

// DeleteLocalBackup hides a local incoming backup record or removes its entire local directory.
func (e *Engine) DeleteLocalBackup(task string, deleteFiles bool) error {
	return drop.DeleteLocalBackupTask(e.getConfig().BackupDir, task, deleteFiles)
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

func trustedPeerToDTO(p dropengine.TrustedPeer) PairedPeerDTO {
	return PairedPeerDTO{
		Key:         p.Addr,
		Name:        p.Name,
		NodeKey:     p.NodeKey,
		Addr:        p.Addr,
		LANAddr:     p.LANAddr,
		TailcatAddr: p.TailcatAddr,
		PairToken:   p.PairToken,
		DERPNodes:   p.DERPNodes,
	}
}

func dtoToTrustedPeer(p PairedPeerDTO) dropengine.TrustedPeer {
	return dropengine.TrustedPeer{
		Name:        p.Name,
		NodeKey:     p.NodeKey,
		Addr:        p.Addr,
		LANAddr:     p.LANAddr,
		TailcatAddr: p.TailcatAddr,
		PairToken:   p.PairToken,
		DERPNodes:   p.DERPNodes,
	}
}

// SetTrustedPeers syncs the native app's saved paired peers into Go so incoming
// /v1/pair/check, /v1/offer, and /v1/text requests enforce removal immediately.
func (e *Engine) SetTrustedPeers(peersJSON string) error {
	var list []PairedPeerDTO
	if err := json.Unmarshal([]byte(peersJSON), &list); err != nil {
		return fmt.Errorf("invalid trusted peers JSON: %w", err)
	}
	trusted := make([]dropengine.TrustedPeer, 0, len(list))
	for _, p := range list {
		trusted = append(trusted, dtoToTrustedPeer(p))
	}
	e.pairs.SetTrusted(trusted)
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
	hs := e.host.State()
	st := e.snapshotReceiverState()
	lanURLs := append([]string(nil), hs.LANURLs...)
	if len(lanURLs) == 0 && st.LANURL != "" {
		lanURLs = []string{st.LANURL}
	}
	return droptransport.SelfAnnounce{
		DeviceName: st.DeviceName,
		NodeKey:    e.nodeKey,
		LANURL:     st.LANURL,
		LANURLs:    lanURLs,
		TailcatURL: st.TailcatURL,
		DERPNodes:  e.activeCustomDERPNodes(),
	}
}

func (e *Engine) waitTailcatReady(timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		st := e.snapshotReceiverState()
		if st.TailcatURL != "" || (!st.TailcatBusy && st.TailcatError != "") {
			return nil
		}
		select {
		case <-e.bgCtx.Done():
			return e.bgCtx.Err()
		case <-time.After(150 * time.Millisecond):
		}
	}
	return nil
}

// GeneratePairingQR ensures the unified receiver is active, creates a 5-minute
// one-time pair_code, and returns JSON PairingQRDTO.
func (e *Engine) GeneratePairingQR() (string, error) {
	if err := e.StartReceiver(); err != nil {
		return "", err
	}
	// Wait briefly for Tailcat URL if it is still starting so the QR includes both LAN + Tailcat.
	if err := e.waitTailcatReady(10 * time.Second); err != nil {
		return "", err
	}

	st := e.snapshotReceiverState()
	if st.LANURL == "" && st.TailcatURL == "" {
		return "", errors.New("接收服务尚未就绪，请稍后重试")
	}

	code := e.pairs.IssueCode(pairCodeTTL)
	payload := drop.BuildPairingQR(st.DeviceName, st.LANURL, st.TailcatURL, code)
	out := PairingQRDTO{
		QRPayload:    payload,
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
	return e.pairs.HandlePairRequest(req, e.selfAnnounce(), func(p dropengine.TrustedPeer) {
		e.emitLog("ok", "Pair", "已与 "+p.Name+" 完成双向配对")
		if e.listener != nil {
			if b, err := json.Marshal(trustedPeerToDTO(p)); err == nil {
				e.listener.OnPeerPaired(string(b))
			}
		}
	})
}

func (e *Engine) handleIncomingPairCheck(req drop.PairCheckRequest) drop.PairCheckResponse {
	return e.pairs.HandlePairCheck(req, e.selfAnnounce(), func(p dropengine.TrustedPeer) {
		if e.listener != nil {
			if b, err := json.Marshal(trustedPeerToDTO(p)); err == nil {
				e.listener.OnPeerUpdated(string(b))
			}
		}
	})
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
	if err := e.waitTailcatReady(8 * time.Second); err != nil {
		return "", err
	}

	self := e.selfAnnounce()
	pairToken := "pair-" + dropengine.NewSecret(16)
	resp, routeKind, err := e.pairPeerFn(e.bgCtx, e.keyFile, parsed.LANURL, parsed.TailcatURL, drop.PairRequest{
		PairCode:       parsed.PairCode,
		PeerName:       self.DeviceName,
		PeerNodeKey:    self.NodeKey,
		PeerLANURL:     self.LANURL,
		PeerLANURLs:    self.LANURLs,
		PeerTailcatURL: self.TailcatURL,
		PairToken:      pairToken,
		DERPNodes:      self.DERPNodes,
	})
	if err != nil {
		return "", err
	}

	lanCands := make([]string, 0, 2+len(resp.LANURLs))
	lanCands = append(lanCands, resp.LANURL)
	lanCands = append(lanCands, resp.LANURLs...)
	lanCands = append(lanCands, parsed.LANURL)
	lan := drop.PickBestLANURLForLocal(lanCands, self.AllLANURLs())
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
		NodeKey:     strings.TrimSpace(resp.NodeKey),
		Addr:        primary,
		LANAddr:     lan,
		TailcatAddr: tc,
		PairToken:   finalTok,
		RouteKind:   routeKind,
		DERPNodes:   tunnel.EnabledDERPNodes(resp.DERPNodes),
	}
	e.pairs.AddTrusted(dtoToTrustedPeer(peer))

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
	results := dropengine.FanOutByTransport(
		peers,
		func(p PairedPeerDTO) bool {
			return dropengine.NeedsTailcatSerialization("", p.TailcatAddr, p.Addr)
		},
		func(p PairedPeerDTO) VerifyPeerResult {
			if e.bgCtx.Err() != nil {
				key := p.Key
				if key == "" {
					key = p.Addr
				}
				return VerifyPeerResult{Key: key, Status: "offline"}
			}
			lan, tc := droptransport.SplitRouteAddrs(p.Addr, p.LANAddr, p.TailcatAddr)
			if lan != "" {
				droptransport.ClearLANDropNegativeCache(lan)
			}
			out := e.verifyPeerFn(e.bgCtx, e.keyFile, droptransport.PeerRoute{
				NodeKey:     strings.TrimSpace(p.NodeKey),
				LANAddr:     lan,
				TailcatAddr: tc,
				PairToken:   strings.TrimSpace(p.PairToken),
				DERPNodes:   p.DERPNodes,
			}, self)
			key := p.Key
			if key == "" {
				key = p.Addr
			}
			return VerifyPeerResult{
				Key:         key,
				Status:      out.Status,
				RouteKind:   out.RouteKind,
				ConnSummary: out.ConnSummary,
				LatencyMs:   out.Latency.Milliseconds(),
				Name:        out.PeerName,
				NodeKey:     out.PeerNodeKey,
				LANAddr:     out.PeerLANURL,
				TailcatAddr: out.PeerTailcatURL,
				DERPNodes:   out.PeerDERPNodes,
			}
		},
	)

	b, err := json.Marshal(results)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

func (e *Engine) buildLANConfig(cfg EngineConfig) dropengine.LANConfig {
	_, wifiIfIdx, _, lanIfIndices, lanIfAddrs := e.snapshotLANBindings()
	hosts := e.resolveLANHosts()
	return dropengine.LANConfig{
		Port:           cfg.Port,
		ReceiveDir:     cfg.ReceiveDir,
		EnableAnnounce: true,
		DeviceName:     cfg.DeviceName,
		NodeKey:        e.nodeKey,
		LANHost:        hosts[0],
		LANHosts:       hosts,
		LANIfIndex:     wifiIfIdx,
		LANIfIndices:   lanIfIndices,
		LANIfAddrs:     lanIfAddrs,
		MulticastAddr:  cfg.MulticastAddr,
	}
}

// StartLANReceiver starts the LAN HTTP Drop receiver and LAN multicast announcer.
func (e *Engine) StartLANReceiver() error {
	_, err := e.host.StartLAN(e.buildLANConfig(e.getConfig()))
	return err
}

// StopLANReceiver stops the LAN HTTP Drop receiver and multicast announcer.
func (e *Engine) StopLANReceiver() {
	e.host.StopLAN()
}

// StartTailcatReceiver asynchronously starts the cross-network Tailcat P2P Drop receiver.
// Status updates (tailcat_busy, tailcat_url, tailcat_error) are delivered via OnReceiverStateChanged.
func (e *Engine) StartTailcatReceiver() error {
	cfg := e.getConfig()
	return e.host.StartTailcat(dropengine.TailcatConfig{
		ReceiveDir:    cfg.ReceiveDir,
		KeyFile:       e.dropKey,
		AllowPeers:    cfg.AllowPeers,
		PresharedKey:  cfg.PresharedKey,
		DERPConfig:    e.effectiveDERPConfig(),
		StartServerFn: e.startTailcatFn,
	})
}

// StopTailcatReceiver stops the cross-network Tailcat P2P Drop receiver.
func (e *Engine) StopTailcatReceiver() {
	e.host.StopTailcat()
}

func peerInfosToDTOs(peers []drop.PeerInfo) []PeerDTO {
	dtos := make([]PeerDTO, 0, len(peers))
	for _, p := range peers {
		addr := p.HTTPURL()
		if addr == "" {
			continue
		}
		dtos = append(dtos, PeerDTO{
			DeviceName: p.DeviceName,
			NodeKey:    p.NodeKey,
			LANAddr:    p.LANAddr,
			Port:       p.Port,
			Addr:       addr,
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
	wifiIP, wifiIfIdx, _, lanIfIndices, lanIfAddrs := e.snapshotLANBindings()

	e.fgDiscGen++
	gen := e.fgDiscGen
	discCtx, discCancel := context.WithCancel(e.bgCtx)
	disc := drop.NewDiscovery(drop.PeerInfo{
		DeviceName:   cfg.DeviceName,
		NodeKey:      e.nodeKey,
		LANAddr:      wifiIP,
		LANAddrs:     lanIfAddrs,
		LANIfIndex:   wifiIfIdx,
		LANIfIndices: lanIfIndices,
		Port:         cfg.Port,
	}, cfg.MulticastAddr)
	disc.ProbeOnly = true
	disc.OnChange = func(peers []drop.PeerInfo) {
		for _, p := range peers {
			if u := p.HTTPURL(); u != "" {
				droptransport.ClearLANDropNegativeCache(u)
			}
		}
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
	hs := e.host.State()
	activePort := hs.LANPort
	if !hs.LANRunning {
		// Pass Port=0 so ScanOnce runs in ProbeOnly mode without falsely advertising a closed receiver.
		activePort = 0
	} else if activePort <= 0 {
		activePort = cfg.Port
	}

	wifiIP, wifiIfIdx, _, lanIfIndices, lanIfAddrs := e.snapshotLANBindings()

	peers, err := drop.ScanOnce(e.bgCtx, drop.PeerInfo{
		DeviceName:   cfg.DeviceName,
		NodeKey:      e.nodeKey,
		LANAddr:      wifiIP,
		LANAddrs:     lanIfAddrs,
		LANIfIndex:   wifiIfIdx,
		LANIfIndices: lanIfIndices,
		Port:         activePort,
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

func sendTargetNeedsTailcatSerialize(t SendTarget) bool {
	return dropengine.NeedsTailcatSerialization(t.RouteKind, t.TailcatAddr, t.Addr)
}

// SendText sends a UTF-8 text snippet to one or more targets (JSON array of SendTarget)
// via transport-aware fan-out (LAN parallel, Tailcat serialized) and returns JSON []TargetResult.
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
	results := dropengine.FanOutByTransport(
		targets,
		sendTargetNeedsTailcatSerialize,
		func(t SendTarget) TargetResult {
			addr := NormalizeAddr(t.Addr)
			lan, tc := droptransport.SplitRouteAddrs(addr, t.LANAddr, t.TailcatAddr)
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
				NodeKey:     strings.TrimSpace(t.NodeKey),
				LANAddr:     lan,
				TailcatAddr: tc,
				PairToken:   strings.TrimSpace(t.PairToken),
				DERPNodes:   t.DERPNodes,
				Self:        self,
				Text:        text,
				OnRouteResolved: func(out droptransport.PeerCheckOutcome) {
					resolvedRoute = out
				},
			})
			res := TargetResult{
				Name:        name,
				NodeKey:     resolvedRoute.PeerNodeKey,
				Addr:        addr,
				OK:          err == nil,
				Unpaired:    errors.Is(err, drop.ErrUnpaired),
				RouteKind:   resolvedRoute.RouteKind,
				ConnSummary: resolvedRoute.ConnSummary,
				LatencyMs:   resolvedRoute.Latency.Milliseconds(),
				LANAddr:     resolvedRoute.PeerLANURL,
				TailcatAddr: resolvedRoute.PeerTailcatURL,
			}
			if err != nil {
				if res.Unpaired {
					res.Error = "对方已移除此设备，请重新扫码配对"
				} else {
					res.Error = err.Error()
				}
			}
			return res
		},
	)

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
			src := h.toSendSource()
			src.ModTimeSec = it.ModTimeSec
			src.ForceUpload = it.ForceUpload
			sources = append(sources, src)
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
		lan, tc := droptransport.SplitRouteAddrs(addr, t.LANAddr, t.TailcatAddr)
		name := strings.TrimSpace(t.Name)
		if name == "" {
			name = addr
		}
		targets[i] = SendTarget{
			Name:        name,
			NodeKey:     strings.TrimSpace(t.NodeKey),
			Addr:        addr,
			LANAddr:     lan,
			TailcatAddr: tc,
			PairToken:   strings.TrimSpace(t.PairToken),
			RouteKind:   strings.TrimSpace(t.RouteKind),
			DERPNodes:   t.DERPNodes,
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

		results := dropengine.FanOutByTransport(
			targets,
			sendTargetNeedsTailcatSerialize,
			func(t SendTarget) TargetResult {
				var (
					resolvedRoute droptransport.PeerCheckOutcome
					cbMu          sync.Mutex
					uploadedPaths []string
					skippedPaths  []string
				)
				err := e.sendFilesFn(taskCtx, droptransport.SendFilesOptions{
					KeyFile:      e.keyFile,
					DeviceName:   cfg.DeviceName,
					TargetURL:    t.Addr,
					NodeKey:      t.NodeKey,
					LANAddr:      t.LANAddr,
					TailcatAddr:  t.TailcatAddr,
					PairToken:    t.PairToken,
					DERPNodes:    t.DERPNodes,
					Self:         self,
					PeerName:     t.Name,
					Paths:        paths,
					Sources:      sources,
					Pause:        pauseCtrl,
					BackupTask:   strings.TrimSpace(req.BackupTask),
					ConflictMode: strings.TrimSpace(req.ConflictMode),
					MaxVersions:  req.MaxVersions,
					SkipSameSize: req.SkipSameSize,
					OnSkipped: func(rps []string) {
						cbMu.Lock()
						skippedPaths = append(skippedPaths, rps...)
						cbMu.Unlock()
					},
					OnFileDone: func(rp string) {
						cbMu.Lock()
						uploadedPaths = append(uploadedPaths, rp)
						cbMu.Unlock()
					},
					OnRouteResolved: func(out droptransport.PeerCheckOutcome) {
						resolvedRoute = out
						if out.Status == droptransport.PeerStatusOnline {
							if desc := out.FormatLogSummary(); desc != "" {
								e.emitLog("info", "Drop", fmt.Sprintf("发送通道 -> %s：%s", t.Name, desc))
							}
						}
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
				cbMu.Lock()
				upCopy := append([]string(nil), uploadedPaths...)
				skCopy := append([]string(nil), skippedPaths...)
				cbMu.Unlock()
				res := TargetResult{
					Name:          t.Name,
					NodeKey:       resolvedRoute.PeerNodeKey,
					Addr:          t.Addr,
					RouteKind:     resolvedRoute.RouteKind,
					ConnSummary:   resolvedRoute.ConnSummary,
					LatencyMs:     resolvedRoute.Latency.Milliseconds(),
					LANAddr:       resolvedRoute.PeerLANURL,
					TailcatAddr:   resolvedRoute.PeerTailcatURL,
					UploadedPaths: upCopy,
					SkippedPaths:  skCopy,
					OK:            err == nil,
					Unpaired:      errors.Is(err, drop.ErrUnpaired),
				}
				if err != nil {
					if res.Unpaired {
						res.Error = "对方已移除此设备，请重新扫码配对"
					} else {
						res.Error = err.Error()
					}
				}
				return res
			},
		)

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
	t.pause.Resume()
	t.cancel()
	return true
}

func (e *Engine) backupControlOptsFromTargetJSON(targetJSON string) (droptransport.BackupControlOptions, error) {
	var t SendTarget
	if err := json.Unmarshal([]byte(targetJSON), &t); err != nil {
		return droptransport.BackupControlOptions{}, fmt.Errorf("invalid target JSON: %w", err)
	}
	addr := NormalizeAddr(t.Addr)
	lan, tc := droptransport.SplitRouteAddrs(addr, t.LANAddr, t.TailcatAddr)
	targetURL := tc
	if targetURL == "" {
		targetURL = lan
	}
	if targetURL == "" {
		return droptransport.BackupControlOptions{}, errors.New("target address is empty")
	}
	return droptransport.BackupControlOptions{
		KeyFile:     e.keyFile,
		TargetURL:   targetURL,
		NodeKey:     strings.TrimSpace(t.NodeKey),
		LANAddr:     lan,
		TailcatAddr: tc,
		PairToken:   strings.TrimSpace(t.PairToken),
		DERPNodes:   t.DERPNodes,
		Self:        e.selfAnnounce(),
	}, nil
}

// ListBackupVersions queries archived historical versions of a backup task on a remote peer.
func (e *Engine) ListBackupVersions(targetJSON, taskName string) (string, error) {
	opts, err := e.backupControlOptsFromTargetJSON(targetJSON)
	if err != nil {
		return "", err
	}
	qctx, cancel := context.WithTimeout(e.bgCtx, 25*time.Second)
	defer cancel()
	res, err := droptransport.ListBackupVersions(qctx, opts, taskName)
	if err != nil {
		return "", err
	}
	b, err := json.Marshal(res)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// PruneBackupVersions removes archived historical versions of a backup task on a remote peer.
func (e *Engine) PruneBackupVersions(targetJSON, pruneReqJSON string) (string, error) {
	opts, err := e.backupControlOptsFromTargetJSON(targetJSON)
	if err != nil {
		return "", err
	}
	var req drop.BackupPruneRequest
	if err := json.Unmarshal([]byte(pruneReqJSON), &req); err != nil {
		return "", fmt.Errorf("invalid prune request JSON: %w", err)
	}
	pctx, cancel := context.WithTimeout(e.bgCtx, 30*time.Second)
	defer cancel()
	res, err := droptransport.PruneBackupVersions(pctx, opts, req)
	if err != nil {
		return "", err
	}
	b, err := json.Marshal(res)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

func resolveLANBindings(snap NetworkSnapshot) (ips []string, ifIndices []int, ifAddrs []string) {
	seenIP := make(map[string]struct{}, 1+len(snap.LANIPv4s)+len(snap.Interfaces))
	seenIdx := make(map[int]struct{}, len(snap.Interfaces))

	findIdxForIP := func(ipStr string) int {
		for _, ifi := range snap.Interfaces {
			if ifi.Index <= 0 {
				continue
			}
			for _, raw := range ifi.Addrs {
				host := strings.TrimSpace(strings.SplitN(raw, "/", 2)[0])
				if host == ipStr {
					return ifi.Index
				}
			}
		}
		return 0
	}

	addIP := func(raw string, knownIdx int) {
		parsed := net.ParseIP(strings.TrimSpace(raw))
		if parsed == nil {
			return
		}
		v4 := parsed.To4()
		if drop.IsExcludedLANIPv4(v4) {
			return
		}
		s := v4.String()
		if _, dup := seenIP[s]; dup {
			return
		}
		seenIP[s] = struct{}{}
		ips = append(ips, s)
		idx := knownIdx
		if idx <= 0 {
			idx = findIdxForIP(s)
		}
		if idx > 0 {
			if _, dup := seenIdx[idx]; !dup {
				seenIdx[idx] = struct{}{}
				ifIndices = append(ifIndices, idx)
				ifAddrs = append(ifAddrs, s)
			}
		}
	}

	addIP(snap.WiFiIPv4, 0)
	for _, ip := range snap.LANIPv4s {
		addIP(ip, 0)
	}
	// Also inspect snap.Interfaces directly so hotspot/tethering interfaces (e.g. ap0,
	// ap_br_wlan2, swlan0, softap0, rndis0, usb0) are discovered even when only
	// WiFiIPv4 or Interfaces was populated.
	for _, ifi := range snap.Interfaces {
		if !ifi.IsUp || ifi.Loopback {
			continue
		}
		if !drop.IsHotspotOrLANInterfaceName(ifi.Name) {
			continue
		}
		foundIP := false
		for _, raw := range ifi.Addrs {
			host := strings.TrimSpace(strings.SplitN(raw, "/", 2)[0])
			if parsed := net.ParseIP(host); parsed != nil {
				if v4 := parsed.To4(); v4 != nil && !drop.IsExcludedLANIPv4(v4) {
					addIP(v4.String(), ifi.Index)
					foundIP = true
				}
			}
		}
		if !foundIP && ifi.Index > 0 && ifi.Multicast {
			if _, dup := seenIdx[ifi.Index]; !dup {
				seenIdx[ifi.Index] = struct{}{}
				ifIndices = append(ifIndices, ifi.Index)
				ifAddrs = append(ifAddrs, "")
			}
		}
	}
	return ips, ifIndices, ifAddrs
}

func resolveWiFiIfIndex(snap NetworkSnapshot) int {
	_, indices, _ := resolveLANBindings(snap)
	if len(indices) > 0 {
		return indices[0]
	}
	return 0
}

// UpdateNetworkState pushes OS network interface / Wi-Fi & hotspot IPv4 / default route
// changes from Android ConnectivityManager (or iOS NWPathMonitor) into Go & Tailscale netmon.
func (e *Engine) UpdateNetworkState(snapshotJSON string) error {
	var snap NetworkSnapshot
	if err := json.Unmarshal([]byte(snapshotJSON), &snap); err != nil {
		return fmt.Errorf("invalid network snapshot JSON: %w", err)
	}
	applyPlatformNetworkSnapshot(snap)

	lanIPs, lanIfIndices, lanIfAddrs := resolveLANBindings(snap)
	e.netMu.Lock()
	prevIPs := e.lanIPv4s
	prevIfIndices := e.lanIfIndices
	prevIfAddrs := e.lanIfAddrs
	e.lanIPv4s = lanIPs
	e.lanIfIndices = lanIfIndices
	e.lanIfAddrs = lanIfAddrs
	e.netMu.Unlock()

	if snap.NetworkChanged {
		droptransport.ResetLANDropCache()
		droptransport.EvictIdle()
		e.emitLog("info", "Net", fmt.Sprintf("网络状态变更 (if=%s lan=%s)", snap.DefaultIfName, strings.Join(lanIPs, ",")))
	}

	netBindingChanged := !slices.Equal(lanIPs, prevIPs) || !slices.Equal(lanIfIndices, prevIfIndices) || !slices.Equal(lanIfAddrs, prevIfAddrs)

	// If LAN receiver is active and Wi-Fi/hotspot IPs or interfaces changed, refresh displayed
	// LAN URLs and restart multicast announcer across all active local interfaces.
	if netBindingChanged {
		droptransport.ResetLANDropCache()
		e.host.RefreshLANAnnouncer(e.buildLANConfig(e.getConfig()))

		// Also rebind foreground LAN auto-discovery to the new LAN/hotspot interfaces if active.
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
	e.host.Wait()
	e.bgWG.Wait()
	droptransport.ClosePool()
}

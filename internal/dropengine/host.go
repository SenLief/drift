package dropengine

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/drift/drift/internal/drop"
	"github.com/drift/drift/internal/tunnel"
)

// HostState is an immutable snapshot of a Drop Host's LAN and Tailcat receivers.
type HostState struct {
	LANRunning     bool
	LANPort        int
	LANURL         string
	LANURLs        []string
	LANError       string
	TailcatRunning bool
	TailcatBusy    bool
	TailcatURL     string
	TailcatError   string
	ActiveDERP     string
}

// LANConfig configures the local LAN HTTP Drop listener and optional multicast announcer.
type LANConfig struct {
	Port           int
	ReceiveDir     string
	EnableAnnounce bool
	DeviceName     string
	NodeKey        string
	LANHost        string   // optional; defaults to first drop.LocalLANIPs() or 127.0.0.1
	LANHosts       []string // optional; all active local LAN/hotspot IPv4s (e.g. from Android NetworkMonitor)
	LANIfIndex     int
	LANIfIndices   []int
	LANIfAddrs     []string // optional; 1:1 aligned IPv4 for each entry in LANIfIndices
	MulticastAddr  string
}

// TailcatConfig configures the cross-network Tailcat P2P Drop listener.
type TailcatConfig struct {
	ReceiveDir    string
	KeyFile       string
	AllowPeers    []string
	PresharedKey  string
	DERPConfig    tunnel.CustomDERPConfig
	StartServerFn func(context.Context, tunnel.DropServerOptions) (*tunnel.DropServer, error)
}

// HostCallbacks connects Host events back to desktop GUI or mobile platform layers.
type HostCallbacks struct {
	OnOffer          func(drop.OfferRequest) bool
	OnBackupReceived func(drop.BackupReceiveEvent)
	OnProgress       func(drop.TransferProgress)
	OnReceived       func(savedPath string)
	OnTextReceived   func(senderName, text string)
	OnPairRequest    func(drop.PairRequest) drop.PairResponse
	OnPairCheck      func(drop.PairCheckRequest) drop.PairCheckResponse
	OnStateChanged   func(HostState)
	OnLog            func(level, source, msg string)
	OnReceiverStop   func()
}

// Host owns the shared *drop.Receiver plus the LAN HTTP and Tailcat P2P listeners,
// enforcing generation-guarded async startup and clean teardown.
type Host struct {
	bgCtx context.Context
	cb    HostCallbacks

	mu sync.Mutex

	receiver  *drop.Receiver
	backupDir string

	lanLn         net.Listener
	lanPort       int
	lanURL        string
	lanURLs       []string
	lanHostFixed  bool
	lanRefreshAt  time.Time
	lanErr        string
	lanDiscCancel context.CancelFunc
	lanWG         sync.WaitGroup

	tcSrv      *tunnel.DropServer
	tcLn       *drop.ChanListener
	tcCancel   context.CancelFunc
	tcGen      uint64
	tcBusy     bool
	tcURL      string
	tcErr      string
	activeDERP string
	tcWG       sync.WaitGroup

	bgWG sync.WaitGroup
}

// NewHost creates a Drop Host bound to parent context bgCtx.
func NewHost(bgCtx context.Context, cb HostCallbacks) *Host {
	if bgCtx == nil {
		bgCtx = context.Background()
	}
	return &Host{
		bgCtx: bgCtx,
		cb:    cb,
	}
}

func (h *Host) log(level, source, msg string) {
	if h.cb.OnLog != nil {
		h.cb.OnLog(level, source, msg)
	}
}

func (h *Host) emitState() {
	if h.cb.OnStateChanged != nil {
		h.cb.OnStateChanged(h.State())
	}
}

// State returns a thread-safe snapshot of LAN and Tailcat receiver status.
func (h *Host) State() HostState {
	h.mu.Lock()
	defer h.mu.Unlock()
	return HostState{
		LANRunning:     h.lanLn != nil,
		LANPort:        h.lanPort,
		LANURL:         h.lanURL,
		LANURLs:        append([]string(nil), h.lanURLs...),
		LANError:       h.lanErr,
		TailcatRunning: h.tcSrv != nil,
		TailcatBusy:    h.tcBusy,
		TailcatURL:     h.tcURL,
		TailcatError:   h.tcErr,
		ActiveDERP:     h.activeDERP,
	}
}

// IsLANRunning reports whether the LAN HTTP listener is active.
func (h *Host) IsLANRunning() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.lanLn != nil
}

// IsTailcatRunning reports whether the Tailcat receiver is active or starting.
func (h *Host) IsTailcatRunning() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.tcSrv != nil || h.tcCancel != nil || h.tcBusy
}

// SetBackupDir updates the backup storage directory on the host and its active Receiver.
func (h *Host) SetBackupDir(backupDir string) {
	h.mu.Lock()
	h.backupDir = strings.TrimSpace(backupDir)
	rec := h.receiver
	dir := h.backupDir
	h.mu.Unlock()
	if rec != nil {
		rec.SetBackupDir(dir)
	}
}

func (h *Host) ensureReceiverLocked(recvDir string) (*drop.Receiver, error) {
	if err := os.MkdirAll(recvDir, 0o755); err != nil {
		return nil, err
	}
	if h.receiver != nil {
		h.receiver.SetBackupDir(h.backupDir)
		return h.receiver, nil
	}
	rec := drop.NewReceiver(recvDir, h.cb.OnOffer)
	rec.SetBackupDir(h.backupDir)
	rec.OnBackupReceived = h.cb.OnBackupReceived
	rec.OnProgress = h.cb.OnProgress
	rec.OnReceived = h.cb.OnReceived
	rec.OnTextReceived = h.cb.OnTextReceived
	rec.OnPairRequest = h.cb.OnPairRequest
	rec.OnPairCheck = h.cb.OnPairCheck
	h.receiver = rec
	return rec, nil
}

func (h *Host) maybeShutdownReceiver() {
	h.mu.Lock()
	var rec *drop.Receiver
	if h.lanLn == nil && h.tcSrv == nil && h.tcCancel == nil && h.receiver != nil {
		rec = h.receiver
		h.receiver = nil
	}
	h.mu.Unlock()
	if rec != nil {
		shutCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = rec.Shutdown(shutCtx)
		cancel()
		if h.cb.OnReceiverStop != nil {
			h.cb.OnReceiverStop()
		}
	}
}

func resolveLANHosts(override string, overrides []string) []string {
	seen := make(map[string]struct{}, 1+len(overrides))
	out := make([]string, 0, 1+len(overrides))
	add := func(h string) {
		h = strings.TrimSpace(h)
		if h == "" {
			return
		}
		if _, dup := seen[h]; dup {
			return
		}
		seen[h] = struct{}{}
		out = append(out, h)
	}
	add(override)
	for _, h := range overrides {
		add(h)
	}
	if len(out) > 0 {
		return out
	}
	if ips := drop.LocalLANIPs(); len(ips) > 0 {
		return ips
	}
	return []string{"127.0.0.1"}
}

func buildLANURLs(hosts []string, port int) []string {
	if port <= 0 {
		return nil
	}
	out := make([]string, 0, len(hosts))
	for _, h := range hosts {
		h = strings.TrimSpace(h)
		if h == "" {
			continue
		}
		out = append(out, fmt.Sprintf("http://%s:%d", h, port))
	}
	return out
}

func (h *Host) runLANAnnouncer(ctx context.Context, port int, localIP string, cfg LANConfig) {
	defer h.lanWG.Done()
	lanAddrs := cfg.LANIfAddrs
	if len(lanAddrs) == 0 {
		lanAddrs = cfg.LANHosts
	}
	disc := drop.NewDiscovery(drop.PeerInfo{
		DeviceName:   cfg.DeviceName,
		NodeKey:      cfg.NodeKey,
		LANAddr:      localIP,
		LANAddrs:     append([]string(nil), lanAddrs...),
		LANIfIndex:   cfg.LANIfIndex,
		LANIfIndices: append([]int(nil), cfg.LANIfIndices...),
		Port:         port,
	}, cfg.MulticastAddr)
	if err := disc.Run(ctx); err != nil && ctx.Err() == nil {
		h.log("err", "LAN", "局域网广播异常: "+err.Error())
	}
}

// StartLAN starts the LAN HTTP Drop listener and optional multicast announcer.
func (h *Host) StartLAN(cfg LANConfig) (HostState, error) {
	h.mu.Lock()
	if h.lanLn != nil {
		st := HostState{
			LANRunning:     true,
			LANPort:        h.lanPort,
			LANURL:         h.lanURL,
			LANURLs:        append([]string(nil), h.lanURLs...),
			TailcatRunning: h.tcSrv != nil,
			TailcatBusy:    h.tcBusy,
			TailcatURL:     h.tcURL,
			TailcatError:   h.tcErr,
			ActiveDERP:     h.activeDERP,
		}
		h.mu.Unlock()
		return st, nil
	}
	h.lanErr = ""
	h.mu.Unlock()

	addr := fmt.Sprintf(":%d", cfg.Port)
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		msg := fmt.Sprintf("启动局域网监听失败 (%s): %v", addr, err)
		h.mu.Lock()
		h.lanErr = msg
		h.mu.Unlock()
		h.log("err", "LAN", msg)
		h.emitState()
		return h.State(), err
	}

	boundPort := cfg.Port
	if ta, ok := ln.Addr().(*net.TCPAddr); ok && ta.Port > 0 {
		boundPort = ta.Port
	}
	hosts := resolveLANHosts(cfg.LANHost, cfg.LANHosts)
	host := hosts[0]
	listenURLs := buildLANURLs(hosts, boundPort)
	listenURL := listenURLs[0]

	h.mu.Lock()
	if h.lanLn != nil {
		h.mu.Unlock()
		_ = ln.Close()
		return h.State(), nil
	}
	rec, err := h.ensureReceiverLocked(cfg.ReceiveDir)
	if err != nil {
		msg := fmt.Sprintf("创建接收目录失败 (%s): %v", cfg.ReceiveDir, err)
		h.lanErr = msg
		h.mu.Unlock()
		_ = ln.Close()
		h.log("err", "LAN", msg)
		h.emitState()
		return h.State(), err
	}
	h.lanLn = ln
	h.lanPort = boundPort
	h.lanURL = listenURL
	h.lanURLs = listenURLs
	h.lanHostFixed = strings.TrimSpace(cfg.LANHost) != "" || len(cfg.LANHosts) > 0
	h.lanRefreshAt = time.Now()
	h.lanErr = ""
	h.lanWG.Add(1)
	var discCtx context.Context
	if cfg.EnableAnnounce {
		var discCancel context.CancelFunc
		discCtx, discCancel = context.WithCancel(h.bgCtx)
		h.lanDiscCancel = discCancel
		h.lanWG.Add(1)
	}
	h.mu.Unlock()

	if discCtx != nil {
		go h.runLANAnnouncer(discCtx, boundPort, host, cfg)
	}

	go func() {
		defer h.lanWG.Done()
		if err := rec.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) && !errors.Is(err, net.ErrClosed) {
			h.mu.Lock()
			if h.lanLn == ln {
				h.lanLn = nil
				h.lanURL = ""
				h.lanURLs = nil
				h.lanErr = "局域网接收服务异常退出: " + err.Error()
			}
			h.mu.Unlock()
			h.log("err", "LAN", "局域网接收服务异常退出: "+err.Error())
			h.emitState()
		}
	}()

	h.log("ok", "LAN", fmt.Sprintf("局域网快传接收已监听 %s -> %s", listenURL, cfg.ReceiveDir))
	h.emitState()
	return h.State(), nil
}

const lanURLRefreshCooldown = 3 * time.Second

// RefreshLANURL re-evaluates the current best physical LAN IP while the LAN
// HTTP listener is active (throttled to at most once every 3s to avoid repeated
// net.Interfaces syscalls on hot paths).
func (h *Host) RefreshLANURL() (string, bool) {
	return h.refreshLANURL(false)
}

// RefreshLANURLNow immediately re-evaluates the current best physical LAN IP
// without waiting for the cooldown (e.g. when opening the pairing QR modal).
func (h *Host) RefreshLANURLNow() (string, bool) {
	return h.refreshLANURL(true)
}

func (h *Host) refreshLANURL(force bool) (string, bool) {
	h.mu.Lock()
	if h.lanLn == nil || h.lanHostFixed {
		url := h.lanURL
		h.mu.Unlock()
		return url, false
	}
	now := time.Now()
	if !force && now.Sub(h.lanRefreshAt) < lanURLRefreshCooldown {
		url := h.lanURL
		h.mu.Unlock()
		return url, false
	}
	port := h.lanPort
	prev := h.lanURL
	prevURLs := append([]string(nil), h.lanURLs...)
	h.lanRefreshAt = now
	h.mu.Unlock()

	hosts := resolveLANHosts("", nil)
	nextURLs := buildLANURLs(hosts, port)
	next := nextURLs[0]
	h.mu.Lock()
	if h.lanLn == nil || h.lanPort != port {
		url := h.lanURL
		h.mu.Unlock()
		return url, false
	}
	changed := next != prev || !slices.Equal(nextURLs, prevURLs)
	if changed {
		h.lanURL = next
		h.lanURLs = nextURLs
	}
	h.mu.Unlock()
	if changed {
		h.emitState()
	}
	return next, changed
}

// RefreshLANAnnouncer updates LANURL/LANURLs and restarts the LAN multicast announcer when
// the host IP or Wi-Fi/hotspot interface changes without dropping active HTTP connections.
func (h *Host) RefreshLANAnnouncer(cfg LANConfig) bool {
	h.mu.Lock()
	if h.lanLn == nil {
		h.mu.Unlock()
		return false
	}
	port := h.lanPort
	oldCancel := h.lanDiscCancel
	hosts := resolveLANHosts(cfg.LANHost, cfg.LANHosts)
	host := hosts[0]
	h.lanURLs = buildLANURLs(hosts, port)
	h.lanURL = h.lanURLs[0]
	var discCtx context.Context
	if cfg.EnableAnnounce {
		var discCancel context.CancelFunc
		discCtx, discCancel = context.WithCancel(h.bgCtx)
		h.lanDiscCancel = discCancel
		h.lanWG.Add(1)
	} else {
		h.lanDiscCancel = nil
	}
	h.mu.Unlock()

	if oldCancel != nil {
		oldCancel()
	}
	if discCtx != nil {
		go h.runLANAnnouncer(discCtx, port, host, cfg)
	}
	h.emitState()
	return true
}

// StopLAN stops the LAN HTTP listener and multicast announcer.
// It returns true if the LAN listener was active prior to stopping.
func (h *Host) StopLAN() bool {
	h.mu.Lock()
	ln := h.lanLn
	h.lanLn = nil
	discCancel := h.lanDiscCancel
	h.lanDiscCancel = nil
	h.lanURL = ""
	h.lanURLs = nil
	h.lanErr = ""
	h.mu.Unlock()

	if discCancel != nil {
		discCancel()
	}
	if ln != nil {
		_ = ln.Close()
	}
	h.lanWG.Wait()
	h.maybeShutdownReceiver()

	if ln != nil {
		h.log("info", "LAN", "局域网快传接收已关闭")
	}
	h.emitState()
	return ln != nil
}

// StartTailcat asynchronously selects the best DERP region and starts the cross-network
// Tailcat P2P Drop listener. Status updates are delivered via HostCallbacks.OnStateChanged.
func (h *Host) StartTailcat(cfg TailcatConfig) error {
	startFn := cfg.StartServerFn
	if startFn == nil {
		startFn = tunnel.StartDropServer
	}

	h.mu.Lock()
	if h.tcSrv != nil || h.tcCancel != nil || h.tcBusy {
		h.mu.Unlock()
		return nil
	}
	rec, err := h.ensureReceiverLocked(cfg.ReceiveDir)
	if err != nil {
		msg := fmt.Sprintf("创建接收目录失败 (%s): %v", cfg.ReceiveDir, err)
		h.tcErr = msg
		h.mu.Unlock()
		h.log("err", "Tailcat", msg)
		h.emitState()
		return err
	}
	tcCtx, tcCancel := context.WithCancel(h.bgCtx)
	h.tcGen++
	gen := h.tcGen
	h.tcCancel = tcCancel
	tcLn := drop.NewChanListener()
	h.tcLn = tcLn
	h.tcBusy = true
	h.tcURL = ""
	h.tcErr = ""
	h.mu.Unlock()

	h.log("info", "Tailcat", "正在启动跨网 P2P 接收服务…")
	h.emitState()

	baseOpts := tunnel.DropServerOptions{
		KeyFile:      cfg.KeyFile,
		AllowPeers:   append([]string(nil), cfg.AllowPeers...),
		PresharedKey: cfg.PresharedKey,
		VirtualPort:  drop.VirtualPort,
		OnConn:       tcLn.Enqueue,
	}

	h.bgWG.Add(1)
	go func() {
		defer h.bgWG.Done()
		sel, derr := tunnel.SelectBestDERPRegion(tcCtx, cfg.DERPConfig)
		if derr != nil {
			_ = tcLn.Close()
			h.mu.Lock()
			stale := h.tcGen != gen
			if !stale {
				h.tcCancel = nil
				h.tcLn = nil
				h.tcBusy = false
				h.tcErr = "DERP 配置无效: " + derr.Error()
			}
			h.mu.Unlock()
			h.maybeShutdownReceiver()
			if !stale {
				h.log("err", "Tailcat", "DERP 配置无效: "+derr.Error())
			}
			h.emitState()
			return
		}
		if sel.Warning != "" {
			h.log("info", "Tailcat", sel.Warning)
		}
		opts := baseOpts
		opts.Region = sel.Region
		ds, err := startFn(tcCtx, opts)
		if err != nil {
			_ = tcLn.Close()
			h.mu.Lock()
			stale := h.tcGen != gen
			if !stale {
				h.tcCancel = nil
				h.tcLn = nil
				h.tcBusy = false
				if !errors.Is(err, context.Canceled) {
					h.tcErr = "跨网 P2P 启动失败: " + err.Error()
				}
			}
			h.mu.Unlock()
			h.maybeShutdownReceiver()
			if !stale && !errors.Is(err, context.Canceled) {
				h.log("err", "Tailcat", "跨网 P2P 启动失败: "+err.Error())
			}
			h.emitState()
			return
		}

		h.mu.Lock()
		if h.tcGen != gen {
			h.mu.Unlock()
			_ = tcLn.Close()
			_ = ds.Close()
			h.maybeShutdownReceiver()
			return
		}
		h.tcSrv = ds
		h.tcCancel = nil
		h.tcBusy = false
		h.tcURL = "tailcat://" + string(ds.Addr)
		h.tcErr = ""
		if sel.Label != "" {
			h.activeDERP = sel.Label
		}
		h.tcWG.Add(1)
		tcURL := h.tcURL
		h.mu.Unlock()

		go func() {
			defer h.tcWG.Done()
			if err := rec.Serve(tcLn); err != nil && !errors.Is(err, http.ErrServerClosed) && !errors.Is(err, net.ErrClosed) {
				h.mu.Lock()
				if h.tcGen == gen {
					h.tcSrv = nil
					h.tcURL = ""
					h.tcErr = "跨网接收服务异常退出: " + err.Error()
				}
				h.mu.Unlock()
				h.log("err", "Tailcat", "跨网接收服务异常退出: "+err.Error())
				h.emitState()
			}
		}()

		labelPart := ""
		if sel.Label != "" {
			labelPart = " (" + sel.Label + ")"
		}
		h.log("ok", "Tailcat", "跨网 P2P 接收已就绪"+labelPart+": "+tcURL)
		h.emitState()
	}()
	return nil
}

// StopTailcat stops the cross-network Tailcat P2P receiver (or cancels an in-flight start).
// It returns true if the receiver was active or starting prior to stopping.
func (h *Host) StopTailcat() bool {
	h.mu.Lock()
	h.tcGen++
	cancel := h.tcCancel
	h.tcCancel = nil
	srv := h.tcSrv
	h.tcSrv = nil
	ln := h.tcLn
	h.tcLn = nil
	wasActive := cancel != nil || srv != nil || ln != nil || h.tcBusy
	h.tcBusy = false
	h.tcURL = ""
	h.tcErr = ""
	h.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if ln != nil {
		_ = ln.Close()
	}
	if srv != nil {
		_ = srv.Close()
	}
	h.tcWG.Wait()
	h.maybeShutdownReceiver()

	if wasActive {
		h.log("info", "Tailcat", "跨网 P2P 接收已关闭")
	}
	h.emitState()
	return wasActive
}

// Wait blocks until all background startup and server goroutines have exited.
func (h *Host) Wait() {
	h.bgWG.Wait()
	h.lanWG.Wait()
	h.tcWG.Wait()
}

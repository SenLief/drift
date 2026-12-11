package main

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/drift/drift/internal/config"
	"github.com/drift/drift/internal/drop"
	"github.com/drift/drift/internal/droptransport"
	"github.com/drift/drift/internal/mcpserver"
	"github.com/drift/drift/internal/remote"
	"github.com/drift/drift/internal/syncer"
	"github.com/drift/drift/internal/tunnel"
	"github.com/drift/drift/internal/watcher"
	"github.com/egoist/mygo"
	"github.com/egoist/mygo/ui"
	qrcode "github.com/skip2/go-qrcode"
)

const (
	pageOverview = "overview"
	pageProjects = "projects"
	pageDrop     = "drop"
	pageLogs     = "logs"
	pageSettings = "settings"

	maxLogEntries       = 200
	maxReceivedEntries  = 30
	maxHistoryTextBytes = 128 * 1024
)

type driveWorker struct {
	sig    string
	cancel context.CancelFunc
}

type logEntry struct {
	ID     int
	Time   string
	Level  string // "info", "ok", "err"
	Source string
	Text   string
}

type projectStatus struct {
	Busy        bool
	Paused      bool
	Action      string
	Force       bool
	ConnSummary string
	Percent     float64
	BytesDone   int64
	BytesTotal  int64
	FilesDone   int64
	FilesTotal  int64
	SpeedBPS    float64
	Message     string
	IsError     bool
	UpdatedAt   string
}

type receivedItem struct {
	ID   int
	Time string
	Name string
	Path string
}

type pendingDropItem struct {
	Path  string
	Name  string
	IsDir bool
	Size  int64
}

type dropHistoryItem struct {
	ID        int
	Time      string
	Direction string // "in" or "out"
	Kind      string // "file" or "text"
	Peer      string
	Title     string
	Path      string
	Text      string
}

func previewText(s string, maxRunes int) string {
	oneLine := strings.Join(strings.Fields(s), " ")
	runes := []rune(oneLine)
	if len(runes) <= maxRunes {
		return oneLine
	}
	return string(runes[:maxRunes]) + "…"
}

func formatBytes(b int64) string {
	switch {
	case b >= 1<<30:
		return fmt.Sprintf("%.2f GB", float64(b)/(1<<30))
	case b >= 1<<20:
		return fmt.Sprintf("%.1f MB", float64(b)/(1<<20))
	case b >= 1<<10:
		return fmt.Sprintf("%.1f KB", float64(b)/(1<<10))
	default:
		return fmt.Sprintf("%d B", b)
	}
}

func formatSpeed(bps float64) string {
	if bps <= 0 {
		return "0 B/s"
	}
	return formatBytes(int64(bps)) + "/s"
}

func splitExtraIgnores(raw string) []string {
	parts := strings.FieldsFunc(raw, func(r rune) bool {
		return r == ',' || r == '，' || r == ';' || r == '；' || r == '\n' || r == '\r'
	})
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

func projectCardKey(p config.ProjectConfig) string {
	return fmt.Sprintf("%s|%s|%t|%s|%s|%t|%s",
		p.Name, p.Mode, p.Paused, p.LocalPath, p.RemoteSubpath, p.IgnoreGit, strings.Join(p.ExtraIgnores, ","))
}

type peerPresence struct {
	Checked     bool
	Online      bool
	Unpaired    bool
	RouteKind   string // "lan" or "tailcat"
	ConnSummary string // live path summary ("局域网直连 ...", "P2P 直连 ...", "DERP-xxx 中继 ...")
	Latency     time.Duration
}

type unifiedDropPeer struct {
	Key         string
	Name        string
	Addr        string
	LANAddr     string
	TailcatAddr string
	PairToken   string
	NodeKey     string
	IsSaved     bool
	IsLAN       bool
	IsTailcat   bool
	Online      bool
	Unpaired    bool
	Checked     bool
	RouteKind   string
	ConnSummary string
	LatencyMs   int64
}

func unifiedPeerKey(p unifiedDropPeer) string {
	return fmt.Sprintf("%s|%s|%t|%t|%t|%t|%s|%s|%d", p.Key, p.Name, p.Online, p.Unpaired, p.Checked, p.IsSaved, p.RouteKind, p.ConnSummary, p.LatencyMs)
}

func truncateMiddle(s string, maxLen int) string {
	if len(s) <= maxLen || maxLen < 10 {
		return s
	}
	head := (maxLen - 3) / 2
	tail := maxLen - 3 - head
	return s[:head] + "…" + s[len(s)-tail:]
}

func peersEqual(a, b []drop.PeerInfo) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].NodeKey != b[i].NodeKey ||
			a[i].DeviceName != b[i].DeviceName ||
			a[i].LANAddr != b[i].LANAddr ||
			a[i].Port != b[i].Port {
			return false
		}
	}
	return true
}

type agsyncApp struct {
	cfgPath string
	cfg     *config.Config
	nodeKey string
	win     *mygo.Window

	// Navigation & chrome
	activePage *ui.Signal[string]
	status     *ui.Signal[string]
	themeMode  *ui.Signal[int] // 0: System, 1: Light, 2: Dark

	// Reactive active config values displayed across pages
	activeDropPort   *ui.Signal[int]
	activeReceiveDir *ui.Signal[string]

	// Projects & sync state
	projects          *ui.Signal[[]config.ProjectConfig]
	projStates        *ui.Signal[map[string]projectStatus]
	projFilterMode    *ui.Signal[int] // 0: All, 1: Manual, 2: Drive
	projSearch        *ui.Signal[string]
	daemonRunning     *ui.Signal[bool]
	projectModalOpen  *ui.Signal[bool]
	editingOrigName   string
	formName          *ui.Signal[string]
	formLocalPath     *ui.Signal[string]
	formRemotePath    *ui.Signal[string]
	formModeIdx       *ui.Signal[int] // 0: manual, 1: drive
	formIgnoreGit     *ui.Signal[bool]
	formExtraIgnores  *ui.Signal[string]
	formError         *ui.Signal[string]
	remoteProjects    *ui.Signal[[]remote.RemoteProjectInfo]
	remoteDiscovering *ui.Signal[bool]
	remoteDiscoverErr *ui.Signal[string]

	// Confirmation & conflict warning dialogs
	deleteConfirmOpen  *ui.Signal[bool]
	pendingDeleteName  *ui.Signal[string]
	forceConfirmOpen   *ui.Signal[bool]
	pendingForceName   *ui.Signal[string]
	syncConflictOpen   *ui.Signal[bool]
	syncConflictProj   *ui.Signal[string]
	syncConflictAction *ui.Signal[string] // "push" or "pull"
	syncConflictMsg    *ui.Signal[string]

	// Drop workbench state
	dropUnifiedOn    *ui.Signal[bool]
	dropServerOn     *ui.Signal[bool]
	dropListenURL    *ui.Signal[string]
	dropErr          *ui.Signal[string]
	dropTailcatOn    *ui.Signal[bool]
	dropTailcatBusy  *ui.Signal[bool]
	dropTailcatURL   *ui.Signal[string]
	dropTailcatErr   *ui.Signal[string]
	dropAutoAccept   *ui.Signal[bool]
	autoAcceptAtomic atomic.Bool
	dropSending      *ui.Signal[bool]
	dropSendMode     *ui.Signal[int] // 0: file, 1: text
	dropQueue        *ui.Signal[[]pendingDropItem]
	dropTextInput    *ui.Signal[string]
	dropSendPaused   *ui.Signal[bool]
	dropSendProg     *ui.Signal[drop.TransferProgress]
	dropRecvProg     *ui.Signal[drop.TransferProgress]
	dropDragOver     *ui.Signal[bool]
	dropScanning     *ui.Signal[bool]
	peers            *ui.Signal[[]drop.PeerInfo]
	savedPeers       *ui.Signal[[]config.SavedPeer]
	peerStatus       *ui.Signal[map[string]peerPresence]
	selectedTargets  *ui.Signal[map[string]bool] // Addr -> selected (online peers only)
	selectedPeer     *ui.Signal[string]          // legacy NodeKey
	customTarget     *ui.Signal[string]          // legacy Addr
	receivedFiles    *ui.Signal[[]receivedItem]
	dropHistory      *ui.Signal[[]dropHistoryItem]

	// Saved peer modal state
	peerModalOpen *ui.Signal[bool]
	peerFormName  *ui.Signal[string]
	peerFormAddr  *ui.Signal[string]
	peerFormErr   *ui.Signal[string]

	// QR code pairing modal state
	qrModalOpen     *ui.Signal[bool]
	qrModalTitle    *ui.Signal[string]
	qrModalSubtitle *ui.Signal[string]
	qrModalPayload  *ui.Signal[string]
	qrModalBitmap   *ui.Signal[*ui.Bitmap]
	qrModalMode     *ui.Signal[int] // 0: LAN ultra-compact, 1: WAN full (includes tc...)

	// Logs state
	logs          *ui.Signal[[]logEntry]
	logFilter     *ui.Signal[int] // 0: All, 1: Info, 2: Ok, 3: Error
	logSearch     *ui.Signal[string]
	nextLogID     int
	nextRecvID    int
	nextHistoryID int
	uiCtx         *ui.Context
	quitting      bool

	// Settings form signals
	setDeviceName    *ui.Signal[string]
	setRemotePeer    *ui.Signal[string]
	setDataDir       *ui.Signal[string]
	setSSHUser       *ui.Signal[string]
	setSSHKeyFile    *ui.Signal[string]
	setDebounceMs    *ui.Signal[string]
	setPollSec       *ui.Signal[string]
	setTransfers     *ui.Signal[string]
	setMultiThread   *ui.Signal[string]
	setEnableLAN     *ui.Signal[bool]
	setEnableTailcat *ui.Signal[bool]
	setDropPort      *ui.Signal[string]
	setReceiveDir         *ui.Signal[string]
	setAutoAccept         *ui.Signal[bool]
	setUseCustomDERP      *ui.Signal[bool]
	setDERPFallbackPublic *ui.Signal[bool]
	setDERPNodes          *ui.Signal[[]drop.DERPNode]
	setDERPProbeResults   *ui.Signal[map[string]tunnel.DERPProbeResult]
	setDERPProbing        *ui.Signal[bool]
	activeDERPLabel       *ui.Signal[string]
	derpFormName          *ui.Signal[string]
	derpFormHost          *ui.Signal[string]
	derpFormPort          *ui.Signal[string]
	derpFormSTUN          *ui.Signal[string]
	derpFormInsecure      *ui.Signal[bool]
	mcpKeyMasked          *ui.Signal[string]

	// Background lifecycle
	bgCtx    context.Context
	bgCancel context.CancelFunc
	bgWG     sync.WaitGroup

	syncMu        sync.Mutex
	syncCancels   map[string]context.CancelFunc
	syncPausedReq map[string]bool

	daemonMu     sync.Mutex
	driveWorkers map[string]*driveWorker
	daemonWG     sync.WaitGroup

	dropMu        sync.Mutex
	dropRec       *drop.Receiver
	dropLn        net.Listener
	lanDiscCancel context.CancelFunc
	dropLanWG     sync.WaitGroup
	tcDropGen     uint64
	tcDropCancel  context.CancelFunc
	tcDropSrv     *tunnel.DropServer
	tcDropLn      *drop.ChanListener
	tcDropWG      sync.WaitGroup

	dropSendMu     sync.Mutex
	dropSendPause  *drop.PauseController
	dropSendCancel context.CancelFunc

	pairMu       sync.Mutex
	pairCodes    map[string]time.Time
	trustedPairs map[string]config.SavedPeer // pair_token -> SavedPeer
	activeQRCode string

	// Platform hooks (injectable for tests)
	asyncDialogs       bool
	openPath           func(string) error
	showInFolder       func(string)
	pickFiles          func(mygo.OpenDialogOptions) ([]string, error)
	writeClipboard     func(string)
	readClipboard      func() string
	applyTheme         func(int)
	confirmOffer       func(drop.OfferRequest) bool
	saveConfig         func(string, *config.Config) error
	sendDropFn         func(context.Context, *config.Config, string, string, []string, *drop.PauseController, func(drop.TransferProgress)) error
	sendDropTextFn     func(context.Context, *config.Config, string, string) error
	startDropTailcatFn func(context.Context, tunnel.DropServerOptions) (*tunnel.DropServer, error)
	scanLANFn          func(context.Context, drop.PeerInfo, string, time.Duration) ([]drop.PeerInfo, error)
	probePeerFn        func(context.Context, *config.Config, string) (bool, time.Duration)
	verifyPeerFn       func(context.Context, string, droptransport.PeerRoute, droptransport.SelfAnnounce) droptransport.PeerCheckOutcome
	discoverRemoteFn   func(context.Context, *config.Config) ([]remote.RemoteProjectInfo, error)
	runOnMain          func(func())
}

func newApp(cfg *config.Config, cfgPath string) *agsyncApp {
	if cfg == nil {
		cfg = config.DefaultConfig()
	}
	if cfgPath == "" {
		cfgPath = config.DefaultConfigPath()
	}
	nodeKey := ""
	if cfg.Server.KeyFile != "" {
		if pk, err := tunnel.LoadOrCreateKey(cfg.Server.KeyFile); err == nil {
			nodeKey = pk.NodeKey.Public().String()
		}
	}
	if nodeKey == "" {
		nodeKey = cfg.DeviceName
	}

	transfers := cfg.Drive.Transfers
	if transfers <= 0 {
		transfers = config.DefaultTransfers
	}
	mtStreams := cfg.Drive.MultiThreadStreams
	if mtStreams <= 0 {
		mtStreams = config.DefaultMultiThreadStreams
	}

	bgCtx, bgCancel := context.WithCancel(context.Background())

	a := &agsyncApp{
		cfgPath: cfgPath,
		cfg:     cfg,
		nodeKey: nodeKey,

		activePage: ui.NewSignal(pageOverview),
		status:     ui.NewSignal("就绪"),
		themeMode:  ui.NewSignal(0),

		activeDropPort:   ui.NewSignal(cfg.Drop.Port),
		activeReceiveDir: ui.NewSignal(cfg.Drop.ReceiveDir),

		projects:          ui.NewSignalFunc(append([]config.ProjectConfig(nil), cfg.Projects...), nil),
		projStates:        ui.NewSignalFunc(map[string]projectStatus{}, nil),
		projFilterMode:    ui.NewSignal(0),
		projSearch:        ui.NewSignal(""),
		daemonRunning:     ui.NewSignal(false),
		projectModalOpen:  ui.NewSignal(false),
		formName:          ui.NewSignal(""),
		formLocalPath:     ui.NewSignal(""),
		formRemotePath:    ui.NewSignal(""),
		formModeIdx:       ui.NewSignal(0),
		formIgnoreGit:     ui.NewSignal(true),
		formExtraIgnores:  ui.NewSignal(""),
		formError:         ui.NewSignal(""),
		remoteProjects:    ui.NewSignalFunc([]remote.RemoteProjectInfo{}, nil),
		remoteDiscovering: ui.NewSignal(false),
		remoteDiscoverErr: ui.NewSignal(""),

		deleteConfirmOpen:  ui.NewSignal(false),
		pendingDeleteName:  ui.NewSignal(""),
		forceConfirmOpen:   ui.NewSignal(false),
		pendingForceName:   ui.NewSignal(""),
		syncConflictOpen:   ui.NewSignal(false),
		syncConflictProj:   ui.NewSignal(""),
		syncConflictAction: ui.NewSignal(""),
		syncConflictMsg:    ui.NewSignal(""),

		dropUnifiedOn:   ui.NewSignal(false),
		dropServerOn:    ui.NewSignal(false),
		dropListenURL:   ui.NewSignal(""),
		dropErr:         ui.NewSignal(""),
		dropTailcatOn:   ui.NewSignal(false),
		dropTailcatBusy: ui.NewSignal(false),
		dropTailcatURL:  ui.NewSignal(""),
		dropTailcatErr:  ui.NewSignal(""),
		dropAutoAccept:  ui.NewSignal(cfg.Drop.AutoAccept),
		dropSending:     ui.NewSignal(false),
		dropSendMode:    ui.NewSignal(0),
		dropQueue:       ui.NewSignalFunc([]pendingDropItem{}, nil),
		dropTextInput:   ui.NewSignal(""),
		dropSendPaused:  ui.NewSignal(false),
		dropSendProg:    ui.NewSignal(drop.TransferProgress{}),
		dropRecvProg:    ui.NewSignal(drop.TransferProgress{}),
		dropDragOver:    ui.NewSignal(false),
		dropScanning:    ui.NewSignal(false),
		peers:           ui.NewSignalFunc([]drop.PeerInfo{}, peersEqual),
		savedPeers:      ui.NewSignalFunc(append([]config.SavedPeer(nil), cfg.Drop.SavedPeers...), nil),
		peerStatus:      ui.NewSignalFunc(map[string]peerPresence{}, nil),
		selectedTargets: ui.NewSignalFunc(map[string]bool{}, nil),
		selectedPeer:    ui.NewSignal(""),
		customTarget:    ui.NewSignal(""),
		receivedFiles:   ui.NewSignalFunc([]receivedItem{}, nil),
		dropHistory:     ui.NewSignalFunc([]dropHistoryItem{}, nil),

		peerModalOpen: ui.NewSignal(false),
		peerFormName:  ui.NewSignal(""),
		peerFormAddr:  ui.NewSignal(""),
		peerFormErr:   ui.NewSignal(""),

		qrModalOpen:     ui.NewSignal(false),
		qrModalTitle:    ui.NewSignal(""),
		qrModalSubtitle: ui.NewSignal(""),
		qrModalPayload:  ui.NewSignal(""),
		qrModalBitmap:   ui.NewSignal[*ui.Bitmap](nil),
		qrModalMode:     ui.NewSignal(0),

		logs: ui.NewSignalFunc([]logEntry{
			{ID: 1, Time: time.Now().Format("15:04:05"), Level: "info", Source: "System", Text: "Drift 桌面客户端已启动"},
		}, nil),
		logFilter:     ui.NewSignal(0),
		logSearch:     ui.NewSignal(""),
		nextLogID:     2,
		nextRecvID:    1,
		nextHistoryID: 1,

		setDeviceName:    ui.NewSignal(cfg.DeviceName),
		setRemotePeer:    ui.NewSignal(cfg.Server.RemotePeer),
		setDataDir:       ui.NewSignal(cfg.Server.DataDir),
		setSSHUser:       ui.NewSignal(cfg.Server.SSHUser),
		setSSHKeyFile:    ui.NewSignal(cfg.Server.SSHKeyFile),
		setDebounceMs:    ui.NewSignal(strconv.Itoa(cfg.Drive.DebounceMs)),
		setPollSec:       ui.NewSignal(strconv.Itoa(cfg.Drive.PollIntervalSec)),
		setTransfers:     ui.NewSignal(strconv.Itoa(transfers)),
		setMultiThread:   ui.NewSignal(strconv.Itoa(mtStreams)),
		setEnableLAN:     ui.NewSignal(cfg.Drop.EnableLAN),
		setEnableTailcat: ui.NewSignal(cfg.Drop.EnableTailcat),
		setDropPort:      ui.NewSignal(strconv.Itoa(cfg.Drop.Port)),
		setReceiveDir:         ui.NewSignal(cfg.Drop.ReceiveDir),
		setAutoAccept:         ui.NewSignal(cfg.Drop.AutoAccept),
		setUseCustomDERP:      ui.NewSignal(cfg.Server.EffectiveUseCustomDERP()),
		setDERPFallbackPublic: ui.NewSignal(cfg.Server.DERPFallbackPublic),
		setDERPNodes:          ui.NewSignalFunc(append([]drop.DERPNode(nil), cfg.Server.CustomDERPNodes...), nil),
		setDERPProbeResults:   ui.NewSignalFunc(make(map[string]tunnel.DERPProbeResult), nil),
		setDERPProbing:        ui.NewSignal(false),
		activeDERPLabel:       ui.NewSignal("官方公用 DERP"),
		derpFormName:          ui.NewSignal(""),
		derpFormHost:          ui.NewSignal(""),
		derpFormPort:          ui.NewSignal("443"),
		derpFormSTUN:          ui.NewSignal("3478"),
		derpFormInsecure:      ui.NewSignal(false),
		mcpKeyMasked:          ui.NewSignal(maskSecret(cfg.MCP.APIKey)),

		bgCtx:         bgCtx,
		bgCancel:      bgCancel,
		syncCancels:   make(map[string]context.CancelFunc),
		syncPausedReq: make(map[string]bool),
		driveWorkers:  make(map[string]*driveWorker),
		pairCodes:     make(map[string]time.Time),
		trustedPairs:  make(map[string]config.SavedPeer),

		asyncDialogs:       true,
		openPath:           mygo.Shell.OpenPath,
		showInFolder:       mygo.Shell.ShowItemInFolder,
		pickFiles:          mygo.Dialog.Open,
		writeClipboard:     mygo.Clipboard.WriteText,
		readClipboard:      mygo.Clipboard.ReadText,
		applyTheme:         defaultApplyTheme,
		saveConfig:         config.Save,
		sendDropFn:         remote.SendDropWithOptions,
		sendDropTextFn:     remote.SendDropText,
		startDropTailcatFn: tunnel.StartDropServer,
		scanLANFn:          drop.ScanOnce,
		probePeerFn:        remote.ProbeDropPeer,
		verifyPeerFn:       droptransport.ResolveAndVerifyPeer,
		discoverRemoteFn:   remote.DiscoverRemoteProjects,
		runOnMain:          func(fn func()) { fn() },
	}
	a.syncTrustedPairsFromSlice(cfg.Drop.SavedPeers)
	a.autoAcceptAtomic.Store(cfg.Drop.AutoAccept)
	a.confirmOffer = func(o drop.OfferRequest) bool {
		return a.autoAcceptAtomic.Load()
	}
	return a
}

func defaultApplyTheme(mode int) {
	switch mode {
	case 1:
		mygo.Theme.SetSource(mygo.ThemeLight)
	case 2:
		mygo.Theme.SetSource(mygo.ThemeDark)
	default:
		mygo.Theme.SetSource(mygo.ThemeSystem)
	}
}

func (a *agsyncApp) toast(msg string) {
	if a.uiCtx != nil {
		a.uiCtx.Toast(msg)
	}
}

func (a *agsyncApp) toastError(msg string) {
	if a.uiCtx != nil {
		a.uiCtx.AddToast(ui.Toast{ID: msg, Title: msg, Type: "error"})
	}
}

func (a *agsyncApp) openFolder(dir string, createIfMissing bool) {
	dir = strings.TrimSpace(dir)
	if dir == "" {
		a.toastError("目录路径为空")
		return
	}
	if createIfMissing {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			a.appendLog("err", "System", "创建目录失败: "+err.Error())
			a.toastError("创建目录失败: " + err.Error())
			return
		}
	}
	if err := a.openPath(dir); err != nil {
		a.appendLog("err", "System", "打开目录失败: "+err.Error())
		a.toastError("打开目录失败: " + err.Error())
	}
}

// openFileDialog invokes the native file/folder picker off the UI thread so macOS
// modal sheets never stall or re-enter the active input event handler.
func (a *agsyncApp) openFileDialog(opts mygo.OpenDialogOptions, onPicked func([]string), onErr func(error)) {
	if opts.Parent == nil {
		opts.Parent = a.win
	}
	deliver := func(paths []string, err error) {
		if err != nil {
			if onErr != nil {
				onErr(err)
			}
			return
		}
		if len(paths) > 0 && onPicked != nil {
			onPicked(paths)
		}
	}
	if !a.asyncDialogs {
		paths, err := a.pickFiles(opts)
		deliver(paths, err)
		return
	}
	a.bgWG.Add(1)
	go func() {
		defer a.bgWG.Done()
		paths, err := a.pickFiles(opts)
		a.runOnMain(func() {
			deliver(paths, err)
		})
	}()
}

func (a *agsyncApp) appendLog(level, source, msg string) {
	cur := append([]logEntry(nil), a.logs.Peek()...)
	entry := logEntry{
		ID:     a.nextLogID,
		Time:   time.Now().Format("15:04:05"),
		Level:  level,
		Source: source,
		Text:   msg,
	}
	a.nextLogID++
	cur = append([]logEntry{entry}, cur...)
	if len(cur) > maxLogEntries {
		cur = cur[:maxLogEntries]
	}
	a.logs.Set(cur)
	a.status.Set(fmt.Sprintf("[%s] %s", source, msg))
}

func (a *agsyncApp) setProjectState(name string, st projectStatus) {
	cur := maps.Clone(a.projStates.Peek())
	if cur == nil {
		cur = map[string]projectStatus{}
	}
	cur[name] = st
	a.projStates.Set(cur)
}

func (a *agsyncApp) updateProjectState(name string, fn func(*projectStatus)) {
	cur := maps.Clone(a.projStates.Peek())
	if cur == nil {
		cur = map[string]projectStatus{}
	}
	st := cur[name]
	fn(&st)
	cur[name] = st
	a.projStates.Set(cur)
}

func (a *agsyncApp) findLatestProject(name string) (config.ProjectConfig, bool) {
	for _, p := range a.projects.Peek() {
		if p.Name == name {
			return p, true
		}
	}
	return config.ProjectConfig{}, false
}

func (a *agsyncApp) driveProjectCount() int {
	n := 0
	for _, p := range a.projects.Get() {
		if p.Mode == config.ModeDrive {
			n++
		}
	}
	return n
}

func (a *agsyncApp) driveProjectCountPeek() int {
	n := 0
	for _, p := range a.projects.Peek() {
		if p.Mode == config.ModeDrive {
			n++
		}
	}
	return n
}

func (a *agsyncApp) filteredProjects() []config.ProjectConfig {
	all := a.projects.Get()
	mode := a.projFilterMode.Get()
	q := strings.ToLower(strings.TrimSpace(a.projSearch.Get()))
	out := make([]config.ProjectConfig, 0, len(all))
	for _, p := range all {
		if mode == 1 && p.Mode != config.ModeManual {
			continue
		}
		if mode == 2 && p.Mode != config.ModeDrive {
			continue
		}
		if q != "" && !strings.Contains(strings.ToLower(p.Name), q) && !strings.Contains(strings.ToLower(p.LocalPath), q) {
			continue
		}
		out = append(out, p)
	}
	return out
}

func (a *agsyncApp) filteredLogs() []logEntry {
	all := a.logs.Get()
	lvl := a.logFilter.Get()
	q := strings.ToLower(strings.TrimSpace(a.logSearch.Get()))
	out := make([]logEntry, 0, len(all))
	for _, e := range all {
		switch lvl {
		case 1:
			if e.Level != "info" {
				continue
			}
		case 2:
			if e.Level != "ok" {
				continue
			}
		case 3:
			if e.Level != "err" {
				continue
			}
		}
		if q != "" && !strings.Contains(strings.ToLower(e.Text), q) && !strings.Contains(strings.ToLower(e.Source), q) {
			continue
		}
		out = append(out, e)
	}
	return out
}

// --- Project CRUD ---

func (a *agsyncApp) openAddProject() {
	a.editingOrigName = ""
	a.formName.Set("")
	a.formLocalPath.Set("")
	a.formRemotePath.Set("")
	a.formModeIdx.Set(0)
	a.formIgnoreGit.Set(true)
	a.formExtraIgnores.Set("")
	a.formError.Set("")
	a.remoteDiscoverErr.Set("")
	a.projectModalOpen.Set(true)
}

func (a *agsyncApp) discoverRemoteProjects() {
	if a.remoteDiscovering.Peek() {
		return
	}
	a.remoteDiscovering.Set(true)
	a.remoteDiscoverErr.Set("")
	cfgCopy := *a.cfg

	a.bgWG.Add(1)
	go func() {
		defer a.bgWG.Done()
		dctx, cancel := context.WithTimeout(a.bgCtx, 20*time.Second)
		defer cancel()
		projs, err := a.discoverRemoteFn(dctx, &cfgCopy)
		a.runOnMain(func() {
			a.remoteDiscovering.Set(false)
			if err != nil {
				if errors.Is(err, context.Canceled) {
					return
				}
				a.remoteDiscoverErr.Set("发现远端项目失败: " + err.Error())
				a.appendLog("err", "Projects", "发现远端项目失败: "+err.Error())
				return
			}
			a.remoteProjects.Set(projs)
			a.appendLog("info", "Projects", fmt.Sprintf("发现 %d 个远端同步项目", len(projs)))
			if len(projs) == 0 {
				a.remoteDiscoverErr.Set("远端目录暂无已有项目，可直接填写新项目名创建")
			}
		})
	}()
}

func (a *agsyncApp) selectRemoteProject(rp remote.RemoteProjectInfo) {
	a.formRemotePath.Set(rp.Subpath)
	if strings.TrimSpace(a.formName.Peek()) == "" {
		a.formName.Set(rp.Subpath)
	}
	a.toast("已关联远端项目: " + rp.Subpath)
}

func (a *agsyncApp) hasLocalProjectSubpath(subpath string) bool {
	for _, p := range a.projects.Get() {
		if p.RemoteSubpath == subpath {
			return true
		}
	}
	return false
}

func (a *agsyncApp) openEditProjectByName(name string) {
	p, ok := a.findLatestProject(name)
	if !ok {
		return
	}
	a.editingOrigName = p.Name
	a.formName.Set(p.Name)
	a.formLocalPath.Set(p.LocalPath)
	a.formRemotePath.Set(p.RemoteSubpath)
	if p.Mode == config.ModeDrive {
		a.formModeIdx.Set(1)
	} else {
		a.formModeIdx.Set(0)
	}
	a.formIgnoreGit.Set(p.IgnoreGit)
	a.formExtraIgnores.Set(strings.Join(p.ExtraIgnores, ", "))
	a.formError.Set("")
	a.projectModalOpen.Set(true)
}

func (a *agsyncApp) pickProjectDir() {
	a.openFileDialog(
		mygo.OpenDialogOptions{Title: "选择项目本地目录", Directory: true},
		func(paths []string) {
			a.formLocalPath.Set(paths[0])
			if strings.TrimSpace(a.formName.Peek()) == "" {
				a.formName.Set(filepath.Base(paths[0]))
			}
			if strings.TrimSpace(a.formRemotePath.Peek()) == "" {
				a.formRemotePath.Set(filepath.Base(paths[0]))
			}
		},
		func(err error) {
			a.formError.Set("目录选择失败: " + err.Error())
		},
	)
}

func (a *agsyncApp) saveProjectForm() {
	name := strings.TrimSpace(a.formName.Peek())
	localPath := strings.TrimSpace(a.formLocalPath.Peek())
	remotePath := strings.TrimSpace(a.formRemotePath.Peek())
	if name == "" {
		a.formError.Set("项目名称不能为空")
		return
	}
	if localPath == "" {
		a.formError.Set("请选择本地目录")
		return
	}
	if remotePath == "" {
		remotePath = name
	}
	mode := config.ModeManual
	if a.formModeIdx.Peek() == 1 {
		mode = config.ModeDrive
	}
	extras := splitExtraIgnores(a.formExtraIgnores.Peek())

	projs := append([]config.ProjectConfig(nil), a.projects.Peek()...)
	editIdx := -1
	for i, p := range projs {
		if p.Name == a.editingOrigName && a.editingOrigName != "" {
			editIdx = i
			continue
		}
		if p.Name == name {
			a.formError.Set(fmt.Sprintf("已存在同名项目 %q", name))
			return
		}
	}

	prevPaused := false
	if editIdx >= 0 {
		prevPaused = projs[editIdx].Paused
	}
	next := config.ProjectConfig{
		Name:          name,
		LocalPath:     localPath,
		RemoteSubpath: remotePath,
		Mode:          mode,
		Paused:        prevPaused && mode == config.ModeDrive,
		IgnoreGit:     a.formIgnoreGit.Peek(),
		ExtraIgnores:  extras,
	}
	if editIdx >= 0 {
		projs[editIdx] = next
	} else {
		projs = append(projs, next)
	}

	a.cfg.Projects = projs
	if err := a.saveConfig(a.cfgPath, a.cfg); err != nil {
		a.formError.Set("保存配置失败: " + err.Error())
		return
	}
	a.projects.Set(projs)
	a.projectModalOpen.Set(false)
	if editIdx >= 0 {
		a.appendLog("ok", "Projects", fmt.Sprintf("已更新项目 %s (%s，忽略规则 %d 条)", name, mode, len(extras)))
		a.toast("已保存项目修改")
	} else {
		a.appendLog("ok", "Projects", fmt.Sprintf("已添加项目 %s (%s)", name, mode))
		a.toast("已添加项目 " + name)
	}
	if a.daemonRunning.Peek() || (next.Mode == config.ModeDrive && !next.Paused) {
		a.reconcileDriveDaemon()
	}
}

func (a *agsyncApp) toggleProjectDrivePause(name string) {
	projs := append([]config.ProjectConfig(nil), a.projects.Peek()...)
	idx := -1
	for i := range projs {
		if projs[i].Name == name {
			idx = i
			break
		}
	}
	if idx < 0 || projs[idx].Mode != config.ModeDrive {
		return
	}
	projs[idx].Paused = !projs[idx].Paused
	pausedNow := projs[idx].Paused
	a.cfg.Projects = projs
	if err := a.saveConfig(a.cfgPath, a.cfg); err != nil {
		a.appendLog("err", name, "保存暂停状态失败: "+err.Error())
		a.toastError("保存失败: " + err.Error())
		return
	}
	a.projects.Set(projs)
	if pausedNow {
		a.setProjectState(name, projectStatus{
			Message:   "自动同步已暂停",
			UpdatedAt: time.Now().Format("15:04:05"),
		})
		a.appendLog("info", name, "已单独暂停该项目的自动同步")
		a.toast("已暂停「" + name + "」自动同步")
	} else {
		a.appendLog("ok", name, "已恢复该项目的自动同步")
		a.toast("已恢复「" + name + "」自动同步")
	}
	a.reconcileDriveDaemon()
}

func (a *agsyncApp) requestDeleteProject(name string) {
	a.pendingDeleteName.Set(name)
	a.deleteConfirmOpen.Set(true)
}

func (a *agsyncApp) confirmDeleteProject() {
	target := a.pendingDeleteName.Peek()
	a.deleteConfirmOpen.Set(false)
	if target == "" {
		return
	}
	a.cancelSync(target)
	projs := a.projects.Peek()
	next := make([]config.ProjectConfig, 0, len(projs))
	for _, p := range projs {
		if p.Name != target {
			next = append(next, p)
		}
	}
	a.cfg.Projects = next
	if err := a.saveConfig(a.cfgPath, a.cfg); err != nil {
		a.appendLog("err", "Projects", "删除保存失败: "+err.Error())
		a.toastError("删除保存失败")
		return
	}
	a.projects.Set(next)
	// Clean up per-project state map entry for deleted project.
	curStates := maps.Clone(a.projStates.Peek())
	if _, ok := curStates[target]; ok {
		delete(curStates, target)
		a.projStates.Set(curStates)
	}
	a.appendLog("info", "Projects", "已移除项目 "+target)
	a.toast("已移除项目 " + target)
	if a.daemonRunning.Peek() {
		a.reconcileDriveDaemon()
	}
}

// --- Real Sync (with Progress, Multi-Thread, Pause & Resume) ---

func (a *agsyncApp) requestForcePush(name string) {
	a.pendingForceName.Set(name)
	a.forceConfirmOpen.Set(true)
}

func (a *agsyncApp) pauseSync(name string) {
	a.syncMu.Lock()
	cancel := a.syncCancels[name]
	if cancel != nil {
		a.syncPausedReq[name] = true
	}
	a.syncMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (a *agsyncApp) resumeSync(name string) {
	st := a.projStates.Peek()[name]
	if !st.Paused || st.Action == "" {
		return
	}
	a.runSyncByName(name, st.Action, st.Force)
}

func (a *agsyncApp) cancelSync(name string) {
	a.syncMu.Lock()
	a.syncPausedReq[name] = false
	cancel := a.syncCancels[name]
	delete(a.syncCancels, name)
	a.syncMu.Unlock()
	if cancel != nil {
		cancel()
	}
	if st, ok := a.projStates.Peek()[name]; ok && (st.Busy || st.Paused) {
		a.setProjectState(name, projectStatus{
			Message:   "已取消",
			UpdatedAt: time.Now().Format("15:04:05"),
		})
		a.appendLog("info", name, "已取消传输")
	}
}

func (a *agsyncApp) runSyncByName(name, action string, force bool) {
	proj, ok := a.findLatestProject(name)
	if !ok {
		return
	}
	a.runSyncAction(proj, action, force)
}

func (a *agsyncApp) runSyncAction(proj config.ProjectConfig, action string, force bool) {
	if latest, ok := a.findLatestProject(proj.Name); ok {
		proj = latest
	}
	if st, ok := a.projStates.Peek()[proj.Name]; ok && st.Busy {
		return
	}
	label := map[string]string{"push": "推送", "pull": "拉取", "drive": "双向同步"}[action]
	if force {
		if action == "pull" {
			label = "强制拉取"
		} else {
			label = "强制推送"
		}
	}

	opCtx, opCancel := context.WithCancel(a.bgCtx)
	a.syncMu.Lock()
	a.syncCancels[proj.Name] = opCancel
	a.syncPausedReq[proj.Name] = false
	a.syncMu.Unlock()

	a.setProjectState(proj.Name, projectStatus{
		Busy:    true,
		Action:  action,
		Force:   force,
		Message: label + "连接中…",
	})
	a.appendLog("info", proj.Name, fmt.Sprintf("开始%s（并发 %d 文件 / %d 线程，忽略规则 %d 条）",
		label, a.cfg.Drive.Transfers, a.cfg.Drive.MultiThreadStreams, len(proj.ExtraIgnores)))

	cfgCopy := *a.cfg
	a.bgWG.Add(1)
	go func() {
		defer a.bgWG.Done()
		defer func() {
			opCancel()
			a.syncMu.Lock()
			delete(a.syncCancels, proj.Name)
			delete(a.syncPausedReq, proj.Name)
			a.syncMu.Unlock()
		}()

		sess, err := remote.OpenProject(opCtx, &cfgCopy, proj, action == "push")
		if err != nil {
			a.syncMu.Lock()
			paused := a.syncPausedReq[proj.Name]
			a.syncPausedReq[proj.Name] = false
			a.syncMu.Unlock()
			a.runOnMain(func() {
				if paused {
					a.updateProjectState(proj.Name, func(st *projectStatus) {
						st.Busy = false
						st.Paused = true
						st.SpeedBPS = 0
						st.Message = "已暂停（点击「继续续传」恢复）"
						st.UpdatedAt = time.Now().Format("15:04:05")
					})
					a.appendLog("info", proj.Name, label+"已暂停")
					a.toast(proj.Name + " 已暂停")
					return
				}
				if errors.Is(err, context.Canceled) {
					return
				}
				a.setProjectState(proj.Name, projectStatus{
					Message:   "连接失败: " + err.Error(),
					IsError:   true,
					UpdatedAt: time.Now().Format("15:04:05"),
				})
				a.appendLog("err", proj.Name, label+"失败: "+err.Error())
				a.toastError(proj.Name + " " + label + "失败")
			})
			return
		}
		defer sess.Cleanup()

		connSummary := sess.ConnSummary
		a.runOnMain(func() {
			a.updateProjectState(proj.Name, func(st *projectStatus) {
				st.ConnSummary = connSummary
				st.Message = label + "中…"
			})
			if connSummary != "" {
				a.appendLog("info", proj.Name, "通道已就绪: "+connSummary)
			}
		})

		opts := syncer.SyncOptions{
			ProjectName:        proj.Name,
			DeviceName:         cfgCopy.DeviceName,
			LocalDir:           proj.LocalPath,
			RemoteFs:           sess.RemoteFs,
			OpenRemoteFs:       sess.OpenRemoteFs,
			RemoteSubpath:      proj.RemoteSubpath,
			SyncRPC:            sess.SyncRPC,
			SnapshotRoot:       sess.SnapFs,
			IgnoreGit:          proj.IgnoreGit,
			ExtraIgnores:       proj.ExtraIgnores,
			Force:              force,
			Transfers:          cfgCopy.Drive.Transfers,
			Checkers:           cfgCopy.Drive.Checkers,
			MultiThreadStreams: cfgCopy.Drive.MultiThreadStreams,
			MaxDeleteRatio:     cfgCopy.Drive.MaxDeleteRatio,
			MaxDeleteCount:     cfgCopy.Drive.MaxDeleteCount,
			OnProgress: func(p syncer.SyncProgress) {
				a.runOnMain(func() {
					a.updateProjectState(proj.Name, func(st *projectStatus) {
						if !st.Busy {
							return
						}
						st.BytesDone = p.BytesDone
						st.BytesTotal = p.BytesTotal
						st.FilesDone = p.FilesDone
						st.FilesTotal = p.FilesTotal
						st.SpeedBPS = p.SpeedBPS
						st.Percent = p.Percent
					})
				})
			},
		}

		var resultMsg string
		switch action {
		case "push":
			m, syncErr := syncer.Push(opCtx, opts)
			err = syncErr
			if err == nil {
				resultMsg = fmt.Sprintf("已推送 · rev %d", m.Revision)
			}
		case "pull":
			m, syncErr := syncer.Pull(opCtx, opts)
			err = syncErr
			if err == nil {
				resultMsg = fmt.Sprintf("已拉取 · rev %d", m.Revision)
			}
		case "drive":
			s, syncErr := syncer.DriveSync(opCtx, opts)
			err = syncErr
			if err == nil {
				resultMsg = fmt.Sprintf("双向完成 ↑%d ↓%d 冲突:%d", s.Uploaded, s.Downloaded, len(s.Conflicts))
			}
		}

		a.syncMu.Lock()
		paused := a.syncPausedReq[proj.Name]
		a.syncPausedReq[proj.Name] = false
		a.syncMu.Unlock()

		a.runOnMain(func() {
			ts := time.Now().Format("15:04:05")
			if err != nil {
				if paused {
					a.updateProjectState(proj.Name, func(st *projectStatus) {
						st.Busy = false
						st.Paused = true
						st.SpeedBPS = 0
						st.Message = "已暂停（已完成文件已保留，可断点续传）"
						st.UpdatedAt = ts
					})
					a.appendLog("info", proj.Name, label+"已暂停，可随时继续续传")
					a.toast(proj.Name + " 已暂停")
					return
				}
				if errors.Is(err, context.Canceled) {
					return
				}
				var ce *syncer.SyncConflictError
				var mde *syncer.MassDeleteError
				if errors.As(err, &ce) {
					a.setProjectState(proj.Name, projectStatus{
						ConnSummary: connSummary,
						Message:     "存在版本/覆盖冲突，待确认",
						IsError:     true,
						UpdatedAt:   ts,
					})
					a.syncConflictProj.Set(proj.Name)
					a.syncConflictAction.Set(ce.Action)
					a.syncConflictMsg.Set(ce.Error())
					a.syncConflictOpen.Set(true)
					a.appendLog("err", proj.Name, label+"被拦截: "+ce.Error())
					return
				}
				if errors.As(err, &mde) || errors.Is(err, syncer.ErrRemoteRootMissing) {
					a.setProjectState(proj.Name, projectStatus{
						ConnSummary: connSummary,
						Message:     "安全保护触发，已暂停删除（待确认）",
						IsError:     true,
						UpdatedAt:   ts,
					})
					a.syncConflictProj.Set(proj.Name)
					a.syncConflictAction.Set("drive")
					a.syncConflictMsg.Set(err.Error())
					a.syncConflictOpen.Set(true)
					a.appendLog("err", proj.Name, label+"被安全拦截: "+err.Error())
					return
				}
				a.setProjectState(proj.Name, projectStatus{
					ConnSummary: connSummary,
					Message:     err.Error(),
					IsError:     true,
					UpdatedAt:   ts,
				})
				a.appendLog("err", proj.Name, label+"失败: "+err.Error())
				a.toastError(proj.Name + " " + label + "失败")
				return
			}
			a.setProjectState(proj.Name, projectStatus{
				ConnSummary: connSummary,
				Percent:     1,
				Message:     resultMsg,
				UpdatedAt:   ts,
			})
			a.appendLog("ok", proj.Name, resultMsg)
			a.toast(proj.Name + "：" + resultMsg)
		})
	}()
}

func (a *agsyncApp) activeDriveCount() int {
	n := 0
	for _, p := range a.projects.Get() {
		if p.Mode == config.ModeDrive && !p.Paused {
			n++
		}
	}
	return n
}

func (a *agsyncApp) activeDriveProjectsPeek() []config.ProjectConfig {
	var out []config.ProjectConfig
	for _, p := range a.projects.Peek() {
		if p.Mode == config.ModeDrive && !p.Paused {
			out = append(out, p)
		}
	}
	return out
}

func driveWorkerSig(cfg *config.Config, p config.ProjectConfig) string {
	return fmt.Sprintf("%s|%s|%s|%s|%d|%d|%d|%d|%d|%t|%s",
		cfg.Server.RemotePeer, cfg.Server.DataDir, p.LocalPath, p.RemoteSubpath,
		cfg.Drive.DebounceMs, cfg.Drive.PollIntervalSec, cfg.Drive.Transfers,
		cfg.Drive.Checkers, cfg.Drive.MultiThreadStreams, p.IgnoreGit, strings.Join(p.ExtraIgnores, ","))
}

func (a *agsyncApp) spawnDriveWorkerLocked(cfgCopy config.Config, proj config.ProjectConfig, sig string) {
	wctx, cancel := context.WithCancel(a.bgCtx)
	a.driveWorkers[proj.Name] = &driveWorker{sig: sig, cancel: cancel}
	a.daemonWG.Add(1)
	go func() {
		defer a.daemonWG.Done()
		backoff := 2 * time.Second
		for {
			sess, err := remote.OpenProjectDrive(wctx, &cfgCopy, proj)
			if err != nil {
				if wctx.Err() != nil {
					return
				}
				msg := "连接失败，等待重试: " + err.Error()
				a.runOnMain(func() {
					a.setProjectState(proj.Name, projectStatus{Message: msg, IsError: true, UpdatedAt: time.Now().Format("15:04:05")})
					a.appendLog("err", proj.Name, msg)
				})
				t := time.NewTimer(backoff)
				select {
				case <-t.C:
					backoff = min(backoff*2, 60*time.Second)
					continue
				case <-wctx.Done():
					t.Stop()
					return
				}
			}
			backoff = 2 * time.Second
			connSummary := sess.ConnSummary
			a.runOnMain(func() {
				a.setProjectState(proj.Name, projectStatus{ConnSummary: connSummary, Message: "自动监听中", UpdatedAt: time.Now().Format("15:04:05")})
			})
			w := watcher.New(watcher.Options{
				SyncOpts: syncer.SyncOptions{
					ProjectName:        proj.Name,
					DeviceName:         cfgCopy.DeviceName,
					LocalDir:           proj.LocalPath,
					RemoteFs:           sess.RemoteFs,
					OpenRemoteFs:       sess.OpenRemoteFs,
					RemoteSubpath:      proj.RemoteSubpath,
					SyncRPC:            sess.SyncRPC,
					IgnoreGit:          proj.IgnoreGit,
					ExtraIgnores:       proj.ExtraIgnores,
					Transfers:          cfgCopy.Drive.Transfers,
					Checkers:           cfgCopy.Drive.Checkers,
					MultiThreadStreams: cfgCopy.Drive.MultiThreadStreams,
					MaxDeleteRatio:     cfgCopy.Drive.MaxDeleteRatio,
					MaxDeleteCount:     cfgCopy.Drive.MaxDeleteCount,
				},
				Debounce:     time.Duration(cfgCopy.Drive.DebounceMs) * time.Millisecond,
				PollInterval: time.Duration(cfgCopy.Drive.PollIntervalSec) * time.Second,
				OnEvent: func(msg string) {
					isErr := strings.Contains(msg, "error")
					lvl := "ok"
					if isErr {
						lvl = "err"
					}
					a.runOnMain(func() {
						a.setProjectState(proj.Name, projectStatus{
							ConnSummary: connSummary,
							Message:     msg,
							IsError:     isErr,
							UpdatedAt:   time.Now().Format("15:04:05"),
						})
						a.appendLog(lvl, proj.Name, msg)
					})
				},
			})
			runErr := w.Run(wctx)
			sess.Cleanup()
			if wctx.Err() != nil {
				return
			}
			var mde *syncer.MassDeleteError
			if errors.As(runErr, &mde) || errors.Is(runErr, syncer.ErrRemoteRootMissing) {
				msg := runErr.Error()
				a.runOnMain(func() {
					a.setProjectState(proj.Name, projectStatus{
						ConnSummary: connSummary,
						Message:     "已触发安全保护并暂停，待确认",
						IsError:     true,
						UpdatedAt:   time.Now().Format("15:04:05"),
					})
					a.syncConflictProj.Set(proj.Name)
					a.syncConflictAction.Set("drive")
					a.syncConflictMsg.Set(msg)
					a.syncConflictOpen.Set(true)
					a.appendLog("err", proj.Name, "自动同步盘已暂停: "+msg)
				})
				return
			}
			// Short pause before reopening a fresh remote session after repeated watcher errors.
			t := time.NewTimer(backoff)
			select {
			case <-t.C:
				backoff = min(backoff*2, 60*time.Second)
			case <-wctx.Done():
				t.Stop()
				return
			}
		}
	}()
}

// reconcileDriveDaemon incrementally reconciles per-project Drive workers so pausing,
// resuming, editing, adding, or removing one project never disconnects other live projects.
func (a *agsyncApp) reconcileDriveDaemon() {
	active := a.activeDriveProjectsPeek()
	cfgCopy := *a.cfg
	desired := make(map[string]config.ProjectConfig, len(active))
	for _, p := range active {
		desired[p.Name] = p
	}

	var toCancel []context.CancelFunc
	started := 0

	a.daemonMu.Lock()
	for name, w := range a.driveWorkers {
		p, ok := desired[name]
		if !ok || w.sig != driveWorkerSig(&cfgCopy, p) {
			toCancel = append(toCancel, w.cancel)
			delete(a.driveWorkers, name)
		}
	}
	for _, p := range active {
		if _, exists := a.driveWorkers[p.Name]; !exists {
			a.spawnDriveWorkerLocked(cfgCopy, p, driveWorkerSig(&cfgCopy, p))
			started++
		}
	}
	runningCount := len(a.driveWorkers)
	a.daemonMu.Unlock()

	for _, c := range toCancel {
		c()
	}

	wasRunning := a.daemonRunning.Peek()
	if runningCount > 0 {
		if !wasRunning {
			a.daemonRunning.Set(true)
			a.appendLog("ok", "Drive", fmt.Sprintf("自动同步盘守护已启动（监听 %d 个活跃项目）", runningCount))
		} else if started > 0 || len(toCancel) > 0 {
			a.appendLog("info", "Drive", fmt.Sprintf("自动同步盘已热更新（当前监听 %d 个活跃项目）", runningCount))
		}
	} else if wasRunning {
		a.daemonRunning.Set(false)
		a.appendLog("info", "Drive", "自动同步盘守护已停止")
	}
}

func (a *agsyncApp) toggleDriveDaemon() {
	if a.daemonRunning.Peek() {
		a.stopDriveDaemon()
		return
	}
	active := a.activeDriveProjectsPeek()
	if len(active) == 0 {
		if a.driveProjectCountPeek() > 0 {
			a.toast("所有自动同步盘项目均处于暂停状态，请先恢复任意项目")
		} else {
			a.appendLog("info", "Drive", "尚未配置「自动同步盘」模式的项目，请先新建项目")
			a.toast("请先新建至少一个「自动同步盘」项目")
		}
		a.activePage.Set(pageProjects)
		return
	}
	a.reconcileDriveDaemon()
	a.toast("自动同步盘已启动")
}

func (a *agsyncApp) stopDriveDaemon() {
	a.daemonMu.Lock()
	toCancel := make([]context.CancelFunc, 0, len(a.driveWorkers))
	for name, w := range a.driveWorkers {
		toCancel = append(toCancel, w.cancel)
		delete(a.driveWorkers, name)
	}
	a.daemonMu.Unlock()
	for _, c := range toCancel {
		c()
	}
	if a.daemonRunning.Peek() {
		a.daemonRunning.Set(false)
		a.appendLog("info", "Drive", "自动同步盘守护已停止")
		a.toast("自动同步盘已停止")
	}
}

// --- Drop Server & Resumable Transfer ---

func (a *agsyncApp) isDropServerRunning() bool {
	a.dropMu.Lock()
	running := a.dropLn != nil
	a.dropMu.Unlock()
	return running
}

func (a *agsyncApp) isTailcatDropRunning() bool {
	a.dropMu.Lock()
	running := a.tcDropSrv != nil || a.tcDropCancel != nil
	a.dropMu.Unlock()
	return running
}

func (a *agsyncApp) ensureDropReceiverLocked(recvDir string) (*drop.Receiver, error) {
	if err := os.MkdirAll(recvDir, 0o755); err != nil {
		return nil, err
	}
	if a.dropRec != nil {
		return a.dropRec, nil
	}
	rec := drop.NewReceiver(recvDir, func(o drop.OfferRequest) bool {
		kindDesc := fmt.Sprintf("%d 个文件", len(o.Files))
		if o.Text != "" {
			kindDesc = "一段文本"
		}
		if a.autoAcceptAtomic.Load() {
			a.runOnMain(func() {
				a.appendLog("info", "Drop", fmt.Sprintf("自动接收来自 %s 的%s", o.SenderName, kindDesc))
			})
			return true
		}
		ok := a.confirmOffer(o)
		a.runOnMain(func() {
			if ok {
				a.appendLog("info", "Drop", fmt.Sprintf("已同意来自 %s 的%s", o.SenderName, kindDesc))
			} else {
				a.appendLog("info", "Drop", fmt.Sprintf("已拒绝来自 %s 的传输请求", o.SenderName))
			}
		})
		return ok
	})
	rec.OnProgress = func(p drop.TransferProgress) {
		a.runOnMain(func() {
			a.dropRecvProg.Set(p)
		})
	}
	rec.OnReceived = func(savedPath string) {
		a.runOnMain(func() {
			nowStr := time.Now().Format("15:04:05")
			name := filepath.Base(savedPath)
			cur := append([]receivedItem(nil), a.receivedFiles.Peek()...)
			item := receivedItem{
				ID:   a.nextRecvID,
				Time: nowStr,
				Name: name,
				Path: savedPath,
			}
			a.nextRecvID++
			cur = append([]receivedItem{item}, cur...)
			if len(cur) > maxReceivedEntries {
				cur = cur[:maxReceivedEntries]
			}
			a.receivedFiles.Set(cur)
			a.appendDropHistory(dropHistoryItem{
				Time:      nowStr,
				Direction: "in",
				Kind:      "file",
				Title:     name,
				Path:      savedPath,
			})
			a.appendLog("ok", "Drop", "已接收文件: "+name)
			a.toast("已接收: " + name)
		})
	}
	rec.OnTextReceived = func(senderName, text string) {
		a.runOnMain(func() {
			nowStr := time.Now().Format("15:04:05")
			prev := previewText(text, 64)
			a.appendDropHistory(dropHistoryItem{
				Time:      nowStr,
				Direction: "in",
				Kind:      "text",
				Peer:      senderName,
				Title:     prev,
				Text:      text,
			})
			a.appendLog("ok", "Drop", fmt.Sprintf("收到来自 %s 的文本: %s", senderName, prev))
			a.toast(fmt.Sprintf("收到来自 %s 的文本", senderName))
		})
	}
	rec.OnPairRequest = a.handleDropPairRequest
	rec.OnPairCheck = a.handleDropPairCheck
	a.dropRec = rec
	return rec, nil
}

func (a *agsyncApp) syncTrustedPairsFromSlice(peers []config.SavedPeer) {
	m := make(map[string]config.SavedPeer, len(peers))
	for _, p := range peers {
		if tok := strings.TrimSpace(p.PairToken); tok != "" {
			m[tok] = p
		}
	}
	a.pairMu.Lock()
	a.trustedPairs = m
	a.pairMu.Unlock()
}

func (a *agsyncApp) activeCustomDERPNodes() []drop.DERPNode {
	if !a.cfg.Server.EffectiveUseCustomDERP() {
		return nil
	}
	return tunnel.EnabledDERPNodes(a.cfg.Server.CustomDERPNodes)
}

func (a *agsyncApp) selfDropAnnounce() droptransport.SelfAnnounce {
	return droptransport.SelfAnnounce{
		DeviceName: a.cfg.DeviceName,
		LANURL:     strings.TrimSpace(a.dropListenURL.Peek()),
		TailcatURL: strings.TrimSpace(a.dropTailcatURL.Peek()),
		DERPNodes:  a.activeCustomDERPNodes(),
	}
}

func newDesktopPairCode() string {
	var raw [8]byte
	_, _ = rand.Read(raw[:])
	return hex.EncodeToString(raw[:])
}

func (a *agsyncApp) handleDropPairRequest(req drop.PairRequest) drop.PairResponse {
	code := strings.TrimSpace(req.PairCode)
	tok := strings.TrimSpace(req.PairToken)
	if code == "" || tok == "" {
		return drop.PairResponse{Accepted: false, Reason: "missing pair_code or pair_token"}
	}
	now := time.Now()
	a.pairMu.Lock()
	exp, ok := a.pairCodes[code]
	if ok {
		delete(a.pairCodes, code)
	}
	a.pairMu.Unlock()
	if !ok || now.After(exp) {
		return drop.PairResponse{Accepted: false, Reason: "配对二维码已过期，请刷新二维码重试"}
	}

	lan := strings.TrimSpace(req.PeerLANURL)
	tc := config.NormalizeDropAddr(req.PeerTailcatURL)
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

	sp := config.SavedPeer{
		Name:        peerName,
		Addr:        primary,
		LANAddr:     lan,
		TailcatAddr: tc,
		PairToken:   tok,
		DERPNodes:   tunnel.EnabledDERPNodes(req.DERPNodes),
	}
	a.pairMu.Lock()
	a.trustedPairs[tok] = sp
	a.pairMu.Unlock()

	a.runOnMain(func() {
		a.upsertSavedPeerOnMain(sp, true)
		a.closeDropQR()
		a.appendLog("ok", "Drop", fmt.Sprintf("已与「%s」完成双向配对并加入常用设备", peerName))
		a.toast("已与 " + peerName + " 完成双向配对")
	})

	return drop.PairResponse{
		Accepted:   true,
		DeviceName: a.cfg.DeviceName,
		LANURL:     strings.TrimSpace(a.dropListenURL.Peek()),
		TailcatURL: strings.TrimSpace(a.dropTailcatURL.Peek()),
		PairToken:  tok,
		DERPNodes:  a.activeCustomDERPNodes(),
	}
}

func (a *agsyncApp) handleDropPairCheck(req drop.PairCheckRequest) drop.PairCheckResponse {
	tok := strings.TrimSpace(req.PairToken)
	a.pairMu.Lock()
	peer, ok := a.trustedPairs[tok]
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
		if tc := config.NormalizeDropAddr(req.PeerTailcatURL); tc != "" && tc != peer.TailcatAddr {
			peer.TailcatAddr = tc
			peer.Addr = tc
			changed = true
		}
		if incomingDERP := tunnel.EnabledDERPNodes(req.DERPNodes); len(incomingDERP) > 0 && !slices.Equal(incomingDERP, peer.DERPNodes) {
			peer.DERPNodes = incomingDERP
			changed = true
		}
		if changed {
			a.trustedPairs[tok] = peer
		}
	}
	a.pairMu.Unlock()

	if !ok {
		return drop.PairCheckResponse{Valid: false, Reason: "unpaired"}
	}
	if changed {
		updated := peer
		a.runOnMain(func() {
			a.upsertSavedPeerOnMain(updated, false)
		})
	}
	return drop.PairCheckResponse{
		Valid:      true,
		DeviceName: a.cfg.DeviceName,
		LANURL:     strings.TrimSpace(a.dropListenURL.Peek()),
		TailcatURL: strings.TrimSpace(a.dropTailcatURL.Peek()),
		DERPNodes:  a.activeCustomDERPNodes(),
	}
}

func (a *agsyncApp) upsertSavedPeerOnMain(sp config.SavedPeer, markOnline bool) {
	primary := sp.PrimaryAddr()
	if primary == "" {
		return
	}
	sp.Addr = primary
	cur := append([]config.SavedPeer(nil), a.savedPeers.Peek()...)
	replaced := false
	for i := range cur {
		if (sp.PairToken != "" && cur[i].PairToken == sp.PairToken) || cur[i].PrimaryAddr() == primary ||
			(sp.LANAddr != "" && cur[i].LANAddr == sp.LANAddr) {
			cur[i] = sp
			replaced = true
			break
		}
	}
	if !replaced {
		cur = append([]config.SavedPeer{sp}, cur...)
	}
	a.cfg.Drop.SavedPeers = cur
	_ = a.saveConfig(a.cfgPath, a.cfg)
	a.savedPeers.Set(cur)
	a.syncTrustedPairsFromSlice(cur)

	if markOnline {
		next := maps.Clone(a.peerStatus.Peek())
		if next == nil {
			next = make(map[string]peerPresence, 1)
		}
		routeKind := "tailcat"
		if sp.LANAddr != "" {
			routeKind = "lan"
		}
		next[primary] = peerPresence{Checked: true, Online: true, RouteKind: routeKind}
		a.peerStatus.Set(next)

		sel := maps.Clone(a.selectedTargets.Peek())
		if sel == nil {
			sel = make(map[string]bool)
		}
		sel[primary] = true
		a.selectedTargets.Set(sel)
	}
}

func (a *agsyncApp) setUnifiedDropEnabled(want bool) {
	if want {
		a.startDropServer()
		a.startTailcatDropServer()
		if !a.dropUnifiedOn.Peek() {
			a.dropUnifiedOn.Set(true)
		}
	} else {
		a.stopDropServer()
		a.stopTailcatDropServer()
		if a.dropUnifiedOn.Peek() {
			a.dropUnifiedOn.Set(false)
		}
	}
}

func (a *agsyncApp) maybeShutdownDropReceiver() {
	a.dropMu.Lock()
	var rec *drop.Receiver
	if a.dropLn == nil && a.tcDropSrv == nil && a.tcDropCancel == nil && a.dropRec != nil {
		rec = a.dropRec
		a.dropRec = nil
	}
	a.dropMu.Unlock()
	if rec != nil {
		shutCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = rec.Shutdown(shutCtx)
		cancel()
		a.dropRecvProg.Set(drop.TransferProgress{})
	}
}

func (a *agsyncApp) setDropServerEnabled(want bool) {
	if want == a.isDropServerRunning() {
		return
	}
	if want {
		a.startDropServer()
	} else {
		a.stopDropServer()
	}
}

func (a *agsyncApp) toggleDropServer() {
	a.setDropServerEnabled(!a.isDropServerRunning())
}

func (a *agsyncApp) startDropServer() {
	if a.isDropServerRunning() {
		return
	}
	a.dropErr.Set("")

	recvDir := a.cfg.Drop.ReceiveDir
	addr := fmt.Sprintf(":%d", a.cfg.Drop.Port)
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		msg := fmt.Sprintf("启动接收服务失败 (%s): %v", addr, err)
		a.dropErr.Set(msg)
		a.dropServerOn.Set(false)
		a.appendLog("err", "Drop", msg)
		a.toastError("端口启动失败: " + err.Error())
		return
	}

	a.dropMu.Lock()
	rec, err := a.ensureDropReceiverLocked(recvDir)
	if err != nil {
		a.dropMu.Unlock()
		_ = ln.Close()
		msg := fmt.Sprintf("创建接收目录失败 (%s): %v", recvDir, err)
		a.dropErr.Set(msg)
		a.dropServerOn.Set(false)
		a.appendLog("err", "Drop", msg)
		a.toastError("创建接收目录失败")
		return
	}
	a.dropLn = ln
	a.dropLanWG.Add(1)
	var discCtx context.Context
	if a.cfg.Drop.EnableLAN {
		var discCancel context.CancelFunc
		discCtx, discCancel = context.WithCancel(a.bgCtx)
		a.lanDiscCancel = discCancel
		a.dropLanWG.Add(1)
	}
	a.dropMu.Unlock()

	boundPort := a.cfg.Drop.Port
	if ta, ok := ln.Addr().(*net.TCPAddr); ok && ta.Port > 0 {
		boundPort = ta.Port
	}
	host := "127.0.0.1"
	if ips := drop.LocalLANIPs(); len(ips) > 0 {
		host = ips[0]
	}
	listenURL := fmt.Sprintf("http://%s:%d", host, boundPort)

	if discCtx != nil {
		// Announce presence on LAN multicast ONLY while LAN receiver is enabled so
		// other devices clicking Refresh can find this machine.
		disc := drop.NewDiscovery(drop.PeerInfo{
			DeviceName: a.cfg.DeviceName,
			NodeKey:    a.nodeKey,
			Port:       boundPort,
		}, a.cfg.Drop.MulticastAddr)
		go func() {
			defer a.dropLanWG.Done()
			_ = disc.Run(discCtx)
		}()
	}

	go func() {
		defer a.dropLanWG.Done()
		if err := rec.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) && !errors.Is(err, net.ErrClosed) {
			a.runOnMain(func() {
				a.dropServerOn.Set(false)
				a.dropListenURL.Set("")
				a.dropErr.Set("接收服务异常退出: " + err.Error())
				a.appendLog("err", "Drop", "接收服务异常退出: "+err.Error())
				a.toastError("接收服务异常退出")
			})
		}
	}()

	a.activeDropPort.Set(boundPort)
	a.dropListenURL.Set(listenURL)
	a.dropServerOn.Set(true)
	if !a.dropUnifiedOn.Peek() {
		a.dropUnifiedOn.Set(true)
	}
	a.appendLog("ok", "Drop", fmt.Sprintf("局域网快传接收已监听 %s -> %s", listenURL, recvDir))
	a.toast(fmt.Sprintf("快传接收已开启 (%s)", listenURL))
}

func (a *agsyncApp) stopDropServer() {
	a.dropMu.Lock()
	ln := a.dropLn
	a.dropLn = nil
	discCancel := a.lanDiscCancel
	a.lanDiscCancel = nil
	a.dropMu.Unlock()

	if discCancel != nil {
		discCancel()
	}
	if ln != nil {
		_ = ln.Close()
	}
	a.dropLanWG.Wait()
	a.maybeShutdownDropReceiver()

	a.dropListenURL.Set("")
	if a.dropServerOn.Peek() {
		a.dropServerOn.Set(false)
	}
	if ln != nil {
		a.appendLog("info", "Drop", "局域网快传接收已关闭")
		a.toast("局域网快传已关闭")
	}
}

func (a *agsyncApp) setTailcatDropEnabled(want bool) {
	if want == a.isTailcatDropRunning() {
		return
	}
	if want {
		a.startTailcatDropServer()
	} else {
		a.stopTailcatDropServer()
	}
}

func (a *agsyncApp) startTailcatDropServer() {
	if a.isTailcatDropRunning() {
		return
	}
	a.dropTailcatErr.Set("")
	recvDir := a.cfg.Drop.ReceiveDir
	derpCfg := tunnel.CustomDERPConfig{
		Enabled:          a.cfg.Server.EffectiveUseCustomDERP(),
		FallbackToPublic: a.cfg.Server.DERPFallbackPublic,
		Nodes:            append([]drop.DERPNode(nil), a.cfg.Server.CustomDERPNodes...),
		LegacyMapJSON:    a.cfg.Server.DERPMapJSON,
	}

	a.dropMu.Lock()
	rec, err := a.ensureDropReceiverLocked(recvDir)
	if err != nil {
		a.dropMu.Unlock()
		msg := fmt.Sprintf("创建接收目录失败 (%s): %v", recvDir, err)
		a.dropTailcatErr.Set(msg)
		a.dropTailcatOn.Set(false)
		a.appendLog("err", "Drop", msg)
		a.toastError("创建接收目录失败")
		return
	}
	tcCtx, tcCancel := context.WithCancel(a.bgCtx)
	a.tcDropGen++
	gen := a.tcDropGen
	a.tcDropCancel = tcCancel
	tcLn := drop.NewChanListener()
	a.tcDropLn = tcLn
	a.dropMu.Unlock()

	a.dropTailcatBusy.Set(true)
	a.dropTailcatOn.Set(true)
	a.appendLog("info", "Drop", "正在启动 Tailcat 跨网 P2P 接收服务…")

	baseOpts := tunnel.DropServerOptions{
		KeyFile:      tunnel.DropKeyFile(a.cfg.Server.KeyFile),
		AllowPeers:   append([]string(nil), a.cfg.Server.AllowPeers...),
		PresharedKey: a.cfg.Server.Preshared,
		VirtualPort:  drop.VirtualPort,
		OnConn:       tcLn.Enqueue,
	}

	a.bgWG.Add(1)
	go func() {
		defer a.bgWG.Done()
		sel, derr := tunnel.SelectBestDERPRegion(tcCtx, derpCfg)
		if derr != nil {
			_ = tcLn.Close()
			a.dropMu.Lock()
			stale := a.tcDropGen != gen
			if !stale {
				a.tcDropCancel = nil
				a.tcDropLn = nil
			}
			a.dropMu.Unlock()
			a.maybeShutdownDropReceiver()
			if !stale {
				msg := "DERP 配置无效: " + derr.Error()
				a.runOnMain(func() {
					a.dropTailcatBusy.Set(false)
					a.dropTailcatOn.Set(false)
					a.dropTailcatErr.Set(msg)
					a.appendLog("err", "Drop", msg)
					a.toastError(msg)
				})
			}
			return
		}
		if sel.Warning != "" {
			a.runOnMain(func() { a.appendLog("info", "Drop", sel.Warning) })
		}
		opts := baseOpts
		opts.Region = sel.Region
		ds, err := a.startDropTailcatFn(tcCtx, opts)
		if err != nil {
			_ = tcLn.Close()
			a.dropMu.Lock()
			stale := a.tcDropGen != gen
			if !stale {
				a.tcDropCancel = nil
				a.tcDropLn = nil
			}
			a.dropMu.Unlock()
			a.maybeShutdownDropReceiver()
			if stale || errors.Is(err, context.Canceled) {
				a.runOnMain(func() { a.dropTailcatBusy.Set(false) })
				return
			}
			a.runOnMain(func() {
				a.dropTailcatBusy.Set(false)
				a.dropTailcatOn.Set(false)
				a.dropTailcatURL.Set("")
				a.dropTailcatErr.Set("跨网 P2P 启动失败: " + err.Error())
				a.appendLog("err", "Drop", "跨网 P2P 启动失败: "+err.Error())
				a.toastError("跨网 P2P 启动失败")
			})
			return
		}

		a.dropMu.Lock()
		if a.tcDropGen != gen {
			a.dropMu.Unlock()
			_ = tcLn.Close()
			_ = ds.Close()
			a.maybeShutdownDropReceiver()
			return
		}
		a.tcDropSrv = ds
		a.tcDropCancel = nil
		a.tcDropWG.Add(1)
		a.dropMu.Unlock()

		go func() {
			defer a.tcDropWG.Done()
			if err := rec.Serve(tcLn); err != nil && !errors.Is(err, http.ErrServerClosed) && !errors.Is(err, net.ErrClosed) {
				a.runOnMain(func() {
					a.dropTailcatOn.Set(false)
					a.dropTailcatURL.Set("")
					a.dropTailcatErr.Set("跨网接收服务异常退出: " + err.Error())
					a.appendLog("err", "Drop", "跨网接收服务异常退出: "+err.Error())
				})
			}
		}()

		tcURL := "tailcat://" + string(ds.Addr)
		a.runOnMain(func() {
			a.dropTailcatBusy.Set(false)
			a.dropTailcatURL.Set(tcURL)
			a.dropTailcatOn.Set(true)
			a.dropUnifiedOn.Set(true)
			if sel.Label != "" {
				a.activeDERPLabel.Set(sel.Label)
			}
			a.appendLog("ok", "Drop", "跨网 P2P 接收已就绪 ("+sel.Label+"): "+tcURL)
			a.refreshOpenPairingQR()
		})
	}()
}

func (a *agsyncApp) stopTailcatDropServer() {
	a.dropMu.Lock()
	a.tcDropGen++
	cancel := a.tcDropCancel
	a.tcDropCancel = nil
	srv := a.tcDropSrv
	a.tcDropSrv = nil
	ln := a.tcDropLn
	a.tcDropLn = nil
	a.dropMu.Unlock()

	if cancel != nil {
		cancel()
	}
	if ln != nil {
		_ = ln.Close()
	}
	if srv != nil {
		_ = srv.Close()
	}
	a.tcDropWG.Wait()
	a.maybeShutdownDropReceiver()

	wasActive := cancel != nil || srv != nil || ln != nil
	a.dropTailcatBusy.Set(false)
	a.dropTailcatURL.Set("")
	if a.dropTailcatOn.Peek() {
		a.dropTailcatOn.Set(false)
	}
	if wasActive {
		a.appendLog("info", "Drop", "跨网 P2P 接收已关闭")
		a.toast("跨网 P2P 接收已关闭")
	}
}

func (a *agsyncApp) copyListenURL() {
	u := strings.TrimSpace(a.dropListenURL.Peek())
	if u == "" {
		return
	}
	a.writeClipboard(u)
	a.appendLog("info", "Drop", "已复制局域网接收地址: "+u)
	a.toast("已复制 " + u)
}

func (a *agsyncApp) copyTailcatURL() {
	u := strings.TrimSpace(a.dropTailcatURL.Peek())
	if u == "" {
		return
	}
	a.writeClipboard(u)
	a.appendLog("info", "Drop", "已复制跨网 P2P 接收码")
	a.toast("已复制跨网 P2P 接收码")
}

func buildDropQRPayload(deviceName, lanURL, tailcatURL string) string {
	return drop.BuildPeerQR(deviceName, lanURL, tailcatURL)
}

func (a *agsyncApp) openDropQR(kind string) {
	if !a.isDropServerRunning() && !a.isTailcatDropRunning() {
		a.setUnifiedDropEnabled(true)
	}
	lanURL := strings.TrimSpace(a.dropListenURL.Peek())
	tcURL := strings.TrimSpace(a.dropTailcatURL.Peek())
	if lanURL == "" && tcURL == "" {
		a.toastError("请先开启快传接收服务")
		return
	}

	code := newDesktopPairCode()
	now := time.Now()
	a.pairMu.Lock()
	for c, exp := range a.pairCodes {
		if now.After(exp) {
			delete(a.pairCodes, c)
		}
	}
	a.pairCodes[code] = now.Add(5 * time.Minute)
	a.activeQRCode = code
	a.pairMu.Unlock()

	mode := 0
	switch kind {
	case "lan":
		mode = 0
	case "tailcat", "all", "wan":
		mode = 1
	default: // "auto": prefer ultra-compact LAN QR when LAN is ready
		if lanURL != "" {
			mode = 0
		} else {
			mode = 1
		}
	}
	a.qrModalMode.Set(mode)
	a.renderPairingQRForMode(mode, code)
}

func (a *agsyncApp) switchDropQRMode(mode int) {
	a.pairMu.Lock()
	code := a.activeQRCode
	a.pairMu.Unlock()
	if code == "" {
		return
	}
	a.qrModalMode.Set(mode)
	a.renderPairingQRForMode(mode, code)
}

func (a *agsyncApp) renderPairingQRForMode(mode int, code string) {
	devName := strings.TrimSpace(a.cfg.DeviceName)
	lanURL := strings.TrimSpace(a.dropListenURL.Peek())
	tcURL := strings.TrimSpace(a.dropTailcatURL.Peek())

	var payload, subtitle string
	if mode == 0 && lanURL != "" {
		payload = drop.BuildLANPairingQR(devName, lanURL, code)
		subtitle = "局域网极简码（极易秒扫）：扫码后自动通过局域网同步跨网地址与自建 DERP 列表"
	} else {
		payload = drop.BuildPairingQR(devName, lanURL, tcURL, code)
		if tcURL == "" && a.dropTailcatBusy.Peek() {
			subtitle = "局域网已就绪，跨网通道连接中（就绪后二维码自动更新）…"
		} else {
			subtitle = "跨网完整码（包含 P2P 地址，适用于不同局域网远程发图扫码，5 分钟内有效）"
		}
	}
	if payload == "" {
		return
	}
	a.renderQRModal("扫码双向配对", subtitle, payload)
}

func (a *agsyncApp) refreshOpenPairingQR() {
	if !a.qrModalOpen.Peek() {
		return
	}
	a.pairMu.Lock()
	code := a.activeQRCode
	a.pairMu.Unlock()
	if code == "" {
		return
	}
	a.renderPairingQRForMode(a.qrModalMode.Peek(), code)
}

func qrModuleScale(modules int) int {
	if modules <= 0 {
		return 4
	}
	scale := 268 / modules
	if scale < 1 {
		scale = 1
	}
	if (scale+1)*modules <= 292 {
		scale++
	}
	return scale
}

func (a *agsyncApp) renderQRModal(title, subtitle, payload string) {
	// Screen-displayed QR codes suffer from density/aliasing rather than physical
	// damage; Low error correction cuts 2+ QR versions vs Medium, and an exact
	// integer pixel scale per module with Pixelated() guarantees zero blur on
	// both 1x and HiDPI screens (and auto-resizes cleanly on QR refresh).
	qr, err := qrcode.New(payload, qrcode.Low)
	if err != nil {
		a.toastError("生成二维码失败: " + err.Error())
		return
	}
	scale := qrModuleScale(len(qr.Bitmap()))
	bmp := ui.NewBitmap(qr.Image(-scale)).Pixelated()
	a.qrModalTitle.Set(title)
	a.qrModalSubtitle.Set(subtitle)
	a.qrModalPayload.Set(payload)
	a.qrModalBitmap.Set(bmp)
	a.qrModalOpen.Set(true)
}

func (a *agsyncApp) closeDropQR() {
	a.qrModalOpen.Set(false)
	a.qrModalBitmap.Set(nil)
	a.pairMu.Lock()
	a.activeQRCode = ""
	a.pairMu.Unlock()
}

func (a *agsyncApp) copyQRPayload() {
	p := strings.TrimSpace(a.qrModalPayload.Peek())
	if p == "" {
		return
	}
	a.writeClipboard(p)
	a.toast("已复制配对地址")
}

// --- Saved Remote Peers (Contacts Book) ---

func (a *agsyncApp) openAddSavedPeer(prefillAddr string) {
	a.peerFormName.Set("")
	a.peerFormAddr.Set(strings.TrimSpace(prefillAddr))
	a.peerFormErr.Set("")
	a.peerModalOpen.Set(true)
}

func (a *agsyncApp) savePeerForm() {
	addr := config.NormalizeDropAddr(a.peerFormAddr.Peek())
	if addr == "" {
		a.peerFormErr.Set("请填写对方的 tailcat://tc... 或 http://... 地址")
		return
	}
	name := strings.TrimSpace(a.peerFormName.Peek())
	if name == "" {
		if strings.HasPrefix(addr, "tailcat://") {
			name = "跨网设备 " + truncateMiddle(strings.TrimPrefix(addr, "tailcat://"), 12)
		} else {
			name = addr
		}
	}

	cur := append([]config.SavedPeer(nil), a.savedPeers.Peek()...)
	updated := false
	for i := range cur {
		if cur[i].Addr == addr {
			cur[i].Name = name
			updated = true
			break
		}
	}
	if !updated {
		cur = append(cur, config.SavedPeer{Name: name, Addr: addr})
	}
	a.cfg.Drop.SavedPeers = cur
	if err := a.saveConfig(a.cfgPath, a.cfg); err != nil {
		a.peerFormErr.Set("保存配置失败: " + err.Error())
		return
	}
	a.savedPeers.Set(cur)
	a.peerModalOpen.Set(false)
	a.appendLog("ok", "Drop", fmt.Sprintf("已保存常用设备「%s」，正在检测在线状态…", name))
	a.toast("已保存设备 " + name)
	a.probeSingleSavedPeer(addr, name)
}

func (a *agsyncApp) probeSingleSavedPeer(addr, name string) {
	cfgCopy := *a.cfg
	a.bgWG.Add(1)
	go func() {
		defer a.bgWG.Done()
		ok, lat := a.probePeerFn(a.bgCtx, &cfgCopy, addr)
		a.runOnMain(func() {
			next := maps.Clone(a.peerStatus.Peek())
			if next == nil {
				next = make(map[string]peerPresence, 1)
			}
			next[addr] = peerPresence{Checked: true, Online: ok, Latency: lat}
			a.peerStatus.Set(next)
			if ok {
				sel := maps.Clone(a.selectedTargets.Peek())
				if sel == nil {
					sel = make(map[string]bool)
				}
				sel[addr] = true
				a.selectedTargets.Set(sel)
				a.appendLog("ok", "Drop", fmt.Sprintf("设备「%s」在线 (%dms)，已自动勾选", name, lat.Milliseconds()))
			} else {
				a.pruneOfflineSelections()
				a.appendLog("info", "Drop", fmt.Sprintf("设备「%s」当前离线", name))
			}
		})
	}()
}

func (a *agsyncApp) deleteSavedPeer(addr string) {
	cur := a.savedPeers.Peek()
	next := make([]config.SavedPeer, 0, len(cur))
	removedName := addr
	for _, sp := range cur {
		if sp.Addr == addr {
			removedName = sp.Name
			continue
		}
		next = append(next, sp)
	}
	a.cfg.Drop.SavedPeers = next
	if err := a.saveConfig(a.cfgPath, a.cfg); err != nil {
		a.appendLog("err", "Drop", "移除设备保存失败: "+err.Error())
		a.toastError("保存失败: " + err.Error())
		return
	}
	a.savedPeers.Set(next)
	a.syncTrustedPairsFromSlice(next)
	if sel := a.selectedTargets.Peek(); sel[addr] {
		cp := maps.Clone(sel)
		delete(cp, addr)
		a.selectedTargets.Set(cp)
	}
	if config.NormalizeDropAddr(a.customTarget.Peek()) == addr {
		a.customTarget.Set("")
	}
	a.appendLog("info", "Drop", "已移除常用设备 "+removedName)
	a.toast("已移除设备 " + removedName)
}

func (a *agsyncApp) selectSavedPeer(p config.SavedPeer) {
	addr := config.NormalizeDropAddr(p.Addr)
	a.customTarget.Set(addr)
	a.selectedPeer.Set("")
	for _, up := range a.unifiedDropPeersPeek() {
		if up.Addr == addr && up.Online {
			sel := maps.Clone(a.selectedTargets.Peek())
			if sel == nil {
				sel = make(map[string]bool)
			}
			sel[addr] = true
			a.selectedTargets.Set(sel)
			return
		}
	}
}

func (a *agsyncApp) toggleDropTarget(p unifiedDropPeer) {
	if p.Unpaired {
		a.toastError(fmt.Sprintf("「%s」已移除配对，请重新扫码配对", p.Name))
		return
	}
	if !p.Online {
		a.toast(fmt.Sprintf("「%s」当前离线，无法选择（可点刷新检测）", p.Name))
		return
	}
	sel := maps.Clone(a.selectedTargets.Peek())
	if sel == nil {
		sel = make(map[string]bool)
	}
	if sel[p.Addr] {
		delete(sel, p.Addr)
	} else {
		sel[p.Addr] = true
	}
	a.selectedTargets.Set(sel)
}

func (a *agsyncApp) selectAllOnlineTargets() {
	sel := make(map[string]bool)
	for _, p := range a.unifiedDropPeersPeek() {
		if p.Online {
			sel[p.Addr] = true
		}
	}
	a.selectedTargets.Set(sel)
}

func (a *agsyncApp) clearSelectedTargets() {
	a.selectedTargets.Set(map[string]bool{})
}

func (a *agsyncApp) toggleSelectAllOnlineTargets() {
	online := 0
	for _, p := range a.unifiedDropPeersPeek() {
		if p.Online {
			online++
		}
	}
	if len(a.selectedOnlineTargetsPeek()) >= online && online > 0 {
		a.clearSelectedTargets()
	} else {
		a.selectAllOnlineTargets()
	}
}

func (a *agsyncApp) pruneOfflineSelections() {
	onlineSet := make(map[string]bool)
	for _, p := range a.unifiedDropPeersPeek() {
		if p.Online {
			onlineSet[p.Addr] = true
		}
	}
	cur := a.selectedTargets.Peek()
	changed := false
	next := make(map[string]bool, len(cur))
	for addr, on := range cur {
		if on && onlineSet[addr] {
			next[addr] = true
		} else if on {
			changed = true
		}
	}
	if changed {
		a.selectedTargets.Set(next)
	}
}

func buildUnifiedDropPeers(saved []config.SavedPeer, lanPeers []drop.PeerInfo, statusMap map[string]peerPresence) []unifiedDropPeer {
	lanByAddr := make(map[string]drop.PeerInfo, len(lanPeers))
	for _, lp := range lanPeers {
		if lp.LANAddr != "" && lp.Port > 0 {
			lanByAddr[fmt.Sprintf("http://%s:%d", lp.LANAddr, lp.Port)] = lp
		}
	}

	usedLAN := make(map[string]bool, len(lanPeers))
	out := make([]unifiedDropPeer, 0, len(saved)+len(lanPeers))

	for _, sp := range saved {
		primary := sp.PrimaryAddr()
		lan := strings.TrimSpace(sp.LANAddr)
		tc := config.NormalizeDropAddr(sp.TailcatAddr)
		if lan == "" && (strings.HasPrefix(primary, "http://") || strings.HasPrefix(primary, "https://")) {
			lan = primary
		}
		if tc == "" && strings.HasPrefix(primary, "tailcat://") {
			tc = primary
		}
		item := unifiedDropPeer{
			Key:         primary,
			Name:        sp.Name,
			Addr:        primary,
			LANAddr:     lan,
			TailcatAddr: tc,
			PairToken:   strings.TrimSpace(sp.PairToken),
			IsSaved:     true,
			IsLAN:       lan != "",
			IsTailcat:   tc != "",
		}
		if st, ok := statusMap[primary]; ok && st.Checked {
			item.Checked = true
			item.Online = st.Online && !st.Unpaired
			item.Unpaired = st.Unpaired
			item.RouteKind = st.RouteKind
			item.ConnSummary = st.ConnSummary
			item.LatencyMs = st.Latency.Milliseconds()
		}
		if lan != "" {
			if lp, ok := lanByAddr[lan]; ok {
				usedLAN[lp.NodeKey] = true
				item.NodeKey = lp.NodeKey
				if !item.Unpaired && !item.Checked {
					item.Online = true
					item.Checked = true
					item.RouteKind = "lan"
				}
			}
		} else if lp, ok := lanByAddr[primary]; ok {
			usedLAN[lp.NodeKey] = true
			item.NodeKey = lp.NodeKey
			if !item.Unpaired && !item.Checked {
				item.Online = true
				item.Checked = true
				item.RouteKind = "lan"
			}
		}
		out = append(out, item)
	}

	for _, lp := range lanPeers {
		if usedLAN[lp.NodeKey] || lp.LANAddr == "" || lp.Port <= 0 {
			continue
		}
		addr := fmt.Sprintf("http://%s:%d", lp.LANAddr, lp.Port)
		out = append(out, unifiedDropPeer{
			Key:     lp.NodeKey,
			Name:    lp.DeviceName,
			Addr:    addr,
			NodeKey: lp.NodeKey,
			IsLAN:   true,
			Online:  true,
			Checked: true,
		})
	}

	rank := func(p unifiedDropPeer) int {
		if p.Online {
			return 0
		}
		if !p.Checked {
			return 1
		}
		return 2
	}
	slices.SortFunc(out, func(x, y unifiedDropPeer) int {
		if r := cmp.Compare(rank(x), rank(y)); r != 0 {
			return r
		}
		if c := cmp.Compare(strings.ToLower(x.Name), strings.ToLower(y.Name)); c != 0 {
			return c
		}
		return cmp.Compare(x.Key, y.Key)
	})
	return out
}

func (a *agsyncApp) unifiedDropPeers() []unifiedDropPeer {
	return buildUnifiedDropPeers(a.savedPeers.Get(), a.peers.Get(), a.peerStatus.Get())
}

func (a *agsyncApp) unifiedDropPeersPeek() []unifiedDropPeer {
	return buildUnifiedDropPeers(a.savedPeers.Peek(), a.peers.Peek(), a.peerStatus.Peek())
}

func (a *agsyncApp) selectedOnlineTargets() []unifiedDropPeer {
	sel := a.selectedTargets.Get()
	all := a.unifiedDropPeers()
	out := make([]unifiedDropPeer, 0, len(sel))
	for _, p := range all {
		if p.Online && sel[p.Addr] {
			out = append(out, p)
		}
	}
	return out
}

func (a *agsyncApp) selectedOnlineTargetsPeek() []unifiedDropPeer {
	sel := a.selectedTargets.Peek()
	all := a.unifiedDropPeersPeek()
	out := make([]unifiedDropPeer, 0, len(sel))
	for _, p := range all {
		if p.Online && sel[p.Addr] {
			out = append(out, p)
		}
	}
	return out
}

func (a *agsyncApp) onlineDropPeerCount() int {
	n := 0
	for _, p := range a.unifiedDropPeers() {
		if p.Online {
			n++
		}
	}
	return n
}

func (a *agsyncApp) refreshDropPeers() {
	if a.dropScanning.Peek() {
		return
	}
	a.dropScanning.Set(true)
	savedSnap := append([]config.SavedPeer(nil), a.savedPeers.Peek()...)
	cfgCopy := *a.cfg
	selfPeer := drop.PeerInfo{
		DeviceName: cfgCopy.DeviceName,
		NodeKey:    a.nodeKey,
		Port:       a.activeDropPort.Peek(),
	}
	sendingNow := a.dropSending.Peek()

	a.bgWG.Add(1)
	go func() {
		defer a.bgWG.Done()
		var (
			wg       sync.WaitGroup
			mu       sync.Mutex
			lanFound []drop.PeerInfo
			lanErr   error
			probed   = make(map[string]peerPresence, len(savedSnap))
		)

		// 1. Short on-demand LAN multicast scan burst (2.5s), then socket closes.
		if cfgCopy.Drop.EnableLAN {
			wg.Add(1)
			go func() {
				defer wg.Done()
				peers, err := a.scanLANFn(a.bgCtx, selfPeer, cfgCopy.Drop.MulticastAddr, 2500*time.Millisecond)
				mu.Lock()
				lanFound = peers
				lanErr = err
				mu.Unlock()
			}()
		}

		// 2. Verify saved peers using Strategy B smart routing (LAN fast-path -> Tailcat fallback)
		// plus mutual pairing check when PairToken is present.
		selfAnn := a.selfDropAnnounce()
		var updatedPeers []config.SavedPeer
		checkSaved := func(sp config.SavedPeer) {
			primary := sp.PrimaryAddr()
			lan := strings.TrimSpace(sp.LANAddr)
			tc := config.NormalizeDropAddr(sp.TailcatAddr)
			if lan == "" && (strings.HasPrefix(primary, "http://") || strings.HasPrefix(primary, "https://")) {
				lan = primary
			}
			if tc == "" && strings.HasPrefix(primary, "tailcat://") {
				tc = primary
			}
			if sp.PairToken != "" || (lan != "" && tc != "") {
				out := a.verifyPeerFn(a.bgCtx, cfgCopy.Server.KeyFile, droptransport.PeerRoute{
					LANAddr:     lan,
					TailcatAddr: tc,
					PairToken:   sp.PairToken,
					DERPNodes:   sp.DERPNodes,
				}, selfAnn)
				mu.Lock()
				probed[primary] = peerPresence{
					Checked:     true,
					Online:      out.Status == droptransport.PeerStatusOnline,
					Unpaired:    out.Status == droptransport.PeerStatusUnpaired,
					RouteKind:   out.RouteKind,
					ConnSummary: out.ConnSummary,
					Latency:     out.Latency,
				}
				if out.Status == droptransport.PeerStatusOnline {
					changed := false
					nextSP := sp
					if out.PeerName != "" && out.PeerName != sp.Name {
						nextSP.Name = out.PeerName
						changed = true
					}
					if out.PeerLANURL != "" && out.PeerLANURL != sp.LANAddr {
						nextSP.LANAddr = out.PeerLANURL
						changed = true
					}
					if out.PeerTailcatURL != "" && out.PeerTailcatURL != sp.TailcatAddr {
						nextSP.TailcatAddr = out.PeerTailcatURL
						nextSP.Addr = out.PeerTailcatURL
						changed = true
					}
					if incomingDERP := tunnel.EnabledDERPNodes(out.PeerDERPNodes); len(incomingDERP) > 0 && !slices.Equal(incomingDERP, sp.DERPNodes) {
						nextSP.DERPNodes = incomingDERP
						changed = true
					}
					if changed {
						updatedPeers = append(updatedPeers, nextSP)
					}
				}
				mu.Unlock()
				return
			}
			ok, lat := a.probePeerFn(a.bgCtx, &cfgCopy, primary)
			routeKind := "lan"
			connSummary := ""
			if strings.HasPrefix(primary, "tailcat://") {
				routeKind = "tailcat"
				if ok {
					connSummary = droptransport.ProbeTailcatConnSummary(a.bgCtx, cfgCopy.Server.KeyFile, primary)
				}
			} else if ok {
				connSummary = fmt.Sprintf("局域网直连 (%dms)", lat.Milliseconds())
			}
			mu.Lock()
			probed[primary] = peerPresence{Checked: true, Online: ok, RouteKind: routeKind, ConnSummary: connSummary, Latency: lat}
			mu.Unlock()
		}

		var tailcatPeers []config.SavedPeer
		for _, sp := range savedSnap {
			primary := sp.PrimaryAddr()
			hasTC := strings.TrimSpace(sp.TailcatAddr) != "" || strings.HasPrefix(primary, "tailcat://")
			if hasTC {
				tailcatPeers = append(tailcatPeers, sp)
				continue
			}
			wg.Add(1)
			go func(peer config.SavedPeer) {
				defer wg.Done()
				checkSaved(peer)
			}(sp)
		}

		// 3. Probe saved Tailcat peers sequentially so the primary client key never self-collides on DERP.
		if len(tailcatPeers) > 0 && !sendingNow {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for _, sp := range tailcatPeers {
					if a.bgCtx.Err() != nil {
						return
					}
					checkSaved(sp)
				}
			}()
		}

		wg.Wait()

		a.runOnMain(func() {
			a.dropScanning.Set(false)
			if cfgCopy.Drop.EnableLAN {
				a.peers.Set(lanFound)
			}
			for _, up := range updatedPeers {
				a.upsertSavedPeerOnMain(up, false)
			}
			if len(probed) > 0 {
				next := maps.Clone(a.peerStatus.Peek())
				if next == nil {
					next = make(map[string]peerPresence, len(probed))
				}
				for k, v := range probed {
					next[k] = v
				}
				a.peerStatus.Set(next)
			}
			a.pruneOfflineSelections()
			if len(a.selectedOnlineTargetsPeek()) == 0 {
				if online := a.unifiedDropPeersPeek(); len(online) > 0 && online[0].Online {
					a.selectedTargets.Set(map[string]bool{online[0].Addr: true})
				}
			}
			if lanErr != nil && !errors.Is(lanErr, context.Canceled) {
				a.appendLog("err", "LAN", "局域网扫描失败: "+lanErr.Error())
				return
			}
			onlineSaved := 0
			for _, st := range probed {
				if st.Online {
					onlineSaved++
				}
			}
			a.appendLog("info", "Drop", fmt.Sprintf("设备刷新完成：局域网 %d 台，常用设备在线 %d/%d", len(lanFound), onlineSaved, len(probed)))
		})
	}()
}

func (a *agsyncApp) resolveDropTarget() (urlStr string, label string) {
	if custom := config.NormalizeDropAddr(a.customTarget.Peek()); custom != "" {
		for _, sp := range a.savedPeers.Peek() {
			if sp.Addr == custom {
				return custom, sp.Name
			}
		}
		return custom, truncateMiddle(custom, 32)
	}
	selKey := a.selectedPeer.Peek()
	peers := a.peers.Peek()
	for _, p := range peers {
		if p.NodeKey == selKey && p.LANAddr != "" && p.Port > 0 {
			return fmt.Sprintf("http://%s:%d", p.LANAddr, p.Port), p.DeviceName
		}
	}
	if len(peers) > 0 && peers[0].LANAddr != "" && peers[0].Port > 0 {
		return fmt.Sprintf("http://%s:%d", peers[0].LANAddr, peers[0].Port), peers[0].DeviceName
	}
	return "", ""
}

func (a *agsyncApp) addDropPaths(paths []string) {
	if len(paths) == 0 {
		return
	}
	cur := append([]pendingDropItem(nil), a.dropQueue.Peek()...)
	seen := make(map[string]struct{}, len(cur))
	for _, it := range cur {
		seen[it.Path] = struct{}{}
	}
	added := 0
	for _, raw := range paths {
		clean := filepath.Clean(strings.TrimSpace(raw))
		if clean == "" || clean == "." {
			continue
		}
		if _, dup := seen[clean]; dup {
			continue
		}
		fi, err := os.Stat(clean)
		if err != nil {
			continue
		}
		seen[clean] = struct{}{}
		cur = append(cur, pendingDropItem{
			Path:  clean,
			Name:  filepath.Base(clean),
			IsDir: fi.IsDir(),
			Size:  fi.Size(),
		})
		added++
	}
	if added == 0 {
		return
	}
	a.dropQueue.Set(cur)
	a.dropSendMode.Set(0)
	a.toast(fmt.Sprintf("已添加 %d 项到待发送列表（共 %d 项）", added, len(cur)))
}

func (a *agsyncApp) removeDropQueueItem(path string) {
	cur := a.dropQueue.Peek()
	next := make([]pendingDropItem, 0, len(cur))
	for _, it := range cur {
		if it.Path != path {
			next = append(next, it)
		}
	}
	a.dropQueue.Set(next)
}

func (a *agsyncApp) clearDropQueue() {
	a.dropQueue.Set([]pendingDropItem{})
}

func (a *agsyncApp) pickDropItems(directory bool) {
	title := "添加要发送的文件（支持多选）"
	if directory {
		title = "添加要发送的文件夹"
	}
	a.openFileDialog(
		mygo.OpenDialogOptions{
			Title:     title,
			Directory: directory,
			Multiple:  true,
		},
		func(paths []string) {
			a.addDropPaths(paths)
		},
		func(err error) {
			a.appendLog("err", "Drop", "文件选择失败: "+err.Error())
			a.toastError("文件选择失败")
		},
	)
}

func (a *agsyncApp) sendDropQueue(explicitURL, explicitLabel string) {
	items := a.dropQueue.Peek()
	if len(items) == 0 {
		a.toastError("请先添加要发送的文件或文件夹")
		return
	}
	paths := make([]string, 0, len(items))
	for _, it := range items {
		paths = append(paths, it.Path)
	}
	if explicitURL != "" {
		a.sendPathsToTargets(paths, []unifiedDropPeer{{Addr: explicitURL, Name: explicitLabel, Online: true}})
		return
	}
	targets := a.selectedOnlineTargetsPeek()
	if len(targets) == 0 {
		// Backward-compatible fallback for explicit customTarget/selectedPeer if online.
		if u, lbl := a.resolveDropTarget(); u != "" {
			targets = []unifiedDropPeer{{Addr: u, Name: lbl, Online: true}}
		}
	}
	a.sendPathsToTargets(paths, targets)
}

func (a *agsyncApp) sendToPeer(p unifiedDropPeer) {
	if !p.Online {
		a.toastError(fmt.Sprintf("「%s」当前离线，无法发送", p.Name))
		return
	}
	if a.dropSendMode.Peek() == 1 {
		a.sendDropTextToTargets(a.dropTextInput.Peek(), []unifiedDropPeer{p})
		return
	}
	a.sendDropQueue(p.Addr, p.Name)
}

func (a *agsyncApp) togglePauseDropSend() {
	a.dropSendMu.Lock()
	pc := a.dropSendPause
	a.dropSendMu.Unlock()
	if pc == nil {
		return
	}
	if pc.IsPaused() {
		pc.Resume()
		a.dropSendPaused.Set(false)
		a.appendLog("info", "Drop", "已继续发送（断点续传）")
		a.toast("继续发送中…")
	} else {
		pc.Pause()
		a.dropSendPaused.Set(true)
		a.appendLog("info", "Drop", "已暂停发送（可随时续传）")
		a.toast("发送已暂停")
	}
}

func (a *agsyncApp) cancelDropSend() {
	a.dropSendMu.Lock()
	cancel := a.dropSendCancel
	pc := a.dropSendPause
	a.dropSendMu.Unlock()
	if pc != nil {
		pc.Resume()
	}
	if cancel != nil {
		cancel()
	}
}

type dropTargetResult struct {
	peer unifiedDropPeer
	err  error
}

// fanOutDropTargets executes fn across targets: LAN HTTP endpoints run in parallel,
// while Tailcat endpoints run sequentially so they never fight over the primary key on DERP.
func fanOutDropTargets(ctx context.Context, targets []unifiedDropPeer, fn func(t unifiedDropPeer) error) []dropTargetResult {
	var (
		mu      sync.Mutex
		results = make([]dropTargetResult, 0, len(targets))
		lanTgts []unifiedDropPeer
		tcTgts  []unifiedDropPeer
	)
	for _, t := range targets {
		if strings.HasPrefix(config.NormalizeDropAddr(t.Addr), "tailcat://") {
			tcTgts = append(tcTgts, t)
		} else {
			lanTgts = append(lanTgts, t)
		}
	}
	var wg sync.WaitGroup
	for _, t := range lanTgts {
		wg.Add(1)
		go func(tgt unifiedDropPeer) {
			defer wg.Done()
			err := fn(tgt)
			mu.Lock()
			results = append(results, dropTargetResult{peer: tgt, err: err})
			mu.Unlock()
		}(t)
	}
	if len(tcTgts) > 0 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for _, tgt := range tcTgts {
				if ctx.Err() != nil {
					mu.Lock()
					results = append(results, dropTargetResult{peer: tgt, err: ctx.Err()})
					mu.Unlock()
					continue
				}
				err := fn(tgt)
				mu.Lock()
				results = append(results, dropTargetResult{peer: tgt, err: err})
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	return results
}

func (a *agsyncApp) resolveTargetsOrFallback(explicitURL, explicitLabel string) []unifiedDropPeer {
	if explicitURL != "" {
		return []unifiedDropPeer{{Addr: explicitURL, Name: explicitLabel, Online: true}}
	}
	targets := a.selectedOnlineTargetsPeek()
	if len(targets) == 0 {
		if u, lbl := a.resolveDropTarget(); u != "" {
			targets = []unifiedDropPeer{{Addr: u, Name: lbl, Online: true}}
		}
	}
	return targets
}

func (a *agsyncApp) sendPaths(paths []string, explicitURL, explicitLabel string) {
	a.sendPathsToTargets(paths, a.resolveTargetsOrFallback(explicitURL, explicitLabel))
}

func (a *agsyncApp) sendPathsToTargets(paths []string, targets []unifiedDropPeer) {
	if len(paths) == 0 {
		return
	}
	if len(targets) == 0 {
		a.appendLog("err", "Drop", "未选择在线设备：请先在下方勾选至少 1 台在线设备")
		a.toastError("请先勾选至少 1 台在线设备")
		return
	}
	if a.dropSending.Peek() {
		a.toast("已有快传任务正在进行")
		return
	}

	sendCtx, sendCancel := context.WithCancel(a.bgCtx)
	pauseCtrl := drop.NewPauseController()
	a.dropSendMu.Lock()
	a.dropSendPause = pauseCtrl
	a.dropSendCancel = sendCancel
	a.dropSendMu.Unlock()

	targetNames := make([]string, 0, len(targets))
	for _, t := range targets {
		targetNames = append(targetNames, t.Name)
	}
	summaryTarget := strings.Join(targetNames, "、")

	a.dropSending.Set(true)
	a.dropSendPaused.Set(false)
	a.dropSendProg.Set(drop.TransferProgress{
		Direction: "send",
		PeerName:  summaryTarget,
		FileCount: len(paths),
	})
	a.appendLog("info", "Drop", fmt.Sprintf("正在发送 %d 项到 %d 台设备（%s）…", len(paths), len(targets), summaryTarget))

	cfgCopy := *a.cfg
	pathsCopy := append([]string(nil), paths...)
	targetsCopy := append([]unifiedDropPeer(nil), targets...)

	a.bgWG.Add(1)
	go func() {
		defer a.bgWG.Done()
		defer func() {
			sendCancel()
			a.dropSendMu.Lock()
			a.dropSendPause = nil
			a.dropSendCancel = nil
			a.dropSendMu.Unlock()
		}()

		totalTargets := len(targetsCopy)
		selfAnn := a.selfDropAnnounce()
		var completedTargets atomic.Int32
		results := fanOutDropTargets(sendCtx, targetsCopy, func(t unifiedDropPeer) error {
			peerLabel := t.Name
			if totalTargets > 1 {
				curIdx := int(completedTargets.Load()) + 1
				peerLabel = fmt.Sprintf("[%d/%d] %s", min(curIdx, totalTargets), totalTargets, t.Name)
			}
			progressFn := func(p drop.TransferProgress) {
				p.PeerName = peerLabel
				a.runOnMain(func() {
					a.dropSendProg.Set(p)
					a.dropSendPaused.Set(p.Paused)
				})
			}
			var err error
			if t.PairToken != "" || (t.LANAddr != "" && t.TailcatAddr != "") {
				targetKey := t.Addr
				err = droptransport.SendFiles(sendCtx, droptransport.SendFilesOptions{
					KeyFile:     cfgCopy.Server.KeyFile,
					DeviceName:  cfgCopy.DeviceName,
					TargetURL:   t.Addr,
					LANAddr:     t.LANAddr,
					TailcatAddr: t.TailcatAddr,
					PairToken:   t.PairToken,
					Self:        selfAnn,
					PeerName:    peerLabel,
					Paths:       pathsCopy,
					Pause:       pauseCtrl,
					OnProgress:  progressFn,
					OnRouteResolved: func(out droptransport.PeerCheckOutcome) {
						a.runOnMain(func() {
							a.applyPeerCheckOutcome(targetKey, out)
						})
					},
				})
			} else {
				err = a.sendDropFn(sendCtx, &cfgCopy, t.Addr, peerLabel, pathsCopy, pauseCtrl, progressFn)
			}
			completedTargets.Add(1)
			return err
		})

		a.runOnMain(func() {
			a.dropSending.Set(false)
			a.dropSendPaused.Set(false)

			nowStr := time.Now().Format("15:04:05")
			title := filepath.Base(pathsCopy[0])
			if len(pathsCopy) > 1 {
				title = fmt.Sprintf("%s 等 %d 项", title, len(pathsCopy))
			}

			succeeded := 0
			canceled := false
			var failMsgs []string
			for _, r := range results {
				if r.err == nil {
					succeeded++
					a.appendDropHistory(dropHistoryItem{
						Time:      nowStr,
						Direction: "out",
						Kind:      "file",
						Peer:      r.peer.Name,
						Title:     title,
						Path:      pathsCopy[0],
					})
					a.appendLog("ok", "Drop", fmt.Sprintf("已发送 %d 项到 %s", len(pathsCopy), r.peer.Name))
				} else if errors.Is(r.err, drop.ErrUnpaired) {
					a.markPeerUnpaired(r.peer.Addr)
					failMsgs = append(failMsgs, fmt.Sprintf("%s: 对方已移除配对，请重新扫码", r.peer.Name))
					a.appendLog("err", "Drop", fmt.Sprintf("「%s」已移除配对，需要重新扫码配对", r.peer.Name))
				} else if errors.Is(r.err, context.Canceled) {
					canceled = true
				} else {
					failMsgs = append(failMsgs, fmt.Sprintf("%s: %v", r.peer.Name, r.err))
					a.appendLog("err", "Drop", fmt.Sprintf("发送到 %s 失败: %v", r.peer.Name, r.err))
				}
			}

			if canceled && succeeded == 0 {
				a.dropSendProg.Set(drop.TransferProgress{})
				a.appendLog("info", "Drop", "已取消发送到 "+summaryTarget)
				a.toast("已取消发送")
				return
			}

			if len(failMsgs) == 0 && succeeded == totalTargets {
				sentSet := make(map[string]struct{}, len(pathsCopy))
				for _, sp := range pathsCopy {
					sentSet[filepath.Clean(sp)] = struct{}{}
				}
				rem := make([]pendingDropItem, 0, len(a.dropQueue.Peek()))
				for _, it := range a.dropQueue.Peek() {
					if _, ok := sentSet[filepath.Clean(it.Path)]; !ok {
						rem = append(rem, it)
					}
				}
				a.dropQueue.Set(rem)
				if totalTargets > 1 {
					a.toast(fmt.Sprintf("已发送至全部 %d 台设备", totalTargets))
				} else {
					a.toast("已发送至 " + summaryTarget)
				}
				return
			}
			a.toastError(fmt.Sprintf("发送完成 %d/%d 台，失败: %s", succeeded, totalTargets, strings.Join(failMsgs, "; ")))
		})
	}()
}

func (a *agsyncApp) markPeerUnpaired(addr string) {
	next := maps.Clone(a.peerStatus.Peek())
	if next == nil {
		next = make(map[string]peerPresence, 1)
	}
	next[addr] = peerPresence{Checked: true, Online: false, Unpaired: true}
	a.peerStatus.Set(next)
	a.pruneOfflineSelections()
}

func (a *agsyncApp) applyPeerCheckOutcome(primary string, out droptransport.PeerCheckOutcome) {
	if primary == "" {
		return
	}
	next := maps.Clone(a.peerStatus.Peek())
	if next == nil {
		next = make(map[string]peerPresence, 1)
	}
	next[primary] = peerPresence{
		Checked:     true,
		Online:      out.Status == droptransport.PeerStatusOnline,
		Unpaired:    out.Status == droptransport.PeerStatusUnpaired,
		RouteKind:   out.RouteKind,
		ConnSummary: out.ConnSummary,
		Latency:     out.Latency,
	}
	a.peerStatus.Set(next)
}

func (a *agsyncApp) appendDropHistory(item dropHistoryItem) {
	if item.Time == "" {
		item.Time = time.Now().Format("15:04:05")
	}
	if len(item.Text) > maxHistoryTextBytes {
		item.Text = item.Text[:maxHistoryTextBytes]
	}
	item.ID = a.nextHistoryID
	a.nextHistoryID++
	cur := append([]dropHistoryItem(nil), a.dropHistory.Peek()...)
	cur = append([]dropHistoryItem{item}, cur...)
	if len(cur) > maxReceivedEntries {
		cur = cur[:maxReceivedEntries]
	}
	a.dropHistory.Set(cur)
}

func (a *agsyncApp) clearDropHistory() {
	a.dropHistory.Set([]dropHistoryItem{})
	a.receivedFiles.Set([]receivedItem{})
	a.toast("已清空传输历史")
}

func (a *agsyncApp) pasteClipboardToDropText() {
	txt := a.readClipboard()
	if strings.TrimSpace(txt) == "" {
		a.toast("剪贴板暂无文本")
		return
	}
	a.dropTextInput.Set(txt)
}

func (a *agsyncApp) copyDropText(txt string) {
	if txt == "" {
		return
	}
	a.writeClipboard(txt)
	a.toast("已复制到剪贴板")
}

func (a *agsyncApp) sendDropText(text, explicitURL, explicitLabel string) {
	a.sendDropTextToTargets(text, a.resolveTargetsOrFallback(explicitURL, explicitLabel))
}

func (a *agsyncApp) sendDropTextToTargets(text string, targets []unifiedDropPeer) {
	if strings.TrimSpace(text) == "" {
		a.toastError("请输入要发送的文本内容")
		return
	}
	if len(targets) == 0 {
		a.appendLog("err", "Drop", "未选择在线设备：请先在下方勾选至少 1 台在线设备")
		a.toastError("请先勾选至少 1 台在线设备")
		return
	}
	if a.dropSending.Peek() {
		a.toast("已有快传任务正在进行")
		return
	}

	names := make([]string, 0, len(targets))
	for _, t := range targets {
		names = append(names, t.Name)
	}
	summary := strings.Join(names, "、")

	a.dropSending.Set(true)
	a.appendLog("info", "Drop", fmt.Sprintf("正在发送文本到 %d 台设备（%s）…", len(targets), summary))
	cfgCopy := *a.cfg
	textCopy := text
	targetsCopy := append([]unifiedDropPeer(nil), targets...)

	selfAnn := a.selfDropAnnounce()
	a.bgWG.Add(1)
	go func() {
		defer a.bgWG.Done()
		results := fanOutDropTargets(a.bgCtx, targetsCopy, func(tgt unifiedDropPeer) error {
			if tgt.PairToken != "" || (tgt.LANAddr != "" && tgt.TailcatAddr != "") {
				targetKey := tgt.Addr
				return droptransport.SendTextWithRoute(a.bgCtx, droptransport.SendTextOptions{
					KeyFile:     cfgCopy.Server.KeyFile,
					DeviceName:  cfgCopy.DeviceName,
					TargetURL:   tgt.Addr,
					LANAddr:     tgt.LANAddr,
					TailcatAddr: tgt.TailcatAddr,
					PairToken:   tgt.PairToken,
					Self:        selfAnn,
					Text:        textCopy,
					OnRouteResolved: func(out droptransport.PeerCheckOutcome) {
						a.runOnMain(func() {
							a.applyPeerCheckOutcome(targetKey, out)
						})
					},
				})
			}
			return a.sendDropTextFn(a.bgCtx, &cfgCopy, tgt.Addr, textCopy)
		})

		a.runOnMain(func() {
			a.dropSending.Set(false)
			nowStr := time.Now().Format("15:04:05")
			prev := previewText(textCopy, 64)
			succeeded := 0
			var failMsgs []string
			for _, r := range results {
				if r.err == nil {
					succeeded++
					a.appendDropHistory(dropHistoryItem{
						Time:      nowStr,
						Direction: "out",
						Kind:      "text",
						Peer:      r.peer.Name,
						Title:     prev,
						Text:      textCopy,
					})
					a.appendLog("ok", "Drop", fmt.Sprintf("已发送文本到 %s", r.peer.Name))
				} else if errors.Is(r.err, drop.ErrUnpaired) {
					a.markPeerUnpaired(r.peer.Addr)
					failMsgs = append(failMsgs, fmt.Sprintf("%s: 对方已移除配对，请重新扫码", r.peer.Name))
					a.appendLog("err", "Drop", fmt.Sprintf("「%s」已移除配对，需要重新扫码配对", r.peer.Name))
				} else {
					failMsgs = append(failMsgs, fmt.Sprintf("%s: %v", r.peer.Name, r.err))
					a.appendLog("err", "Drop", fmt.Sprintf("发送文本到 %s 失败: %v", r.peer.Name, r.err))
				}
			}
			if len(failMsgs) == 0 {
				a.dropTextInput.Set("")
				if len(targetsCopy) > 1 {
					a.toast(fmt.Sprintf("文本已发送至全部 %d 台设备", len(targetsCopy)))
				} else {
					a.toast("文本已发送至 " + summary)
				}
				return
			}
			a.toastError(fmt.Sprintf("文本发送 %d/%d 成功，失败: %s", succeeded, len(targetsCopy), strings.Join(failMsgs, "; ")))
		})
	}()
}

// --- Settings ---

func (a *agsyncApp) resetSettingsForm() {
	a.setDeviceName.Set(a.cfg.DeviceName)
	a.setRemotePeer.Set(a.cfg.Server.RemotePeer)
	a.setDataDir.Set(a.cfg.Server.DataDir)
	a.setSSHUser.Set(a.cfg.Server.SSHUser)
	a.setSSHKeyFile.Set(a.cfg.Server.SSHKeyFile)
	a.setDebounceMs.Set(strconv.Itoa(a.cfg.Drive.DebounceMs))
	a.setPollSec.Set(strconv.Itoa(a.cfg.Drive.PollIntervalSec))
	a.setTransfers.Set(strconv.Itoa(a.cfg.Drive.Transfers))
	a.setMultiThread.Set(strconv.Itoa(a.cfg.Drive.MultiThreadStreams))
	a.setEnableLAN.Set(a.cfg.Drop.EnableLAN)
	a.setEnableTailcat.Set(a.cfg.Drop.EnableTailcat)
	a.setDropPort.Set(strconv.Itoa(a.cfg.Drop.Port))
	a.setReceiveDir.Set(a.cfg.Drop.ReceiveDir)
	a.setAutoAccept.Set(a.cfg.Drop.AutoAccept)
	a.setUseCustomDERP.Set(a.cfg.Server.EffectiveUseCustomDERP())
	a.setDERPFallbackPublic.Set(a.cfg.Server.DERPFallbackPublic)
	a.setDERPNodes.Set(append([]drop.DERPNode(nil), a.cfg.Server.CustomDERPNodes...))
}

func (a *agsyncApp) addCustomDERPNode() {
	host := strings.TrimSpace(a.derpFormHost.Peek())
	if host == "" {
		a.toastError("请输入 DERP 服务器主机名或 IP")
		return
	}
	port, err := strconv.Atoi(strings.TrimSpace(a.derpFormPort.Peek()))
	if err != nil || port <= 0 || port > 65535 {
		port = 443
	}
	stunPort, err := strconv.Atoi(strings.TrimSpace(a.derpFormSTUN.Peek()))
	if err != nil || stunPort < -1 || stunPort > 65535 {
		stunPort = 3478
	}
	node, ok := tunnel.NormalizeDERPNode(drop.DERPNode{
		Name:             strings.TrimSpace(a.derpFormName.Peek()),
		Host:             host,
		DERPPort:         port,
		STUNPort:         stunPort,
		InsecureForTests: a.derpFormInsecure.Peek(),
	})
	if !ok {
		a.toastError("DERP 主机地址无效")
		return
	}
	cur := append([]drop.DERPNode(nil), a.setDERPNodes.Peek()...)
	key := tunnel.DERPNodeKey(node)
	replaced := false
	for i := range cur {
		if tunnel.DERPNodeKey(cur[i]) == key {
			cur[i] = node
			replaced = true
			break
		}
	}
	if !replaced {
		cur = append(cur, node)
	}
	a.setDERPNodes.Set(cur)
	a.derpFormName.Set("")
	a.derpFormHost.Set("")
	a.derpFormPort.Set("443")
	a.derpFormSTUN.Set("3478")
	a.derpFormInsecure.Set(false)
	a.toast("已添加自建 DERP 节点，点击「保存配置」生效")
}

func (a *agsyncApp) toggleCustomDERPNode(idx int) {
	cur := append([]drop.DERPNode(nil), a.setDERPNodes.Peek()...)
	if idx < 0 || idx >= len(cur) {
		return
	}
	cur[idx].Disabled = !cur[idx].Disabled
	a.setDERPNodes.Set(cur)
}

func (a *agsyncApp) removeCustomDERPNode(idx int) {
	cur := append([]drop.DERPNode(nil), a.setDERPNodes.Peek()...)
	if idx < 0 || idx >= len(cur) {
		return
	}
	cur = append(cur[:idx], cur[idx+1:]...)
	a.setDERPNodes.Set(cur)
}

func (a *agsyncApp) probeAllCustomDERPNodes() {
	nodes := append([]drop.DERPNode(nil), a.setDERPNodes.Peek()...)
	if len(nodes) == 0 {
		a.toast("请先添加至少一台自建 DERP 节点")
		return
	}
	if a.setDERPProbing.Peek() {
		return
	}
	a.setDERPProbing.Set(true)
	a.bgWG.Add(1)
	go func() {
		defer a.bgWG.Done()
		results := tunnel.ProbeDERPNodes(a.bgCtx, nodes)
		resMap := make(map[string]tunnel.DERPProbeResult, len(results))
		okCount := 0
		for i, r := range results {
			resMap[tunnel.DERPNodeKey(nodes[i])] = r
			if r.OK {
				okCount++
			}
		}
		a.runOnMain(func() {
			a.setDERPProbeResults.Set(resMap)
			a.setDERPProbing.Set(false)
			a.toast(fmt.Sprintf("DERP 测速完成：%d/%d 台可用", okCount, len(nodes)))
		})
	}()
}

func (a *agsyncApp) saveSettingsForm() {
	debounce, err := strconv.Atoi(strings.TrimSpace(a.setDebounceMs.Peek()))
	if err != nil || debounce < 100 {
		a.toastError("防抖毫秒数必须为 ≥ 100 的整数")
		return
	}
	pollSec, err := strconv.Atoi(strings.TrimSpace(a.setPollSec.Peek()))
	if err != nil || pollSec < 5 {
		a.toastError("远端轮询秒数必须为 ≥ 5 的整数")
		return
	}
	transfers, err := strconv.Atoi(strings.TrimSpace(a.setTransfers.Peek()))
	if err != nil || transfers < 1 || transfers > 64 {
		a.toastError("并发文件数必须在 1–64 之间")
		return
	}
	mtStreams, err := strconv.Atoi(strings.TrimSpace(a.setMultiThread.Peek()))
	if err != nil || mtStreams < 1 || mtStreams > 16 {
		a.toastError("大文件多线程数必须在 1–16 之间")
		return
	}
	dropPort, err := strconv.Atoi(strings.TrimSpace(a.setDropPort.Peek()))
	if err != nil || dropPort <= 0 || dropPort > 65535 {
		a.toastError("快传端口必须在 1–65535 之间")
		return
	}

	oldPort := a.cfg.Drop.Port
	oldRecvDir := a.cfg.Drop.ReceiveDir
	oldUseCustomDERP := a.cfg.Server.EffectiveUseCustomDERP()
	oldDERPFallback := a.cfg.Server.DERPFallbackPublic
	oldDERPNodes := append([]drop.DERPNode(nil), a.cfg.Server.CustomDERPNodes...)

	devName := strings.TrimSpace(a.setDeviceName.Peek())
	if devName == "" {
		devName = a.cfg.DeviceName
	}
	a.cfg.DeviceName = devName
	a.cfg.Server.RemotePeer = strings.TrimSpace(a.setRemotePeer.Peek())
	a.cfg.Server.DataDir = strings.TrimSpace(a.setDataDir.Peek())
	a.cfg.Server.SSHUser = strings.TrimSpace(a.setSSHUser.Peek())
	a.cfg.Server.SSHKeyFile = strings.TrimSpace(a.setSSHKeyFile.Peek())
	a.cfg.Drive.DebounceMs = debounce
	a.cfg.Drive.PollIntervalSec = pollSec
	a.cfg.Drive.Transfers = transfers
	a.cfg.Drive.Checkers = max(transfers*2, config.DefaultCheckers)
	a.cfg.Drive.MultiThreadStreams = mtStreams
	a.cfg.Drop.EnableLAN = a.setEnableLAN.Peek()
	a.cfg.Drop.EnableTailcat = a.setEnableTailcat.Peek()
	a.cfg.Drop.Port = dropPort
	a.cfg.Drop.ReceiveDir = strings.TrimSpace(a.setReceiveDir.Peek())
	a.cfg.Drop.AutoAccept = a.setAutoAccept.Peek()
	a.cfg.Server.UseCustomDERP = a.setUseCustomDERP.Peek()
	a.cfg.Server.DERPFallbackPublic = a.setDERPFallbackPublic.Peek()
	a.cfg.Server.CustomDERPNodes = append([]drop.DERPNode(nil), a.setDERPNodes.Peek()...)

	a.activeDropPort.Set(a.cfg.Drop.Port)
	a.activeReceiveDir.Set(a.cfg.Drop.ReceiveDir)
	a.autoAcceptAtomic.Store(a.cfg.Drop.AutoAccept)
	a.dropAutoAccept.Set(a.cfg.Drop.AutoAccept)

	if err := a.saveConfig(a.cfgPath, a.cfg); err != nil {
		a.appendLog("err", "Settings", "保存配置失败: "+err.Error())
		a.toastError("保存失败: " + err.Error())
		return
	}
	a.appendLog("ok", "Settings", fmt.Sprintf("配置已保存（并发 %d 文件 / %d 线程）", transfers, mtStreams))
	a.toast("偏好设置已保存")

	derpChanged := oldUseCustomDERP != a.cfg.Server.EffectiveUseCustomDERP() ||
		oldDERPFallback != a.cfg.Server.DERPFallbackPublic ||
		!slices.Equal(oldDERPNodes, a.cfg.Server.CustomDERPNodes)

	wasLan := a.isDropServerRunning()
	wasTC := a.isTailcatDropRunning()
	if oldRecvDir != a.cfg.Drop.ReceiveDir && (wasLan || wasTC) {
		a.stopDropServer()
		a.stopTailcatDropServer()
		if wasLan {
			a.startDropServer()
		}
		if wasTC {
			a.startTailcatDropServer()
		}
	} else if derpChanged && wasTC {
		a.stopTailcatDropServer()
		a.startTailcatDropServer()
	} else if wasLan && oldPort != a.cfg.Drop.Port {
		a.stopDropServer()
		a.startDropServer()
	}
}

func (a *agsyncApp) copyNodeKey() {
	a.writeClipboard(a.nodeKey)
	a.appendLog("info", "Settings", "已复制本机 Node Public Key")
	a.toast("已复制节点公钥")
}

func maskSecret(k string) string {
	k = strings.TrimSpace(k)
	if k == "" {
		return ""
	}
	if len(k) <= 18 {
		return "••••••••"
	}
	return k[:15] + "…" + k[len(k)-6:]
}

func (a *agsyncApp) mcpCommandPath() string {
	if exe, err := os.Executable(); err == nil && exe != "" {
		return exe
	}
	return "drift"
}

func (a *agsyncApp) ensureMCPKey() (string, bool) {
	if k := strings.TrimSpace(a.cfg.MCP.APIKey); k != "" {
		return k, true
	}
	k, err := config.GenerateMCPKey()
	if err != nil {
		a.toastError("生成 MCP 密钥失败: " + err.Error())
		return "", false
	}
	a.cfg.MCP.APIKey = k
	if err := a.saveConfig(a.cfgPath, a.cfg); err != nil {
		a.toastError("保存 MCP 密钥失败: " + err.Error())
		return "", false
	}
	a.mcpKeyMasked.Set(maskSecret(k))
	a.appendLog("ok", "MCP", "已自动生成并保存 MCP 访问密钥")
	return k, true
}

func (a *agsyncApp) rotateMCPKey() {
	k, err := config.GenerateMCPKey()
	if err != nil {
		a.toastError("重置 MCP 密钥失败: " + err.Error())
		return
	}
	a.cfg.MCP.APIKey = k
	if err := a.saveConfig(a.cfgPath, a.cfg); err != nil {
		a.toastError("保存 MCP 密钥失败: " + err.Error())
		return
	}
	a.mcpKeyMasked.Set(maskSecret(k))
	a.appendLog("ok", "MCP", "已重置 MCP 访问密钥（旧密钥立即失效）")
	a.toast("已重置 MCP 密钥，请同步更新 AI 客户端配置")
}

func (a *agsyncApp) copyMCPKey() {
	k, ok := a.ensureMCPKey()
	if !ok {
		return
	}
	a.writeClipboard(k)
	a.appendLog("info", "MCP", "已复制 MCP 访问密钥")
	a.toast("已复制 MCP 密钥")
}

func (a *agsyncApp) copyMCPConfig() {
	k, ok := a.ensureMCPKey()
	if !ok {
		return
	}
	snippet := mcpserver.ConfigSnippetJSON(a.mcpCommandPath(), k)
	a.writeClipboard(snippet)
	a.appendLog("info", "MCP", "已复制含密钥的 MCP 配置 JSON（支持 Antigravity / Claude / Cursor）")
	a.toast("已复制 MCP 配置 JSON（含密钥）")
}

func (a *agsyncApp) copyAllLogs() {
	entries := a.logs.Peek()
	var sb strings.Builder
	for _, e := range entries {
		fmt.Fprintf(&sb, "[%s] [%s] [%s] %s\n", e.Time, strings.ToUpper(e.Level), e.Source, e.Text)
	}
	a.writeClipboard(sb.String())
	a.toast("已复制全部日志")
}

func (a *agsyncApp) startBackgroundServices() {
	// Automatically start the Sync Drive daemon whenever active (unpaused) Drive projects exist.
	a.reconcileDriveDaemon()
	// On-demand LocalSend-style discovery: no permanent background UDP polling loop.
	// Auto-start Tailcat P2P receiver only if explicitly enabled in Settings.
	if a.cfg.Drop.EnableTailcat {
		a.startTailcatDropServer()
	}
}

func (a *agsyncApp) shutdownAll() {
	a.cancelDropSend()
	a.syncMu.Lock()
	for name, cancel := range a.syncCancels {
		a.syncPausedReq[name] = false
		cancel()
		delete(a.syncCancels, name)
	}
	a.syncMu.Unlock()
	a.stopDriveDaemon()
	a.stopDropServer()
	a.stopTailcatDropServer()
	a.bgCancel()
	a.daemonWG.Wait()
	a.dropLanWG.Wait()
	a.tcDropWG.Wait()
	a.bgWG.Wait()
	remote.ClosePool()
}

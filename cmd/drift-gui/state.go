package main

import (
	"context"
	"fmt"
	"maps"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/drift/drift/internal/config"
	"github.com/drift/drift/internal/drop"
	"github.com/drift/drift/internal/dropengine"
	"github.com/drift/drift/internal/droptransport"
	"github.com/drift/drift/internal/remote"
	"github.com/drift/drift/internal/tunnel"
	"github.com/egoist/mygo"
	"github.com/egoist/mygo/ui"
)

const (
	pageOverview = "overview"
	pageProjects = "projects"
	pageDrop     = "drop"
	pageBackups  = "backups"
	pageLogs     = "logs"
	pageSettings = "settings"

	maxLogEntries       = 200
	maxReceivedEntries  = 30
	maxHistoryTextBytes = 128 * 1024
)

type driveWorker struct {
	sig       string
	cancel    context.CancelFunc
	lanNotify chan struct{}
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

type backupRunState struct {
	Busy        bool
	Paused      bool
	ConnSummary string
	Message     string
	IsError     bool
	UpdatedAt   string
	Prog        drop.TransferProgress
	LastSummary *remote.BackupRunSummary
}

func backupCardKey(b config.BackupTaskConfig) string {
	return fmt.Sprintf("%s|%s|%s|%s|%d|%t|%s",
		b.Name, b.LocalPath, b.Target, b.ConflictMode, b.MaxVersions, b.IgnoreGit, strings.Join(b.ExtraIgnores, ","))
}

type pendingDropItem struct {
	Path     string
	Name     string
	IsDir    bool
	IsBundle bool
	Size     int64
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
	DERPNodes   []drop.DERPNode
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

type driftApp struct {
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
	activeBackupDir  *ui.Signal[string]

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
	deleteConfirmOpen       *ui.Signal[bool]
	pendingDeleteName       *ui.Signal[string]
	backupDeleteConfirmOpen *ui.Signal[bool]
	pendingDeleteBackupName *ui.Signal[string]
	forceConfirmOpen        *ui.Signal[bool]
	pendingForceName        *ui.Signal[string]
	syncConflictOpen        *ui.Signal[bool]
	syncConflictProj        *ui.Signal[string]
	syncConflictAction      *ui.Signal[string] // "push" or "pull"
	syncConflictMsg         *ui.Signal[string]

	// Standalone incremental backups state
	backups                *ui.Signal[[]config.BackupTaskConfig]
	incomingBackups        *ui.Signal[[]drop.LocalIncomingBackup]
	backupViewTab          *ui.Signal[int] // 0: All, 1: Outgoing, 2: Incoming
	backupRecvProg         *ui.Signal[drop.TransferProgress]
	backupStates           *ui.Signal[map[string]backupRunState]
	backupModalOpen        *ui.Signal[bool]
	backupEditingName      string
	bfName                 *ui.Signal[string]
	bfLocalPath            *ui.Signal[string]
	bfTarget               *ui.Signal[string]
	bfConflictIdx          *ui.Signal[int] // 0: keep_versions, 1: overwrite, 2: skip
	bfMaxVersions          *ui.Signal[string]
	bfIgnoreGit            *ui.Signal[bool]
	bfExtraIgnores         *ui.Signal[string]
	bfError                *ui.Signal[string]
	backupVersionsOpen     *ui.Signal[bool]
	bvIsLocal              *ui.Signal[bool]
	bvTaskName             *ui.Signal[string]
	bvTarget               *ui.Signal[string]
	bvLoading              *ui.Signal[bool]
	bvError                *ui.Signal[string]
	bvVersions             *ui.Signal[[]drop.BackupVersionEntry]
	bvTotalBytes           *ui.Signal[int64]
	bvKeepLast             *ui.Signal[string]
	bvPruneBusy            *ui.Signal[bool]
	incomingDelOpen        *ui.Signal[bool]
	pendingDeleteIncBackup *ui.Signal[string]

	// Drop workbench state
	dropUnifiedOn    *ui.Signal[bool]
	dropServerOn     *ui.Signal[bool]
	dropListenURL    *ui.Signal[string]
	dropErr          *ui.Signal[string]
	dropTailcatOn    *ui.Signal[bool]
	dropTailcatBusy  *ui.Signal[bool]
	dropTailcatURL   *ui.Signal[string]
	dropTailcatErr   *ui.Signal[string]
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

	// Logs state
	logs          *ui.Signal[[]logEntry]
	logFilter     *ui.Signal[int] // 0: All, 1: Info, 2: Ok, 3: Error
	logSearch     *ui.Signal[string]
	nextLogID     int
	nextHistoryID int
	uiCtx         *ui.Context
	quitting      bool

	// Settings form signals
	setDeviceName         *ui.Signal[string]
	setRemotePeer         *ui.Signal[string]
	setRemoteLANAddr      *ui.Signal[string]
	setDataDir            *ui.Signal[string]
	setSSHUser            *ui.Signal[string]
	setSSHKeyFile         *ui.Signal[string]
	setDebounceMs         *ui.Signal[string]
	setPollSec            *ui.Signal[string]
	setTransfers          *ui.Signal[string]
	setMultiThread        *ui.Signal[string]
	setEnableLAN          *ui.Signal[bool]
	setEnableTailcat      *ui.Signal[bool]
	setDropPort           *ui.Signal[string]
	setReceiveDir         *ui.Signal[string]
	setBackupDir          *ui.Signal[string]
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
	derpFormEditIdx       *ui.Signal[int]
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

	dropHost           *dropengine.Host
	dropPairs          *dropengine.PairRegistry
	syncingDropSignals bool

	dropSendMu     sync.Mutex
	dropSendPause  *drop.PauseController
	dropSendCancel context.CancelFunc

	backupMu      sync.Mutex
	backupCancels map[string]context.CancelFunc
	backupPauses  map[string]*drop.PauseController

	// Platform hooks (injectable for tests)
	asyncDialogs       bool
	openPath           func(string) error
	showInFolder       func(string)
	pickFiles          func(mygo.OpenDialogOptions) ([]string, error)
	writeClipboard     func(string)
	readClipboard      func() string
	applyTheme         func(int)
	confirmOffer func(drop.OfferRequest) bool
	saveConfig         func(string, *config.Config) error
	sendDropFn         func(context.Context, *config.Config, string, string, []string, *drop.PauseController, func(drop.TransferProgress)) error
	sendDropTextFn     func(context.Context, *config.Config, string, string) error
	startDropTailcatFn func(context.Context, tunnel.DropServerOptions) (*tunnel.DropServer, error)
	scanLANFn          func(context.Context, drop.PeerInfo, string, time.Duration) ([]drop.PeerInfo, error)
	probePeerFn        func(context.Context, *config.Config, string) (bool, time.Duration)
	verifyPeerFn       func(context.Context, string, droptransport.PeerRoute, droptransport.SelfAnnounce) droptransport.PeerCheckOutcome
	discoverRemoteFn   func(context.Context, *config.Config) ([]remote.RemoteProjectInfo, error)
	runBackupFn        func(context.Context, *config.Config, remote.BackupRunOptions) (remote.BackupRunSummary, error)
	listBackupVersFn   func(context.Context, *config.Config, string, string) (drop.BackupVersionsResponse, droptransport.PeerCheckOutcome, error)
	pruneBackupVersFn  func(context.Context, *config.Config, string, drop.BackupPruneRequest) (drop.BackupPruneResponse, droptransport.PeerCheckOutcome, error)
	runOnMain          func(func())
}

func newApp(cfg *config.Config, cfgPath string) *driftApp {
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

	a := &driftApp{
		cfgPath: cfgPath,
		cfg:     cfg,
		nodeKey: nodeKey,

		activePage: ui.NewSignal(pageOverview),
		status:     ui.NewSignal("就绪"),
		themeMode:  ui.NewSignal(0),

		activeDropPort:   ui.NewSignal(cfg.Drop.Port),
		activeReceiveDir: ui.NewSignal(cfg.Drop.ReceiveDir),
		activeBackupDir:  ui.NewSignal(cfg.Drop.BackupDir),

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

		deleteConfirmOpen:       ui.NewSignal(false),
		pendingDeleteName:       ui.NewSignal(""),
		backupDeleteConfirmOpen: ui.NewSignal(false),
		pendingDeleteBackupName: ui.NewSignal(""),
		forceConfirmOpen:        ui.NewSignal(false),
		pendingForceName:        ui.NewSignal(""),
		syncConflictOpen:        ui.NewSignal(false),
		syncConflictProj:        ui.NewSignal(""),
		syncConflictAction:      ui.NewSignal(""),
		syncConflictMsg:         ui.NewSignal(""),

		backups:                ui.NewSignalFunc(append([]config.BackupTaskConfig(nil), cfg.Backups...), nil),
		incomingBackups:        ui.NewSignalFunc([]drop.LocalIncomingBackup{}, nil),
		backupViewTab:          ui.NewSignal(0),
		backupRecvProg:         ui.NewSignal(drop.TransferProgress{}),
		backupStates:           ui.NewSignalFunc(map[string]backupRunState{}, nil),
		backupModalOpen:        ui.NewSignal(false),
		bfName:                 ui.NewSignal(""),
		bfLocalPath:            ui.NewSignal(""),
		bfTarget:               ui.NewSignal(""),
		bfConflictIdx:          ui.NewSignal(0),
		bfMaxVersions:          ui.NewSignal(strconv.Itoa(drop.DefaultBackupMaxVersions)),
		bfIgnoreGit:            ui.NewSignal(true),
		bfExtraIgnores:         ui.NewSignal(""),
		bfError:                ui.NewSignal(""),
		backupVersionsOpen:     ui.NewSignal(false),
		bvIsLocal:              ui.NewSignal(false),
		bvTaskName:             ui.NewSignal(""),
		bvTarget:               ui.NewSignal(""),
		bvLoading:              ui.NewSignal(false),
		bvError:                ui.NewSignal(""),
		bvVersions:             ui.NewSignalFunc([]drop.BackupVersionEntry{}, nil),
		bvTotalBytes:           ui.NewSignal(int64(0)),
		bvKeepLast:             ui.NewSignal(strconv.Itoa(drop.DefaultBackupMaxVersions)),
		bvPruneBusy:            ui.NewSignal(false),
		incomingDelOpen:        ui.NewSignal(false),
		pendingDeleteIncBackup: ui.NewSignal(""),

		dropUnifiedOn:   ui.NewSignal(false),
		dropServerOn:    ui.NewSignal(false),
		dropListenURL:   ui.NewSignal(""),
		dropErr:         ui.NewSignal(""),
		dropTailcatOn:   ui.NewSignal(false),
		dropTailcatBusy: ui.NewSignal(false),
		dropTailcatURL:  ui.NewSignal(""),
		dropTailcatErr:  ui.NewSignal(""),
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

		logs: ui.NewSignalFunc([]logEntry{
			{ID: 1, Time: time.Now().Format("15:04:05"), Level: "info", Source: "System", Text: "Drift 桌面客户端已启动"},
		}, nil),
		logFilter:     ui.NewSignal(0),
		logSearch:     ui.NewSignal(""),
		nextLogID:     2,
		nextHistoryID: 1,

		setDeviceName:         ui.NewSignal(cfg.DeviceName),
		setRemotePeer:         ui.NewSignal(cfg.Server.RemotePeer),
		setRemoteLANAddr:      ui.NewSignal(cfg.Server.RemoteLANAddr),
		setDataDir:            ui.NewSignal(cfg.Server.DataDir),
		setSSHUser:            ui.NewSignal(cfg.Server.SSHUser),
		setSSHKeyFile:         ui.NewSignal(cfg.Server.SSHKeyFile),
		setDebounceMs:         ui.NewSignal(strconv.Itoa(cfg.Drive.DebounceMs)),
		setPollSec:            ui.NewSignal(strconv.Itoa(cfg.Drive.PollIntervalSec)),
		setTransfers:          ui.NewSignal(strconv.Itoa(transfers)),
		setMultiThread:        ui.NewSignal(strconv.Itoa(mtStreams)),
		setEnableLAN:          ui.NewSignal(cfg.Drop.EnableLAN),
		setEnableTailcat:      ui.NewSignal(cfg.Drop.EnableTailcat),
		setDropPort:           ui.NewSignal(strconv.Itoa(cfg.Drop.Port)),
		setReceiveDir:         ui.NewSignal(cfg.Drop.ReceiveDir),
		setBackupDir:          ui.NewSignal(cfg.Drop.BackupDir),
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
		derpFormEditIdx:       ui.NewSignal(-1),
		mcpKeyMasked:          ui.NewSignal(maskSecret(cfg.MCP.APIKey)),

		bgCtx:         bgCtx,
		bgCancel:      bgCancel,
		syncCancels:   make(map[string]context.CancelFunc),
		syncPausedReq: make(map[string]bool),
		driveWorkers:  make(map[string]*driveWorker),
		backupCancels: make(map[string]context.CancelFunc),
		backupPauses:  make(map[string]*drop.PauseController),
		dropPairs:     dropengine.NewPairRegistry(),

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
		runBackupFn:        remote.RunBackup,
		listBackupVersFn:   remote.ListBackupVersions,
		pruneBackupVersFn:  remote.PruneBackupVersions,
		runOnMain:          func(fn func()) { fn() },
	}
	a.dropHost = dropengine.NewHost(bgCtx, dropengine.HostCallbacks{
		OnOffer:          a.handleIncomingDropOffer,
		OnBackupReceived: a.onIncomingBackupReceived,
		OnProgress:       a.onDropRecvProgress,
		OnReceived:       a.onDropFileReceived,
		OnTextReceived:   a.onDropTextReceived,
		OnPairRequest:    a.handleDropPairRequest,
		OnPairCheck:      a.handleDropPairCheck,
		OnStateChanged: func(dropengine.HostState) {
			a.runOnMain(func() {
				a.applyDropHostState(a.dropHost.State())
			})
		},
		OnLog: func(level, source, msg string) {
			a.runOnMain(func() {
				a.appendLog(level, "Drop", msg)
			})
		},
		OnReceiverStop: func() {
			a.runOnMain(func() {
				a.dropRecvProg.Set(drop.TransferProgress{})
				a.backupRecvProg.Set(drop.TransferProgress{})
			})
		},
	})
	a.dropHost.SetBackupDir(cfg.Drop.BackupDir)
	a.syncTrustedPairsFromSlice(cfg.Drop.SavedPeers)
	a.seedBackupStatesFromCache()
	a.refreshIncomingBackupsSync()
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

func (a *driftApp) toast(msg string) {
	if a.uiCtx != nil {
		a.uiCtx.Toast(msg)
	}
}

func (a *driftApp) toastError(msg string) {
	if a.uiCtx != nil {
		a.uiCtx.AddToast(ui.Toast{ID: msg, Title: msg, Type: "error"})
	}
}

func (a *driftApp) openFolder(dir string, createIfMissing bool) {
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
func (a *driftApp) openFileDialog(opts mygo.OpenDialogOptions, onPicked func([]string), onErr func(error)) {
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

func (a *driftApp) appendLog(level, source, msg string) {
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

func (a *driftApp) setProjectState(name string, st projectStatus) {
	cur := maps.Clone(a.projStates.Peek())
	if cur == nil {
		cur = map[string]projectStatus{}
	}
	cur[name] = st
	a.projStates.Set(cur)
}

func (a *driftApp) updateProjectState(name string, fn func(*projectStatus)) {
	cur := maps.Clone(a.projStates.Peek())
	if cur == nil {
		cur = map[string]projectStatus{}
	}
	st := cur[name]
	fn(&st)
	cur[name] = st
	a.projStates.Set(cur)
}

func (a *driftApp) findLatestProject(name string) (config.ProjectConfig, bool) {
	for _, p := range a.projects.Peek() {
		if p.Name == name {
			return p, true
		}
	}
	return config.ProjectConfig{}, false
}

func (a *driftApp) driveProjectCount() int {
	n := 0
	for _, p := range a.projects.Get() {
		if p.Mode == config.ModeDrive {
			n++
		}
	}
	return n
}

func (a *driftApp) driveProjectCountPeek() int {
	n := 0
	for _, p := range a.projects.Peek() {
		if p.Mode == config.ModeDrive {
			n++
		}
	}
	return n
}

func (a *driftApp) filteredProjects() []config.ProjectConfig {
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

func (a *driftApp) filteredLogs() []logEntry {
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

func (a *driftApp) copyAllLogs() {
	entries := a.logs.Peek()
	var sb strings.Builder
	for _, e := range entries {
		fmt.Fprintf(&sb, "[%s] [%s] [%s] %s\n", e.Time, strings.ToUpper(e.Level), e.Source, e.Text)
	}
	a.writeClipboard(sb.String())
	a.toast("已复制全部日志")
}

func (a *driftApp) startBackgroundServices() {
	// Automatically start the Sync Drive daemon whenever active (unpaused) Drive projects exist.
	a.reconcileDriveDaemon()
	// Lightweight OS LAN IP change watcher: clears stale negative caches, refreshes
	// LAN announcer IP, and wakes non-LAN Drive workers / saved peers on Wi-Fi switch.
	a.bgWG.Add(1)
	go func() {
		defer a.bgWG.Done()
		tunnel.WatchLANIPChanges(a.bgCtx, 5*time.Second, a.onDesktopNetworkChanged)
	}()
	// On-demand LocalSend-style discovery: no permanent background UDP polling loop.
	// Auto-start Tailcat P2P receiver only if explicitly enabled in Settings.
	if a.cfg.Drop.EnableTailcat {
		a.startTailcatDropServer()
	}
}

func (a *driftApp) shutdownAll() {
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
	a.dropHost.Wait()
	a.bgWG.Wait()
	remote.ClosePool()
}

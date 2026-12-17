package main

import (
	"bytes"
	"context"
	"image/png"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/drift/drift/internal/config"
	"github.com/drift/drift/internal/drop"
	"github.com/drift/drift/internal/droptransport"
	"github.com/drift/drift/internal/remote"
	"github.com/drift/drift/internal/tunnel"
	"github.com/egoist/mygo"
	"github.com/egoist/mygo/ui"
	"github.com/tailscale/tailcat"
)

func TestMyGoNativeUIRendersAndInteractsCleanly(t *testing.T) {
	tmp := t.TempDir()
	cfgPath := filepath.Join(tmp, "drift.yaml")
	projDir := filepath.Join(tmp, "notes")
	dataDir := filepath.Join(tmp, "data")
	if err := os.MkdirAll(projDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(projDir, "hello.txt"), []byte("hi"), 0o644); err != nil {
		t.Fatal(err)
	}

	cfg := config.DefaultConfig()
	cfg.DeviceName = "macbook-m4"
	cfg.Server.KeyFile = filepath.Join(tmp, "key.json")
	cfg.Server.DataDir = dataDir
	cfg.Drop.EnableLAN = false
	cfg.Projects = []config.ProjectConfig{
		{Name: "notes", LocalPath: projDir, RemoteSubpath: "notes", Mode: config.ModeManual, IgnoreGit: true},
	}

	app := newApp(cfg, cfgPath)
	defer app.shutdownAll()

	var (
		mu         sync.Mutex
		mainQueue  []func()
		opened     []string
		copied     string
		sentTarget string
		sentPaths  []string
	)
	var appliedTheme int

	drainMain := func() {
		for {
			mu.Lock()
			if len(mainQueue) == 0 {
				mu.Unlock()
				return
			}
			fns := mainQueue
			mainQueue = nil
			mu.Unlock()
			for _, fn := range fns {
				fn()
			}
		}
	}

	app.openPath = func(p string) error {
		opened = append(opened, p)
		return nil
	}
	app.showInFolder = func(string) {}
	app.pickFiles = func(mygo.OpenDialogOptions) ([]string, error) {
		return []string{filepath.Join(projDir, "hello.txt")}, nil
	}
	app.writeClipboard = func(text string) { copied = text }
	app.applyTheme = func(mode int) { appliedTheme = mode }
	app.sendDropFn = func(_ context.Context, _ *config.Config, target, _ string, paths []string, _ *drop.PauseController, onProgress func(drop.TransferProgress)) error {
		mu.Lock()
		sentTarget = target
		sentPaths = append([]string(nil), paths...)
		mu.Unlock()
		if onProgress != nil {
			onProgress(drop.TransferProgress{
				Direction:  "send",
				PeerName:   "nas-box",
				FileName:   "hello.txt",
				FileIndex:  1,
				FileCount:  len(paths),
				BytesDone:  2,
				BytesTotal: 2,
				Percent:    1,
				Done:       true,
			})
		}
		return nil
	}
	app.runOnMain = func(fn func()) {
		mu.Lock()
		mainQueue = append(mainQueue, fn)
		mu.Unlock()
	}

	tt := ui.NewTester(app.view, 1060, 700)

	// 1. Overview page
	if !tt.HasText("概览") || !tt.HasText("macbook-m4") {
		t.Fatalf("overview missing expected content: %q", tt.Texts())
	}

	// 2. Click Sidebar item to switch to Projects page & verify project card + Open Folder
	if err := tt.Click("同步项目"); err != nil {
		t.Fatalf("click sidebar 同步项目: %v", err)
	}
	if !tt.HasText("notes") || !tt.HasText("手动同步") {
		t.Fatalf("projects page missing project card: %q", tt.Texts())
	}
	if err := tt.Click("打开目录"); err != nil {
		r1, ok1 := tt.Find("notes")
		r2, ok2 := tt.Find("打开目录")
		t.Fatalf("click 打开目录: %v (notes=%+v/%v open=%+v/%v)", err, r1, ok1, r2, ok2)
	}
	if len(opened) != 1 || opened[0] != projDir {
		t.Fatalf("expected %s opened, got %v", projDir, opened)
	}

	// Add a new Drive project via form state -> must persist AND auto-start Drive daemon!
	newDir := filepath.Join(tmp, "drive-docs")
	if err := os.MkdirAll(newDir, 0o755); err != nil {
		t.Fatal(err)
	}
	app.openAddProject()
	// Verify remote project discovery fills formRemotePath & formName when linking a remote project!
	if err := os.MkdirAll(filepath.Join(dataDir, "shared-from-B", ".drift"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dataDir, "shared-from-B", ".drift", "meta.json"),
		[]byte(`{"revision":2,"last_device":"mac-B","updated_at":"2026-12-09T20:00:00Z"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	app.discoverRemoteProjects()
	discDeadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(discDeadline) {
		drainMain()
		if !app.remoteDiscovering.Peek() && len(app.remoteProjects.Peek()) > 0 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if len(app.remoteProjects.Peek()) == 0 || app.remoteProjects.Peek()[0].Subpath != "shared-from-B" {
		t.Fatalf("expected discovered remote project shared-from-B, got %+v", app.remoteProjects.Peek())
	}
	app.selectRemoteProject(app.remoteProjects.Peek()[0])
	if app.formRemotePath.Peek() != "shared-from-B" || app.formName.Peek() != "shared-from-B" {
		t.Fatalf("expected form auto-filled from discovered remote project, name=%q remote=%q",
			app.formName.Peek(), app.formRemotePath.Peek())
	}

	app.formName.Set("drive-docs")
	app.formRemotePath.Set("drive-docs")
	app.formLocalPath.Set(newDir)
	app.formModeIdx.Set(1)
	app.saveProjectForm()
	if len(app.projects.Peek()) != 2 {
		t.Fatalf("expected 2 projects after add, got %d (err=%q)", len(app.projects.Peek()), app.formError.Peek())
	}
	if !app.daemonRunning.Peek() {
		t.Fatal("expected Drive daemon auto-started when adding an active Drive project")
	}
	// Pause just this single Drive project -> daemon stops cleanly & Paused persists!
	app.toggleProjectDrivePause("drive-docs")
	if app.daemonRunning.Peek() {
		t.Fatal("expected Drive daemon stopped when all Drive projects are paused")
	}
	if p, ok := app.findLatestProject("drive-docs"); !ok || !p.Paused {
		t.Fatalf("expected drive-docs Paused=true, got %+v", p)
	}
	// Resume -> daemon automatically resumes!
	app.toggleProjectDrivePause("drive-docs")
	if !app.daemonRunning.Peek() {
		t.Fatal("expected Drive daemon auto-resumed when Drive project resumed")
	}
	app.stopDriveDaemon()
	if _, err := os.Stat(cfgPath); err != nil {
		t.Fatalf("expected config saved to %s: %v", cfgPath, err)
	}

	// Edit existing project "notes" to add Chinese-comma ExtraIgnores, then verify Push excludes them!
	if err := os.MkdirAll(filepath.Join(projDir, "node_modules", "pkg"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(projDir, "node_modules", "pkg", "a.js"), []byte("ignore-me"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(projDir, "trace.log"), []byte("ignore-log"), 0o644); err != nil {
		t.Fatal(err)
	}
	app.openEditProjectByName("notes")
	app.formExtraIgnores.Set("node_modules，*.log")
	app.saveProjectForm()
	tt.Frame()
	if !tt.HasText("忽略 2 条规则") {
		t.Fatalf("expected updated project card to show 2 extra ignore rules: %q", tt.Texts())
	}

	// Run real Push on notes project via runSyncByName against local dataDir.
	app.runSyncByName("notes", "push", false)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		drainMain()
		if st := app.projStates.Peek()["notes"]; !st.Busy && st.Message != "" {
			if st.IsError {
				t.Fatalf("push failed unexpectedly: %s", st.Message)
			}
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	if _, err := os.Stat(filepath.Join(dataDir, "notes", "hello.txt")); err != nil {
		t.Fatalf("expected pushed file in dataDir: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dataDir, "notes", "node_modules", "pkg", "a.js")); !os.IsNotExist(err) {
		t.Fatalf("expected node_modules excluded after editing ExtraIgnores, err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(dataDir, "notes", "trace.log")); !os.IsNotExist(err) {
		t.Fatalf("expected trace.log excluded after editing ExtraIgnores, err=%v", err)
	}

	// 3. Drop page: multi-file queue staging -> select peer -> explicit send
	if err := tt.Click("极速快传"); err != nil {
		t.Fatalf("click sidebar 极速快传: %v", err)
	}
	secondFile := filepath.Join(projDir, "second.txt")
	if err := os.WriteFile(secondFile, []byte("second"), 0o644); err != nil {
		t.Fatal(err)
	}
	app.peers.Set([]drop.PeerInfo{
		{DeviceName: "nas-box", NodeKey: "nodekey:1", LANAddr: "192.168.1.20", Port: 7777},
	})
	app.selectAllOnlineTargets()
	// Add two files incrementally to the staged queue; nothing should send yet!
	app.addDropPaths([]string{filepath.Join(projDir, "hello.txt")})
	app.addDropPaths([]string{secondFile})
	tt.Frame()
	if len(app.dropQueue.Peek()) != 2 || app.dropSending.Peek() {
		t.Fatalf("expected 2 staged files and not sending yet, queue=%d sending=%v", len(app.dropQueue.Peek()), app.dropSending.Peek())
	}
	if !tt.HasText("nas-box") || !tt.HasText("发送 (2 项)") {
		t.Fatalf("drop page missing peer or batch send button: %q", tt.Texts())
	}
	app.sendDropQueue("", "")
	sendDeadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(sendDeadline) {
		drainMain()
		if !app.dropSending.Peek() {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	mu.Lock()
	gotTarget, gotPaths := sentTarget, len(sentPaths)
	mu.Unlock()
	if gotTarget != "http://192.168.1.20:7777" || gotPaths != 2 {
		t.Fatalf("unexpected batch drop send target=%q paths=%d", gotTarget, gotPaths)
	}
	if len(app.dropQueue.Peek()) != 0 {
		t.Fatalf("expected dropQueue cleared after successful send, got %d", len(app.dropQueue.Peek()))
	}

	// Verify Push conflict warning dialog opens when remote revision is ahead of local!
	if err := tt.Click("同步项目"); err != nil {
		t.Fatalf("click sidebar 同步项目: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dataDir, "notes", ".drift", "meta.json"),
		[]byte(`{"revision":9,"last_device":"other-mac","updated_at":"2026-12-09T20:00:00Z"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	app.runSyncByName("notes", "push", false)
	confDeadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(confDeadline) {
		drainMain()
		if app.syncConflictOpen.Peek() {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	tt.Frame()
	if !app.syncConflictOpen.Peek() || app.syncConflictAction.Peek() != "push" || !tt.HasText("先拉取 (Pull)") || !tt.HasText("强制推送覆盖远端") {
		t.Fatalf("expected push conflict dialog open with action buttons, open=%v action=%q texts=%q",
			app.syncConflictOpen.Peek(), app.syncConflictAction.Peek(), tt.Texts())
	}
	app.syncConflictOpen.Set(false)
	tt.Frame()

	// 4. Logs page
	if err := tt.Click("活动日志"); err != nil {
		t.Fatalf("click sidebar 活动日志: %v", err)
	}
	app.appendLog("ok", "Test", "hello log")
	tt.Frame()
	if !tt.HasText("hello log") {
		t.Fatalf("logs page missing appended log: %q", tt.Texts())
	}

	// 5. Settings page: theme switch, copy node key, save settings
	if err := tt.Click("偏好设置"); err != nil {
		t.Fatalf("click sidebar 偏好设置: %v", err)
	}
	app.themeMode.Set(2)
	tt.Frame()
	if appliedTheme != 2 {
		t.Fatalf("expected dark theme applied (2), got %d", appliedTheme)
	}
	app.copyNodeKey()
	if copied == "" {
		t.Fatal("expected node key copied to clipboard")
	}
	app.setDebounceMs.Set("1500")
	app.setTransfers.Set("12")
	app.setMultiThread.Set("6")
	app.saveSettingsForm()
	if app.cfg.Drive.DebounceMs != 1500 || app.cfg.Drive.Transfers != 12 || app.cfg.Drive.MultiThreadStreams != 6 {
		t.Fatalf("expected saved settings (1500/12/6), got %d/%d/%d",
			app.cfg.Drive.DebounceMs, app.cfg.Drive.Transfers, app.cfg.Drive.MultiThreadStreams)
	}

	// Ensure zero untracked reactive signal reads across all 5 views!
	if u := tt.Untracked(); len(u) > 0 {
		t.Fatalf("signals read outside reactive bindings: %v", u)
	}
}

func TestDropServerReceiveToggleAndAutoCreateFolder(t *testing.T) {
	tmp := t.TempDir()
	recvDir := filepath.Join(tmp, "does-not-exist-yet", "DriftDrop")
	srcFile := filepath.Join(tmp, "payload.txt")
	if err := os.WriteFile(srcFile, []byte("real drop payload"), 0o644); err != nil {
		t.Fatal(err)
	}

	cfg := config.DefaultConfig()
	cfg.DeviceName = "mac-test"
	cfg.Server.KeyFile = filepath.Join(tmp, "key.json")
	cfg.Server.DataDir = filepath.Join(tmp, "data")
	cfg.Drop.EnableLAN = false
	cfg.Drop.Port = 0
	cfg.Drop.ReceiveDir = recvDir
	cfg.Drop.AutoAccept = false

	app := newApp(cfg, filepath.Join(tmp, "drift.yaml"))
	defer app.shutdownAll()

	var (
		mu        sync.Mutex
		mainQueue []func()
		opened    []string
	)
	drainMain := func() {
		for {
			mu.Lock()
			if len(mainQueue) == 0 {
				mu.Unlock()
				return
			}
			fns := mainQueue
			mainQueue = nil
			mu.Unlock()
			for _, fn := range fns {
				fn()
			}
		}
	}
	app.asyncDialogs = false
	app.openPath = func(p string) error {
		opened = append(opened, p)
		return nil
	}
	app.showInFolder = func(string) {}
	app.writeClipboard = func(string) {}
	app.applyTheme = func(int) {}
	app.startDropTailcatFn = func(context.Context, tunnel.DropServerOptions) (*tunnel.DropServer, error) {
		return &tunnel.DropServer{Addr: tailcat.Addr("tcTestLocal")}, nil
	}
	app.runOnMain = func(fn func()) {
		mu.Lock()
		mainQueue = append(mainQueue, fn)
		mu.Unlock()
	}

	tt := ui.NewTester(app.view, 1060, 700)

	// Switch to Drop page.
	if err := tt.Click("极速快传"); err != nil {
		t.Fatalf("click 极速快传: %v", err)
	}

	// Clicking 打开接收目录 must auto-create missing recvDir and call openPath.
	if err := tt.Click("打开接收目录"); err != nil {
		t.Fatalf("click 打开接收目录: %v", err)
	}
	if _, err := os.Stat(recvDir); err != nil {
		t.Fatalf("expected receive dir created automatically: %v", err)
	}
	if len(opened) != 1 || opened[0] != recvDir {
		t.Fatalf("expected %s opened, got %v", recvDir, opened)
	}

	// Clicking 快传设置 jumps directly to Settings where AutoAccept & receive dir live.
	if err := tt.Click("快传设置"); err != nil {
		t.Fatalf("click 快传设置: %v", err)
	}
	if app.activePage.Peek() != pageSettings {
		t.Fatalf("expected pageSettings, got %q", app.activePage.Peek())
	}
	app.setDropPort.Set("7777")
	app.setAutoAccept.Set(true)
	app.saveSettingsForm()
	app.cfg.Drop.Port = 0 // use ephemeral port for loopback test listener
	if !app.autoAcceptAtomic.Load() || !app.setAutoAccept.Peek() || !app.cfg.Drop.AutoAccept {
		t.Fatalf("expected auto-accept synced across settings/config/atomic")
	}
	if err := tt.Click("极速快传"); err != nil {
		t.Fatalf("click back to 极速快传: %v", err)
	}

	// Toggle unified receiver switch ON.
	if err := tt.Click("开启快传接收"); err != nil {
		t.Fatalf("click 开启快传接收 switch ON: %v", err)
	}
	if !app.dropServerOn.Peek() || app.dropListenURL.Peek() == "" {
		t.Fatalf("expected drop server started with listen URL, on=%v url=%q err=%q",
			app.dropServerOn.Peek(), app.dropListenURL.Peek(), app.dropErr.Peek())
	}

	// Send a real file over HTTP to the live GUI receiver!
	loopURL := "http://127.0.0.1:" + strconv.Itoa(app.activeDropPort.Peek())
	if err := drop.Send(context.Background(), &http.Client{}, loopURL, "iphone-sender", []string{srcFile}); err != nil {
		t.Fatalf("drop.Send to live GUI receiver failed: %v", err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		drainMain()
		if len(app.dropHistory.Peek()) == 1 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if hist := app.dropHistory.Peek(); len(hist) != 1 || hist[0].Title != "payload.txt" || hist[0].Direction != "in" {
		t.Fatalf("expected received payload.txt in GUI history, got %+v", hist)
	}
	b, err := os.ReadFile(filepath.Join(recvDir, "payload.txt"))
	if err != nil || string(b) != "real drop payload" {
		t.Fatalf("unexpected received file content: %q err=%v", string(b), err)
	}

	// Rapid Toggle OFF -> ON on the SAME fixed port must succeed immediately without address-in-use!
	boundPort := app.activeDropPort.Peek()
	app.cfg.Drop.Port = boundPort
	if err := tt.Click("开启快传接收"); err != nil {
		t.Fatalf("click 开启快传接收 switch OFF: %v", err)
	}
	if app.dropServerOn.Peek() || app.isDropServerRunning() {
		t.Fatal("expected drop server stopped")
	}
	if err := tt.Click("开启快传接收"); err != nil {
		t.Fatalf("click 开启快传接收 switch ON (restart): %v", err)
	}
	if !app.dropServerOn.Peek() || !app.isDropServerRunning() || app.dropErr.Peek() != "" {
		t.Fatalf("expected immediate restart on port %d to succeed, err=%q", boundPort, app.dropErr.Peek())
	}

	if u := tt.Untracked(); len(u) > 0 {
		t.Fatalf("untracked signal reads: %v", u)
	}
}

func TestTailcatDropReceiverAndSavedPeersBook(t *testing.T) {
	tmp := t.TempDir()
	cfgPath := filepath.Join(tmp, "drift.yaml")
	recvDir := filepath.Join(tmp, "p2p-recv")
	srcFile := filepath.Join(tmp, "direct.txt")
	if err := os.WriteFile(srcFile, []byte("client-to-client p2p payload"), 0o644); err != nil {
		t.Fatal(err)
	}

	cfg := config.DefaultConfig()
	cfg.DeviceName = "mac-a"
	cfg.Server.KeyFile = filepath.Join(tmp, "key.json")
	cfg.Server.DataDir = filepath.Join(tmp, "data")
	cfg.Drop.EnableLAN = false
	cfg.Drop.ReceiveDir = recvDir
	cfg.Drop.AutoAccept = true

	app := newApp(cfg, cfgPath)
	defer app.shutdownAll()

	var (
		mu        sync.Mutex
		mainQueue []func()
		onConnFn  func(net.Conn)
		copied    string
	)
	drainMain := func() {
		for {
			mu.Lock()
			if len(mainQueue) == 0 {
				mu.Unlock()
				return
			}
			fns := mainQueue
			mainQueue = nil
			mu.Unlock()
			for _, fn := range fns {
				fn()
			}
		}
	}

	app.asyncDialogs = false
	app.openPath = func(string) error { return nil }
	app.showInFolder = func(string) {}
	app.writeClipboard = func(s string) { copied = s }
	app.applyTheme = func(int) {}
	app.runOnMain = func(fn func()) {
		mu.Lock()
		mainQueue = append(mainQueue, fn)
		mu.Unlock()
	}
	app.startDropTailcatFn = func(_ context.Context, opts tunnel.DropServerOptions) (*tunnel.DropServer, error) {
		if opts.KeyFile == cfg.Server.KeyFile {
			t.Errorf("expected dedicated drop key file distinct from primary %q", cfg.Server.KeyFile)
		}
		mu.Lock()
		onConnFn = opts.OnConn
		mu.Unlock()
		return &tunnel.DropServer{
			Addr: tailcat.Addr("tcFakeP2PPeerAddr999"),
		}, nil
	}

	tt := ui.NewTester(app.view, 1060, 720)
	if err := tt.Click("极速快传"); err != nil {
		t.Fatalf("click 极速快传: %v", err)
	}

	// 1. Toggle unified receiver switch ON (starts both LAN and Tailcat P2P receiver).
	if err := tt.Click("开启快传接收"); err != nil {
		t.Fatalf("click 开启快传接收 switch ON: %v", err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		drainMain()
		if app.dropTailcatURL.Peek() != "" && !app.dropTailcatBusy.Peek() {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	tt.Frame()
	if got := app.dropTailcatURL.Peek(); got != "tailcat://tcFakeP2PPeerAddr999" {
		t.Fatalf("expected tailcat URL, got %q (err=%q)", got, app.dropTailcatErr.Peek())
	}
	app.copyTailcatURL()
	if copied != "tailcat://tcFakeP2PPeerAddr999" {
		t.Fatalf("expected copied tailcat URL, got %q", copied)
	}

	// 2. Deliver both a real Drop file AND a Drop text snippet through the Tailcat virtual ChanListener!
	p2pClient := &http.Client{
		Transport: &http.Transport{
			DialContext: func(_ context.Context, _, _ string) (net.Conn, error) {
				c1, c2 := net.Pipe()
				mu.Lock()
				fn := onConnFn
				mu.Unlock()
				fn(c2)
				return c1, nil
			},
		},
	}
	if err := drop.Send(context.Background(), p2pClient, "http://tailcat.local", "mac-b", []string{srcFile}); err != nil {
		t.Fatalf("drop.Send over Tailcat ChanListener failed: %v", err)
	}
	if err := drop.SendText(context.Background(), p2pClient, "http://tailcat.local", "mac-b", "hello p2p clipboard snippet"); err != nil {
		t.Fatalf("drop.SendText over Tailcat ChanListener failed: %v", err)
	}
	recvDeadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(recvDeadline) {
		drainMain()
		if len(app.dropHistory.Peek()) >= 2 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	b, err := os.ReadFile(filepath.Join(recvDir, "direct.txt"))
	if err != nil || string(b) != "client-to-client p2p payload" {
		t.Fatalf("unexpected P2P received content: %q err=%v", string(b), err)
	}
	tt.Frame()
	if !tt.HasText("收到文本") || !tt.HasText("hello p2p clipboard snippet") || !tt.HasText("复制文本") {
		t.Fatalf("expected received text snippet in transfer history: %q", tt.Texts())
	}

	// Verify sending text mode UI + history recording.
	var sentTextBody string
	app.sendDropTextFn = func(_ context.Context, _ *config.Config, _ string, text string) error {
		mu.Lock()
		sentTextBody = text
		mu.Unlock()
		return nil
	}
	app.dropSendMode.Set(1)
	app.dropTextInput.Set("my-secret-token-123")
	tt.Frame()
	if !tt.HasText("粘贴剪贴板") || !tt.HasText("发送文本") {
		t.Fatalf("expected text drop controls visible: %q", tt.Texts())
	}
	app.sendDropText(app.dropTextInput.Peek(), "tailcat://tcFriendMacBook888", "朋友的 MacBook")
	sendTextDeadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(sendTextDeadline) {
		drainMain()
		if !app.dropSending.Peek() && app.dropTextInput.Peek() == "" {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	mu.Lock()
	gotSentText := sentTextBody
	mu.Unlock()
	if gotSentText != "my-secret-token-123" {
		t.Fatalf("expected sent text body, got %q", gotSentText)
	}
	tt.Frame()
	if !tt.HasText("已发文本") || !tt.HasText("my-secret-token-123") {
		t.Fatalf("expected sent text recorded in transfer history: %q", tt.Texts())
	}
	app.dropSendMode.Set(0)
	tt.Frame()

	// 3. Add two Saved Peers (one online, one offline) + mock on-demand LAN refresh!
	app.cfg.Drop.EnableLAN = true
	app.scanLANFn = func(_ context.Context, _ drop.PeerInfo, _ string, _ time.Duration) ([]drop.PeerInfo, error) {
		return []drop.PeerInfo{
			{DeviceName: "iPad-LAN", NodeKey: "nk-lan-1", LANAddr: "192.168.1.50", Port: 7777},
		}, nil
	}
	app.probePeerFn = func(_ context.Context, _ *config.Config, target string) (bool, time.Duration) {
		if target == "tailcat://tcFriendMacBook888" {
			return true, 32 * time.Millisecond
		}
		return false, 0
	}

	app.openAddSavedPeer("tcFriendMacBook888")
	app.peerFormName.Set("朋友的 MacBook")
	app.savePeerForm()
	app.openAddSavedPeer("tcOfflineNAS999")
	app.peerFormName.Set("离线 NAS")
	app.savePeerForm()
	tt.Frame()
	if !tt.HasText("朋友的 MacBook") {
		t.Fatalf("expected saved peer card rendered: %q", tt.Texts())
	}

	// Click manual "刷新" button -> probes saved peers + runs on-demand LAN scan into unified list.
	if err := tt.Click("刷新"); err != nil {
		t.Fatalf("click 刷新: %v", err)
	}
	scanDeadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(scanDeadline) {
		drainMain()
		if !app.dropScanning.Peek() {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	tt.Frame()
	if !tt.HasText("iPad-LAN") || !tt.HasText("局域网直连 · 在线") || !tt.HasText("跨网 P2P · 在线") || !tt.HasText("离线") {
		t.Fatalf("expected unified online/offline peer badges after refresh: %q", tt.Texts())
	}

	// Verify offline peer CANNOT be selected, while multiple online peers CAN be selected & fanned out to!
	app.clearSelectedTargets()
	for _, up := range app.unifiedDropPeersPeek() {
		if !up.Online {
			app.toggleDropTarget(up)
		}
	}
	if len(app.selectedOnlineTargetsPeek()) != 0 || len(app.selectedTargets.Peek()) != 0 {
		t.Fatalf("offline peer must not be selectable, got selected=%+v", app.selectedTargets.Peek())
	}

	app.selectAllOnlineTargets()
	if got := len(app.selectedOnlineTargetsPeek()); got != 2 {
		t.Fatalf("expected 2 online targets selected (iPad-LAN + 朋友的 MacBook), got %d", got)
	}
	var sentTargets []string
	app.sendDropFn = func(_ context.Context, _ *config.Config, target, _ string, _ []string, _ *drop.PauseController, _ func(drop.TransferProgress)) error {
		mu.Lock()
		sentTargets = append(sentTargets, target)
		mu.Unlock()
		return nil
	}
	app.addDropPaths([]string{srcFile})
	app.sendDropQueue("", "")
	fanDeadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(fanDeadline) {
		drainMain()
		if !app.dropSending.Peek() {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	mu.Lock()
	gotFanCount := len(sentTargets)
	mu.Unlock()
	if gotFanCount != 2 {
		t.Fatalf("expected multi-target Drop fan-out to 2 online endpoints, got %d (%v)", gotFanCount, sentTargets)
	}

	loadedCfg, err := config.Load(cfgPath)
	if err != nil || len(loadedCfg.Drop.SavedPeers) != 2 || loadedCfg.Drop.SavedPeers[0].Addr != "tailcat://tcFriendMacBook888" {
		t.Fatalf("expected saved peers persisted to YAML, got %+v err=%v", loadedCfg, err)
	}
	app.deleteSavedPeer("tailcat://tcFriendMacBook888")
	app.deleteSavedPeer("tailcat://tcOfflineNAS999")
	tt.Frame()
	if len(app.savedPeers.Peek()) != 0 {
		t.Fatalf("expected saved peers deleted, got %+v", app.savedPeers.Peek())
	}

	// 4. Toggle unified receiver OFF cleanly.
	if err := tt.Click("开启快传接收"); err != nil {
		t.Fatalf("click 开启快传接收 switch OFF: %v", err)
	}
	if app.dropTailcatOn.Peek() || app.isTailcatDropRunning() || app.dropTailcatURL.Peek() != "" {
		t.Fatalf("expected Tailcat receiver stopped cleanly")
	}

	if u := tt.Untracked(); len(u) > 0 {
		t.Fatalf("untracked signal reads: %v", u)
	}
}

func TestTrayIconTransparentBackgroundNoBox(t *testing.T) {
	raw := trayIcon()
	img, err := png.Decode(bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("decode trayIcon PNG: %v", err)
	}
	b := img.Bounds()
	if b.Dx() != 36 || b.Dy() != 36 {
		t.Fatalf("expected 36x36 Retina tray icon, got %dx%d", b.Dx(), b.Dy())
	}
	// Corners must be 100% transparent so macOS template mode never renders an outer square box.
	for _, pt := range [][2]int{{0, 0}, {35, 0}, {0, 35}, {35, 35}} {
		_, _, _, a := img.At(pt[0], pt[1]).RGBA()
		if a != 0 {
			t.Fatalf("corner (%d,%d) alpha=%d, want 0 (transparent)", pt[0], pt[1], a)
		}
	}
	opaque := 0
	for y := b.Min.Y; y < b.Max.Y; y++ {
		for x := b.Min.X; x < b.Max.X; x++ {
			if _, _, _, a := img.At(x, y).RGBA(); a > 32768 {
				opaque++
			}
		}
	}
	if opaque < 40 || opaque > 900 {
		t.Fatalf("expected crisp line-art stroke pixel count, got %d", opaque)
	}
}

func TestDropQRModal(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.DeviceName = "MacStudio"
	cfg.Drop.Port = 0
	app := newApp(cfg, filepath.Join(t.TempDir(), "drift.yaml"))
	t.Cleanup(func() {
		app.stopDropServer()
		app.stopTailcatDropServer()
		app.bgCancel()
	})
	app.startDropTailcatFn = func(context.Context, tunnel.DropServerOptions) (*tunnel.DropServer, error) {
		return &tunnel.DropServer{Addr: tailcat.Addr("tcDemoAddr123")}, nil
	}
	app.startDropServer()
	app.dropListenURL.Set("http://192.168.1.20:7777")
	app.dropTailcatURL.Set("tailcat://tcDemoAddr123")
	app.cfg.Server.UseCustomDERP = true
	app.cfg.Server.CustomDERPNodes = []drop.DERPNode{
		{Name: "HK-1", Host: "derp1.example.com", DERPPort: 443, STUNPort: 3478},
	}

	// Unified compact QR includes both short lan= (no http://) and bare tc= in one code.
	app.openDropQR()
	unifiedPayload := app.qrModalPayload.Peek()
	if !strings.HasPrefix(unifiedPayload, "drift://pair?") || !strings.Contains(unifiedPayload, "lan=192.168.1.20:7777") || !strings.Contains(unifiedPayload, "tc=tcDemoAddr123") {
		t.Fatalf("expected unified compact QR with lan= and tc=, got %q", unifiedPayload)
	}
	if !app.qrModalOpen.Peek() {
		t.Fatal("expected qrModalOpen to be true")
	}
	if app.qrModalBitmap.Peek() == nil {
		t.Fatal("expected decoded QR bitmap to be non-nil")
	}
	// Verify the QR bitmap renders razor-sharp pure black/white modules (no bilinear gray blur).
	bmp := app.qrModalBitmap.Peek()
	bw, bh := bmp.Size()
	if bw < 220 || bw > 296 || bw != bh {
		t.Fatalf("expected square QR bitmap in 220..296 DIP, got %dx%d", bw, bh)
	}
	qrImg := ui.Render(func() {
		ui.Image(bmp)
	}, bw, bh, 2)
	var blackPx, whitePx, grayPx int
	b := qrImg.Bounds()
	for y := b.Min.Y; y < b.Max.Y; y++ {
		for x := b.Min.X; x < b.Max.X; x++ {
			c := qrImg.RGBAAt(x, y)
			switch {
			case c.R == 0 && c.G == 0 && c.B == 0:
				blackPx++
			case c.R == 255 && c.G == 255 && c.B == 255:
				whitePx++
			default:
				grayPx++
			}
		}
	}
	if blackPx == 0 || whitePx == 0 || grayPx != 0 {
		t.Fatalf("expected crisp pure black/white QR render, got black=%d white=%d gray=%d", blackPx, whitePx, grayPx)
	}
	payload := app.qrModalPayload.Peek()
	if !strings.HasPrefix(payload, "drift://pair?") || !strings.Contains(payload, "lan=192.168.1.20:7777") || !strings.Contains(payload, "tc=tcDemoAddr123") || !strings.Contains(payload, "code=") {
		t.Fatalf("unexpected pairing QR payload: %q", payload)
	}

	// Verify incoming /v1/pair with the generated code automatically adds the mobile peer to desktop's savedPeers!
	parsed, err := drop.ParsePeerQR(payload)
	if err != nil {
		t.Fatalf("ParsePeerQR failed: %v", err)
	}
	app.saveConfig = func(string, *config.Config) error { return nil }
	resp := app.handleDropPairRequest(drop.PairRequest{
		PairCode:       parsed.PairCode,
		PeerName:       "My Android",
		PeerLANURL:     "http://192.168.1.88:7777",
		PeerTailcatURL: "tailcat://tcPhone888",
		PairToken:      "pair-test-token-123",
	})
	if !resp.Accepted || resp.DeviceName != "MacStudio" {
		t.Fatalf("expected pair accepted, got %+v", resp)
	}
	if len(app.savedPeers.Peek()) != 1 || app.savedPeers.Peek()[0].Name != "My Android" || app.savedPeers.Peek()[0].PairToken != "pair-test-token-123" {
		t.Fatalf("expected Android peer added to desktop savedPeers, got %+v", app.savedPeers.Peek())
	}

	// Verify /v1/pair/check returns valid=true while paired, and valid=false after desktop removes the peer!
	chk1 := app.handleDropPairCheck(drop.PairCheckRequest{PairToken: "pair-test-token-123"})
	if !chk1.Valid {
		t.Fatalf("expected pair check valid=true, got %+v", chk1)
	}
	app.deleteSavedPeer("tailcat://tcPhone888")
	chk2 := app.handleDropPairCheck(drop.PairCheckRequest{PairToken: "pair-test-token-123"})
	if chk2.Valid || chk2.Reason != "unpaired" {
		t.Fatalf("expected pair check valid=false/unpaired after deleteSavedPeer, got %+v", chk2)
	}
}

func TestAddDropPathsMacOSAppBundle(t *testing.T) {
	tmp := t.TempDir()
	appBundle := filepath.Join(tmp, "Drift.app")
	if err := os.MkdirAll(filepath.Join(appBundle, "Contents", "MacOS"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(appBundle, "Contents", "Info.plist"), []byte("<plist/>"), 0o644); err != nil {
		t.Fatal(err)
	}
	normalDir := filepath.Join(tmp, "docs")
	if err := os.MkdirAll(normalDir, 0o755); err != nil {
		t.Fatal(err)
	}

	cfg := config.DefaultConfig()
	cfg.Server.KeyFile = filepath.Join(tmp, "key.json")
	cfg.Drop.ReceiveDir = filepath.Join(tmp, "recv")
	app := newApp(cfg, filepath.Join(tmp, "drift.yaml"))
	defer app.shutdownAll()

	app.addDropPaths([]string{appBundle, normalDir})
	q := app.dropQueue.Peek()
	if len(q) != 2 {
		t.Fatalf("expected 2 queue items, got %d", len(q))
	}
	if !q[0].IsBundle || q[0].IsDir || q[0].Name != "Drift.app" {
		t.Fatalf("expected Drift.app marked IsBundle=true, IsDir=false, got %+v", q[0])
	}
	if q[1].IsBundle || !q[1].IsDir || q[1].Name != "docs" {
		t.Fatalf("expected docs marked IsBundle=false, IsDir=true, got %+v", q[1])
	}
}

func TestCustomDERPNodeEditAndCancel(t *testing.T) {
	tmp := t.TempDir()
	cfg := config.DefaultConfig()
	cfg.Server.KeyFile = filepath.Join(tmp, "key.json")
	cfg.Server.CustomDERPNodes = []drop.DERPNode{
		{Name: "HK-1", Host: "hk1.example.com", DERPPort: 443, STUNPort: 3478, Disabled: true},
		{Name: "SG-1", Host: "sg1.example.com", DERPPort: 8443, STUNPort: -1, InsecureForTests: true},
	}
	app := newApp(cfg, filepath.Join(tmp, "drift.yaml"))
	defer app.shutdownAll()

	oldKey := tunnel.DERPNodeKey(cfg.Server.CustomDERPNodes[0])
	app.setDERPProbeResults.Set(map[string]tunnel.DERPProbeResult{
		oldKey: {OK: true, LatencyMs: 25},
	})

	// 1. Start editing index 0 and verify form prefill.
	app.startEditCustomDERPNode(0)
	if app.derpFormEditIdx.Peek() != 0 || app.derpFormName.Peek() != "HK-1" || app.derpFormHost.Peek() != "hk1.example.com" || app.derpFormPort.Peek() != "443" || app.derpFormSTUN.Peek() != "3478" || app.derpFormInsecure.Peek() {
		t.Fatalf("unexpected prefill on edit: idx=%d name=%q host=%q port=%q stun=%q insecure=%v",
			app.derpFormEditIdx.Peek(), app.derpFormName.Peek(), app.derpFormHost.Peek(),
			app.derpFormPort.Peek(), app.derpFormSTUN.Peek(), app.derpFormInsecure.Peek())
	}

	// 2. Edit host, port, name, insecure flag and save in place (preserving Disabled=true and clearing stale probe).
	app.derpFormName.Set("HK-Pro")
	app.derpFormHost.Set("hk2.example.com")
	app.derpFormPort.Set("9443")
	app.derpFormSTUN.Set("3479")
	app.derpFormInsecure.Set(true)
	app.addCustomDERPNode()

	if app.derpFormEditIdx.Peek() != -1 || app.derpFormHost.Peek() != "" {
		t.Fatalf("expected form reset after edit save, got idx=%d host=%q", app.derpFormEditIdx.Peek(), app.derpFormHost.Peek())
	}
	nodes := app.setDERPNodes.Peek()
	if len(nodes) != 2 {
		t.Fatalf("expected 2 nodes, got %d", len(nodes))
	}
	if nodes[0].Name != "HK-Pro" || nodes[0].Host != "hk2.example.com" || nodes[0].DERPPort != 9443 || nodes[0].STUNPort != 3479 || !nodes[0].InsecureForTests || !nodes[0].Disabled {
		t.Fatalf("unexpected updated node[0]: %+v", nodes[0])
	}
	if _, stillCached := app.setDERPProbeResults.Peek()[oldKey]; stillCached {
		t.Fatalf("expected stale probe result for %s cleared after host/port edit", oldKey)
	}

	// 3. Start editing index 1 (preserves STUN -1), then remove index 0 -> edit index shifts to 0.
	app.startEditCustomDERPNode(1)
	if app.derpFormEditIdx.Peek() != 1 || app.derpFormSTUN.Peek() != "-1" || !app.derpFormInsecure.Peek() {
		t.Fatalf("unexpected prefill for index 1: idx=%d stun=%q insecure=%v", app.derpFormEditIdx.Peek(), app.derpFormSTUN.Peek(), app.derpFormInsecure.Peek())
	}
	app.removeCustomDERPNode(0)
	if app.derpFormEditIdx.Peek() != 0 {
		t.Fatalf("expected edit index shifted from 1 to 0, got %d", app.derpFormEditIdx.Peek())
	}

	// 4. Removing the currently edited node resets edit mode cleanly.
	app.removeCustomDERPNode(0)
	if app.derpFormEditIdx.Peek() != -1 || app.derpFormHost.Peek() != "" {
		t.Fatalf("expected edit canceled when removing edited node, got idx=%d host=%q", app.derpFormEditIdx.Peek(), app.derpFormHost.Peek())
	}
}

func TestSendToPeerPairedUsesLANFastPath(t *testing.T) {
	tmp := t.TempDir()
	recvDir := filepath.Join(tmp, "peer-recv")
	if err := os.MkdirAll(recvDir, 0o755); err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	const tok = "pair-lan-fastpath-token"
	var checkHit, offerHit atomic.Bool
	rec := drop.NewReceiver(recvDir, func(o drop.OfferRequest) bool {
		offerHit.Store(true)
		return true
	})
	rec.OnPairCheck = func(req drop.PairCheckRequest) drop.PairCheckResponse {
		checkHit.Store(true)
		if req.PairToken != tok {
			return drop.PairCheckResponse{Valid: false, Reason: "unpaired"}
		}
		return drop.PairCheckResponse{
			Valid:      true,
			DeviceName: "MyPhone",
			LANURL:     "http://" + ln.Addr().String(),
			TailcatURL: "tailcat://tcFakeUnreachablePeer999",
		}
	}
	go rec.Serve(ln)
	defer rec.Shutdown(context.Background())

	srcFile := filepath.Join(tmp, "fast.txt")
	if err := os.WriteFile(srcFile, []byte("lan fast path payload"), 0o644); err != nil {
		t.Fatal(err)
	}

	lanURL := "http://" + ln.Addr().String()
	cfg := config.DefaultConfig()
	cfg.DeviceName = "MacBook"
	cfg.Server.KeyFile = filepath.Join(tmp, "key.json")
	cfg.Drop.ReceiveDir = filepath.Join(tmp, "self-recv")
	cfg.Drop.SavedPeers = []config.SavedPeer{
		{
			Name:        "MyPhone",
			Addr:        "tailcat://tcFakeUnreachablePeer999",
			LANAddr:     lanURL,
			TailcatAddr: "tailcat://tcFakeUnreachablePeer999",
			PairToken:   tok,
		},
	}

	app := newApp(cfg, filepath.Join(tmp, "drift.yaml"))
	defer app.shutdownAll()
	app.saveConfig = func(string, *config.Config) error { return nil }
	app.sendDropFn = func(context.Context, *config.Config, string, string, []string, *drop.PauseController, func(drop.TransferProgress)) error {
		t.Fatal("legacy single-URL sendDropFn must NOT be used for paired peer with LANAddr")
		return nil
	}
	app.peerStatus.Set(map[string]peerPresence{
		"tailcat://tcFakeUnreachablePeer999": {Checked: true, Online: true, RouteKind: "lan"},
	})
	app.addDropPaths([]string{srcFile})

	peers := app.unifiedDropPeersPeek()
	if len(peers) != 1 {
		t.Fatalf("expected 1 unified peer, got %d", len(peers))
	}
	app.sendToPeer(peers[0])
	app.bgWG.Wait()
	if app.dropSending.Peek() {
		t.Fatal("expected dropSending=false after send completes")
	}
	if !checkHit.Load() || !offerHit.Load() {
		t.Fatalf("expected LAN /v1/pair/check and /v1/offer hit, got check=%v offer=%v", checkHit.Load(), offerHit.Load())
	}
	got, err := os.ReadFile(filepath.Join(recvDir, "fast.txt"))
	if err != nil || string(got) != "lan fast path payload" {
		t.Fatalf("expected received LAN file content, got %q err=%v", string(got), err)
	}
	st := app.peerStatus.Peek()["tailcat://tcFakeUnreachablePeer999"]
	if st.RouteKind != "lan" || !strings.Contains(st.ConnSummary, "局域网直连") {
		t.Fatalf("expected RouteKind=lan after sendToPeer, got %+v", st)
	}

	// Verify applyPeerCheckOutcome persists a refreshed PeerLANURL into savedPeers.
	app.applyPeerCheckOutcome("tailcat://tcFakeUnreachablePeer999", droptransport.PeerCheckOutcome{
		Status:     droptransport.PeerStatusOnline,
		RouteKind:  "lan",
		PeerLANURL: "http://192.168.1.99:7777",
	})
	if app.savedPeers.Peek()[0].LANAddr != "http://192.168.1.99:7777" {
		t.Fatalf("expected savedPeer LANAddr refreshed, got %q", app.savedPeers.Peek()[0].LANAddr)
	}
}

func TestBuildUnifiedDropPeersNodeKeyDeduplicationAndLANFanOut(t *testing.T) {
	saved := []config.SavedPeer{
		{
			Name:        "Pixel-9",
			NodeKey:     "nodekey:pixel9-stable",
			Addr:        "tailcat://tcPixel9",
			LANAddr:     "http://192.168.1.10:7777", // old Wi-Fi IP
			TailcatAddr: "tailcat://tcPixel9",
			PairToken:   "pair-tok-1",
			DERPNodes:   []drop.DERPNode{{Name: "HK", Host: "derp.example.com", DERPPort: 443}},
		},
	}
	// Peer moved to a new Wi-Fi IP (10.0.0.88) and is discovered via LAN multicast with the same NodeKey.
	lanPeers := []drop.PeerInfo{
		{
			DeviceName: "Pixel-9",
			NodeKey:    "nodekey:pixel9-stable",
			LANAddr:    "10.0.0.88",
			Port:       7777,
		},
	}
	status := map[string]peerPresence{
		"tailcat://tcPixel9": {Checked: true, Online: true, RouteKind: "tailcat"},
	}

	unified := buildUnifiedDropPeers(saved, lanPeers, status)
	if len(unified) != 1 {
		t.Fatalf("expected NodeKey deduplication to produce 1 unified peer (no duplicate LAN card), got %d: %+v", len(unified), unified)
	}
	if unified[0].LANAddr != "http://10.0.0.88:7777" || len(unified[0].DERPNodes) != 1 {
		t.Fatalf("expected fresh LANAddr and DERPNodes propagated, got %+v", unified[0])
	}

	// Verify fanOutDropTargets runs confirmed RouteKind=="lan" dual-stack peers in parallel.
	lanTargets := []unifiedDropPeer{
		{Name: "A", Addr: "tailcat://tcA", TailcatAddr: "tailcat://tcA", RouteKind: "lan"},
		{Name: "B", Addr: "tailcat://tcB", TailcatAddr: "tailcat://tcB", RouteKind: "lan"},
	}
	var inFlight atomic.Int32
	var maxInFlight atomic.Int32
	fanOutDropTargets(context.Background(), lanTargets, func(unifiedDropPeer) error {
		cur := inFlight.Add(1)
		for {
			prev := maxInFlight.Load()
			if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
				break
			}
		}
		time.Sleep(40 * time.Millisecond)
		inFlight.Add(-1)
		return nil
	})
	if maxInFlight.Load() < 2 {
		t.Fatalf("expected confirmed LAN dual-stack targets to fan out concurrently, maxInFlight=%d", maxInFlight.Load())
	}
}

func TestStandaloneBackupCRUDRunVersionsPruneAndSettings(t *testing.T) {
	tmp := t.TempDir()
	cfgPath := filepath.Join(tmp, "drift.yaml")
	cfg := config.DefaultConfig()
	cfg.Server.KeyFile = filepath.Join(tmp, "key.json")
	cfg.Drop.ReceiveDir = filepath.Join(tmp, "recv")

	app := newApp(cfg, cfgPath)
	defer app.shutdownAll()

	// 1. Add backup task via modal form.
	app.openAddBackup()
	app.bfName.Set("work-docs")
	app.bfLocalPath.Set(filepath.Join(tmp, "docs"))
	app.bfTarget.Set("NAS")
	app.bfConflictIdx.Set(0) // keep_versions
	app.bfMaxVersions.Set("5")
	app.bfIgnoreGit.Set(true)
	app.bfExtraIgnores.Set("*.log, dist/")
	app.saveBackupForm()

	if app.backupModalOpen.Peek() {
		t.Fatalf("expected backup modal to close, err=%q", app.bfError.Peek())
	}
	if len(app.backups.Peek()) != 1 || app.backups.Peek()[0].Name != "work-docs" {
		t.Fatalf("unexpected backups slice: %+v", app.backups.Peek())
	}

	// 2. Run backup task via injected runBackupFn and verify UI state updates.
	var gotOpts remote.BackupRunOptions
	app.runBackupFn = func(_ context.Context, _ *config.Config, opts remote.BackupRunOptions) (remote.BackupRunSummary, error) {
		gotOpts = opts
		return remote.BackupRunSummary{
			TaskName:     opts.Task.Name,
			Scanned:      10,
			Uploaded:     2,
			SkippedLocal: 8,
			BytesSent:    2048,
			ConnSummary:  "局域网直连 (2ms)",
			ScanMs:       12,
		}, nil
	}
	app.runBackupTask("work-docs", false)
	app.bgWG.Wait()
	if gotOpts.Task.Name != "work-docs" || gotOpts.FullCheck {
		t.Fatalf("unexpected runBackupFn opts: %+v", gotOpts)
	}
	st := app.backupStates.Peek()["work-docs"]
	if st.Busy || st.IsError || !strings.Contains(st.Message, "已备份 2 项") {
		t.Fatalf("unexpected backup state after run: %+v", st)
	}

	// 3. Open versions modal and prune.
	var gotPrune drop.BackupPruneRequest
	app.listBackupVersFn = func(_ context.Context, _ *config.Config, _, task string) (drop.BackupVersionsResponse, droptransport.PeerCheckOutcome, error) {
		return drop.BackupVersionsResponse{
			Task:       task,
			Count:      1,
			TotalBytes: 1024,
			Versions:   []drop.BackupVersionEntry{{VersionPath: "a~20261217-170000.txt", OrigRelPath: "a.txt", Timestamp: "20261217-170000", Size: 1024}},
		}, droptransport.PeerCheckOutcome{RouteKind: "lan"}, nil
	}
	app.pruneBackupVersFn = func(_ context.Context, _ *config.Config, _ string, req drop.BackupPruneRequest) (drop.BackupPruneResponse, droptransport.PeerCheckOutcome, error) {
		gotPrune = req
		return drop.BackupPruneResponse{Task: req.Task, Deleted: 1, FreedBytes: 1024}, droptransport.PeerCheckOutcome{RouteKind: "lan"}, nil
	}
	app.openBackupVersions("work-docs")
	app.bgWG.Wait()
	if len(app.bvVersions.Peek()) != 1 || app.bvTotalBytes.Peek() != 1024 {
		t.Fatalf("unexpected loaded versions: %+v bytes=%d", app.bvVersions.Peek(), app.bvTotalBytes.Peek())
	}
	app.pruneBackupVersions(drop.BackupPruneRequest{All: true})
	app.bgWG.Wait()
	if !gotPrune.All || gotPrune.Task != "work-docs" {
		t.Fatalf("unexpected prune request: %+v", gotPrune)
	}

	// 4. Settings backup dir persistence.
	customBackupDir := filepath.Join(tmp, "custom-backups")
	app.setBackupDir.Set(customBackupDir)
	app.saveSettingsForm()
	if app.cfg.Drop.BackupDir != customBackupDir {
		t.Fatalf("expected backup dir persisted, got %+v", app.cfg.Drop)
	}

	// 5. Delete backup task.
	app.requestDeleteBackup("work-docs")
	app.confirmDeleteBackup()
	if len(app.backups.Peek()) != 0 {
		t.Fatalf("expected 0 backups after delete, got %+v", app.backups.Peek())
	}
}

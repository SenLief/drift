package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"runtime"
	"syscall"

	"github.com/drift/drift/internal/config"
	"github.com/drift/drift/internal/drop"
	"github.com/drift/drift/internal/fsutil"
	"github.com/drift/drift/internal/mcpserver"
	"github.com/drift/drift/internal/version"
	"github.com/egoist/mygo"
	"github.com/egoist/mygo/ui"
)

func main() {
	fsutil.TuneMemory(192)
	if len(os.Args) > 1 && (os.Args[1] == "version" || os.Args[1] == "--version" || os.Args[1] == "-v") {
		fmt.Printf("drift-gui %s\n", version.Full())
		return
	}
	// Headless MCP stdio mode: allows pointing Antigravity / AI MCP config directly at
	// Drift.app/Contents/MacOS/Drift with args ["mcp"] and env DRIFT_MCP_KEY without launching GUI.
	if len(os.Args) > 1 && os.Args[1] == "mcp" {
		log.SetOutput(os.Stderr)
		cfgPath := config.DefaultConfigPath()
		if len(os.Args) > 2 && os.Args[2] == "config" {
			cfg, err := config.Load(cfgPath)
			if err != nil {
				cfg = config.DefaultConfig()
			}
			key, _, err := config.EnsureMCPKey(cfgPath, cfg)
			if err != nil {
				fmt.Fprintf(os.Stderr, "Drift MCP config error: %v\n", err)
				os.Exit(1)
			}
			fmt.Println(mcpserver.ConfigSnippetJSON("", key))
			return
		}
		if len(os.Args) > 2 && os.Args[2] == "keygen" {
			cfg, err := config.Load(cfgPath)
			if err != nil {
				cfg = config.DefaultConfig()
			}
			key, err := config.GenerateMCPKey()
			if err != nil {
				fmt.Fprintf(os.Stderr, "Drift MCP keygen error: %v\n", err)
				os.Exit(1)
			}
			cfg.MCP.APIKey = key
			if err := config.Save(cfgPath, cfg); err != nil {
				fmt.Fprintf(os.Stderr, "Drift MCP keygen save error: %v\n", err)
				os.Exit(1)
			}
			fmt.Println(mcpserver.ConfigSnippetJSON("", key))
			return
		}
		providedKey := os.Getenv(mcpserver.EnvAPIKey)
		if providedKey == "" {
			providedKey = os.Getenv(mcpserver.LegacyEnvAPIKey)
		}
		for i := 2; i < len(os.Args); i++ {
			if os.Args[i] == "--api-key" && i+1 < len(os.Args) {
				providedKey = os.Args[i+1]
				break
			}
		}
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		if err := mcpserver.NewWithKey(cfgPath, providedKey).ServeStdio(ctx, os.Stdin, os.Stdout); err != nil {
			fmt.Fprintf(os.Stderr, "Drift MCP error: %v\n", err)
			os.Exit(1)
		}
		return
	}

	// Keep GUI launches quiet unless DRIFT_DEBUG=1 is explicitly set.
	if os.Getenv("DRIFT_DEBUG") == "" && os.Getenv("AGSYNC_DEBUG") == "" {
		log.SetOutput(io.Discard)
	}
	cfgPath := config.DefaultConfigPath()
	cfg, err := config.Load(cfgPath)
	if err != nil {
		cfg = config.DefaultConfig()
	}
	app := newApp(cfg, cfgPath)

	mygo.App.SetName("Drift")
	mygo.App.OnBeforeQuit(func(*mygo.QuitEvent) {
		app.quitting = true
	})

	mygo.App.WhenReady(func() {
		_ = mygo.App.Dock.SetIcon(appIconPNG)

		win := mygo.NewWindow(mygo.WindowOptions{
			Title:     "Drift",
			Width:     1060,
			Height:    700,
			MinWidth:  800,
			MinHeight: 540,
			StateKey:  "drift-main",
			Content:   ui.View(app.view),
		})
		app.win = win
		app.runOnMain = win.Update

		// Prompt the user natively when AutoAccept is off and an incoming Drop offer arrives.
		app.confirmOffer = func(o drop.OfferRequest) bool {
			if o.Text != "" {
				preview := o.Text
				if len([]rune(preview)) > 120 {
					preview = string([]rune(preview)[:120]) + "…"
				}
				res, err := mygo.Dialog.Message(mygo.MessageOptions{
					Parent:        win,
					Type:          mygo.MessageQuestion,
					Title:         "收到文本快传请求",
					Message:       fmt.Sprintf("设备「%s」向你发送了一段文本", o.SenderName),
					Detail:        preview,
					Buttons:       []string{"拒绝", "接收"},
					DefaultButton: 1,
					CancelButton:  0,
				})
				return err == nil && res.Button == 1
			}
			var total int64
			for _, f := range o.Files {
				total += f.Size
			}
			res, err := mygo.Dialog.Message(mygo.MessageOptions{
				Parent:        win,
				Type:          mygo.MessageQuestion,
				Title:         "收到文件快传请求",
				Message:       fmt.Sprintf("设备「%s」想要向你发送 %d 个文件", o.SenderName, len(o.Files)),
				Detail:        fmt.Sprintf("总大小约 %.2f MB，接收后将保存至 %s", float64(total)/(1024*1024), app.cfg.Drop.ReceiveDir),
				Buttons:       []string{"拒绝", "接收"},
				DefaultButton: 1,
				CancelButton:  0,
			})
			return err == nil && res.Button == 1
		}

		win.OnClose(func(e *mygo.CloseEvent) {
			if !app.quitting {
				e.PreventDefault()
				win.Hide()
			}
		})
		mygo.App.OnActivate(func(hasVisibleWindows bool) {
			if !hasVisibleWindows {
				win.Show()
				win.Focus()
			}
		})

		toggleWindow := func() {
			if win.IsVisible() {
				win.Hide()
			} else {
				win.Show()
				win.Focus()
			}
		}

		tray, err := mygo.NewTray(mygo.TrayOptions{
			Icon:           trayIcon(),
			IconIsTemplate: true,
			ToolTip:        "Drift — 文件同步与极速快传",
		})
		if err != nil {
			app.appendLog("info", "Tray", "系统托盘不可用: "+err.Error())
		} else {
			menu := mygo.NewMenu([]*mygo.MenuItem{
				{Label: "显示 / 隐藏主窗口", Click: func(*mygo.MenuItem, *mygo.Window) { toggleWindow() }},
				mygo.Separator(),
				{Label: "启动 / 停止自动同步盘", Click: func(*mygo.MenuItem, *mygo.Window) {
					win.Update(app.toggleDriveDaemon)
				}},
				{Label: "开启 / 关闭快传接收", Click: func(*mygo.MenuItem, *mygo.Window) {
					win.Update(app.toggleDropServer)
				}},
				{Label: "打开快传接收目录", Click: func(*mygo.MenuItem, *mygo.Window) {
					win.Update(func() {
						app.openFolder(app.activeReceiveDir.Peek(), true)
					})
				}},
				mygo.Separator(),
				{Role: mygo.RoleQuit},
			})
			if runtime.GOOS == "linux" {
				tray.SetMenu(menu)
				tray.OnClick(toggleWindow)
			} else {
				tray.OnClick(toggleWindow)
				tray.OnRightClick(func() {
					tray.SetMenu(menu)
					defer tray.SetMenu(nil)
					tray.PopUpMenu()
				})
			}
			mygo.App.OnWillQuit(func(*mygo.QuitEvent) {
				tray.Destroy()
			})
		}

		app.startBackgroundServices()

		mygo.App.OnWillQuit(func(*mygo.QuitEvent) {
			app.bgCancel()
		})
	})

	runErr := mygo.App.Run()
	app.shutdownAll()
	if runErr != nil {
		fmt.Fprintf(os.Stderr, "Drift GUI error: %v\n", runErr)
		os.Exit(1)
	}
}

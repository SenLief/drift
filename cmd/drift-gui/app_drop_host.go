package main

import (
	"fmt"
	"maps"
	"path/filepath"
	"strings"
	"time"

	"github.com/drift/drift/internal/config"
	"github.com/drift/drift/internal/drop"
	"github.com/drift/drift/internal/dropengine"
	"github.com/drift/drift/internal/droptransport"
	"github.com/drift/drift/internal/remote"
	"github.com/drift/drift/internal/tunnel"
	"github.com/egoist/mygo/ui"
	qrcode "github.com/skip2/go-qrcode"
)

// --- Drop Server & Resumable Transfer ---

func (a *driftApp) isDropServerRunning() bool {
	return a.dropHost.IsLANRunning()
}

func (a *driftApp) isTailcatDropRunning() bool {
	return a.dropHost.IsTailcatRunning()
}

func (a *driftApp) handleIncomingDropOffer(o drop.OfferRequest) bool {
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
}

func (a *driftApp) onDropRecvProgress(p drop.TransferProgress) {
	a.runOnMain(func() {
		if p.BackupTask != "" {
			a.backupRecvProg.Set(p)
			return
		}
		a.dropRecvProg.Set(p)
	})
}

func (a *driftApp) onDropFileReceived(savedPath string) {
	a.runOnMain(func() {
		nowStr := time.Now().Format("15:04:05")
		name := filepath.Base(savedPath)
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

func (a *driftApp) onDropTextReceived(senderName, text string) {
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

func trustedPeerToSavedPeer(p dropengine.TrustedPeer) config.SavedPeer {
	return config.SavedPeer{
		Name:        p.Name,
		NodeKey:     p.NodeKey,
		Addr:        p.Addr,
		LANAddr:     p.LANAddr,
		TailcatAddr: p.TailcatAddr,
		PairToken:   p.PairToken,
		DERPNodes:   p.DERPNodes,
	}
}

func (a *driftApp) syncTrustedPairsFromSlice(peers []config.SavedPeer) {
	trusted := make([]dropengine.TrustedPeer, 0, len(peers))
	for _, p := range peers {
		trusted = append(trusted, dropengine.TrustedPeer{
			Name:        p.Name,
			NodeKey:     p.NodeKey,
			Addr:        p.Addr,
			LANAddr:     p.LANAddr,
			TailcatAddr: p.TailcatAddr,
			PairToken:   p.PairToken,
			DERPNodes:   p.DERPNodes,
		})
	}
	a.dropPairs.SetTrusted(trusted)
}

func (a *driftApp) activeCustomDERPNodes() []drop.DERPNode {
	if !a.cfg.Server.EffectiveUseCustomDERP() {
		return nil
	}
	return tunnel.EnabledDERPNodes(a.cfg.Server.CustomDERPNodes)
}

func (a *driftApp) currentSelfLANURL(forceRefresh bool) string {
	hostPrev := a.dropHost.State().LANURL
	curSig := strings.TrimSpace(a.dropListenURL.Peek())
	// Respect explicit overrides (e.g. unit tests) when dropListenURL differs from hostPrev.
	if hostPrev == "" || curSig != hostPrev {
		return curSig
	}
	var next string
	var changed bool
	if forceRefresh {
		next, changed = a.dropHost.RefreshLANURLNow()
	} else {
		next, changed = a.dropHost.RefreshLANURL()
	}
	// Note: dropHost.RefreshLANURL already emits HostState -> applyDropHostState on main.
	if changed && next != "" {
		return next
	}
	return curSig
}

func (a *driftApp) selfDropAnnounce() droptransport.SelfAnnounce {
	lanURL := a.currentSelfLANURL(false)
	lanURLs := a.dropHost.State().LANURLs
	if len(lanURLs) == 0 && lanURL != "" {
		lanURLs = []string{lanURL}
	}
	return droptransport.SelfAnnounce{
		DeviceName: a.cfg.DeviceName,
		NodeKey:    a.nodeKey,
		LANURL:     lanURL,
		LANURLs:    lanURLs,
		TailcatURL: strings.TrimSpace(a.dropTailcatURL.Peek()),
		DERPNodes:  a.activeCustomDERPNodes(),
	}
}

func (a *driftApp) onDesktopNetworkChanged(_, nextIPs []string) {
	remote.ResetLANSyncCache()
	droptransport.ResetLANDropCache()
	droptransport.EvictIdle()
	a.notifyDriveWorkersNetworkChanged()

	if a.isDropServerRunning() {
		a.dropHost.RefreshLANAnnouncer(dropengine.LANConfig{
			Port:           a.cfg.Drop.Port,
			ReceiveDir:     a.cfg.Drop.ReceiveDir,
			EnableAnnounce: a.cfg.Drop.EnableLAN,
			DeviceName:     a.cfg.DeviceName,
			NodeKey:        a.nodeKey,
			MulticastAddr:  a.cfg.Drop.MulticastAddr,
		})
	}

	ipDesc := "无局域网地址"
	if len(nextIPs) > 0 {
		ipDesc = strings.Join(nextIPs, ", ")
	}
	a.runOnMain(func() {
		a.appendLog("info", "Net", "检测到网络切换 ("+ipDesc+")，已重置局域网缓存并重新探测")
		if len(nextIPs) > 0 && len(a.savedPeers.Peek()) > 0 && !a.dropScanning.Peek() && !a.dropSending.Peek() {
			a.refreshDropPeers()
		}
	})
}

func (a *driftApp) handleDropPairRequest(req drop.PairRequest) drop.PairResponse {
	return a.dropPairs.HandlePairRequest(req, a.selfDropAnnounce(), func(p dropengine.TrustedPeer) {
		sp := trustedPeerToSavedPeer(p)
		a.runOnMain(func() {
			a.upsertSavedPeerOnMain(sp, true)
			a.closeDropQR()
			a.appendLog("ok", "Drop", fmt.Sprintf("已与「%s」完成双向配对并加入常用设备", sp.Name))
			a.toast("已与 " + sp.Name + " 完成双向配对")
		})
	})
}

func (a *driftApp) handleDropPairCheck(req drop.PairCheckRequest) drop.PairCheckResponse {
	return a.dropPairs.HandlePairCheck(req, a.selfDropAnnounce(), func(p dropengine.TrustedPeer) {
		sp := trustedPeerToSavedPeer(p)
		a.runOnMain(func() {
			a.upsertSavedPeerOnMain(sp, false)
		})
	})
}

func (a *driftApp) upsertSavedPeerOnMain(sp config.SavedPeer, markOnline bool) {
	primary := sp.PrimaryAddr()
	if primary == "" {
		return
	}
	sp.Addr = primary
	cur := append([]config.SavedPeer(nil), a.savedPeers.Peek()...)
	replaced := false
	oldPrimary := ""
	for i := range cur {
		if (sp.NodeKey != "" && cur[i].NodeKey == sp.NodeKey) ||
			(sp.PairToken != "" && cur[i].PairToken == sp.PairToken) ||
			cur[i].PrimaryAddr() == primary ||
			(sp.LANAddr != "" && cur[i].LANAddr == sp.LANAddr) {
			oldPrimary = cur[i].PrimaryAddr()
			if sp.NodeKey == "" {
				sp.NodeKey = cur[i].NodeKey
			}
			if sp.LANAddr == "" {
				sp.LANAddr = cur[i].LANAddr
			}
			if sp.TailcatAddr == "" {
				sp.TailcatAddr = cur[i].TailcatAddr
			}
			if len(sp.DERPNodes) == 0 {
				sp.DERPNodes = cur[i].DERPNodes
			}
			sp.Addr = sp.PrimaryAddr()
			primary = sp.Addr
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

	if oldPrimary != "" && oldPrimary != primary {
		if stMap := a.peerStatus.Peek(); stMap != nil {
			if prev, ok := stMap[oldPrimary]; ok {
				next := maps.Clone(stMap)
				delete(next, oldPrimary)
				next[primary] = prev
				a.peerStatus.Set(next)
			}
		}
		if selMap := a.selectedTargets.Peek(); selMap[oldPrimary] {
			nextSel := maps.Clone(selMap)
			delete(nextSel, oldPrimary)
			nextSel[primary] = true
			a.selectedTargets.Set(nextSel)
		}
	}

	if markOnline {
		next := maps.Clone(a.peerStatus.Peek())
		if next == nil {
			next = make(map[string]peerPresence, 1)
		}
		routeKind := "tailcat"
		if sp.LANAddr != "" && sp.TailcatAddr == "" {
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

func (a *driftApp) setUnifiedDropEnabled(want bool) {
	if a.syncingDropSignals {
		return
	}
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

func (a *driftApp) applyDropHostState(st dropengine.HostState) {
	a.syncingDropSignals = true
	defer func() { a.syncingDropSignals = false }()

	prevTCURL := a.dropTailcatURL.Peek()
	if st.LANPort > 0 {
		a.activeDropPort.Set(st.LANPort)
	}
	a.dropListenURL.Set(st.LANURL)
	a.dropErr.Set(st.LANError)
	if a.dropServerOn.Peek() != st.LANRunning {
		a.dropServerOn.Set(st.LANRunning)
	}

	tcOn := st.TailcatRunning || st.TailcatBusy
	a.dropTailcatBusy.Set(st.TailcatBusy)
	a.dropTailcatURL.Set(st.TailcatURL)
	a.dropTailcatErr.Set(st.TailcatError)
	if a.dropTailcatOn.Peek() != tcOn {
		a.dropTailcatOn.Set(tcOn)
	}
	if st.ActiveDERP != "" {
		a.activeDERPLabel.Set(st.ActiveDERP)
	}
	if (st.LANRunning || tcOn) && !a.dropUnifiedOn.Peek() {
		a.dropUnifiedOn.Set(true)
	}
	if st.TailcatURL != "" && st.TailcatURL != prevTCURL {
		a.refreshOpenPairingQR()
	}
}

func (a *driftApp) setDropServerEnabled(want bool) {
	if a.syncingDropSignals || want == a.isDropServerRunning() {
		return
	}
	if want {
		a.startDropServer()
	} else {
		a.stopDropServer()
	}
}

func (a *driftApp) toggleUnifiedDrop() {
	a.dropUnifiedOn.Set(!a.dropUnifiedOn.Peek())
}

func (a *driftApp) startDropServer() {
	if a.isDropServerRunning() {
		return
	}
	st, err := a.dropHost.StartLAN(dropengine.LANConfig{
		Port:           a.cfg.Drop.Port,
		ReceiveDir:     a.cfg.Drop.ReceiveDir,
		EnableAnnounce: a.cfg.Drop.EnableLAN,
		DeviceName:     a.cfg.DeviceName,
		NodeKey:        a.nodeKey,
		MulticastAddr:  a.cfg.Drop.MulticastAddr,
	})
	a.applyDropHostState(st)
	if err != nil {
		a.toastError("启动接收服务失败: " + err.Error())
		return
	}
	a.toast(fmt.Sprintf("快传接收已开启 (%s)", st.LANURL))
}

func (a *driftApp) stopDropServer() {
	wasRunning := a.dropHost.StopLAN()
	a.applyDropHostState(a.dropHost.State())
	if wasRunning {
		a.toast("局域网快传已关闭")
	}
}

func (a *driftApp) setTailcatDropEnabled(want bool) {
	if a.syncingDropSignals || want == a.isTailcatDropRunning() {
		return
	}
	if want {
		a.startTailcatDropServer()
	} else {
		a.stopTailcatDropServer()
	}
}

func (a *driftApp) startTailcatDropServer() {
	if a.isTailcatDropRunning() {
		return
	}
	err := a.dropHost.StartTailcat(dropengine.TailcatConfig{
		ReceiveDir:   a.cfg.Drop.ReceiveDir,
		KeyFile:      tunnel.DropKeyFile(a.cfg.Server.KeyFile),
		AllowPeers:   append([]string(nil), a.cfg.Server.AllowPeers...),
		PresharedKey: a.cfg.Server.Preshared,
		DERPConfig: tunnel.CustomDERPConfig{
			Enabled:          a.cfg.Server.EffectiveUseCustomDERP(),
			FallbackToPublic: a.cfg.Server.DERPFallbackPublic,
			Nodes:            append([]drop.DERPNode(nil), a.cfg.Server.CustomDERPNodes...),
			LegacyMapJSON:    a.cfg.Server.DERPMapJSON,
		},
		StartServerFn: a.startDropTailcatFn,
	})
	a.applyDropHostState(a.dropHost.State())
	if err != nil {
		a.toastError("创建接收目录失败")
	}
}

func (a *driftApp) stopTailcatDropServer() {
	wasActive := a.dropHost.StopTailcat()
	a.applyDropHostState(a.dropHost.State())
	if wasActive {
		a.toast("跨网 P2P 接收已关闭")
	}
}

func (a *driftApp) copyListenURL() {
	u := strings.TrimSpace(a.dropListenURL.Peek())
	if u == "" {
		return
	}
	a.writeClipboard(u)
	a.appendLog("info", "Drop", "已复制局域网接收地址: "+u)
	a.toast("已复制 " + u)
}

func (a *driftApp) copyTailcatURL() {
	u := strings.TrimSpace(a.dropTailcatURL.Peek())
	if u == "" {
		return
	}
	a.writeClipboard(u)
	a.appendLog("info", "Drop", "已复制跨网 P2P 接收码")
	a.toast("已复制跨网 P2P 接收码")
}

func (a *driftApp) openDropQR() {
	if !a.isDropServerRunning() && !a.isTailcatDropRunning() {
		a.setUnifiedDropEnabled(true)
	}
	lanURL := a.currentSelfLANURL(true)
	tcURL := strings.TrimSpace(a.dropTailcatURL.Peek())
	if lanURL == "" && tcURL == "" {
		a.toastError("请先开启快传接收服务")
		return
	}

	code := a.dropPairs.IssueCode(5 * time.Minute)
	a.renderPairingQR(code)
}

func (a *driftApp) renderPairingQR(code string) {
	devName := strings.TrimSpace(a.cfg.DeviceName)
	lanURL := a.currentSelfLANURL(false)
	tcURL := strings.TrimSpace(a.dropTailcatURL.Peek())

	payload := drop.BuildPairingQR(devName, lanURL, tcURL, code)
	if payload == "" {
		return
	}
	var subtitle string
	switch {
	case lanURL != "" && tcURL != "":
		subtitle = "统一配对码（同局域网毫秒直连，跨网自动走 P2P/DERP，5 分钟内有效）"
	case lanURL != "" && a.dropTailcatBusy.Peek():
		subtitle = "局域网已就绪，跨网通道连接中（就绪后二维码自动更新）…"
	case tcURL != "":
		subtitle = "跨网配对码（自动走 P2P/DERP 中继，5 分钟内有效）"
	default:
		subtitle = "局域网配对码（5 分钟内有效）"
	}
	a.renderQRModal("扫码双向配对", subtitle, payload)
}

func (a *driftApp) refreshOpenPairingQR() {
	if !a.qrModalOpen.Peek() {
		return
	}
	code := a.dropPairs.ActiveQRCode()
	if code == "" {
		return
	}
	a.renderPairingQR(code)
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

func (a *driftApp) renderQRModal(title, subtitle, payload string) {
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

func (a *driftApp) closeDropQR() {
	a.qrModalOpen.Set(false)
	a.qrModalBitmap.Set(nil)
	a.dropPairs.ClearActiveQRCode()
}

func (a *driftApp) copyQRPayload() {
	p := strings.TrimSpace(a.qrModalPayload.Peek())
	if p == "" {
		return
	}
	a.writeClipboard(p)
	a.toast("已复制配对地址")
}

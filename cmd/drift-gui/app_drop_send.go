package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/drift/drift/internal/config"
	"github.com/drift/drift/internal/drop"
	"github.com/drift/drift/internal/dropengine"
	"github.com/drift/drift/internal/droptransport"
	"github.com/drift/drift/internal/tunnel"
	"github.com/egoist/mygo"
)

// --- Saved Remote Peers (Contacts Book) ---

func (a *driftApp) openAddSavedPeer(prefillAddr string) {
	a.peerFormName.Set("")
	a.peerFormAddr.Set(strings.TrimSpace(prefillAddr))
	a.peerFormErr.Set("")
	a.peerModalOpen.Set(true)
}

func (a *driftApp) savePeerForm() {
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

func (a *driftApp) probeSingleSavedPeer(addr, name string) {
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

func (a *driftApp) deleteSavedPeer(addr string) {
	cur := a.savedPeers.Peek()
	next := make([]config.SavedPeer, 0, len(cur))
	removedName := addr
	for _, sp := range cur {
		if sp.Addr == addr || sp.PrimaryAddr() == addr || (sp.NodeKey != "" && sp.NodeKey == addr) {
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
	a.appendLog("info", "Drop", "已移除常用设备 "+removedName)
	a.toast("已移除设备 " + removedName)
}

func (a *driftApp) toggleDropTarget(p unifiedDropPeer) {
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

func (a *driftApp) selectAllOnlineTargets() {
	sel := make(map[string]bool)
	for _, p := range a.unifiedDropPeersPeek() {
		if p.Online {
			sel[p.Addr] = true
		}
	}
	a.selectedTargets.Set(sel)
}

func (a *driftApp) clearSelectedTargets() {
	a.selectedTargets.Set(map[string]bool{})
}

func (a *driftApp) toggleSelectAllOnlineTargets() {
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

func (a *driftApp) pruneOfflineSelections() {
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
	lanByNodeKey := make(map[string]drop.PeerInfo, len(lanPeers))
	lanByAddr := make(map[string]drop.PeerInfo, len(lanPeers))
	for _, lp := range lanPeers {
		if u := lp.HTTPURL(); u != "" {
			if lp.NodeKey != "" {
				lanByNodeKey[lp.NodeKey] = lp
			}
			lanByAddr[u] = lp
		}
	}

	usedLAN := make(map[string]bool, len(lanPeers))
	out := make([]unifiedDropPeer, 0, len(saved)+len(lanPeers))

	for _, sp := range saved {
		primary := sp.PrimaryAddr()
		lan := sp.EffectiveLANAddr()
		tc := sp.EffectiveTailcatAddr()
		item := unifiedDropPeer{
			Key:         primary,
			Name:        sp.Name,
			Addr:        primary,
			LANAddr:     lan,
			TailcatAddr: tc,
			PairToken:   strings.TrimSpace(sp.PairToken),
			NodeKey:     strings.TrimSpace(sp.NodeKey),
			DERPNodes:   sp.DERPNodes,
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
		var matchedLP drop.PeerInfo
		matched := false
		if item.NodeKey != "" {
			if lp, ok := lanByNodeKey[item.NodeKey]; ok {
				matchedLP = lp
				matched = true
			}
		}
		if !matched && lan != "" {
			if lp, ok := lanByAddr[lan]; ok {
				matchedLP = lp
				matched = true
			}
		}
		if !matched {
			if lp, ok := lanByAddr[primary]; ok {
				matchedLP = lp
				matched = true
			}
		}
		if matched {
			usedLAN[matchedLP.NodeKey] = true
			if item.NodeKey == "" {
				item.NodeKey = matchedLP.NodeKey
			}
			if liveLAN := matchedLP.HTTPURL(); liveLAN != "" {
				item.LANAddr = liveLAN
				item.IsLAN = true
			}
			if !item.Unpaired && !item.Checked {
				item.Online = true
				item.Checked = true
				item.RouteKind = "lan"
			}
		}
		out = append(out, item)
	}

	for _, lp := range lanPeers {
		addr := lp.HTTPURL()
		if usedLAN[lp.NodeKey] || addr == "" {
			continue
		}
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

func (a *driftApp) unifiedDropPeers() []unifiedDropPeer {
	return buildUnifiedDropPeers(a.savedPeers.Get(), a.peers.Get(), a.peerStatus.Get())
}

func (a *driftApp) unifiedDropPeersPeek() []unifiedDropPeer {
	return buildUnifiedDropPeers(a.savedPeers.Peek(), a.peers.Peek(), a.peerStatus.Peek())
}

func (a *driftApp) selectedOnlineTargets() []unifiedDropPeer {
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

func (a *driftApp) selectedOnlineTargetsPeek() []unifiedDropPeer {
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

func (a *driftApp) onlineDropPeerCount() int {
	n := 0
	for _, p := range a.unifiedDropPeers() {
		if p.Online {
			n++
		}
	}
	return n
}

func (a *driftApp) refreshDropPeers() {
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
		droptransport.ResetLANDropCache()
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
			lan := sp.EffectiveLANAddr()
			tc := sp.EffectiveTailcatAddr()
			if sp.PairToken != "" || (lan != "" && tc != "") {
				out := a.verifyPeerFn(a.bgCtx, cfgCopy.Server.KeyFile, droptransport.PeerRoute{
					NodeKey:     sp.NodeKey,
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
					if nextSP, changed := mergePeerCheckIntoSavedPeer(sp, out); changed {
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

		// 2-3. Probe saved peers via shared transport-aware fan-out (LAN concurrent, Tailcat sequential).
		peersToCheck := make([]config.SavedPeer, 0, len(savedSnap))
		for _, sp := range savedSnap {
			if sendingNow && dropengine.NeedsTailcatSerialization("", sp.TailcatAddr, sp.PrimaryAddr()) {
				continue
			}
			peersToCheck = append(peersToCheck, sp)
		}
		if len(peersToCheck) > 0 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				dropengine.FanOutByTransport(
					peersToCheck,
					func(sp config.SavedPeer) bool {
						return dropengine.NeedsTailcatSerialization("", sp.TailcatAddr, sp.PrimaryAddr())
					},
					func(sp config.SavedPeer) struct{} {
						if a.bgCtx.Err() == nil {
							checkSaved(sp)
						}
						return struct{}{}
					},
				)
			}()
		}

		wg.Wait()

		// 4. If LAN multicast discovered a saved peer by NodeKey at a fresh IP while the
		// concurrent verify fell back to Tailcat or offline, immediately upgrade it to LAN.
		if len(lanFound) > 0 && a.bgCtx.Err() == nil {
			lanByNK := make(map[string]string, len(lanFound))
			for _, lp := range lanFound {
				if u := lp.HTTPURL(); lp.NodeKey != "" && u != "" {
					lanByNK[lp.NodeKey] = u
					droptransport.ClearLANDropNegativeCache(u)
				}
			}
			for _, sp := range savedSnap {
				if sp.NodeKey == "" {
					continue
				}
				freshLAN, ok := lanByNK[sp.NodeKey]
				if !ok || freshLAN == sp.LANAddr {
					continue
				}
				primary := sp.PrimaryAddr()
				st := probed[primary]
				if st.Unpaired || (st.Online && st.RouteKind == "lan") {
					continue
				}
				spUpd := sp
				spUpd.LANAddr = freshLAN
				mu.Lock()
				beforeUpdated := len(updatedPeers)
				mu.Unlock()
				checkSaved(spUpd)
				mu.Lock()
				if curSt := probed[primary]; curSt.Online && curSt.RouteKind == "lan" && len(updatedPeers) == beforeUpdated {
					updatedPeers = append(updatedPeers, spUpd)
				}
				mu.Unlock()
			}
		}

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

func (a *driftApp) addDropPaths(paths []string) {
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
		isBundle := drop.IsMacOSAppBundle(clean)
		cur = append(cur, pendingDropItem{
			Path:     clean,
			Name:     filepath.Base(clean),
			IsDir:    fi.IsDir() && !isBundle,
			IsBundle: isBundle,
			Size:     fi.Size(),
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

func (a *driftApp) removeDropQueueItem(path string) {
	cur := a.dropQueue.Peek()
	next := make([]pendingDropItem, 0, len(cur))
	for _, it := range cur {
		if it.Path != path {
			next = append(next, it)
		}
	}
	a.dropQueue.Set(next)
}

func (a *driftApp) clearDropQueue() {
	a.dropQueue.Set([]pendingDropItem{})
}

func (a *driftApp) pickDropItems(directory bool) {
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

func (a *driftApp) sendDropQueue(explicitURL, explicitLabel string) {
	a.sendDropQueueToTargets(a.resolveTargetsOrFallback(explicitURL, explicitLabel))
}

func (a *driftApp) sendDropQueueToTargets(targets []unifiedDropPeer) {
	items := a.dropQueue.Peek()
	if len(items) == 0 {
		a.toastError("请先添加要发送的文件或文件夹")
		return
	}
	paths := make([]string, 0, len(items))
	for _, it := range items {
		paths = append(paths, it.Path)
	}
	a.sendPathsToTargets(paths, targets)
}

func (a *driftApp) sendToPeer(p unifiedDropPeer) {
	if !p.Online {
		a.toastError(fmt.Sprintf("「%s」当前离线，无法发送", p.Name))
		return
	}
	if a.dropSendMode.Peek() == 1 {
		a.sendDropTextToTargets(a.dropTextInput.Peek(), []unifiedDropPeer{p})
		return
	}
	a.sendDropQueueToTargets([]unifiedDropPeer{p})
}

func (a *driftApp) togglePauseDropSend() {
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

func (a *driftApp) cancelDropSend() {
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

// fanOutDropTargets executes fn across targets: confirmed LAN targets run in parallel,
// while Tailcat (or unconfirmed dual-stack) targets run sequentially so they never fight
// over the primary key on DERP.
func fanOutDropTargets(ctx context.Context, targets []unifiedDropPeer, fn func(t unifiedDropPeer) error) []dropTargetResult {
	return dropengine.FanOutByTransport(
		targets,
		func(t unifiedDropPeer) bool {
			return dropengine.NeedsTailcatSerialization(t.RouteKind, t.TailcatAddr, t.Addr)
		},
		func(tgt unifiedDropPeer) dropTargetResult {
			if ctx.Err() != nil {
				return dropTargetResult{peer: tgt, err: ctx.Err()}
			}
			return dropTargetResult{peer: tgt, err: fn(tgt)}
		},
	)
}

func (a *driftApp) resolveTargetsOrFallback(explicitURL, explicitLabel string) []unifiedDropPeer {
	if explicitURL != "" {
		norm := config.NormalizeDropAddr(explicitURL)
		for _, p := range a.unifiedDropPeersPeek() {
			if p.Addr == explicitURL || p.Addr == norm || p.Key == explicitURL || p.Key == norm ||
				(p.LANAddr != "" && p.LANAddr == explicitURL) ||
				(p.TailcatAddr != "" && p.TailcatAddr == norm) {
				if explicitLabel != "" && p.Name == "" {
					p.Name = explicitLabel
				}
				return []unifiedDropPeer{p}
			}
		}
		return []unifiedDropPeer{{Addr: explicitURL, Name: explicitLabel, Online: true}}
	}
	return a.selectedOnlineTargetsPeek()
}

func (a *driftApp) sendPathsToTargets(paths []string, targets []unifiedDropPeer) {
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
					NodeKey:     t.NodeKey,
					LANAddr:     t.LANAddr,
					TailcatAddr: t.TailcatAddr,
					PairToken:   t.PairToken,
					DERPNodes:   t.DERPNodes,
					Self:        selfAnn,
					PeerName:    peerLabel,
					Paths:       pathsCopy,
					Pause:           pauseCtrl,
					OnProgress:      progressFn,
					OnRouteResolved: a.onDropRouteResolved(targetKey, "发送通道", peerLabel),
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

func (a *driftApp) markPeerUnpaired(addr string) {
	next := maps.Clone(a.peerStatus.Peek())
	if next == nil {
		next = make(map[string]peerPresence, 1)
	}
	next[addr] = peerPresence{Checked: true, Online: false, Unpaired: true}
	a.peerStatus.Set(next)
	a.pruneOfflineSelections()
}

func mergePeerCheckIntoSavedPeer(sp config.SavedPeer, out droptransport.PeerCheckOutcome) (config.SavedPeer, bool) {
	changed := false
	nextSP := sp
	if out.PeerName != "" && out.PeerName != sp.Name {
		nextSP.Name = out.PeerName
		changed = true
	}
	if out.PeerNodeKey != "" && out.PeerNodeKey != sp.NodeKey {
		nextSP.NodeKey = out.PeerNodeKey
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
	return nextSP, changed
}

func (a *driftApp) onDropRouteResolved(targetKey, kindLabel, peerLabel string) func(droptransport.PeerCheckOutcome) {
	return func(out droptransport.PeerCheckOutcome) {
		routeDesc := out.FormatLogSummary()
		a.runOnMain(func() {
			a.applyPeerCheckOutcome(targetKey, out)
			if out.Status == droptransport.PeerStatusOnline && routeDesc != "" {
				a.appendLog("info", "Drop", fmt.Sprintf("%s -> %s：%s", kindLabel, peerLabel, routeDesc))
			}
		})
	}
}

func (a *driftApp) applyPeerCheckOutcome(primary string, out droptransport.PeerCheckOutcome) {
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

	if out.Status != droptransport.PeerStatusOnline {
		return
	}
	// Persist any refreshed NodeKey/LAN/Tailcat/DERP endpoints returned by /v1/pair/check so
	// subsequent transfers immediately hit the peer's latest LAN address.
	for _, sp := range a.savedPeers.Peek() {
		if sp.PrimaryAddr() != primary && (out.PeerNodeKey == "" || sp.NodeKey != out.PeerNodeKey) {
			continue
		}
		if nextSP, changed := mergePeerCheckIntoSavedPeer(sp, out); changed {
			a.upsertSavedPeerOnMain(nextSP, false)
		}
		break
	}
}

func (a *driftApp) appendDropHistory(item dropHistoryItem) {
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

func (a *driftApp) clearDropHistory() {
	a.dropHistory.Set([]dropHistoryItem{})
	a.toast("已清空传输历史")
}

func (a *driftApp) pasteClipboardToDropText() {
	txt := a.readClipboard()
	if strings.TrimSpace(txt) == "" {
		a.toast("剪贴板暂无文本")
		return
	}
	a.dropTextInput.Set(txt)
}

func (a *driftApp) copyDropText(txt string) {
	if txt == "" {
		return
	}
	a.writeClipboard(txt)
	a.toast("已复制到剪贴板")
}

func (a *driftApp) sendDropText(text, explicitURL, explicitLabel string) {
	a.sendDropTextToTargets(text, a.resolveTargetsOrFallback(explicitURL, explicitLabel))
}

func (a *driftApp) sendDropTextToTargets(text string, targets []unifiedDropPeer) {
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
					NodeKey:     tgt.NodeKey,
					LANAddr:     tgt.LANAddr,
					TailcatAddr: tgt.TailcatAddr,
					PairToken:   tgt.PairToken,
					DERPNodes:   tgt.DERPNodes,
					Self:            selfAnn,
					Text:            textCopy,
					OnRouteResolved: a.onDropRouteResolved(targetKey, "文本通道", tgt.Name),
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

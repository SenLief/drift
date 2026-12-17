package main

import (
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"

	"github.com/drift/drift/internal/config"
	"github.com/drift/drift/internal/drop"
	"github.com/drift/drift/internal/mcpserver"
	"github.com/drift/drift/internal/remote"
	"github.com/drift/drift/internal/tunnel"
)

// --- Settings ---

func (a *driftApp) resetSettingsForm() {
	a.setDeviceName.Set(a.cfg.DeviceName)
	a.setRemotePeer.Set(a.cfg.Server.RemotePeer)
	a.setRemoteLANAddr.Set(a.cfg.Server.RemoteLANAddr)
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
	a.setBackupDir.Set(a.cfg.Drop.BackupDir)
	a.setAutoAccept.Set(a.cfg.Drop.AutoAccept)
	a.setUseCustomDERP.Set(a.cfg.Server.EffectiveUseCustomDERP())
	a.setDERPFallbackPublic.Set(a.cfg.Server.DERPFallbackPublic)
	a.setDERPNodes.Set(append([]drop.DERPNode(nil), a.cfg.Server.CustomDERPNodes...))
	a.cancelEditCustomDERPNode()
}

func (a *driftApp) startEditCustomDERPNode(idx int) {
	cur := a.setDERPNodes.Peek()
	if idx < 0 || idx >= len(cur) {
		return
	}
	node := cur[idx]
	port := node.DERPPort
	if port <= 0 {
		port = 443
	}
	stun := node.STUNPort
	if stun == 0 {
		stun = 3478
	}
	a.derpFormName.Set(node.Name)
	a.derpFormHost.Set(node.Host)
	a.derpFormPort.Set(strconv.Itoa(port))
	a.derpFormSTUN.Set(strconv.Itoa(stun))
	a.derpFormInsecure.Set(node.InsecureForTests)
	a.derpFormEditIdx.Set(idx)
}

func (a *driftApp) cancelEditCustomDERPNode() {
	a.derpFormEditIdx.Set(-1)
	a.derpFormName.Set("")
	a.derpFormHost.Set("")
	a.derpFormPort.Set("443")
	a.derpFormSTUN.Set("3478")
	a.derpFormInsecure.Set(false)
}

func (a *driftApp) addCustomDERPNode() {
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
	editIdx := a.derpFormEditIdx.Peek()
	wasEditing := editIdx >= 0 && editIdx < len(cur)
	if wasEditing {
		oldKey := tunnel.DERPNodeKey(cur[editIdx])
		node.Disabled = cur[editIdx].Disabled
		node.IPv4 = cur[editIdx].IPv4
		if oldKey != key {
			node.IPv4 = ""
		}
		cur[editIdx] = node
		// Deduplicate any other node sharing the same normalized host:port key.
		dedup := make([]drop.DERPNode, 0, len(cur))
		for i, item := range cur {
			if i != editIdx && tunnel.DERPNodeKey(item) == key {
				continue
			}
			dedup = append(dedup, item)
		}
		cur = dedup
		if oldKey != key {
			probes := a.setDERPProbeResults.Peek()
			if _, exists := probes[oldKey]; exists {
				nextProbes := make(map[string]tunnel.DERPProbeResult, len(probes))
				for k, v := range probes {
					if k != oldKey {
						nextProbes[k] = v
					}
				}
				a.setDERPProbeResults.Set(nextProbes)
			}
		}
	} else {
		replaced := false
		for i := range cur {
			if tunnel.DERPNodeKey(cur[i]) == key {
				node.Disabled = cur[i].Disabled
				cur[i] = node
				replaced = true
				break
			}
		}
		if !replaced {
			cur = append(cur, node)
		}
	}
	a.setDERPNodes.Set(cur)
	a.cancelEditCustomDERPNode()
	if wasEditing {
		a.toast("已更新自建 DERP 节点，点击「保存配置」生效")
	} else {
		a.toast("已添加自建 DERP 节点，点击「保存配置」生效")
	}
}

func (a *driftApp) toggleCustomDERPNode(idx int) {
	cur := append([]drop.DERPNode(nil), a.setDERPNodes.Peek()...)
	if idx < 0 || idx >= len(cur) {
		return
	}
	cur[idx].Disabled = !cur[idx].Disabled
	a.setDERPNodes.Set(cur)
}

func (a *driftApp) removeCustomDERPNode(idx int) {
	cur := append([]drop.DERPNode(nil), a.setDERPNodes.Peek()...)
	if idx < 0 || idx >= len(cur) {
		return
	}
	cur = append(cur[:idx], cur[idx+1:]...)
	a.setDERPNodes.Set(cur)
	editIdx := a.derpFormEditIdx.Peek()
	if editIdx == idx {
		a.cancelEditCustomDERPNode()
	} else if editIdx > idx {
		a.derpFormEditIdx.Set(editIdx - 1)
	}
}

func (a *driftApp) probeAllCustomDERPNodes() {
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

func (a *driftApp) saveSettingsForm() {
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
	a.cfg.Server.RemoteLANAddr = strings.TrimSpace(a.setRemoteLANAddr.Peek())
	remote.ResetLANSyncCache()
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
	a.cfg.Drop.BackupDir = strings.TrimSpace(a.setBackupDir.Peek())
	a.cfg.Drop.AutoAccept = a.setAutoAccept.Peek()
	a.cfg.Server.UseCustomDERP = a.setUseCustomDERP.Peek()
	a.cfg.Server.DERPFallbackPublic = a.setDERPFallbackPublic.Peek()
	a.cfg.Server.CustomDERPNodes = append([]drop.DERPNode(nil), a.setDERPNodes.Peek()...)

	a.activeDropPort.Set(a.cfg.Drop.Port)
	a.activeReceiveDir.Set(a.cfg.Drop.ReceiveDir)
	a.activeBackupDir.Set(a.cfg.Drop.BackupDir)
	a.autoAcceptAtomic.Store(a.cfg.Drop.AutoAccept)
	if a.dropHost != nil {
		a.dropHost.SetBackupDir(a.cfg.Drop.BackupDir)
	}
	a.refreshIncomingBackups()

	if err := a.saveConfig(a.cfgPath, a.cfg); err != nil {
		a.appendLog("err", "Settings", "保存配置失败: "+err.Error())
		a.toastError("保存失败: " + err.Error())
		return
	}
	a.appendLog("ok", "Settings", fmt.Sprintf("配置已保存（并发 %d 文件 / %d 线程）", transfers, mtStreams))
	a.toast("偏好设置已保存")

	if a.daemonRunning.Peek() {
		a.reconcileDriveDaemon()
	}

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

func (a *driftApp) copyNodeKey() {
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

func (a *driftApp) mcpCommandPath() string {
	if exe, err := os.Executable(); err == nil && exe != "" {
		return exe
	}
	return "drift"
}

func (a *driftApp) ensureMCPKey() (string, bool) {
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

func (a *driftApp) rotateMCPKey() {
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

func (a *driftApp) copyMCPKey() {
	k, ok := a.ensureMCPKey()
	if !ok {
		return
	}
	a.writeClipboard(k)
	a.appendLog("info", "MCP", "已复制 MCP 访问密钥")
	a.toast("已复制 MCP 密钥")
}

func (a *driftApp) copyMCPConfig() {
	k, ok := a.ensureMCPKey()
	if !ok {
		return
	}
	snippet := mcpserver.ConfigSnippetJSON(a.mcpCommandPath(), k)
	a.writeClipboard(snippet)
	a.appendLog("info", "MCP", "已复制含密钥的 MCP 配置 JSON（支持 Antigravity / Claude / Cursor）")
	a.toast("已复制 MCP 配置 JSON（含密钥）")
}

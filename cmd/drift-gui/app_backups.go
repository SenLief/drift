package main

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/drift/drift/internal/config"
	"github.com/drift/drift/internal/drop"
	"github.com/drift/drift/internal/droptransport"
	"github.com/drift/drift/internal/remote"
	"github.com/egoist/mygo"
)

// --- Standalone Incremental Backups (M2) ---

func backupConflictIdx(mode string) int {
	switch strings.TrimSpace(mode) {
	case drop.ConflictOverwrite:
		return 1
	case drop.ConflictSkip:
		return 2
	default:
		return 0
	}
}

func backupConflictFromIdx(idx int) string {
	switch idx {
	case 1:
		return drop.ConflictOverwrite
	case 2:
		return drop.ConflictSkip
	default:
		return drop.ConflictKeepVersions
	}
}

func backupConflictLabel(mode string) string {
	switch strings.TrimSpace(mode) {
	case drop.ConflictOverwrite:
		return "覆盖最新版"
	case drop.ConflictSkip:
		return "同名跳过"
	default:
		return "保留历史版本"
	}
}

func (a *driftApp) seedBackupStatesFromCache() {
	if len(a.cfg.Backups) == 0 {
		return
	}
	initStates := make(map[string]backupRunState, len(a.cfg.Backups))
	for _, b := range a.cfg.Backups {
		st := remote.LoadBackupTaskState(a.cfg, b, "")
		if st == nil {
			continue
		}
		updated := st.UpdatedAt
		if parsed, err := time.Parse(time.RFC3339, st.UpdatedAt); err == nil {
			updated = parsed.Local().Format("01-02 15:04")
		}
		initStates[b.Name] = backupRunState{
			Message:     fmt.Sprintf("已追踪 %d 个文件（上次上传 %d）", len(st.Files), st.LastUploaded),
			UpdatedAt:   updated,
			ConnSummary: st.LastRoute,
		}
	}
	if len(initStates) > 0 {
		a.backupStates.Set(initStates)
	}
}

func (a *driftApp) setBackupState(name string, st backupRunState) {
	next := maps.Clone(a.backupStates.Peek())
	if next == nil {
		next = make(map[string]backupRunState, 1)
	}
	next[name] = st
	a.backupStates.Set(next)
}

func (a *driftApp) findBackupTask(name string) (config.BackupTaskConfig, bool) {
	for _, b := range a.backups.Peek() {
		if b.Name == name {
			return b, true
		}
	}
	return config.BackupTaskConfig{}, false
}

func (a *driftApp) openAddBackup() {
	a.backupEditingName = ""
	a.bfName.Set("")
	a.bfLocalPath.Set("")
	a.bfTarget.Set("")
	a.bfConflictIdx.Set(0)
	a.bfMaxVersions.Set(strconv.Itoa(drop.DefaultBackupMaxVersions))
	a.bfIgnoreGit.Set(true)
	a.bfExtraIgnores.Set("")
	a.bfError.Set("")
	a.backupModalOpen.Set(true)
}

func (a *driftApp) openEditBackupByName(name string) {
	b, ok := a.findBackupTask(name)
	if !ok {
		return
	}
	a.backupEditingName = b.Name
	a.bfName.Set(b.Name)
	a.bfLocalPath.Set(b.LocalPath)
	a.bfTarget.Set(b.Target)
	a.bfConflictIdx.Set(backupConflictIdx(b.ConflictMode))
	maxV := b.MaxVersions
	if maxV == 0 {
		maxV = drop.DefaultBackupMaxVersions
	}
	a.bfMaxVersions.Set(strconv.Itoa(maxV))
	a.bfIgnoreGit.Set(b.IgnoreGit)
	a.bfExtraIgnores.Set(strings.Join(b.ExtraIgnores, ", "))
	a.bfError.Set("")
	a.backupModalOpen.Set(true)
}

func (a *driftApp) pickBackupDir() {
	a.openFileDialog(
		mygo.OpenDialogOptions{Title: "选择需要增量备份的本地目录", Directory: true},
		func(paths []string) {
			a.bfLocalPath.Set(paths[0])
			if strings.TrimSpace(a.bfName.Peek()) == "" {
				a.bfName.Set(filepath.Base(paths[0]))
			}
		},
		func(err error) {
			a.bfError.Set("目录选择失败: " + err.Error())
		},
	)
}

func (a *driftApp) saveBackupForm() {
	name, err := drop.SanitizeBackupTask(a.bfName.Peek())
	if err != nil {
		a.bfError.Set("任务名称无效（不能含路径分隔符或以 . 开头）")
		return
	}
	localPath := strings.TrimSpace(a.bfLocalPath.Peek())
	if localPath == "" {
		a.bfError.Set("请选择需要备份的本地目录")
		return
	}
	maxV, err := strconv.Atoi(strings.TrimSpace(a.bfMaxVersions.Peek()))
	if err != nil {
		maxV = drop.DefaultBackupMaxVersions
	}
	if maxV == 0 {
		maxV = drop.DefaultBackupMaxVersions
	}
	cm := backupConflictFromIdx(a.bfConflictIdx.Peek())
	extras := splitExtraIgnores(a.bfExtraIgnores.Peek())

	list := append([]config.BackupTaskConfig(nil), a.backups.Peek()...)
	editIdx := -1
	for i, b := range list {
		if b.Name == a.backupEditingName && a.backupEditingName != "" {
			editIdx = i
			continue
		}
		if b.Name == name {
			a.bfError.Set(fmt.Sprintf("已存在同名备份任务 %q", name))
			return
		}
	}

	next := config.BackupTaskConfig{
		Name:         name,
		LocalPath:    localPath,
		Target:       strings.TrimSpace(a.bfTarget.Peek()),
		ConflictMode: cm,
		MaxVersions:  maxV,
		IgnoreGit:    a.bfIgnoreGit.Peek(),
		ExtraIgnores: extras,
	}
	if editIdx >= 0 {
		list[editIdx] = next
	} else {
		list = append(list, next)
	}
	a.cfg.Backups = list
	if err := a.saveConfig(a.cfgPath, a.cfg); err != nil {
		a.bfError.Set("保存配置失败: " + err.Error())
		return
	}
	a.backups.Set(list)
	a.backupModalOpen.Set(false)
	if editIdx >= 0 {
		a.appendLog("ok", "Backup", fmt.Sprintf("已更新备份任务 %s（%s）", name, backupConflictLabel(cm)))
		a.toast("已保存备份任务修改")
	} else {
		a.appendLog("ok", "Backup", fmt.Sprintf("已新建备份任务 %s（%s）", name, backupConflictLabel(cm)))
		a.toast("已新建备份任务 " + name)
	}
}

func (a *driftApp) requestDeleteBackup(name string) {
	a.pendingDeleteBackupName.Set(name)
	a.backupDeleteConfirmOpen.Set(true)
}

func (a *driftApp) confirmDeleteBackup() {
	target := a.pendingDeleteBackupName.Peek()
	a.backupDeleteConfirmOpen.Set(false)
	if target == "" {
		return
	}
	a.cancelBackup(target)
	cur := a.backups.Peek()
	next := make([]config.BackupTaskConfig, 0, len(cur))
	for _, b := range cur {
		if b.Name != target {
			next = append(next, b)
		}
	}
	a.cfg.Backups = next
	if err := a.saveConfig(a.cfgPath, a.cfg); err != nil {
		a.appendLog("err", "Backup", "删除备份任务失败: "+err.Error())
		a.toastError("删除失败")
		return
	}
	a.backups.Set(next)
	curStates := maps.Clone(a.backupStates.Peek())
	if _, ok := curStates[target]; ok {
		delete(curStates, target)
		a.backupStates.Set(curStates)
	}
	a.appendLog("info", "Backup", "已移除备份任务 "+target)
	a.toast("已移除备份任务 " + target)
}

func (a *driftApp) togglePauseBackup(name string) {
	a.backupMu.Lock()
	pc := a.backupPauses[name]
	a.backupMu.Unlock()
	if pc == nil {
		return
	}
	if pc.IsPaused() {
		pc.Resume()
		a.appendLog("info", "Backup", fmt.Sprintf("[%s] 继续增量备份", name))
		a.toast("继续备份中…")
	} else {
		pc.Pause()
		a.appendLog("info", "Backup", fmt.Sprintf("[%s] 已暂停备份（支持断点续传）", name))
		a.toast("备份已暂停")
	}
}

func (a *driftApp) cancelBackup(name string) {
	a.backupMu.Lock()
	pc := a.backupPauses[name]
	cancel := a.backupCancels[name]
	a.backupMu.Unlock()
	if pc != nil {
		pc.Resume()
	}
	if cancel != nil {
		cancel()
	}
}

func (a *driftApp) runBackupTask(name string, fullCheck bool) {
	task, ok := a.findBackupTask(name)
	if !ok {
		return
	}
	if st := a.backupStates.Peek()[name]; st.Busy {
		a.toast("该备份任务正在执行中")
		return
	}

	bctx, bcancel := context.WithCancel(a.bgCtx)
	pc := drop.NewPauseController()
	a.backupMu.Lock()
	a.backupCancels[name] = bcancel
	a.backupPauses[name] = pc
	a.backupMu.Unlock()

	modeLabel := "增量备份"
	if fullCheck {
		modeLabel = "完整校验备份"
	}
	a.setBackupState(name, backupRunState{
		Busy:    true,
		Message: "正在快速扫描差异…",
	})
	a.appendLog("info", "Backup", fmt.Sprintf("[%s] 开始%s (%s)…", name, modeLabel, task.LocalPath))

	cfgCopy := *a.cfg
	a.bgWG.Add(1)
	go func() {
		defer a.bgWG.Done()
		defer func() {
			bcancel()
			a.backupMu.Lock()
			delete(a.backupCancels, name)
			delete(a.backupPauses, name)
			a.backupMu.Unlock()
		}()

		sum, err := a.runBackupFn(bctx, &cfgCopy, remote.BackupRunOptions{
			Task:      task,
			FullCheck: fullCheck,
			Pause:     pc,
			OnRoute: func(out droptransport.PeerCheckOutcome) {
				desc := out.FormatLogSummary()
				if desc == "" {
					return
				}
				a.runOnMain(func() {
					cur := a.backupStates.Peek()[name]
					cur.ConnSummary = desc
					a.setBackupState(name, cur)
					a.appendLog("info", "Backup", fmt.Sprintf("[%s] 通道：%s", name, desc))
				})
			},
			OnProgress: func(p drop.TransferProgress) {
				a.runOnMain(func() {
					cur := a.backupStates.Peek()[name]
					cur.Busy = true
					cur.Paused = p.Paused
					cur.Prog = p
					if p.Paused {
						cur.Message = "备份已暂停（可随时续传）"
					} else if p.FileName != "" {
						cur.Message = "上传中: " + p.FileName
					}
					a.setBackupState(name, cur)
				})
			},
		})

		a.runOnMain(func() {
			nowStr := time.Now().Format("15:04:05")
			if err != nil {
				if errors.Is(err, context.Canceled) {
					a.setBackupState(name, backupRunState{
						Message:   fmt.Sprintf("已取消（已备份 %d 个文件）", sum.Uploaded),
						UpdatedAt: nowStr,
					})
					a.appendLog("info", "Backup", fmt.Sprintf("[%s] 已取消备份（已完成 %d 个文件）", name, sum.Uploaded))
					a.toast("已取消备份")
					return
				}
				msg := err.Error()
				if errors.Is(err, drop.ErrUnpaired) {
					msg = "对方已移除配对，请重新扫码配对"
				}
				a.setBackupState(name, backupRunState{
					Message:   "失败: " + msg,
					IsError:   true,
					UpdatedAt: nowStr,
				})
				a.appendLog("err", "Backup", fmt.Sprintf("[%s] 备份失败: %s", name, msg))
				a.toastError(fmt.Sprintf("备份「%s」失败", name))
				return
			}

			skippedTotal := sum.SkippedLocal + sum.SkippedRemote
			var summaryMsg string
			if sum.Uploaded == 0 {
				summaryMsg = fmt.Sprintf("已是最新（扫描 %d 项，耗时 %dms）", sum.Scanned, sum.ScanMs)
			} else {
				summaryMsg = fmt.Sprintf("已备份 %d 项 (%s)，跳过 %d 项（扫描 %dms）",
					sum.Uploaded, formatBytes(sum.BytesSent), skippedTotal, sum.ScanMs)
			}
			conn := sum.ConnSummary
			if conn == "" && sum.RouteKind != "" {
				conn = sum.RouteKind
			}
			a.setBackupState(name, backupRunState{
				Message:     summaryMsg,
				UpdatedAt:   nowStr,
				ConnSummary: conn,
				LastSummary: &sum,
			})
			a.appendLog("ok", "Backup", fmt.Sprintf("[%s] %s", name, summaryMsg))
			a.toast(fmt.Sprintf("备份「%s」完成（上传 %d 项）", name, sum.Uploaded))
		})
	}()
}

// --- Remote & Local Backup Version History, Restore, Prune & Incoming Reception ---

func (a *driftApp) effectiveBackupDir() string {
	dir := strings.TrimSpace(a.cfg.Drop.BackupDir)
	if dir != "" {
		return dir
	}
	return filepath.Join(a.cfg.Drop.ReceiveDir, "Backups")
}

func (a *driftApp) effectiveBackupDirReactive() string {
	if dir := strings.TrimSpace(a.activeBackupDir.Get()); dir != "" {
		return dir
	}
	return filepath.Join(a.activeReceiveDir.Get(), "Backups")
}

func (a *driftApp) onIncomingBackupReceived(ev drop.BackupReceiveEvent) {
	a.runOnMain(func() {
		a.refreshIncomingBackups()
		sender := ev.SenderName
		if sender == "" {
			sender = "远端设备"
		}
		if ev.ReceivedCount == 0 {
			a.appendLog("ok", "Backup", fmt.Sprintf("收到来自 %s 的增量备份「%s」校验：已是最新（跳过 %d 项）", sender, ev.Task, ev.SkippedCount))
		} else {
			a.appendLog("ok", "Backup", fmt.Sprintf("已自动接收来自 %s 的增量备份「%s」：新增 %d 项 (%s)，跳过 %d 项", sender, ev.Task, ev.ReceivedCount, formatBytes(ev.ReceivedBytes), ev.SkippedCount))
			a.toast(fmt.Sprintf("已接收备份「%s」（来自 %s，新增 %d 项）", ev.Task, sender, ev.ReceivedCount))
		}
	})
}

func (a *driftApp) refreshIncomingBackupsSync() {
	list, err := drop.ListLocalIncomingBackups(a.effectiveBackupDir())
	if err != nil {
		return
	}
	a.incomingBackups.Set(list)
}

func (a *driftApp) refreshIncomingBackups() {
	if a.win == nil {
		a.refreshIncomingBackupsSync()
		return
	}
	dir := a.effectiveBackupDir()
	a.bgWG.Add(1)
	go func() {
		defer a.bgWG.Done()
		list, err := drop.ListLocalIncomingBackups(dir)
		if err != nil {
			return
		}
		a.runOnMain(func() {
			a.incomingBackups.Set(list)
		})
	}()
}

func (a *driftApp) pickIncomingBackupDir(task string) {
	a.openFileDialog(
		mygo.OpenDialogOptions{Title: fmt.Sprintf("为收到的备份「%s」选择自定义存储目录", task), Directory: true},
		func(paths []string) {
			chosen := strings.TrimSpace(paths[0])
			if chosen == "" {
				return
			}
			backupRoot := a.effectiveBackupDir()
			a.bgWG.Add(1)
			go func() {
				defer a.bgWG.Done()
				newDir, err := drop.SetLocalBackupDir(backupRoot, task, chosen, true)
				a.runOnMain(func() {
					if err != nil {
						a.appendLog("err", "Backup", fmt.Sprintf("[%s] 更改备份位置失败: %v", task, err))
						a.toastError("更改位置失败: " + err.Error())
						return
					}
					a.refreshIncomingBackups()
					a.appendLog("ok", "Backup", fmt.Sprintf("[%s] 已迁移并绑定自定义存储目录: %s", task, newDir))
					a.toast(fmt.Sprintf("「%s」存储位置已更新", task))
				})
			}()
		},
		func(err error) {
			a.toastError("目录选择失败: " + err.Error())
		},
	)
}

func (a *driftApp) resetIncomingBackupDir(task string) {
	backupRoot := a.effectiveBackupDir()
	a.bgWG.Add(1)
	go func() {
		defer a.bgWG.Done()
		newDir, err := drop.SetLocalBackupDir(backupRoot, task, "", true)
		a.runOnMain(func() {
			if err != nil {
				a.toastError("恢复默认位置失败: " + err.Error())
				return
			}
			a.refreshIncomingBackups()
			a.appendLog("ok", "Backup", fmt.Sprintf("[%s] 已恢复默认存储目录: %s", task, newDir))
			a.toast(fmt.Sprintf("「%s」已恢复默认位置", task))
		})
	}()
}

func (a *driftApp) requestDeleteIncomingBackup(task string) {
	a.pendingDeleteIncBackup.Set(task)
	a.incomingDelOpen.Set(true)
}

func (a *driftApp) confirmDeleteIncomingBackup(deleteFiles bool) {
	task := a.pendingDeleteIncBackup.Peek()
	a.incomingDelOpen.Set(false)
	if task == "" {
		return
	}
	if err := drop.DeleteLocalBackupTask(a.effectiveBackupDir(), task, deleteFiles); err != nil {
		a.appendLog("err", "Backup", fmt.Sprintf("删除接收备份「%s」失败: %v", task, err))
		a.toastError("删除失败: " + err.Error())
		return
	}
	a.refreshIncomingBackups()
	if deleteFiles {
		a.appendLog("info", "Backup", fmt.Sprintf("已删除接收备份任务「%s」及本地文件", task))
		a.toast(fmt.Sprintf("已删除「%s」及本地备份文件", task))
	} else {
		a.appendLog("info", "Backup", fmt.Sprintf("已移除接收备份任务记录「%s」（本地文件已保留）", task))
		a.toast(fmt.Sprintf("已移除「%s」记录（保留本地文件）", task))
	}
}

func (a *driftApp) openBackupVersions(name string) {
	task, ok := a.findBackupTask(name)
	if !ok {
		return
	}
	a.bvIsLocal.Set(false)
	a.bvTaskName.Set(task.Name)
	a.bvTarget.Set(task.Target)
	a.bvError.Set("")
	a.bvVersions.Set(nil)
	a.bvTotalBytes.Set(0)
	maxV := task.MaxVersions
	if maxV <= 0 {
		maxV = drop.DefaultBackupMaxVersions
	}
	a.bvKeepLast.Set(strconv.Itoa(maxV))
	a.backupVersionsOpen.Set(true)
	a.refreshBackupVersions()
}

func (a *driftApp) openLocalBackupVersions(taskName string) {
	a.bvIsLocal.Set(true)
	a.bvTaskName.Set(taskName)
	a.bvTarget.Set("")
	a.bvError.Set("")
	a.bvVersions.Set(nil)
	a.bvTotalBytes.Set(0)
	a.bvKeepLast.Set(strconv.Itoa(drop.DefaultBackupMaxVersions))
	a.backupVersionsOpen.Set(true)
	a.refreshBackupVersions()
}

func (a *driftApp) refreshBackupVersions() {
	taskName := a.bvTaskName.Peek()
	target := a.bvTarget.Peek()
	isLocal := a.bvIsLocal.Peek()
	if taskName == "" || a.bvLoading.Peek() {
		return
	}
	a.bvLoading.Set(true)
	a.bvError.Set("")
	cfgCopy := *a.cfg
	localRoot := a.effectiveBackupDir()

	a.bgWG.Add(1)
	go func() {
		defer a.bgWG.Done()
		var (
			res drop.BackupVersionsResponse
			err error
		)
		if isLocal {
			res, err = drop.ListLocalBackupVersions(localRoot, taskName)
		} else {
			qctx, cancel := context.WithTimeout(a.bgCtx, 25*time.Second)
			defer cancel()
			res, _, err = a.listBackupVersFn(qctx, &cfgCopy, target, taskName)
		}
		a.runOnMain(func() {
			a.bvLoading.Set(false)
			if err != nil {
				if errors.Is(err, drop.ErrUnpaired) {
					a.bvError.Set("对方已移除配对，无法读取历史版本")
				} else {
					a.bvError.Set("读取历史版本失败: " + err.Error())
				}
				return
			}
			a.bvVersions.Set(res.Versions)
			a.bvTotalBytes.Set(res.TotalBytes)
		})
	}()
}

func (a *driftApp) pruneBackupVersions(req drop.BackupPruneRequest) {
	taskName := a.bvTaskName.Peek()
	target := a.bvTarget.Peek()
	isLocal := a.bvIsLocal.Peek()
	if taskName == "" || a.bvPruneBusy.Peek() {
		return
	}
	req.Task = taskName
	a.bvPruneBusy.Set(true)
	a.bvError.Set("")
	cfgCopy := *a.cfg
	localRoot := a.effectiveBackupDir()

	a.bgWG.Add(1)
	go func() {
		defer a.bgWG.Done()
		var (
			res drop.BackupPruneResponse
			err error
		)
		if isLocal {
			res, err = drop.PruneLocalBackupVersions(localRoot, req)
		} else {
			pctx, cancel := context.WithTimeout(a.bgCtx, 30*time.Second)
			defer cancel()
			res, _, err = a.pruneBackupVersFn(pctx, &cfgCopy, target, req)
		}
		a.runOnMain(func() {
			a.bvPruneBusy.Set(false)
			if err != nil {
				a.bvError.Set("清理历史失败: " + err.Error())
				a.toastError("清理历史版本失败")
				return
			}
			a.appendLog("ok", "Backup", fmt.Sprintf("[%s] 已清理 %d 个历史版本，释放 %s", taskName, res.Deleted, formatBytes(res.FreedBytes)))
			a.toast(fmt.Sprintf("已清理 %d 个旧版，释放 %s", res.Deleted, formatBytes(res.FreedBytes)))
			a.refreshBackupVersions()
			if isLocal {
				a.refreshIncomingBackups()
			}
		})
	}()
}

func (a *driftApp) restoreLocalBackupVersion(versionPath string) {
	taskName := a.bvTaskName.Peek()
	if taskName == "" || !a.bvIsLocal.Peek() || a.bvPruneBusy.Peek() {
		return
	}
	a.bvPruneBusy.Set(true)
	a.bvError.Set("")
	localRoot := a.effectiveBackupDir()

	a.bgWG.Add(1)
	go func() {
		defer a.bgWG.Done()
		origRel, err := drop.RestoreLocalBackupVersion(localRoot, taskName, versionPath)
		a.runOnMain(func() {
			a.bvPruneBusy.Set(false)
			if err != nil {
				a.bvError.Set("恢复版本失败: " + err.Error())
				a.toastError("恢复历史版本失败")
				return
			}
			a.appendLog("ok", "Backup", fmt.Sprintf("[%s] 已无损恢复历史版本 -> %s（原当前版本已归档）", taskName, origRel))
			a.toast("已恢复至原路径: " + origRel)
			a.refreshBackupVersions()
			a.refreshIncomingBackups()
		})
	}()
}

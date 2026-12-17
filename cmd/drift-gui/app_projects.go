package main

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"strings"
	"time"

	"github.com/drift/drift/internal/config"
	"github.com/drift/drift/internal/remote"
	"github.com/drift/drift/internal/syncer"
	"github.com/drift/drift/internal/watcher"
	"github.com/egoist/mygo"
)

// --- Project CRUD ---

func (a *driftApp) openAddProject() {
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

func (a *driftApp) discoverRemoteProjects() {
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

func (a *driftApp) selectRemoteProject(rp remote.RemoteProjectInfo) {
	a.formRemotePath.Set(rp.Subpath)
	if strings.TrimSpace(a.formName.Peek()) == "" {
		a.formName.Set(rp.Subpath)
	}
	a.toast("已关联远端项目: " + rp.Subpath)
}

func (a *driftApp) hasLocalProjectSubpath(subpath string) bool {
	for _, p := range a.projects.Get() {
		if p.RemoteSubpath == subpath {
			return true
		}
	}
	return false
}

func (a *driftApp) openEditProjectByName(name string) {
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

func (a *driftApp) pickProjectDir() {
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

func (a *driftApp) saveProjectForm() {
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

func (a *driftApp) toggleProjectDrivePause(name string) {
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

func (a *driftApp) requestDeleteProject(name string) {
	a.pendingDeleteName.Set(name)
	a.deleteConfirmOpen.Set(true)
}

func (a *driftApp) confirmDeleteProject() {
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

func (a *driftApp) requestForcePush(name string) {
	a.pendingForceName.Set(name)
	a.forceConfirmOpen.Set(true)
}

func (a *driftApp) pauseSync(name string) {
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

func (a *driftApp) resumeSync(name string) {
	st := a.projStates.Peek()[name]
	if !st.Paused || st.Action == "" {
		return
	}
	a.runSyncByName(name, st.Action, st.Force)
}

func (a *driftApp) cancelSync(name string) {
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

func (a *driftApp) runSyncByName(name, action string, force bool) {
	proj, ok := a.findLatestProject(name)
	if !ok {
		return
	}
	a.runSyncAction(proj, action, force)
}

func (a *driftApp) runSyncAction(proj config.ProjectConfig, action string, force bool) {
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

		opts := remote.BuildSyncOptions(&cfgCopy, proj, sess, force)
		opts.OnProgress = func(p syncer.SyncProgress) {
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

func (a *driftApp) activeDriveCount() int {
	n := 0
	for _, p := range a.projects.Get() {
		if p.Mode == config.ModeDrive && !p.Paused {
			n++
		}
	}
	return n
}

func (a *driftApp) activeDriveProjectsPeek() []config.ProjectConfig {
	var out []config.ProjectConfig
	for _, p := range a.projects.Peek() {
		if p.Mode == config.ModeDrive && !p.Paused {
			out = append(out, p)
		}
	}
	return out
}

func driveWorkerSig(cfg *config.Config, p config.ProjectConfig) string {
	return fmt.Sprintf("%s|%s|%s|%s|%s|%d|%d|%d|%d|%d|%t|%s",
		cfg.Server.RemotePeer, cfg.Server.RemoteLANAddr, cfg.Server.DataDir, p.LocalPath, p.RemoteSubpath,
		cfg.Drive.DebounceMs, cfg.Drive.PollIntervalSec, cfg.Drive.Transfers,
		cfg.Drive.Checkers, cfg.Drive.MultiThreadStreams, p.IgnoreGit, strings.Join(p.ExtraIgnores, ","))
}

func (a *driftApp) notifyDriveWorkersNetworkChanged() {
	a.daemonMu.Lock()
	for _, w := range a.driveWorkers {
		if w.lanNotify != nil {
			select {
			case w.lanNotify <- struct{}{}:
			default:
			}
		}
	}
	a.daemonMu.Unlock()
}

func (a *driftApp) spawnDriveWorkerLocked(cfgCopy config.Config, proj config.ProjectConfig, sig string) {
	wctx, cancel := context.WithCancel(a.bgCtx)
	lanNotify := make(chan struct{}, 1)
	a.driveWorkers[proj.Name] = &driveWorker{sig: sig, cancel: cancel, lanNotify: lanNotify}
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
			wOpts := watcher.Options{
				SyncOpts:     remote.BuildSyncOptions(&cfgCopy, proj, sess, false),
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
			}
			if sess.ConnMode != syncer.ConnModeLAN && strings.TrimSpace(cfgCopy.Server.RemotePeer) != "" {
				wOpts.LANUpgradeCheck = func(pctx context.Context) bool {
					return remote.ProbeLANSyncAvailable(pctx, &cfgCopy)
				}
				wOpts.LANUpgradeNotify = lanNotify
			}
			w := watcher.New(wOpts)
			runErr := w.Run(wctx)
			sess.Cleanup()
			if wctx.Err() != nil {
				return
			}
			if errors.Is(runErr, watcher.ErrUpgradeToLAN) {
				backoff = 2 * time.Second
				continue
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
func (a *driftApp) reconcileDriveDaemon() {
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

func (a *driftApp) toggleDriveDaemon() {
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

func (a *driftApp) stopDriveDaemon() {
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

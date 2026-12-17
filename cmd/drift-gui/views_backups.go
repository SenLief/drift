package main

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/drift/drift/internal/config"
	"github.com/drift/drift/internal/drop"
	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"
)

// --- Standalone Incremental Backups Page & Modals (M2+) ---

func incomingBackupKey(b drop.LocalIncomingBackup) string {
	return fmt.Sprintf("%s|%s|%s|%t|%d|%d|%d|%d|%d", b.Task, b.SenderName, b.LocalDir, b.IsCustomDir, b.FileCount, b.TotalBytes, b.VersionCount, b.VersionBytes, b.LastReceivedAt)
}

func (a *driftApp) backupsPage() {
	ui.Row().Style(headerRow).Children(func() {
		ui.Column().Style(growCol).Children(func() {
			ui.Text("增量备份").Style(pageTitleStyle)
			ui.Text("发送端与接收端统一管理 · 已配对设备自动接收（可按任务自定义存储位置、恢复历史版本）").Style(pageSubStyle)
		})
		ui.Row().Style(hRow).Children(func() {
			ui.Switch(a.dropUnifiedOn, "开启接收")
			ui.Show(func() bool { return a.dropTailcatBusy.Get() }, func() { ui.Spinner() })
			ui.Text(func() string {
				lan := a.dropServerOn.Get()
				tc := a.dropTailcatOn.Get()
				switch {
				case lan && tc:
					return fmt.Sprintf("局域网 :%d + 跨网", a.activeDropPort.Get())
				case tc:
					return "跨网 P2P 在线"
				case lan:
					return fmt.Sprintf("局域网 :%d", a.activeDropPort.Get())
				default:
					return "未开启接收"
				}
			}).Style(s.Dynamic(func() s.Attr {
				if a.dropServerOn.Get() || a.dropTailcatOn.Get() {
					return pillGreen
				}
				return pillGray
			}))
			ui.Button("刷新").OnClick(a.refreshIncomingBackups)
			ui.PrimaryButton("+ 新建备份任务").OnClick(a.openAddBackup)
		})
	})

	// Live incoming backup transfer progress (never mixed into Quick Drop)
	ui.Show(func() bool {
		p := a.backupRecvProg.Get()
		return p.BackupTask != "" && !p.Done
	}, func() {
		ui.Column().Style(progressBox).Children(func() {
			ui.Row().Style(headerRow).Children(func() {
				ui.Text(func() string {
					p := a.backupRecvProg.Get()
					return fmt.Sprintf("正在接收增量备份「%s」（来自 %s）：%s", p.BackupTask, p.PeerName, p.FileName)
				}).Style(bodyText, growFlex)
				ui.Text(func() string {
					p := a.backupRecvProg.Get()
					return fmt.Sprintf("%d%% · %s / %s · %s", int(p.Percent*100), formatBytes(p.BytesDone), formatBytes(p.BytesTotal), formatSpeed(p.SpeedBPS))
				}).Style(mutedText)
			})
			ui.ProgressBar(func() float64 {
				return a.backupRecvProg.Get().Percent
			})
		})
	})

	// Role filter tabs: All / Outgoing (Sent) / Incoming (Received)
	ui.Row().Style(headerRow).Children(func() {
		ui.Segmented(a.backupViewTab, "全部任务", "我发起的（发送端）", "收到的（接收端）")
		ui.Spacer()
		ui.Text(func() string {
			return fmt.Sprintf("我发起 %d 项 · 收到 %d 项 · 默认位置 %s",
				len(a.backups.Get()), len(a.incomingBackups.Get()), truncateMiddle(a.effectiveBackupDirReactive(), 42))
		}).Style(mutedText)
	})

	// Empty state when both lists are empty
	ui.Show(func() bool {
		return len(a.backups.Get()) == 0 && len(a.incomingBackups.Get()) == 0
	}, func() {
		ui.Column().Style(emptyBox).Children(func() {
			ui.Icon(iconBackup).Style(s.FontSize(28), s.TextColor(s.Palette.TextMuted))
			ui.Text("尚未配置或收到增量备份任务").Style(cardTitleStyle)
			ui.Text("你可以主动新建发往 NAS / 电脑的备份任务；当手机或其他设备向本机发起增量备份时，也会自动在「收到的备份」中创建独立管理卡片。").Style(mutedText)
			ui.PrimaryButton("立即新建备份任务").OnClick(a.openAddBackup)
		})
	})

	// Section 1: Outgoing backup tasks (Initiated by this device)
	ui.Show(func() bool {
		tab := a.backupViewTab.Get()
		return (tab == 0 || tab == 1) && len(a.backups.Get()) > 0
	}, func() {
		ui.Text(func() string {
			return fmt.Sprintf("我发起的备份（发送端 · %d）", len(a.backups.Get()))
		}).Style(sectionTitle)
		ui.For(a.backups, backupCardKey, func(task config.BackupTaskConfig) {
			a.backupCard(task)
		})
	})

	ui.Show(func() bool {
		return a.backupViewTab.Get() == 1 && len(a.backups.Get()) == 0 && len(a.incomingBackups.Get()) > 0
	}, func() {
		ui.Column().Style(emptyBox).Children(func() {
			ui.Text("尚未创建由本机发起的备份任务").Style(cardTitleStyle)
			ui.PrimaryButton("+ 新建备份任务").OnClick(a.openAddBackup)
		})
	})

	// Section 2: Incoming backup tasks (Received from phones / other devices)
	ui.Show(func() bool {
		tab := a.backupViewTab.Get()
		return (tab == 0 || tab == 2) && len(a.incomingBackups.Get()) > 0
	}, func() {
		ui.Text(func() string {
			return fmt.Sprintf("收到的备份（接收端 · %d）", len(a.incomingBackups.Get()))
		}).Style(sectionTitle)
		ui.For(a.incomingBackups, incomingBackupKey, func(inc drop.LocalIncomingBackup) {
			a.incomingBackupCard(inc)
		})
	})

	ui.Show(func() bool {
		return a.backupViewTab.Get() == 2 && len(a.incomingBackups.Get()) == 0 && len(a.backups.Get()) > 0
	}, func() {
		ui.Column().Style(emptyBox).Children(func() {
			ui.Text("暂未收到其他设备发来的增量备份").Style(cardTitleStyle)
			ui.Text("当手机或其他已配对设备向本机发起增量备份时，会自动接收并在此创建专属任务卡片，支持自定义存储目录、历史版本恢复与清理。").Style(mutedText)
		})
	})
}

func (a *driftApp) incomingBackupCard(inc drop.LocalIncomingBackup) {
	senderLabel := strings.TrimSpace(inc.SenderName)
	if senderLabel == "" {
		senderLabel = "未知来源设备"
	}
	lastTimeText := "本地已存在"
	if inc.LastReceivedAt > 0 {
		lastTimeText = "上次接收 " + time.UnixMilli(inc.LastReceivedAt).Local().Format("01-02 15:04")
		if inc.LastReceivedCount > 0 || inc.LastSkippedCount > 0 {
			lastTimeText += fmt.Sprintf("（新增 %d，跳过 %d）", inc.LastReceivedCount, inc.LastSkippedCount)
		}
	}

	ui.Column().Style(cardStyle).Children(func() {
		ui.Row().Style(headerRow).Children(func() {
			ui.Row().Style(hRow).Children(func() {
				ui.Text("接收").Style(pillGreen)
				ui.Text(inc.Task).Style(cardTitleStyle)
				ui.Text("来自: " + senderLabel).Style(pillBlue)
				if inc.IsCustomDir {
					ui.Text("自定义位置").Style(pillGray)
				}
				if inc.VersionCount > 0 {
					ui.Text(fmt.Sprintf("%d 份历史 (%s)", inc.VersionCount, formatBytes(inc.VersionBytes))).Style(pillAmber)
				}
			})
			ui.Spacer()
			ui.Text(lastTimeText).Style(mutedText)
		})

		ui.Column().Style(s.Gap(3)).Children(func() {
			ui.Text(fmt.Sprintf("已收文件: %d 个 · 总大小 %s", inc.FileCount, formatBytes(inc.TotalBytes))).Style(bodyText)
			ui.Text("本地存储位置: " + inc.LocalDir).Style(monoSmall)
		})

		ui.Row().Style(hRowWrap).Children(func() {
			ui.PrimaryButton("打开目录").OnClick(func() {
				a.openFolder(inc.LocalDir, false)
			})
			ui.Button(func() string {
				if inc.VersionCount > 0 {
					return fmt.Sprintf("历史版本 / 恢复 (%d)", inc.VersionCount)
				}
				return "历史版本 / 恢复"
			}).OnClick(func() {
				a.openLocalBackupVersions(inc.Task)
			})
			ui.Button("更改位置…").OnClick(func() {
				a.pickIncomingBackupDir(inc.Task)
			})
			if inc.IsCustomDir {
				ui.Button("恢复默认位置").OnClick(func() {
					a.resetIncomingBackupDir(inc.Task)
				})
			}
			ui.Button("删除").Style(dangerBtn).OnClick(func() {
				a.requestDeleteIncomingBackup(inc.Task)
			})
		})
	})
}

func (a *driftApp) backupCard(task config.BackupTaskConfig) {
	targetLabel := strings.TrimSpace(task.Target)
	if targetLabel == "" {
		targetLabel = "默认中心节点"
	}
	policyBadge := backupConflictLabel(task.ConflictMode)
	if task.ConflictMode == drop.ConflictKeepVersions {
		if task.MaxVersions < 0 {
			policyBadge += " · 不限份数"
		} else if task.MaxVersions > 0 {
			policyBadge += fmt.Sprintf(" · 留 %d 份", task.MaxVersions)
		}
	}

	ui.Column().Style(cardStyle).Children(func() {
		ui.Row().Style(headerRow).Children(func() {
			ui.Row().Style(hRow).Children(func() {
				ui.Text("发起").Style(pillBlue)
				ui.Text(task.Name).Style(cardTitleStyle)
				ui.Text(policyBadge).Style(pillGray)
				ui.Text("目标: " + targetLabel).Style(pillGreen)
				if task.IgnoreGit {
					ui.Text("忽略 .git").Style(pillGray)
				}
			})
			ui.Spacer()
			ui.Row().Style(hRow).Children(func() {
				ui.Show(func() bool { return a.backupStates.Get()[task.Name].ConnSummary != "" }, func() {
					ui.Text(func() string {
						return a.backupStates.Get()[task.Name].ConnSummary
					}).Style(pillGray)
				})
				ui.Show(func() bool { return a.backupStates.Get()[task.Name].Busy }, func() {
					ui.Spinner()
				})
				ui.Text(func() string {
					st, ok := a.backupStates.Get()[task.Name]
					if !ok || st.Message == "" {
						return "尚未执行备份"
					}
					if st.UpdatedAt != "" {
						return fmt.Sprintf("%s · %s", st.Message, st.UpdatedAt)
					}
					return st.Message
				}).Style(s.Dynamic(func() s.Attr {
					if a.backupStates.Get()[task.Name].IsError {
						return pillRed
					}
					return mutedText
				}))
			})
		})

		ui.Column().Style(s.Gap(3)).Children(func() {
			ui.Text("源目录: " + task.LocalPath).Style(monoSmall)
			if len(task.ExtraIgnores) > 0 {
				ui.Text("额外忽略: " + strings.Join(task.ExtraIgnores, ", ")).Style(monoSmall)
			}
		})

		ui.Show(func() bool {
			return a.backupStates.Get()[task.Name].Busy
		}, func() {
			ui.Column().Style(progressBox).Children(func() {
				ui.Row().Style(headerRow).Children(func() {
					ui.Text(func() string {
						st := a.backupStates.Get()[task.Name]
						if st.Paused {
							return "备份已暂停（支持断点续传）"
						}
						if st.Prog.BytesTotal > 0 {
							return fmt.Sprintf("%s / %s · %s", formatBytes(st.Prog.BytesDone), formatBytes(st.Prog.BytesTotal), formatSpeed(st.Prog.SpeedBPS))
						}
						return st.Message
					}).Style(bodyText, growFlex)
					ui.Text(func() string {
						p := a.backupStates.Get()[task.Name].Prog
						if p.FileCount > 0 {
							return fmt.Sprintf("%d%% · %d/%d 文件", int(p.Percent*100), p.FileIndex, p.FileCount)
						}
						return ""
					}).Style(mutedText)
				})
				ui.ProgressBar(func() float64 {
					return a.backupStates.Get()[task.Name].Prog.Percent
				})
			})
		})

		ui.Row().Style(hRowWrap).Children(func() {
			isBusy := func() bool { return a.backupStates.Get()[task.Name].Busy }
			ui.Show(func() bool { return !isBusy() }, func() {
				ui.PrimaryButton("立即增量备份").OnClick(func() { a.runBackupTask(task.Name, false) })
				ui.Button("完整校验").OnClick(func() { a.runBackupTask(task.Name, true) })
				ui.Button("历史版本 / 清理").OnClick(func() { a.openBackupVersions(task.Name) })
				ui.Button("编辑").OnClick(func() { a.openEditBackupByName(task.Name) })
				ui.Button("移除").Style(dangerBtn).OnClick(func() { a.requestDeleteBackup(task.Name) })
			})
			ui.Show(isBusy, func() {
				ui.Button(func() string {
					if a.backupStates.Get()[task.Name].Paused {
						return "继续备份"
					}
					return "暂停"
				}).OnClick(func() { a.togglePauseBackup(task.Name) })
				ui.Button("取消").Style(dangerBtn).OnClick(func() { a.cancelBackup(task.Name) })
			})
		})
	})
}

func (a *driftApp) backupModal() {
	ui.Dialog(a.backupModalOpen, func(panel ui.Element) {
		panel.Style(modalPanel)
		ui.Text(func() string {
			if a.backupEditingName != "" {
				return "编辑增量备份任务"
			}
			return "新建增量备份任务"
		}).Style(modalTitle)

		formFieldRow("任务名称", func() {
			ui.TextInput(a.bfName).Placeholder("例如 work-docs 或 photos-mac（作为远端备份子目录名）").Style(growFlex)
		})
		formFieldRow("本地源目录", func() {
			ui.TextInput(a.bfLocalPath).Placeholder("/Users/.../folder").Style(growFlex)
			ui.Button("选择目录…").OnClick(a.pickBackupDir)
		})
		formFieldRow("目标设备", func() {
			ui.TextInput(a.bfTarget).Placeholder("留空默认备份到中心节点；可填已配对设备名或 tc.../http://...").Style(growFlex)
			ui.Button("默认中心").OnClick(func() { a.bfTarget.Set("") })
		})
		ui.Show(func() bool { return len(a.savedPeers.Get()) > 0 }, func() {
			ui.Row().Style(hRowWrap).Children(func() {
				ui.Text("快捷选择已配对设备：").Style(mutedText)
				ui.For(a.savedPeers, func(sp config.SavedPeer) string { return sp.PrimaryAddr() + "|" + sp.Name }, func(sp config.SavedPeer) {
					ui.Button(sp.Name).OnClick(func() { a.bfTarget.Set(sp.Name) })
				})
			})
		})
		formFieldRow("文件修改策略", func() {
			ui.Segmented(a.bfConflictIdx, "保留历史版本", "直接覆盖最新版", "同名同大小跳过")
		})
		ui.Show(func() bool { return a.bfConflictIdx.Get() == 0 }, func() {
			formFieldRow("单文件留存份数", func() {
				ui.TextInput(a.bfMaxVersions).Style(s.Width(100))
				ui.Text("默认保留最近 5 份旧版（填 -1 表示不限），超出自动清理最老版本").Style(mutedText)
			})
		})
		formFieldRow("版本库过滤", func() {
			ui.Checkbox(a.bfIgnoreGit, "忽略 .git 目录")
		})
		formFieldRow("额外忽略规则", func() {
			ui.TextInput(a.bfExtraIgnores).Placeholder("中英文逗号或分号分隔，例如 node_modules, dist/, *.log").Style(growFlex)
		})

		ui.Show(func() bool { return a.bfError.Get() != "" }, func() {
			ui.Text(func() string { return a.bfError.Get() }).Style(pillRed)
		})

		ui.Row().Style(modalActions).Children(func() {
			ui.Button("取消").OnClick(func() { a.backupModalOpen.Set(false) })
			ui.PrimaryButton("保存任务").OnClick(a.saveBackupForm)
		})
	})
}

func (a *driftApp) backupVersionsModal() {
	ui.Dialog(a.backupVersionsOpen, func(panel ui.Element) {
		panel.Style(modalPanel)
		ui.Row().Style(headerRow).Children(func() {
			ui.Text(func() string {
				scope := "远端历史版本"
				if a.bvIsLocal.Get() {
					scope = "本地接收历史版本"
				}
				return fmt.Sprintf("%s — 「%s」", scope, a.bvTaskName.Get())
			}).Style(modalTitle, growFlex)
			ui.Show(a.bvLoading, func() { ui.Spinner() })
			ui.Button("刷新").Disabled(a.bvLoading).OnClick(a.refreshBackupVersions)
		})

		ui.Text(func() string {
			vers := a.bvVersions.Get()
			if len(vers) == 0 && !a.bvLoading.Get() {
				return ".drift-versions 目录暂无归档旧版本。"
			}
			return fmt.Sprintf("共 %d 个归档历史版本，累计占用 %s", len(vers), formatBytes(a.bvTotalBytes.Get()))
		}).Style(mutedText)

		ui.Show(func() bool { return a.bvError.Get() != "" }, func() {
			ui.Text(func() string { return a.bvError.Get() }).Style(pillRed)
		})

		ui.Show(func() bool { return len(a.bvVersions.Get()) > 0 }, func() {
			ui.Row().Style(hRowWrap).Children(func() {
				ui.Text("每文件保留最近").Style(bodyText)
				ui.TextInput(a.bvKeepLast).Style(s.Width(64))
				ui.Text("份").Style(bodyText)
				ui.Button("按份数清理").Disabled(a.bvPruneBusy).OnClick(func() {
					n, err := strconv.Atoi(strings.TrimSpace(a.bvKeepLast.Peek()))
					if err != nil || n <= 0 {
						a.bvError.Set("保留份数须为正整数")
						return
					}
					a.pruneBackupVersions(drop.BackupPruneRequest{KeepLast: n})
				})
				ui.Button("清理 30 天前").Disabled(a.bvPruneBusy).OnClick(func() {
					a.pruneBackupVersions(drop.BackupPruneRequest{OlderThanDays: 30})
				})
				ui.Button("一键清空全部历史").Style(dangerBtn).Disabled(a.bvPruneBusy).OnClick(func() {
					a.pruneBackupVersions(drop.BackupPruneRequest{All: true})
				})
			})

			ui.Column().Style(progressBox).Children(func() {
				ui.For(a.bvVersions, func(v drop.BackupVersionEntry) string { return v.VersionPath }, func(v drop.BackupVersionEntry) {
					ui.Row().Style(logRowStyle).Children(func() {
						ui.Column().Style(growCol).Children(func() {
							ui.Text(v.OrigRelPath).Style(bodyText)
							ui.Text(fmt.Sprintf("归档时间 %s · %s", v.Timestamp, formatBytes(v.Size))).Style(mutedText)
						})
						ui.Show(a.bvIsLocal, func() {
							ui.Button("恢复此版本").Disabled(a.bvPruneBusy).OnClick(func() {
								a.restoreLocalBackupVersion(v.VersionPath)
							})
						})
						ui.Button("删除").Disabled(a.bvPruneBusy).OnClick(func() {
							a.pruneBackupVersions(drop.BackupPruneRequest{Paths: []string{v.VersionPath}})
						})
					})
				})
			})
		})

		ui.Row().Style(modalActions).Children(func() {
			ui.Button("关闭").OnClick(func() { a.backupVersionsOpen.Set(false) })
		})
	})
}

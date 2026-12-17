package main

import (
	"fmt"
	"path/filepath"
	"strings"

	"github.com/drift/drift/internal/config"
	"github.com/drift/drift/internal/remote"
	"github.com/drift/drift/internal/tunnel"
	"github.com/drift/drift/internal/version"
	"github.com/egoist/mygo"
	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"
)

func (a *driftApp) view() {
	a.uiCtx = ui.Current()

	// Keyboard shortcuts: Cmd+1..6 switch pages, Cmd+N new project.
	ui.Shortcut(ui.Cmd, ui.Key1, func() { a.activePage.Set(pageOverview) })
	ui.Shortcut(ui.Cmd, ui.Key2, func() { a.activePage.Set(pageProjects) })
	ui.Shortcut(ui.Cmd, ui.Key3, func() { a.activePage.Set(pageDrop) })
	ui.Shortcut(ui.Cmd, ui.Key4, func() { a.activePage.Set(pageBackups) })
	ui.Shortcut(ui.Cmd, ui.Key5, func() { a.activePage.Set(pageLogs) })
	ui.Shortcut(ui.Cmd, ui.Key6, func() { a.activePage.Set(pageSettings) })
	ui.Shortcut(ui.Cmd, ui.KeyN, func() {
		a.activePage.Set(pageProjects)
		a.openAddProject()
	})

	ui.Watch(a.themeMode.Get, func(mode, prev int) {
		if mode == prev {
			return
		}
		a.applyTheme(mode)
	})
	ui.Watch(a.dropUnifiedOn.Get, func(on, prev bool) {
		if on == prev {
			return
		}
		a.setUnifiedDropEnabled(on)
	})
	ui.Watch(a.dropServerOn.Get, func(on, prev bool) {
		if on == prev {
			return
		}
		a.setDropServerEnabled(on)
	})
	ui.Watch(a.dropTailcatOn.Get, func(on, prev bool) {
		if on == prev {
			return
		}
		a.setTailcatDropEnabled(on)
	})

	// Position toasts neatly above the bottom status bar so they never cover status text.
	ui.ToastViewportBase(func(v ui.Element) {
		v.Style(s.Position(s.Absolute), s.Right(18), s.Bottom(44), s.Gap(8), s.Align(s.End))
	}, func(t ui.ToastParts) {
		bg := s.Palette.Inverse
		fg := s.Palette.InverseText
		if t.Type == "error" {
			bg = s.Palette.Danger
			fg = s.Palette.AccentText
		}
		t.Root.Style(
			s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(10),
			s.Padding(9, 14), s.Radius(9), s.MaxWidth(420),
			s.Background(bg), s.TextColor(fg),
			s.Shadow(s.BoxShadow{Y: 4, Blur: 14, Color: s.RGBA(0, 0, 0, 0.22)}),
		)
		ui.Text(t.Title).Style(s.FontSize(13), s.FontWeight(s.Bold))
	})

	ui.Row().Style(windowShell).Children(func() {
		a.sidebar()
		ui.Column().Style(mainColumn).Children(func() {
			ui.ScrollView().Style(pageScroll).Children(func() {
				ui.DynamicOn(a.activePage.Get, func(page string) {
					switch page {
					case pageProjects:
						a.projectsPage()
					case pageDrop:
						a.dropPage()
					case pageBackups:
						a.backupsPage()
					case pageLogs:
						a.logsPage()
					case pageSettings:
						a.settingsPage()
					default:
						a.overviewPage()
					}
				})
			})
			a.footer()
		})
	})

	a.projectModal()
	a.backupModal()
	a.backupVersionsModal()
	a.savedPeerModal()
	a.dropQRModal()
	a.confirmDialogs()
}

func (a *driftApp) sidebar() {
	ui.Column().Style(sidebarPane).Children(func() {
		ui.Row().Style(brandRow).Children(func() {
			ui.Image(brandLogo).Style(brandMark)
			ui.Column().Style(growCol).Children(func() {
				ui.Row().Style(s.Of(s.Direction(s.Horizontal), s.Align(s.Center), s.Gap(6))).Children(func() {
					ui.Text("Drift").Style(brandTitle)
					ui.Text(version.Display()).Style(brandSub)
				})
				ui.Text(func() string { return a.setDeviceName.Get() }).Style(brandSub)
			})
		})

		ui.Sidebar(a.activePage, func() {
			ui.SidebarItem(pageOverview, iconOverview, "概览")
			projItem := ui.SidebarItem(pageProjects, iconProjects, "同步项目")
			projItem.Children(func() {
				ui.Badge(func() string { return fmt.Sprintf("%d", len(a.projects.Get())) })
			})
			dropItem := ui.SidebarItem(pageDrop, iconDrop, "极速快传")
			dropItem.Children(func() {
				ui.Badge(func() string { return fmt.Sprintf("%d", len(a.unifiedDropPeers())) })
			})
			backupItem := ui.SidebarItem(pageBackups, iconBackup, "增量备份")
			backupItem.Children(func() {
				ui.Badge(func() string {
					return fmt.Sprintf("%d", len(a.backups.Get())+len(a.incomingBackups.Get()))
				})
			})
			ui.SidebarItem(pageLogs, iconLogs, "活动日志")
			ui.SidebarItem(pageSettings, iconSettings, "偏好设置")
		}).Label("主导航").Style(sidebarList)

		ui.Column().Style(sideFoot).Children(func() {
			ui.Row().Style(sideDotRow).Children(func() {
				ui.Box().Style(s.Dynamic(func() s.Attr {
					if a.daemonRunning.Get() {
						return dotGreen
					}
					return dotMuted
				}))
				ui.Text(func() string {
					if a.daemonRunning.Get() {
						return "自动同步盘：运行中"
					}
					return "自动同步盘：未启动"
				}).Style(sideFootTxt)
			})
			ui.Row().Style(sideDotRow).Children(func() {
				ui.Box().Style(s.Dynamic(func() s.Attr {
					if a.dropServerOn.Get() || a.dropTailcatOn.Get() {
						return dotGreen
					}
					return dotMuted
				}))
				ui.Text(func() string {
					lan := a.dropServerOn.Get()
					tc := a.dropTailcatOn.Get()
					switch {
					case lan && tc:
						return fmt.Sprintf("快传：:%d + 跨网", a.activeDropPort.Get())
					case tc:
						return "快传：跨网 P2P"
					case lan:
						return fmt.Sprintf("快传接收：:%d", a.activeDropPort.Get())
					default:
						return "快传接收：未开启"
					}
				}).Style(sideFootTxt)
			})
		})
	})
}

func (a *driftApp) footer() {
	ui.Row().Style(footerBar).Children(func() {
		ui.Text(func() string { return "状态: " + a.status.Get() }).Style(footerText, growFlex)
		ui.Text("版本: " + version.Display()).Style(footerText)
		ui.Text("配置文件: " + filepath.Base(a.cfgPath)).Style(footerText)
	})
}

// --- 1. Overview Page ---

func (a *driftApp) overviewPage() {
	ui.Row().Style(headerRow).Children(func() {
		ui.Column().Style(growCol).Children(func() {
			ui.Text("概览").Style(pageTitleStyle)
			ui.Text("纯 Go 跨平台文件同步、自动双向同步盘与局域网/跨网快传控制台").Style(pageSubStyle)
		})
		ui.PrimaryButton("+ 新建项目").OnClick(func() {
			a.activePage.Set(pageProjects)
			a.openAddProject()
		})
	})

	ui.Box().Style(statGrid4).Children(func() {
		ui.Column().Style(statCard).Children(func() {
			ui.Text("同步项目").Style(statLabel)
			ui.Text(func() string { return fmt.Sprintf("%d", len(a.projects.Get())) }).Style(statNumber)
			ui.Text(func() string {
				total := a.driveProjectCount()
				if total == 0 {
					return "含 0 个自动同步盘"
				}
				if a.daemonRunning.Get() {
					return fmt.Sprintf("同步盘活跃 %d / %d", a.activeDriveCount(), total)
				}
				return fmt.Sprintf("含 %d 个同步盘（已暂停）", total)
			}).Style(mutedText)
		})
		ui.Column().Style(statCard).Children(func() {
			ui.Text("增量备份").Style(statLabel)
			ui.Text(func() string {
				return fmt.Sprintf("%d", len(a.backups.Get())+len(a.incomingBackups.Get()))
			}).Style(statNumber)
			ui.Text(func() string {
				return fmt.Sprintf("我发起 %d · 收到 %d", len(a.backups.Get()), len(a.incomingBackups.Get()))
			}).Style(mutedText)
		})
		ui.Column().Style(statCard).Children(func() {
			ui.Text("在线设备").Style(statLabel)
			ui.Text(func() string { return fmt.Sprintf("%d", len(a.unifiedDropPeers())) }).Style(statNumber)
			ui.Text(func() string { return fmt.Sprintf("在线 %d 台 · 按需刷新", a.onlineDropPeerCount()) }).Style(mutedText)
		})
		ui.Column().Style(statCard).Children(func() {
			ui.Text("接收服务").Style(statLabel)
			ui.Text(func() string {
				if a.dropServerOn.Get() || a.dropTailcatOn.Get() {
					return "在线"
				}
				return "关闭"
			}).Style(statNumber)
			ui.Text(func() string {
				if a.dropTailcatOn.Get() && a.dropServerOn.Get() {
					return fmt.Sprintf("局域网 :%d + 跨网 P2P", a.activeDropPort.Get())
				}
				if a.dropTailcatOn.Get() {
					return "跨网 Tailcat P2P"
				}
				if a.dropServerOn.Get() {
					return fmt.Sprintf("局域网 :%d", a.activeDropPort.Get())
				}
				return "供快传与增量备份共用"
			}).Style(mutedText)
		})
	})

	ui.Box().Style(twoCol).Children(func() {
		ui.Column().Style(cardStyle).Children(func() {
			ui.Row().Style(headerRow).Children(func() {
				ui.Column().Style(growCol).Children(func() {
					ui.Text("快捷操作").Style(cardTitleStyle)
					ui.Text("一键管理同步盘、快传与增量备份接收服务").Style(mutedText)
				})
				ui.Switch(a.dropUnifiedOn, "开启接收")
			})
			ui.Row().Style(hRowWrap).Children(func() {
				ui.PrimaryButton(func() string {
					if a.daemonRunning.Get() {
						return "停止自动同步盘"
					}
					return "启动自动同步盘"
				}).OnClick(a.toggleDriveDaemon)
				ui.Button("极速快传").OnClick(func() { a.activePage.Set(pageDrop) })
				ui.Button("增量备份").OnClick(func() { a.activePage.Set(pageBackups) })
				ui.Button("+ 新建备份").OnClick(func() {
					a.activePage.Set(pageBackups)
					a.openAddBackup()
				})
			})
		})

		ui.Column().Style(cardStyle).Children(func() {
			ui.Row().Style(headerRow).Children(func() {
				ui.Text("节点连接信息").Style(cardTitleStyle)
				ui.Spacer()
				ui.Button("复制公钥").OnClick(a.copyNodeKey)
			})
			ui.Text(func() string {
				if rp := strings.TrimSpace(a.setRemotePeer.Get()); rp != "" {
					return "远端目标: " + rp
				}
				return "远端目标: 本地数据目录 (" + a.setDataDir.Get() + ")"
			}).Style(mutedText)
			ui.Text("本机公钥: " + a.nodeKey).Style(monoSmall)
		})
	})

	ui.Column().Style(cardStyle).Children(func() {
		ui.Row().Style(headerRow).Children(func() {
			ui.Text("最近活动").Style(cardTitleStyle)
			ui.Spacer()
			ui.Button("查看全部日志").OnClick(func() { a.activePage.Set(pageLogs) })
		})
		ui.Dynamic(func() {
			entries := a.logs.Get()
			limit := min(len(entries), 6)
			if limit == 0 {
				ui.Text("暂无活动记录").Style(mutedText)
				return
			}
			for _, e := range entries[:limit] {
				renderLogRow(e)
			}
		})
	})
}

// --- 2. Projects & Sync Drive Page ---

func (a *driftApp) projectsPage() {
	ui.Row().Style(headerRow).Children(func() {
		ui.Column().Style(growCol).Children(func() {
			ui.Text("同步项目与自动同步盘").Style(pageTitleStyle)
			ui.Text("支持手动 Push/Pull（带版本锁与快照备份）以及实时双向 Sync Drive").Style(pageSubStyle)
		})
		ui.Button(func() string {
			if a.daemonRunning.Get() {
				return "停止同步盘守护"
			}
			return "启动同步盘守护"
		}).OnClick(a.toggleDriveDaemon)
		ui.PrimaryButton("+ 新建项目").OnClick(a.openAddProject)
	})

	ui.Row().Style(headerRow).Children(func() {
		ui.Segmented(a.projFilterMode, "全部", "手动同步", "自动同步盘")
		ui.Spacer()
		ui.TextInput(a.projSearch).Placeholder("搜索项目名或路径…").Style(searchInput)
	})

	ui.Show(func() bool { return len(a.filteredProjects()) == 0 }, func() {
		ui.Column().Style(emptyBox).Children(func() {
			ui.Icon(iconFolder).Style(s.FontSize(28), s.TextColor(s.Palette.TextMuted))
			ui.Text("没有匹配的同步项目").Style(cardTitleStyle)
			ui.Text("点击右上角「+ 新建项目」添加需要同步的本地文件夹，或调整筛选条件。").Style(mutedText)
			ui.PrimaryButton("立即新建项目").OnClick(a.openAddProject)
		})
	})

	ui.For(a.filteredProjects, projectCardKey, func(proj config.ProjectConfig) {
		a.projectCard(proj)
	})
}

func (a *driftApp) projectCard(proj config.ProjectConfig) {
	isDrive := proj.Mode == config.ModeDrive
	ui.Column().Style(cardStyle).Children(func() {
		ui.Row().Style(headerRow).Children(func() {
			ui.Row().Style(hRow).Children(func() {
				ui.Text(proj.Name).Style(cardTitleStyle)
				if isDrive {
					if proj.Paused {
						ui.Text("自动同步盘 · 已暂停").Style(pillGray)
					} else {
						ui.Text("自动同步盘").Style(pillGreen)
					}
				} else {
					ui.Text("手动同步").Style(pillBlue)
				}
				if proj.IgnoreGit {
					ui.Text("忽略 .git").Style(pillGray)
				}
				if len(proj.ExtraIgnores) > 0 {
					ui.Text(fmt.Sprintf("忽略 %d 条规则", len(proj.ExtraIgnores))).Style(pillGray)
				}
			})
			ui.Spacer()
			ui.Row().Style(hRow).Children(func() {
				ui.Show(func() bool { return a.projStates.Get()[proj.Name].ConnSummary != "" }, func() {
					ui.Text(func() string {
						return a.projStates.Get()[proj.Name].ConnSummary
					}).Style(s.Dynamic(func() s.Attr {
						cs := a.projStates.Get()[proj.Name].ConnSummary
						if strings.HasPrefix(cs, "P2P") {
							return pillGreen
						}
						return pillGray
					}))
				})
				ui.Show(func() bool { return a.projStates.Get()[proj.Name].Busy }, func() {
					ui.Spinner()
				})
				ui.Text(func() string {
					st, ok := a.projStates.Get()[proj.Name]
					if !ok || st.Message == "" {
						return "尚未同步"
					}
					if st.UpdatedAt != "" {
						return fmt.Sprintf("%s · %s", st.Message, st.UpdatedAt)
					}
					return st.Message
				}).Style(s.Dynamic(func() s.Attr {
					st := a.projStates.Get()[proj.Name]
					if st.IsError {
						return pillRed
					}
					return mutedText
				}))
			})
		})

		ui.Column().Style(s.Gap(3)).Children(func() {
			ui.Text("本地目录: " + proj.LocalPath).Style(monoSmall)
			ui.Text("远端路径: " + proj.RemoteSubpath).Style(monoSmall)
			if len(proj.ExtraIgnores) > 0 {
				ui.Text("额外忽略: " + strings.Join(proj.ExtraIgnores, ", ")).Style(monoSmall)
			}
		})

		ui.Show(func() bool {
			st := a.projStates.Get()[proj.Name]
			return st.Busy || st.Paused
		}, func() {
			ui.Column().Style(progressBox).Children(func() {
				ui.Row().Style(headerRow).Children(func() {
					ui.Text(func() string {
						st := a.projStates.Get()[proj.Name]
						if st.Paused {
							return "传输已暂停（支持断点续传）"
						}
						if st.BytesTotal > 0 {
							return fmt.Sprintf("%s / %s · %s", formatBytes(st.BytesDone), formatBytes(st.BytesTotal), formatSpeed(st.SpeedBPS))
						}
						if st.BytesDone > 0 {
							return fmt.Sprintf("已传输 %s · %s", formatBytes(st.BytesDone), formatSpeed(st.SpeedBPS))
						}
						return "正在扫描与对比文件差异…"
					}).Style(bodyText, growFlex)
					ui.Text(func() string {
						st := a.projStates.Get()[proj.Name]
						pct := int(st.Percent * 100)
						if st.FilesTotal > 0 {
							return fmt.Sprintf("%d%% · %d/%d 文件", pct, st.FilesDone, st.FilesTotal)
						}
						return fmt.Sprintf("%d%%", pct)
					}).Style(monoSmall)
				})
				ui.ProgressBar(func() float64 {
					return a.projStates.Get()[proj.Name].Percent
				}).Style(s.Width(s.Fill))
			})
		})

		ui.Row().Style(headerRow).Children(func() {
			isBusy := func() bool { return a.projStates.Get()[proj.Name].Busy }
			ui.Row().Style(hRowWrap).Children(func() {
				if isDrive {
					ui.PrimaryButton("立即双向同步").Disabled(isBusy).OnClick(func() {
						a.runSyncByName(proj.Name, "drive", false)
					})
					if proj.Paused {
						ui.Button("恢复自动同步").OnClick(func() {
							a.toggleProjectDrivePause(proj.Name)
						})
					} else {
						ui.Button("暂停自动同步").OnClick(func() {
							a.toggleProjectDrivePause(proj.Name)
						})
					}
				} else {
					ui.PrimaryButton("推送 (Push)").Disabled(isBusy).OnClick(func() {
						a.runSyncByName(proj.Name, "push", false)
					})
					ui.Button("拉取 (Pull)").Disabled(isBusy).OnClick(func() {
						a.runSyncByName(proj.Name, "pull", false)
					})
					ui.Button("强制推送").Disabled(isBusy).Tooltip("忽略远端版本锁强制覆盖推送").OnClick(func() {
						a.requestForcePush(proj.Name)
					})
				}
				ui.Show(isBusy, func() {
					ui.Button("暂停").OnClick(func() { a.pauseSync(proj.Name) })
					ui.Button("取消").Style(dangerBtn).OnClick(func() { a.cancelSync(proj.Name) })
				})
				ui.Show(func() bool { return a.projStates.Get()[proj.Name].Paused }, func() {
					ui.PrimaryButton("继续续传").OnClick(func() { a.resumeSync(proj.Name) })
					ui.Button("取消").Style(dangerBtn).OnClick(func() { a.cancelSync(proj.Name) })
				})
				ui.Button("打开目录").OnClick(func() {
					a.openFolder(proj.LocalPath, false)
				})
			})
			ui.Spacer()
			ui.Row().Style(hRow).Children(func() {
				ui.Button("编辑").Disabled(isBusy).OnClick(func() { a.openEditProjectByName(proj.Name) })
				ui.Button("删除").Style(dangerBtn).OnClick(func() { a.requestDeleteProject(proj.Name) })
			})
		})
	})
}

// --- 3. Drop Workbench Page ---

func (a *driftApp) dropPage() {
	ui.Row().Style(headerRow).Children(func() {
		ui.Column().Style(growCol).Children(func() {
			ui.Text("极速快传").Style(pageTitleStyle)
			ui.Text("局域网与 Tailcat 跨网点对点直传，支持文件、文本、进度与断点续传").Style(pageSubStyle)
		})
		ui.Row().Style(hRowNoShrink).Children(func() {
			ui.Button("打开接收目录").OnClick(func() {
				a.openFolder(a.activeReceiveDir.Peek(), true)
			})
			ui.Button("快传设置").OnClick(func() {
				a.activePage.Set(pageSettings)
			})
		})
	})

	// 1. Compact receiver status bar (single crisp row, never wraps or squishes)
	ui.Column().Style(cardStyle).Children(func() {
		ui.Row().Style(headerRow).Children(func() {
			ui.Row().Style(hRowNoShrink).Children(func() {
				ui.Text("本机接收").Style(cardTitleStyle, s.NoShrink(true))
				ui.Show(a.dropServerOn, func() {
					ui.Text(func() string { return fmt.Sprintf("局域网 :%d", a.activeDropPort.Get()) }).Style(pillGreen)
				})
				ui.Show(a.dropTailcatOn, func() {
					ui.Text(func() string {
						if a.dropTailcatBusy.Get() {
							return "跨网连接中…"
						}
						return "跨网 P2P"
					}).Style(s.Dynamic(func() s.Attr {
						if a.dropTailcatBusy.Get() {
							return pillBlue
						}
						return pillGreen
					}))
				})
				ui.Show(func() bool { return !a.dropServerOn.Get() && !a.dropTailcatOn.Get() }, func() {
					ui.Text("未开启").Style(pillGray)
				})
			})
			ui.Spacer()
			ui.Row().Style(hRowNoShrink).Children(func() {
				ui.Button("配对二维码").OnClick(func() { a.openDropQR() })
				ui.Switch(a.dropUnifiedOn, "开启快传接收")
			})
		})
		ui.Show(func() bool { return a.dropServerOn.Get() || a.dropTailcatBusy.Get() || a.dropTailcatURL.Get() != "" }, func() {
			ui.Column().Style(s.Gap(6)).Children(func() {
				ui.Row().Style(logRowStyle).Children(func() {
					ui.Text("收件通道").Style(mutedText, s.NoShrink(true))
					ui.Show(a.dropTailcatBusy, func() { ui.Spinner() })
					ui.Text(func() string {
						lan := a.dropListenURL.Get()
						tc := a.dropTailcatURL.Get()
						switch {
						case lan != "" && tc != "":
							return fmt.Sprintf("局域网直连 (%s) + 跨网 P2P 已就绪（发送端自动择优）", lan)
						case lan != "" && a.dropTailcatBusy.Get():
							return fmt.Sprintf("局域网已就绪 (%s)，跨网 P2P 连接中…", lan)
						case tc != "":
							return "跨网 P2P 已就绪: " + truncateMiddle(tc, 46)
						case lan != "":
							return "局域网直连已就绪: " + lan
						default:
							return "正在启动接收服务…"
						}
					}).Style(monoSmall, growFlex)
					ui.Show(func() bool { return a.dropTailcatURL.Get() != "" }, func() {
						ui.Button("复制跨网码").OnClick(a.copyTailcatURL)
					})
					ui.Show(func() bool { return a.dropTailcatURL.Get() == "" && a.dropListenURL.Get() != "" }, func() {
						ui.Button("复制地址").OnClick(a.copyListenURL)
					})
				})
			})
		})
		ui.Show(func() bool { return a.dropErr.Get() != "" }, func() {
			ui.Text(func() string { return a.dropErr.Get() }).Style(pillRed)
		})
		ui.Show(func() bool { return a.dropTailcatErr.Get() != "" }, func() {
			ui.Text(func() string { return a.dropTailcatErr.Get() }).Style(pillRed)
		})
		ui.Show(func() bool {
			p := a.dropRecvProg.Get()
			return p.BytesTotal > 0 && !p.Done
		}, func() {
			ui.Column().Style(progressBox).Children(func() {
				ui.Row().Style(headerRow).Children(func() {
					ui.Text(func() string {
						p := a.dropRecvProg.Get()
						return fmt.Sprintf("正在接收来自 %s：%s (%d/%d)", p.PeerName, p.FileName, p.FileIndex, max(p.FileCount, 1))
					}).Style(bodyText, growFlex)
					ui.Text(func() string {
						p := a.dropRecvProg.Get()
						return fmt.Sprintf("%s / %s · %s · %d%%",
							formatBytes(p.BytesDone), formatBytes(p.BytesTotal), formatSpeed(p.SpeedBPS), int(p.Percent*100))
					}).Style(monoSmall)
				})
				ui.ProgressBar(func() float64 {
					return a.dropRecvProg.Get().Percent
				}).Style(s.Width(s.Fill))
			})
		})
	})

	// 2. Full-width Send card (Files + Text mode switcher)
	ui.Column().Style(cardStyle).Children(func() {
		ui.Row().Style(headerRow).Children(func() {
			ui.Row().Style(hRowNoShrink).Children(func() {
				ui.Text("发送").Style(cardTitleStyle, s.NoShrink(true))
				ui.Segmented(a.dropSendMode, "发送文件", "发送文本")
			})
			ui.Spacer()
			ui.Text(func() string {
				sel := a.selectedOnlineTargets()
				if len(sel) == 0 {
					return "请在下方勾选至少 1 台在线设备"
				}
				names := make([]string, 0, len(sel))
				for _, p := range sel {
					names = append(names, p.Name)
				}
				if len(sel) == 1 {
					return "已选目标: " + names[0]
				}
				return fmt.Sprintf("已选 %d 台设备: %s", len(sel), strings.Join(names, "、"))
			}).Style(mutedText)
		})

		ui.Show(func() bool { return a.dropSendMode.Get() == 0 }, func() {
			ui.Column().Style(s.Dynamic(func() s.Attr {
				if a.dropDragOver.Get() {
					return dropZoneOver
				}
				return dropZoneIdle
			})).Label("快传拖拽区").OnFileDragOver(a.dropDragOver.Set).OnFileDrop(func(paths []string) {
				a.dropDragOver.Set(false)
				a.addDropPaths(paths)
			}).Children(func() {
				ui.Icon(iconUpload).Style(s.FontSize(26), s.TextColor(s.Palette.Accent))
				ui.Text(func() string {
					if a.dropSending.Get() {
						return "正在传输文件…"
					}
					if a.dropDragOver.Get() {
						return "松开鼠标添加到待发送列表"
					}
					return "将文件或文件夹拖拽到此处添加到待发送列表（支持多次累加）"
				}).Style(bodyText)
			})

			ui.Row().Style(headerRow).Children(func() {
				ui.Row().Style(hRowNoShrink).Children(func() {
					ui.Button("+ 添加文件…").Disabled(a.dropSending).OnClick(func() {
						a.pickDropItems(false)
					})
					ui.Button("+ 添加文件夹…").Disabled(a.dropSending).OnClick(func() {
						a.pickDropItems(true)
					})
					ui.Show(func() bool { return len(a.dropQueue.Get()) > 0 && !a.dropSending.Get() }, func() {
						ui.Button("清空列表").OnClick(a.clearDropQueue)
					})
				})
				ui.Spacer()
				ui.Row().Style(hRowNoShrink).Children(func() {
					ui.Show(a.dropSending, func() {
						ui.Button(func() string {
							if a.dropSendPaused.Get() {
								return "继续续传"
							}
							return "暂停"
						}).OnClick(a.togglePauseDropSend)
						ui.Button("取消").Style(dangerBtn).OnClick(a.cancelDropSend)
					})
					ui.Show(func() bool { return !a.dropSending.Get() }, func() {
						ui.PrimaryButton(func() string {
							n := len(a.dropQueue.Get())
							t := len(a.selectedOnlineTargets())
							if n == 0 {
								return "发送文件"
							}
							if t > 1 {
								return fmt.Sprintf("发送 (%d 项 → %d 台)", n, t)
							}
							return fmt.Sprintf("发送 (%d 项)", n)
						}).Disabled(func() bool {
							return a.dropSending.Get() || len(a.dropQueue.Get()) == 0
						}).OnClick(func() {
							a.sendDropQueue("", "")
						})
					})
				})
			})

			ui.Show(func() bool { return len(a.dropQueue.Get()) > 0 }, func() {
				ui.Column().Style(s.Gap(6)).Children(func() {
					ui.Text(func() string {
						return fmt.Sprintf("待发送列表（共 %d 项，请在下方选择目标设备后点击发送）", len(a.dropQueue.Get()))
					}).Style(mutedText)
					ui.For(a.dropQueue, func(it pendingDropItem) string { return it.Path }, func(it pendingDropItem) {
						ui.Row().Style(logRowStyle).Children(func() {
							if it.IsBundle {
								ui.Text("应用包").Style(pillGreen)
							} else if it.IsDir {
								ui.Text("文件夹").Style(pillBlue)
							} else {
								ui.Text("文件").Style(pillGray)
							}
							ui.Text(it.Name).Style(bodyText, growFlex)
							if it.IsBundle {
								ui.Text("整包 .zip").Style(monoSmall, s.NoShrink(true))
							} else if !it.IsDir {
								ui.Text(formatBytes(it.Size)).Style(monoSmall, s.NoShrink(true))
							}
							ui.Button("移除").Style(dangerBtn).Disabled(a.dropSending).OnClick(func() {
								a.removeDropQueueItem(it.Path)
							})
						})
					})
				})
			})
			ui.Show(a.dropSending, func() {
				ui.Column().Style(progressBox).Children(func() {
					ui.Row().Style(headerRow).Children(func() {
						ui.Text(func() string {
							p := a.dropSendProg.Get()
							prefix := "正在发送"
							if a.dropSendPaused.Get() || p.Paused {
								prefix = "已暂停（支持断点续传）"
							}
							if p.FileName != "" {
								return fmt.Sprintf("%s -> %s：%s (%d/%d)", prefix, p.PeerName, p.FileName, p.FileIndex, max(p.FileCount, 1))
							}
							return fmt.Sprintf("%s -> %s…", prefix, p.PeerName)
						}).Style(bodyText, growFlex)
						ui.Text(func() string {
							p := a.dropSendProg.Get()
							if p.BytesTotal <= 0 {
								return "准备中…"
							}
							if a.dropSendPaused.Get() || p.Paused {
								return fmt.Sprintf("%s / %s · %d%%", formatBytes(p.BytesDone), formatBytes(p.BytesTotal), int(p.Percent*100))
							}
							return fmt.Sprintf("%s / %s · %s · %d%%",
								formatBytes(p.BytesDone), formatBytes(p.BytesTotal), formatSpeed(p.SpeedBPS), int(p.Percent*100))
						}).Style(monoSmall)
					})
					ui.ProgressBar(func() float64 {
						return a.dropSendProg.Get().Percent
					}).Style(s.Width(s.Fill))
				})
			})
		})

		ui.Show(func() bool { return a.dropSendMode.Get() == 1 }, func() {
			ui.TextArea(a.dropTextInput).
				Placeholder("输入要发送的链接、代码或文本片段（按 Cmd+Enter 快捷发送）…").
				OnSubmit(func() { a.sendDropText(a.dropTextInput.Peek(), "", "") }).
				Style(textAreaStyle)
			ui.Row().Style(headerRow).Children(func() {
				ui.Button("粘贴剪贴板").OnClick(a.pasteClipboardToDropText)
				ui.Button("清空").OnClick(func() { a.dropTextInput.Set("") })
				ui.Spacer()
				ui.Show(a.dropSending, func() { ui.Spinner() })
				ui.PrimaryButton(func() string {
					t := len(a.selectedOnlineTargets())
					if t > 1 {
						return fmt.Sprintf("发送文本 (%d 台)", t)
					}
					return "发送文本"
				}).Disabled(a.dropSending).OnClick(func() {
					a.sendDropText(a.dropTextInput.Peek(), "", "")
				})
			})
		})
	})

	// 3. Full-width unified Device List (Saved + LAN peers with online/offline status & manual Refresh)
	ui.Column().Style(cardStyle).Children(func() {
		ui.Row().Style(headerRow).Children(func() {
			ui.Row().Style(hRowNoShrink).Children(func() {
				ui.Text("设备列表").Style(cardTitleStyle, s.NoShrink(true))
				ui.Text(func() string {
					all := a.unifiedDropPeers()
					online := 0
					for _, p := range all {
						if p.Online {
							online++
						}
					}
					return fmt.Sprintf("在线 %d / 共 %d", online, len(all))
				}).Style(mutedText, s.NoShrink(true))
			})
			ui.Spacer()
			ui.Row().Style(hRowNoShrink).Children(func() {
				ui.Show(func() bool { return a.onlineDropPeerCount() > 1 }, func() {
					ui.Button(func() string {
						if len(a.selectedOnlineTargets()) >= a.onlineDropPeerCount() {
							return "取消全选"
						}
						return "全选在线"
					}).OnClick(a.toggleSelectAllOnlineTargets)
				})
				ui.Show(a.dropScanning, func() { ui.Spinner() })
				ui.Button(func() string {
					if a.dropScanning.Get() {
						return "扫描中…"
					}
					return "刷新"
				}).Disabled(a.dropScanning).OnClick(a.refreshDropPeers)
				ui.Button("+ 添加").OnClick(func() { a.openAddSavedPeer("") })
			})
		})

		ui.Show(func() bool { return len(a.unifiedDropPeers()) == 0 }, func() {
			ui.Column().Style(emptyBox).Children(func() {
				ui.Text("暂无设备").Style(bodyText)
				ui.Text("点击「刷新」按需扫描局域网设备，或点「+ 添加」保存跨网 Tailcat 设备。").Style(mutedText)
				ui.PrimaryButton("立即刷新").Disabled(a.dropScanning).OnClick(a.refreshDropPeers)
			})
		})

		ui.For(a.unifiedDropPeers, unifiedPeerKey, func(p unifiedDropPeer) {
			isOffline := !p.Online
			ui.Row().Style(s.Dynamic(func() s.Attr {
				if isOffline {
					return peerItemOffline
				}
				if a.selectedTargets.Get()[p.Addr] {
					return peerItemSelected
				}
				return peerItemBase
			})).OnClick(func() {
				a.toggleDropTarget(p)
			}).Children(func() {
				if p.Online {
					ui.Box().Style(dotGreen)
				} else {
					ui.Box().Style(dotMuted)
				}
				ui.Avatar(p.Name, nil)
				ui.Column().Style(growCol).Children(func() {
					ui.Row().Style(hRow).Children(func() {
						if isOffline {
							ui.Text(p.Name).Style(cardTitleMuted)
						} else {
							ui.Text(p.Name).Style(cardTitleStyle)
						}
						switch {
						case p.Unpaired:
							ui.Text("配对已失效 · 需重新扫码").Style(pillRed)
						case p.Online && (p.RouteKind == "lan" || (p.RouteKind == "" && p.IsLAN && !p.IsTailcat)):
							ui.Text("局域网直连 · 在线").Style(pillGreen)
						case p.Online && p.ConnSummary != "":
							if strings.HasPrefix(p.ConnSummary, "P2P") {
								ui.Text(p.ConnSummary).Style(pillGreen)
							} else {
								ui.Text(p.ConnSummary).Style(pillGray)
							}
						case p.Online && (p.RouteKind == "tailcat" || p.IsTailcat):
							ui.Text("跨网 P2P · 在线").Style(pillBlue)
						case p.Online:
							ui.Text("在线").Style(pillGreen)
						case p.Checked:
							ui.Text("离线").Style(pillGray)
						default:
							ui.Text("离线 · 未检测").Style(pillGray)
						}
						if p.Online {
							ui.Show(func() bool { return a.selectedTargets.Get()[p.Addr] }, func() {
								ui.Text("✓ 已勾选").Style(pillBlue)
							})
						}
					})
					sub := truncateMiddle(strings.TrimPrefix(p.Addr, "http://"), 52)
					if p.Online && p.LatencyMs > 0 {
						sub = fmt.Sprintf("%dms · %s", p.LatencyMs, sub)
					}
					ui.Text(sub).Style(monoSmall)
				})
				ui.Row().Style(hRowNoShrink).Children(func() {
					if p.Unpaired {
						ui.Button("重新扫码").OnClick(func() {
							a.openDropQR()
						})
					} else if p.Online {
						ui.Button("单独发送").Disabled(a.dropSending).OnClick(func() {
							a.sendToPeer(p)
						})
					} else {
						ui.Button("不可用").Disabled(true)
					}
					if p.IsSaved {
						ui.Button("移除").Style(dangerBtn).OnClick(func() {
							a.deleteSavedPeer(p.Addr)
						})
					}
				})
			})
		})
	})

	// 4. Always-visible Transfer History card (files + text, sent + received)
	ui.Column().Style(cardStyle).Children(func() {
		ui.Row().Style(headerRow).Children(func() {
			ui.Row().Style(hRowNoShrink).Children(func() {
				ui.Text("传输历史").Style(cardTitleStyle, s.NoShrink(true))
				ui.Text(func() string { return fmt.Sprintf("%d 条记录", len(a.dropHistory.Get())) }).Style(mutedText, s.NoShrink(true))
			})
			ui.Spacer()
			ui.Show(func() bool { return len(a.dropHistory.Get()) > 0 }, func() {
				ui.Button("清空记录").OnClick(a.clearDropHistory)
			})
		})
		ui.Show(func() bool { return len(a.dropHistory.Get()) == 0 }, func() {
			ui.Text("暂无传输记录。发送或接收的文件与文本片段都会保留在这里，方便随时打开或复制。").Style(mutedText)
		})
		ui.For(a.dropHistory, func(it dropHistoryItem) int { return it.ID }, func(item dropHistoryItem) {
			pill := pillGreen
			tag := "收到文件"
			switch {
			case item.Direction == "in" && item.Kind == "text":
				pill = pillGreen
				tag = "收到文本"
			case item.Direction == "out" && item.Kind == "text":
				pill = pillBlue
				tag = "已发文本"
			case item.Direction == "out" && item.Kind == "file":
				pill = pillBlue
				tag = "已发文件"
			}
			label := item.Title
			if item.Peer != "" {
				if item.Direction == "in" {
					label = fmt.Sprintf("[%s] %s", item.Peer, item.Title)
				} else {
					label = fmt.Sprintf("-> %s · %s", item.Peer, item.Title)
				}
			}
			ui.Row().Style(logRowStyle).Children(func() {
				ui.Text(item.Time).Style(monoSmall, s.NoShrink(true))
				ui.Text(tag).Style(pill)
				ui.Text(label).Style(bodyText, growFlex)
				ui.Row().Style(hRowNoShrink).Children(func() {
					if item.Kind == "text" {
						ui.Button("复制文本").OnClick(func() { a.copyDropText(item.Text) })
					} else if item.Path != "" {
						ui.Button("在访达中显示").OnClick(func() { a.showInFolder(item.Path) })
						ui.Button("打开").OnClick(func() { _ = a.openPath(item.Path) })
					}
				})
			})
		})
	})
}

// --- 4. Activity Logs Page ---

func renderLogRow(e logEntry) {
	pill := pillGray
	tag := "INFO"
	switch e.Level {
	case "ok":
		pill = pillGreen
		tag = "OK"
	case "err":
		pill = pillRed
		tag = "ERR"
	}
	ui.Row().Style(logRowStyle).Children(func() {
		ui.Text(e.Time).Style(monoSmall)
		ui.Text(tag).Style(pill)
		ui.Text(e.Source).Style(s.FontSize(12), s.FontWeight(s.Bold), s.Width(84), s.NoShrink(true))
		ui.Text(e.Text).Style(bodyText, growFlex)
	})
}

func (a *driftApp) logsPage() {
	ui.Row().Style(headerRow).Children(func() {
		ui.Column().Style(growCol).Children(func() {
			ui.Text("活动日志").Style(pageTitleStyle)
			ui.Text("实时追踪手动同步、双向同步盘事件与快传传输明细").Style(pageSubStyle)
		})
		ui.Button("复制全部").OnClick(a.copyAllLogs)
		ui.Button("清空日志").OnClick(func() {
			a.logs.Set([]logEntry{})
			a.toast("已清空日志")
		})
	})

	ui.Row().Style(headerRow).Children(func() {
		ui.Segmented(a.logFilter, "全部", "信息", "成功", "错误")
		ui.Spacer()
		ui.TextInput(a.logSearch).Placeholder("按模块或关键字过滤…").Style(searchInput)
	})

	ui.Column().Style(cardStyle).Children(func() {
		ui.Show(func() bool { return len(a.filteredLogs()) == 0 }, func() {
			ui.Text("暂无匹配的日志记录").Style(mutedText)
		})
		ui.For(a.filteredLogs, func(e logEntry) int { return e.ID }, func(e logEntry) {
			renderLogRow(e)
		})
	})
}

// --- 5. Settings Page ---

func formFieldRow(label string, control func()) {
	ui.Row().Style(formRow).Children(func() {
		ui.Text(label).Style(formLabel)
		ui.Row().Style(formField, hRow).Children(control)
	})
}

func (a *driftApp) settingsPage() {
	ui.Row().Style(headerRow).Children(func() {
		ui.Column().Style(growCol).Children(func() {
			ui.Text("偏好设置").Style(pageTitleStyle)
			ui.Text("配置修改后点击「保存配置」即原子写入 " + a.cfgPath).Style(pageSubStyle)
		})
		ui.Button("重置更改").OnClick(func() {
			a.resetSettingsForm()
			a.toast("已还原为当前配置")
		})
		ui.PrimaryButton("保存配置").OnClick(a.saveSettingsForm)
	})

	ui.Column().Style(cardStyle).Children(func() {
		ui.Text("外观与设备身份").Style(sectionTitle)
		formFieldRow("当前版本", func() {
			ui.Text("Drift "+version.Full()).Style(monoSmall, growFlex)
		})
		formFieldRow("界面主题", func() {
			ui.Segmented(a.themeMode, "跟随系统", "浅色", "深色")
		})
		formFieldRow("设备名称", func() {
			ui.TextInput(a.setDeviceName).Placeholder("例如 MacBook-Pro").Style(growFlex)
		})
		formFieldRow("本机节点公钥", func() {
			ui.Text(a.nodeKey).Style(monoSmall, growFlex)
			ui.Button("复制").OnClick(a.copyNodeKey)
		})
	})

	ui.Column().Style(cardStyle).Children(func() {
		ui.Text("远端同步节点 (局域网直连优先 · Tailcat 隧道兜底)").Style(sectionTitle)
		formFieldRow("远端 Tailcat 地址", func() {
			ui.TextInput(a.setRemotePeer).Placeholder("留空则同步到本地数据目录；远程填写 tc... 地址").Style(growFlex)
		})
		formFieldRow("局域网直连地址", func() {
			ui.TextInput(a.setRemoteLANAddr).Placeholder("可选，留空自动发现同局域网 NAS；跨网段可填如 192.168.1.10:7778").Style(growFlex)
		})
		formFieldRow("本地数据目录", func() {
			ui.TextInput(a.setDataDir).Style(growFlex)
			ui.Button("选择…").OnClick(func() {
				a.openFileDialog(
					mygo.OpenDialogOptions{Title: "选择数据目录", Directory: true},
					func(paths []string) { a.setDataDir.Set(paths[0]) },
					func(err error) { a.toastError("目录选择失败: " + err.Error()) },
				)
			})
		})
		formFieldRow("SSH 用户名", func() {
			ui.TextInput(a.setSSHUser).Placeholder("drift").Style(growFlex)
		})
		formFieldRow("SSH 私钥路径", func() {
			ui.TextInput(a.setSSHKeyFile).Placeholder("可选，留空使用 Tailcat 隧道认证").Style(growFlex)
		})
	})

	ui.Column().Style(cardStyle).Children(func() {
		ui.Text("自动同步盘与传输性能").Style(sectionTitle)
		formFieldRow("变更防抖 (ms)", func() {
			ui.TextInput(a.setDebounceMs).Style(s.Width(140))
			ui.Text("默认 2500ms").Style(mutedText)
		})
		formFieldRow("远端轮询 (秒)", func() {
			ui.TextInput(a.setPollSec).Style(s.Width(140))
			ui.Text("默认 45s").Style(mutedText)
		})
		formFieldRow("并发文件数", func() {
			ui.TextInput(a.setTransfers).Style(s.Width(140))
			ui.Text("默认 8，范围 1–64（多文件并行传输）").Style(mutedText)
		})
		formFieldRow("大文件多线程", func() {
			ui.TextInput(a.setMultiThread).Style(s.Width(140))
			ui.Text("默认 4，范围 1–16（单文件 ≥ 8 MB 自动分段并发）").Style(mutedText)
		})
	})

	ui.Column().Style(cardStyle).Children(func() {
		ui.Text("极速快传设置").Style(sectionTitle)
		formFieldRow("快传接收端口", func() {
			ui.TextInput(a.setDropPort).Style(s.Width(140))
			ui.Text("默认 7777").Style(mutedText)
		})
		formFieldRow("快传接收目录", func() {
			ui.TextInput(a.setReceiveDir).Style(growFlex)
			ui.Button("选择…").OnClick(func() {
				a.openFileDialog(
					mygo.OpenDialogOptions{Title: "选择快传接收目录", Directory: true},
					func(paths []string) { a.setReceiveDir.Set(paths[0]) },
					func(err error) { a.toastError("目录选择失败: " + err.Error()) },
				)
			})
		})
		formFieldRow("局域网扫描", func() {
			ui.Switch(a.setEnableLAN, "点击刷新时通过 UDP 组播扫描局域网设备")
		})
		formFieldRow("启动跨网接收", func() {
			ui.Switch(a.setEnableTailcat, "启动软件时自动开启跨网 P2P 接收 (Tailcat)")
		})
		formFieldRow("免确认自动接收", func() {
			ui.Switch(a.setAutoAccept, "收到快传请求时免弹窗直接保存（同名自动重命名）")
		})
	})

	ui.Column().Style(cardStyle).Children(func() {
		ui.Text("增量备份默认存储位置").Style(sectionTitle)
		formFieldRow("默认备份目录", func() {
			ui.TextInput(a.setBackupDir).Placeholder("留空默认存放于 <快传接收目录>/Backups").Style(growFlex)
			ui.Button("选择…").OnClick(func() {
				a.openFileDialog(
					mygo.OpenDialogOptions{Title: "选择本机增量备份默认存储目录", Directory: true},
					func(paths []string) { a.setBackupDir.Set(paths[0]) },
					func(err error) { a.toastError("目录选择失败: " + err.Error()) },
				)
			})
		})
		ui.Text("已配对设备发来的增量备份自动接收，也可在「增量备份 → 收到的」中为单个任务单独指定存储目录。").Style(mutedText)
	})

	ui.Column().Style(cardStyle).Children(func() {
		ui.Row().Style(headerRow).Children(func() {
			ui.Column().Style(growCol).Children(func() {
				ui.Text("自定义中继服务器 (DERP)").Style(sectionTitle)
				ui.Text(func() string {
					return "当前快传接收中继：" + a.activeDERPLabel.Get()
				}).Style(mutedText)
			})
			ui.Button(func() string {
				if a.setDERPProbing.Get() {
					return "测速中…"
				}
				return "全部测速"
			}).OnClick(a.probeAllCustomDERPNodes)
		})

		formFieldRow("启用自建 DERP", func() {
			ui.Switch(a.setUseCustomDERP, "关闭时使用官方公用 DERP（下方节点列表会保留）")
		})
		ui.Show(func() bool { return a.setUseCustomDERP.Get() }, func() {
			formFieldRow("自动回退公用", func() {
				ui.Switch(a.setDERPFallbackPublic, "全部自建节点不可达时自动回退至官方公用 DERP")
			})
		})

		ui.Dynamic(func() {
			nodes := a.setDERPNodes.Get()
			probes := a.setDERPProbeResults.Get()
			editingIdx := a.derpFormEditIdx.Get()
			if len(nodes) == 0 {
				ui.Text("暂未配置自建 DERP 节点；可添加多台独立 DERP 实现自动测速选优与容灾切换。").Style(mutedText)
				return
			}
			ui.Column().Style(s.Of(s.Gap(8))).Children(func() {
				for i, n := range nodes {
					idx := i
					node := n
					isEditing := editingIdx == idx
					key := tunnel.DERPNodeKey(node)
					pr, hasProbe := probes[key]
					title := node.Name
					if title == "" {
						title = node.Host
					}
					port := node.DERPPort
					if port <= 0 {
						port = 443
					}
					stun := node.STUNPort
					if stun == 0 {
						stun = 3478
					}
					sub := fmt.Sprintf("%s:%d · STUN %d", node.Host, port, stun)
					if node.InsecureForTests {
						sub += " · 跳过TLS校验"
					}
					statusText := "已启用"
					if isEditing {
						statusText = "编辑中"
					} else if node.Disabled {
						statusText = "已停用"
					} else if hasProbe {
						if pr.OK {
							statusText = fmt.Sprintf("%dms", pr.LatencyMs)
						} else {
							statusText = "不可达"
						}
					}
					borderColor := s.Palette.Border
					if isEditing {
						borderColor = pillBlueFg
					}
					ui.Row().Style(s.Of(
						s.Align(s.Center),
						s.Gap(10),
						s.Padding(8, 10),
						s.Radius(8),
						s.BorderWidth(1),
						s.BorderColor(borderColor),
					)).Children(func() {
						ui.Column().Style(growCol).Children(func() {
							ui.Text(title).Style(bodyText)
							ui.Text(sub).Style(monoSmall)
						})
						ui.Text(statusText).Style(mutedText)
						ui.Button("编辑").OnClick(func() { a.startEditCustomDERPNode(idx) })
						toggleLabel := "停用"
						if node.Disabled {
							toggleLabel = "启用"
						}
						ui.Button(toggleLabel).OnClick(func() { a.toggleCustomDERPNode(idx) })
						ui.Button("删除").OnClick(func() { a.removeCustomDERPNode(idx) })
					})
				}
			})
		})

		ui.Row().Style(s.Of(s.Gap(8), s.Align(s.Center))).Children(func() {
			ui.TextInput(a.derpFormName).Placeholder("备注（如 香港-1）").Style(s.Width(130))
			ui.TextInput(a.derpFormHost).Placeholder("主机名或 IP（如 derp.example.com）").Style(growFlex)
			ui.TextInput(a.derpFormPort).Placeholder("443").Style(s.Width(72))
			ui.TextInput(a.derpFormSTUN).Placeholder("3478").Style(s.Width(72))
			ui.Button(func() string {
				if a.derpFormEditIdx.Get() >= 0 {
					return "保存节点"
				}
				return "+ 添加节点"
			}).OnClick(a.addCustomDERPNode)
			ui.Show(func() bool { return a.derpFormEditIdx.Get() >= 0 }, func() {
				ui.Button("取消").OnClick(a.cancelEditCustomDERPNode)
			})
		})
		formFieldRow("自签证书选项", func() {
			ui.Switch(a.derpFormInsecure, "跳过 TLS 证书校验（仅自签证书使用）")
		})
	})

	ui.Column().Style(cardStyle).Children(func() {
		ui.Row().Style(headerRow).Children(func() {
			ui.Row().Style(hRowNoShrink).Children(func() {
				ui.Text("AI 集成 (MCP Server)").Style(sectionTitle)
				ui.Text(func() string {
					if a.mcpKeyMasked.Get() != "" {
						return "已启用密钥鉴权"
					}
					return "未生成密钥"
				}).Style(s.Dynamic(func() s.Attr {
					if a.mcpKeyMasked.Get() != "" {
						return pillGreen
					}
					return pillGray
				}))
			})
			ui.Spacer()
			ui.Row().Style(hRowNoShrink).Children(func() {
				ui.Button("重置密钥").OnClick(a.rotateMCPKey)
				ui.Button("复制密钥").OnClick(a.copyMCPKey)
				ui.PrimaryButton("复制 MCP 配置 JSON").OnClick(a.copyMCPConfig)
			})
		})
		ui.Text("所有 MCP 调用强制校验 DRIFT_MCP_KEY 密钥（无密钥或错误密钥一律拒绝）；重置密钥后旧会话立即失效。").Style(mutedText)
		formFieldRow("访问密钥", func() {
			ui.Text(func() string {
				if m := a.mcpKeyMasked.Get(); m != "" {
					return m
				}
				return "点击右上角「重置密钥」或「复制 MCP 配置 JSON」自动生成"
			}).Style(monoSmall, growFlex)
		})
		formFieldRow("启动命令", func() {
			ui.Text(a.mcpCommandPath()+" mcp").Style(monoSmall, growFlex)
		})
	})
}

// --- Modals & Confirmation Dialogs ---

func (a *driftApp) projectModal() {
	ui.Dialog(a.projectModalOpen, func(panel ui.Element) {
		panel.Style(modalPanel)
		ui.Text(func() string {
			if a.editingOrigName != "" {
				return "编辑同步项目"
			}
			return "新建同步项目"
		}).Style(modalTitle)

		formFieldRow("项目名称", func() {
			ui.TextInput(a.formName).Placeholder("例如 notes 或 work-repo").Style(growFlex)
		})
		formFieldRow("本地目录", func() {
			ui.TextInput(a.formLocalPath).Placeholder("/Users/.../folder").Style(growFlex)
			ui.Button("选择目录…").OnClick(a.pickProjectDir)
		})
		formFieldRow("远端相对路径", func() {
			ui.TextInput(a.formRemotePath).Placeholder("留空则默认与项目名一致，或点击右侧发现已有项目").Style(growFlex)
			ui.Show(a.remoteDiscovering, func() { ui.Spinner() })
			ui.Button(func() string {
				if a.remoteDiscovering.Get() {
					return "发现中…"
				}
				return "发现远端项目"
			}).Disabled(a.remoteDiscovering).OnClick(a.discoverRemoteProjects)
		})
		ui.Show(func() bool { return a.remoteDiscoverErr.Get() != "" }, func() {
			ui.Text(func() string { return a.remoteDiscoverErr.Get() }).Style(mutedText)
		})
		ui.Show(func() bool { return len(a.remoteProjects.Get()) > 0 }, func() {
			ui.Column().Style(progressBox).Children(func() {
				ui.Text("点击下方已发现的远端项目即可一键关联：").Style(mutedText)
				ui.For(a.remoteProjects, func(rp remote.RemoteProjectInfo) string {
					return fmt.Sprintf("%s|%d|%s", rp.Subpath, rp.Revision, rp.LastDevice)
				}, func(rp remote.RemoteProjectInfo) {
					ui.Row().Style(logRowStyle).Children(func() {
						ui.Text(rp.Subpath).Style(bodyText, growFlex)
						if rp.Revision > 0 {
							who := rp.LastDevice
							if who == "" {
								who = "远端"
							}
							ui.Text(fmt.Sprintf("v%d · %s", rp.Revision, who)).Style(pillBlue)
						}
						ui.Show(func() bool { return a.hasLocalProjectSubpath(rp.Subpath) }, func() {
							ui.Text("已关联").Style(pillGreen)
						})
						ui.Button("关联此项目").OnClick(func() {
							a.selectRemoteProject(rp)
						})
					})
				})
			})
		})
		formFieldRow("同步模式", func() {
			ui.Segmented(a.formModeIdx, "手动同步 (Push/Pull)", "自动同步盘 (Drive)")
		})
		formFieldRow("版本库过滤", func() {
			ui.Checkbox(a.formIgnoreGit, "忽略 .git 目录")
		})
		formFieldRow("额外忽略规则", func() {
			ui.TextInput(a.formExtraIgnores).Placeholder("中英文逗号或分号分隔，例如 node_modules, dist/, *.log").Style(growFlex)
		})

		ui.Show(func() bool { return a.formError.Get() != "" }, func() {
			ui.Text(func() string { return a.formError.Get() }).Style(pillRed)
		})

		ui.Row().Style(modalActions).Children(func() {
			ui.Button("取消").OnClick(func() { a.projectModalOpen.Set(false) })
			ui.PrimaryButton("保存项目").OnClick(a.saveProjectForm)
		})
	})
}

func (a *driftApp) savedPeerModal() {
	ui.Dialog(a.peerModalOpen, func(panel ui.Element) {
		panel.Style(modalPanel)
		ui.Text("添加常用跨网设备").Style(modalTitle)

		formFieldRow("设备备注", func() {
			ui.TextInput(a.peerFormName).Placeholder("例如 公司 MacBook / 家里台式机").Style(growFlex)
		})
		formFieldRow("设备接收地址", func() {
			ui.TextInput(a.peerFormAddr).Placeholder("tailcat://tc...（或直接粘贴 tc... / http://IP:7777）").Style(growFlex)
		})

		ui.Show(func() bool { return a.peerFormErr.Get() != "" }, func() {
			ui.Text(func() string { return a.peerFormErr.Get() }).Style(pillRed)
		})

		ui.Row().Style(modalActions).Children(func() {
			ui.Button("取消").OnClick(func() { a.peerModalOpen.Set(false) })
			ui.PrimaryButton("保存设备").OnClick(a.savePeerForm)
		})
	})
}

func (a *driftApp) dropQRModal() {
	ui.Dialog(a.qrModalOpen, func(panel ui.Element) {
		panel.Style(s.Of(s.Width(420), s.Gap(14), s.Align(s.Center)))
		ui.Text(func() string { return a.qrModalTitle.Get() }).Style(modalTitle)
		ui.Text(func() string { return a.qrModalSubtitle.Get() }).Style(mutedText)

		ui.Show(func() bool { return a.qrModalBitmap.Get() != nil }, func() {
			ui.Box().Style(s.Of(
				s.Padding(14),
				s.Radius(14),
				s.Background(s.Hex("#ffffff")),
				s.BorderWidth(1),
				s.BorderColor(s.Palette.Border),
			)).Children(func() {
				// Bitmap is pre-scaled to an exact integer multiple of QR modules (244-292 DIP);
				// letting ui.Image use its natural size keeps 1:1/2:1 crispness even across refreshes.
				ui.Image(func() ui.ImageSource { return a.qrModalBitmap.Get() })
			})
		})

		ui.Text(func() string { return truncateMiddle(a.qrModalPayload.Get(), 52) }).Style(monoSmall)

		ui.Row().Style(modalActions).Children(func() {
			ui.Button("复制地址").OnClick(a.copyQRPayload)
			ui.PrimaryButton("关闭").OnClick(a.closeDropQR)
		})
	})
}

func (a *driftApp) confirmDialogs() {
	ui.AlertDialog(
		a.deleteConfirmOpen,
		func() string { return fmt.Sprintf("移除项目「%s」？", a.pendingDeleteName.Get()) },
		"仅从 Drift 配置中移除，不会删除本地或远端的实际文件。",
		ui.AlertButton{Label: "取消"},
		ui.AlertButton{Label: "确认移除", Destructive: true, OnClick: a.confirmDeleteProject},
	)

	ui.Dialog(a.syncConflictOpen, func(panel ui.Element) {
		panel.Style(modalPanel)
		ui.Text(func() string {
			proj := a.syncConflictProj.Get()
			if a.syncConflictAction.Get() == "pull" {
				return fmt.Sprintf("拉取风险警告 — 「%s」", proj)
			}
			return fmt.Sprintf("远端版本冲突 — 「%s」", proj)
		}).Style(modalTitle)

		ui.Column().Style(progressBox).Children(func() {
			ui.Text(func() string { return a.syncConflictMsg.Get() }).Style(bodyText)
			ui.Text(func() string {
				if a.syncConflictAction.Get() == "pull" {
					return "提示：如果确认覆盖拉取，被覆盖的本地旧文件会自动备份到本地回收站 (~/.cache/drift/trash)。"
				}
				return "提示：如果确认强制推送覆盖远端，远端被覆盖的旧版本会自动备份至 _snapshots 目录。"
			}).Style(mutedText)
		})

		ui.Row().Style(modalActions).Children(func() {
			ui.Button("取消").OnClick(func() { a.syncConflictOpen.Set(false) })
			ui.Show(func() bool { return a.syncConflictAction.Get() == "push" }, func() {
				ui.Button("先拉取 (Pull)").OnClick(func() {
					name := a.syncConflictProj.Peek()
					a.syncConflictOpen.Set(false)
					a.runSyncByName(name, "pull", false)
				})
				ui.PrimaryButton("强制推送覆盖远端").Style(dangerBtn).OnClick(func() {
					name := a.syncConflictProj.Peek()
					a.syncConflictOpen.Set(false)
					a.runSyncByName(name, "push", true)
				})
			})
			ui.Show(func() bool { return a.syncConflictAction.Get() == "pull" }, func() {
				ui.Button("先推送 (Push)").OnClick(func() {
					name := a.syncConflictProj.Peek()
					a.syncConflictOpen.Set(false)
					a.runSyncByName(name, "push", false)
				})
				ui.PrimaryButton("仍要覆盖拉取").Style(dangerBtn).OnClick(func() {
					name := a.syncConflictProj.Peek()
					a.syncConflictOpen.Set(false)
					a.runSyncByName(name, "pull", true)
				})
			})
		})
	})

	ui.AlertDialog(
		a.backupDeleteConfirmOpen,
		func() string { return fmt.Sprintf("移除备份任务「%s」？", a.pendingDeleteBackupName.Get()) },
		"仅从 Drift 配置中移除该备份任务，不会删除本地源文件或远端已备份的数据。",
		ui.AlertButton{Label: "取消"},
		ui.AlertButton{Label: "确认移除", Destructive: true, OnClick: a.confirmDeleteBackup},
	)

	ui.Dialog(a.incomingDelOpen, func(panel ui.Element) {
		panel.Style(modalPanel)
		ui.Text(func() string {
			return fmt.Sprintf("管理删除接收备份 — 「%s」", a.pendingDeleteIncBackup.Get())
		}).Style(modalTitle)
		ui.Text("你可以仅从列表中隐藏该接收记录（保留磁盘文件），或彻底删除该任务的本地备份目录与历史版本。").Style(bodyText)
		ui.Row().Style(modalActions).Children(func() {
			ui.Button("取消").OnClick(func() { a.incomingDelOpen.Set(false) })
			ui.Button("仅移除记录（保留文件）").OnClick(func() { a.confirmDeleteIncomingBackup(false) })
			ui.PrimaryButton("删除记录与本地文件").Style(dangerBtn).OnClick(func() { a.confirmDeleteIncomingBackup(true) })
		})
	})

	ui.AlertDialog(
		a.forceConfirmOpen,
		func() string { return fmt.Sprintf("强制推送「%s」？", a.pendingForceName.Get()) },
		"强制推送将忽略远端版本锁并用本地文件覆盖远端（旧版本会备份到 _snapshots）。",
		ui.AlertButton{Label: "取消"},
		ui.AlertButton{Label: "强制推送", Destructive: true, OnClick: func() {
			name := a.pendingForceName.Peek()
			a.forceConfirmOpen.Set(false)
			a.runSyncByName(name, "push", true)
		}},
	)
}

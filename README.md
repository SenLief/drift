# Drift

[![CI](https://github.com/SenLief/drift/actions/workflows/ci.yml/badge.svg)](https://github.com/SenLief/drift/actions/workflows/ci.yml)
[![Release & Docker](https://github.com/SenLief/drift/actions/workflows/release.yml/badge.svg)](https://github.com/SenLief/drift/actions/workflows/release.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

> **纯 Go（`CGO_ENABLED=0`）跨平台个人文件同步、自动双向同步盘、局域网/跨网 P2P 极速快传、AI MCP 协议服务与原生桌面客户端。**

Drift 专为多设备开发者、NAS 用户以及 AI 工作区 / 项目记忆同步场景设计：基于 **Tailcat（WireGuard P2P / DERP 穿透）**、**rclone 同步内核** 与 **MyGo 原生 GUI**，无需公网 IP、无需端口映射，单文件二进制即可在 macOS、Linux 与 Windows 之间安全高效地同步文件与文本。

---

## 核心特性

- **手动同步（Push / Pull）**：
  - 并发 SFTP 传输（大文件走 `sftp.File.ReadFrom` 全窗口流式写入）、实时进度与速度显示、随时暂停与断点续传。
  - **版本锁与覆盖冲突保护**：推送前检测远端是否有更新版本，拉取前检测本地是否有未推送改动，防止误覆盖；推送自动生成远端快照（`_snapshots/`），拉取自动备份本地旧文件到回收站；`.drift/meta.json` 采用原地安全写入与损坏回退。
  - 支持 `.driftignore` 与 `.gitignore`（`.driftignore` 优先级更高，可用 `.memory/local.md` + `!.memory/**` 跨端同步被 Git 忽略的项目记忆并隔离本机配置）以及项目级自定义忽略规则。
- **自动双向同步盘（Sync Drive）与 SyncRPC 加速引擎**：
  - 基于 `fsnotify` 防抖监听 + 定期远端轮询的三路增量双向同步，支持并发扫描与受控并发传输、删除传播与冲突副本保留。
  - **SyncRPC 加速通道（Tailcat 虚拟端口 7778，零 rclone 依赖）**：
    - **Manifest RPC**：服务端通过 `os.Root` 按目录 fd 一次性遍历并返回流式 gzip NDJSON 清单，大幅缩短 5,000+ 文件增量轮询扫描耗时（不支持的老服务端自动回退 `snapshotFs`）。
    - **Batch Small-File RPC**：`< 256 KiB` 小文件走 `batch-put` / `batch-get` / `batch-delete` 打包流式传输，内置 `fsync` 持久化、版本令牌 CAS 冲突校验、原子硬链接创建（在 exFAT/FAT/SMB 等不支持硬链接的文件系统上自动按挂载点缓存并回退安全 `Lstat + Rename`）。
  - **大批量删除与远端根目录丢失保护**：单次待删超过阈值或非首次同步远端根目录缺失时自动暂停拦截，防止误删本地文件（支持 `--force` 人工确认覆盖）。
  - **独立项目粒度控制 & 远端项目发现**：每个同步盘项目可单独暂停/恢复；新设备可直接扫描中心节点已有项目一键关联。
- **极速快传（LAN & Tailcat P2P Drop + Android 端）**：
  - **双通道智能择路**：局域网极速直连优先，不通时自动回退 Tailcat P2P / DERP 跨网传输；支持**扫码双向配对**与解除配对校验。
  - 支持**多文件 / 文件夹队列批量发送**、**多台在线设备并发群发**、**纯文本 / 剪贴板快传**，以及字节级断点续传与同名文件自动防覆盖重命名。
  - 提供轻量级 **Android 原生客户端（`mobile/android` + `mobile/core`）**，支持快传收发、扫码配对与系统分享菜单。
- **可观测性与真机基准测试**：
  - 每次同步记录 `Scan → Compare → Transfer → Commit` 分阶段耗时、文件数/字节数、传输速率、连接模式（直连/DERP 中继）与服务端 `fsync` 耗时。
  - 内置 `drift bench` 真机测量命令与全局 `--profile`（CPU/heap pprof）开关。
- **AI 控制接口（MCP Server）**：
  - 内置标准 stdio **Model Context Protocol (MCP)** 服务，支持 Antigravity、Claude Desktop、Cursor 等 AI 客户端直接读写项目配置、发现远端项目、执行 Push / Pull / Drive 同步与 P2P 快传。
  - **强制密钥鉴权（Fail-Closed）**：所有 MCP 请求必须携带 `DRIFT_MCP_KEY`（常量时间校验），支持一键重置密钥并使旧会话立即失效。
- **稳定长连接与低内存占用**：
  - 共享 Tailcat 连接池（10 分钟空闲保活 + 45 秒轻量心跳 + 休眠唤醒/切网自动无感重连）。
  - 内置 `GOMEMLIMIT` 内存治理、缓冲池复用与过期会话自动回收。

---

## 快速安装

### 1. 从 GitHub Releases 下载预编译产物

前往 [Releases](https://github.com/SenLief/drift/releases) 页面下载对应平台的预编译包：

| 平台 | CLI（命令行 & 服务端） | GUI（原生桌面客户端） |
| --- | --- | --- |
| **macOS (Apple Silicon / arm64)** | `drift-darwin-arm64.tar.xz` | `Drift-darwin-arm64.app.zip` / `Drift-darwin-arm64.app.tar.xz` |
| **Windows (x64 / amd64)** | `drift-windows-amd64.zip` | `drift-gui-windows-amd64.zip` |
| **Linux (x64 / amd64)** | `drift-linux-amd64.tar.xz` | `drift-gui-linux-amd64.tar.xz` |
| **Android (arm64-v8a)** | - | `DriftDrop-android-arm64.apk`（仅快传） |

> macOS 首次打开未公证的 `.app` 时，如遇系统提示，可在「系统设置 → 隐私与安全性」中点击“仍要打开”，或执行 `xattr -dr com.apple.quarantine /Applications/Drift.app`。

### 2. 使用 Docker Compose 部署 NAS / 中心服务端（GHCR 镜像）

GitHub Actions 会在发布新版本时自动构建并推送 `linux/amd64` 镜像至 GitHub Container Registry（`ghcr.io/senlief/drift:latest`）。

1. 复制示例配置：
   ```bash
   mkdir -p config data
   cp docker/config.example.yaml config/drift.yaml
   ```
2. 编辑 `docker/docker-compose.yml`，将 `SenLief` 替换为你的 GitHub 用户名（或设置环境变量 `DRIFT_IMAGE`）：
   ```yaml
   services:
     drift-server:
       image: ${DRIFT_IMAGE:-ghcr.io/senlief/drift:latest}
       container_name: drift-server
       restart: unless-stopped
       network_mode: host
       environment:
         - TZ=Asia/Shanghai
       volumes:
         - ./config:/config
         - ./data:/data
       command: ["serve", "--config", "/config/drift.yaml"]
   ```
3. 启动服务并查看节点的 `Tailcat Addr` 与 `Node Public Key`：
   ```bash
   docker compose -f docker/docker-compose.yml up -d
   docker logs -f drift-server
   ```
4. 将日志中输出的 `Tailcat Addr`（`tc...`）填入客户端的「偏好设置 → 远端中心节点地址」，如需白名单访问可将客户端的节点公钥加入服务端 `allow_peers`。

---

## CLI 常用命令

```bash
# 查看当前版本（与 GitHub Release 标签一致）
drift version

# 初始化默认配置（~/.config/drift/drift.yaml）
drift init

# 启动中心服务端（内置 Tailcat SFTP + SyncRPC 7778 + 跨网 P2P 快传接收）
drift serve --config /path/to/drift.yaml

# 发现中心节点上已有的同步项目
drift remote-ls

# 手动推送 / 拉取（遇到版本冲突自动拦截，确认后可加 --force）
drift push <project>
drift pull <project>

# 单次或常驻自动双向同步盘（加 --profile 可输出 CPU/heap pprof）
drift drive <project>
drift daemon

# 真机同步性能基准测试（报告连接模式、RTT、各阶段耗时与服务端 fsync 耗时）
drift bench

# 局域网 / 跨网 P2P 快传（文件、文件夹或文本）
drift drop serve
drift drop send --to http://192.168.1.10:7777 ./file1 ./folder
drift drop send --to tailcat://tc... ./archive.zip
drift drop text --to tailcat://tc... "你好，这是一条跨网快传文本"
```

---

## AI / MCP 集成（Antigravity / Claude / Cursor）

Drift 内置密钥鉴权的 stdio MCP Server，一次配置即可让 AI 助手自动管理你的项目同步与快传：

1. 在 **Drift 桌面端 → 偏好设置 → AI / MCP 服务** 中点击 **「复制 MCP 配置 JSON」**（会自动生成并保存 256-bit 随机密钥）；或通过命令行生成：
   ```bash
   drift mcp config
   # 如需重置密钥（旧密钥立即失效）：
   drift mcp keygen
   ```
2. 将生成的 JSON 粘贴到你的 AI 客户端 MCP 配置文件中：
   ```json
   {
     "mcpServers": {
       "drift": {
         "command": "/Applications/Drift.app/Contents/MacOS/Drift",
         "args": ["mcp"],
         "env": {
           "DRIFT_MCP_KEY": "drift_mcp_xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"
         }
       }
     }
   }
   ```
3. 可用 MCP 工具包括：`drift_status`、`drift_list_remote_projects`、`drift_add_project`、`drift_update_project`、`drift_remove_project`、`drift_push`、`drift_pull`、`drift_drive_sync`、`drift_drop_peers`、`drift_drop_send_files`、`drift_drop_send_text`，以及只读资源 `drift://config`、`drift://projects`（所有敏感密钥均已脱敏）。

---

## 从源码构建与发布

### 本地开发构建

```bash
# 运行全量测试
go test -race ./...

# 编译 CLI 与 GUI（默认启用 Tailscale 裁剪标签与 -s -w 压缩）
make build

# 打包 macOS Drift.app 与 LZFSE 压缩安装包 Drift.dmg（arm64）
make build-macos-app

# 编译 Android 端 Go 内核（driftcore.aar）与 Release APK（arm64-v8a）
bash ./scripts/build-android-apk.sh release
```

### 通过 GitHub Actions 自动发布 Release 与 Docker 镜像

推送符合 `v*` 规则的 Git Tag 即可自动触发 [`.github/workflows/release.yml`](.github/workflows/release.yml)：

```bash
git tag v1.0.0
git push origin v1.0.0
```

工作流将自动完成：
1. 编译 **macOS (arm64) / Linux (amd64) / Windows (amd64)** 的 CLI 与 GUI 产物（并生成 `SHA256SUMS.txt`）。
2. 自动创建 GitHub Release 并上传所有压缩包与 macOS `.dmg`。
3. 构建 `linux/amd64` Docker 镜像并推送至 `ghcr.io/<你的用户名>/<仓库名>`（`latest` 与对应版本号标签）。

> 如需公开拉取 GHCR 镜像，首次推送后请在 GitHub 仓库右侧 **Packages → drift → Package settings** 中将镜像可见性设置为 **Public**。

---

## 开源协议与上游致谢

本项目采用 **[MIT License](LICENSE)** 开源。

Drift 的核心能力得益于以下优秀的开源项目（均采用宽松开源协议，与 MIT 完全兼容，在此致谢并保留其原始版权与许可声明）：

- [Tailscale](https://github.com/tailscale/tailscale) & [tailcat](https://github.com/tailscale/tailcat) — BSD-3-Clause License
- [rclone](https://github.com/rclone/rclone) — MIT License
- [MyGo](https://github.com/egoist/mygo) — MIT License
- [Cobra](https://github.com/spf13/cobra) — Apache License 2.0
- [fsnotify](https://github.com/fsnotify/fsnotify) — BSD-3-Clause License
- [go-yaml (yaml.v3)](https://github.com/go-yaml/yaml) — MIT & Apache License 2.0

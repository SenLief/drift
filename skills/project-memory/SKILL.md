---
name: project-memory
description: >-
  Pure-Markdown, zero-tool, multi-device AI project memory protocol stored in
  `.memory/`. Works natively across Antigravity, Claude Code, Cursor, and Codex
  using only built-in file read/write tools. Use when opening a repo with
  `.memory/`, initializing project memory, migrating legacy memory docs
  (`PROJECT_MEMORY.md`, `CLAUDE.md`, notes), recording rules/topics/decisions,
  updating per-device handoff before switching machines, or compacting stale
  memory.
---

# Project Memory (`project-memory`)

**Zero scripts. Zero CLI. Zero extra MCP tools.**  
All project memory lives as plain Markdown inside `.memory/` and is read, updated, and kept healthy directly by the AI using native file tools. Sync tools (such as Drift or Git) only sync files.

> **Single Source of Truth**: Whenever `.memory/index.md` exists in the workspace, `.memory/` is the **only** source of truth for project-level memory. Never duplicate project architecture, rules, or progress into tool-private memory directories or global user memory.

---

## 1. Directory Layout

```text
<project-root>/
├── AGENTS.md                 # Thin entry (~20 lines; auto-loaded by Antigravity / Codex / Cursor)
├── CLAUDE.md                 # Thin pointer (`@AGENTS.md`; auto-loaded by Claude Code)
└── .memory/
    ├── index.md              # [L0 Boot · <=80 lines] Identity, positioning, domain map, external deps
    ├── rules.md              # [L1 Pre-Edit] Hard guardrails with semantic IDs & code/test anchors
    ├── handoff/              # [L0 Boot · Zero Conflict] Single-writer per-device live state (<=40 lines)
    │   ├── macbook.md        #   Only macbook overwrites this file
    │   └── win-pc.md         #   Only win-pc overwrites this file
    ├── topics/               # [L2 On-Demand · <=100 lines/file] Path-scoped domain details & decisions
    │   └── <domain>.md       #   Frontmatter `paths:` globs decide when to load
    ├── archive/              # [L3 Cold · Never auto-loaded] Release milestones & retired notes
    └── local.md              # [NEVER SYNCED] Machine device name + local paths, SDKs, proxies, scratch
```

---

## 2. Core Principles (How It Stays Clean Without Tools)

1. **Code is the truth for structure**: Never hand-copy directory trees, function lists, or package versions from code. Store only **Why** (tradeoffs/decisions), **Don't** (pitfalls/invariants), **Now** (active handoff), and **External** (CI secrets, infra/network deps invisible in code).
2. **Single-writer per-device handoff**: Each machine writes **only** to `.memory/handoff/<device>.md` (where `<device>` comes from `.memory/local.md`). Never edit another device's handoff file → zero sync conflicts.
3. **Overwrite, don't append**: Always overwrite `handoff/<device>.md` in place (`<= 40` lines). Never turn it into a chronological log.
4. **Zero-command onboarding on a second device**: If `.memory/index.md` exists but `.memory/local.md` does not (because `local.md` is never synced), create `.memory/local.md` with a clean lowercase `device` slug (e.g. `macbook-air`, `win-pc`) and use it for `.memory/handoff/<device>.md`.
5. **Write-time self-check + read-time hygiene**:
   - Before writing any shared `.memory/` file, check 3 things: (a) zero machine-local absolute paths (`/Users/...`, `/home/...`, `/opt/homebrew/...`, `C:\Users\...`) and zero secrets/tokens; (b) content is in the right file; (c) line budgets are respected (`index.md <= 80`, `handoff <= 40`, `topic <= 100`).
   - While reading `rules.md` or `topics/`, if an anchored file/test no longer exists or another device's handoff is >14 days stale, clean it up or move it to `archive/`.

---

## 3. Workflows

### A. Boot (Start of Session / Resume From Another Device)
1. Read `.memory/index.md` and all `.memory/handoff/*.md` files (sort by `updated_at` descending to see where the latest active machine stopped).
2. If `.memory/local.md` is missing, create it with this machine's `device` slug (lowercase `[a-z0-9-]`).
3. Before editing code, read `.memory/rules.md` and any `.memory/topics/*.md` whose `paths:` globs match the files you will touch.
4. Read `.memory/local.md` only when local toolchain/proxy details are needed. Do **not** read `.memory/archive/` unless researching history.

### B. Init (Set Up `.memory/` in Any Project)
Using native file tools directly (no scripts):
1. Create `.memory/index.md`, `.memory/rules.md`, `.memory/local.md`, `.memory/handoff/<device>.md`, and empty `.memory/topics/` & `.memory/archive/` as needed.
2. Create thin root adapters `AGENTS.md` and `CLAUDE.md` using the templates below.
3. Update `.gitignore` and `.driftignore` according to visibility mode:
   - **`private-sync` (default for public/open-source repos)**:
     - `.gitignore` adds: `.memory/`, `AGENTS.md`, `CLAUDE.md`
     - `.driftignore` adds (**order matters**: Drift/rclone filters are **first-match-wins**, so `.memory/local.md` MUST precede `!.memory/**`):
       ```gitignore
       .memory/local.md
       !.memory/**
       !AGENTS.md
       !CLAUDE.md
       ```
   - **`git-tracked` (for team/private repos)**:
     - `.gitignore` adds: `.memory/handoff/`, `.memory/local.md`
     - `.driftignore` adds:
       ```gitignore
       .memory/local.md
       !.memory/handoff/**
       ```

### C. Migrate (Refactor Legacy `PROJECT_MEMORY.md` / `CLAUDE.md` / Notes)
1. Copy the original file verbatim into `.memory/archive/YYYY-MM-legacy-<name>.md` first so nothing is lost.
2. Split strictly by lifecycle:
   - Positioning, domain map, external deps → `.memory/index.md` (drop full directory trees).
   - Hard invariants / pitfalls → `.memory/rules.md` (with semantic ID `GR-UPPER-KEBAB` + file/test anchor).
   - Domain mechanics, architecture decisions, benchmarks → `.memory/topics/<domain>.md` (with `paths:` globs).
   - Machine paths, SDKs, proxies, local keys → `.memory/local.md`.
   - Current WIP & next steps → `.memory/handoff/<device>.md`.
   - Release logs / completed milestones → `.memory/archive/YYYY-MM-<milestone>.md`.
3. Replace or remove the obsolete monolithic root file and verify ignore rules.

### D. Record (During Development)
Route durable, non-obvious knowledge to the right file:
- Hard constraint / pitfall → `.memory/rules.md` (semantic ID `GR-...`, level, reason, file/test anchor — never use auto-incrementing numbers like `GR-001` to avoid cross-device ID collisions).
- Domain design, key tradeoff (ADR), or perf baseline → `.memory/topics/<domain>.md` (keep `<= 100` lines).
- Local paths, SDK env vars, proxy rules, temporary debug notes → `.memory/local.md` only.

### E. Handoff (Before Pausing or Switching Device)
1. Check `device` in `.memory/local.md`, plus current git branch/HEAD/status.
2. **Overwrite** only `.memory/handoff/<device>.md` (`<= 40` lines): current goal, completed items, next steps, uncommitted/switch-device notes.
3. Run the 3-point self-check (no local paths/secrets, single-writer respected, `<= 40` lines).

### F. Compact (After Releases or When Memory Feels Heavy)
1. Archive completed release milestones into `.memory/archive/YYYY-MM-<tag>.md`.
2. Archive handoffs older than 14 days into `.memory/archive/`.
3. Verify `rules.md` anchors still exist; update or retire obsolete rules. Trim verbose prose in `index.md` / `topics/`.

---

## 4. Minimal Templates

### `AGENTS.md`
```markdown
# Project Memory Protocol

本项目的跨端、跨工具唯一项目记忆真源位于 `.memory/`（遵循 `project-memory` Skill，纯 Markdown，由 AI 原生读写）。

## 会话规程
1. **开工加载**：先读 `.memory/index.md` 与 `.memory/handoff/*.md`（按 `updated_at` 倒序定位最新进展）；改代码前读 `.memory/rules.md` 及 `paths` 匹配的 `.memory/topics/*.md`。默认不读 `.memory/archive/`。
2. **禁止串味**：所有项目级架构、红线、进度均只读写 `.memory/`，禁止写入各 AI 客户端自带的私有项目记忆目录或全局记忆。
3. **单写者交接**：本机设备名见 `.memory/local.md`（若不存在则按本机名自动创建）；只整篇覆写 `.memory/handoff/<device>.md`（≤40 行），严禁修改其他设备的 handoff 文件。
4. **隐私隔离**：本机绝对路径、SDK、代理与临时笔记只能写入 `.memory/local.md`（永不同步），严禁写入共享文件。
5. **保持精简**：不抄录目录树或代码清单；新增红线带语义 ID（`GR-...`）与代码/测试锚点；读时发现过时条目顺手更新或归档到 `.memory/archive/`。
```

### `CLAUDE.md`
```markdown
@AGENTS.md
```

### `.memory/index.md`
```markdown
---
project: <slug>
aliases: []
repo: <owner/repo>
updated_at: YYYY-MM-DDTHH:MM:SS+08:00
---

# 项目概览：<Display Name>

## 定位与核心入口
- 一句话定位、核心技术栈与构建/测试权威入口。

## 领域索引（按需加载）
| 领域 | 代码路径 | 专题记忆 |
| --- | --- | --- |
| 核心模块 | `src/` | [core.md](topics/core.md) |

## 仓外依赖
- 仅写代码里看不到的外部依赖（CI Secrets、外部服务、网络/部署要求）。
```

### `.memory/rules.md`
```markdown
---
updated_at: YYYY-MM-DDTHH:MM:SS+08:00
---

# 防坑红线（Rules）

### GR-EXAMPLE-RULE · 简明祈使句规则
- **级别**: `P0-BLOCKER`（或 `P1-HIGH` / `P2-MEDIUM`）
- **原因**: 违反后会引发的具体故障。
- **锚点**: `path/to/file`, `TestGuardName`
```

### `.memory/handoff/<device>.md`
```markdown
---
device: <device-slug>
os: <darwin/arm64 | windows/amd64 | linux/amd64>
branch: <git-branch>
head: <short-sha>
status: in_progress
updated_at: YYYY-MM-DDTHH:MM:SS+08:00
---

# 交接状态（<device-slug>）

## 当前目标
一句话目标。

## 已完成
- 本轮完成项。

## 下一步
1. 下一个具体动作。

## 未提交 / 切端提醒
- 工作区改动或切端注意事项。
```

### `.memory/topics/<domain>.md`
```markdown
---
title: <领域标题>
paths:
  - path/to/domain/**
updated_at: YYYY-MM-DDTHH:MM:SS+08:00
---

# <领域标题>
关键设计机制、架构决策取舍（ADR）与实测基线（保持 ≤100 行）。
```

### `.memory/local.md` (NEVER synced)
```markdown
---
device: <device-slug>
os: <darwin/arm64 | windows/amd64 | linux/amd64>
---

# 本机私有环境（永不同步）
- 本地 SDK / 代理 / 证书路径 / 临时笔记。
```

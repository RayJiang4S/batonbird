<div align="center">

<h1>BatonBird · 接力鸟</h1>

<p><strong>仅一个约 9.8 MB 的单进程 Rust 二进制，在 Discord 透明控盘本机 Codex、AGY、Grok Build 与桌面 AI——原生支持中途 Steer、7 大 0-Token 斜线命令与隔离分身 Thread。</strong></p>

<p>
  <a href="https://github.com/RayJiang4S/batonbird/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/RayJiang4S/batonbird/ci.yml?style=flat-square&label=CI" alt="CI Status"></a>
  <a href="https://github.com/RayJiang4S/batonbird/releases/latest"><img src="https://img.shields.io/badge/version-v0.24.6-2563EB?style=flat-square" alt="Version v0.24.6"></a>
  <img src="https://img.shields.io/badge/Rust-2024%20edition-DEA584?style=flat-square&logo=rust&logoColor=white" alt="Rust 2024">
  <img src="https://img.shields.io/badge/platform-macOS%20%7C%20Windows%20x64-111827?style=flat-square" alt="macOS and Windows x64">
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-10B981?style=flat-square" alt="MIT License"></a>
</p>

<p>
  <a href="README.md">English</a> · <strong>简体中文</strong>
</p>

<p>
  <a href="#快速上手">快速上手</a> ·
  <a href="#为什么选择-batonbird">方案对比</a> ·
  <a href="#能力全景">能力全景</a> ·
  <a href="#可选进阶能力">进阶扩展</a> ·
  <a href="#助理跃迁与-canonical-ir-v1">跃迁与 IR</a> ·
  <a href="#系统架构">系统架构</a> ·
  <a href="#引擎兼容矩阵">兼容矩阵</a> ·
  <a href="#cli-命令速查">CLI 速查</a> ·
  <a href="CHANGELOG.md">更新日志</a>
</p>

</div>

---

终端里的 AI 助手在电脑前很好用，离开工位就非常憋屈。BatonBird 把 Discord 直接连到你本机的 AI CLI（**Codex**、**AGY**、**Grok Build**）和桌面会话上，让你在手机上派任务、看实时进度、忙时中途插话转向、用隔离分身 Thread 并发干活，还能以 **0 额外 Token** 把桌面端对话透明镜像到频道里——仅需一个约 9.8 MB 的单进程 Rust 二进制，**5 分钟即可跑通**。**8 大可选进阶能力**（助理跃迁、实时中枢、Reverse-WSS 联邦、外部语音对讲等）默认全关，绝不增加第一天的配置负担。

> **手机上一轮对话的实际体验**
>
> 1. 在对应助手频道发消息（或直接新开一条隔离的分身 Thread）。
> 2. 安静的蓝色 Components V2 进度卡实时展示工具调用、等待子代理与耗时。
> 3. 干活中途随时补充需求——持久化 **Codex `app-server`** 与 **AGY `acp`** 会话通过原生 **Steer** 直接融入当前回合，无需取消重跑。
> 4. 收到最终答复时亮起原生 Discord 小红点，临时进度卡自动删除清场，聊天流保持干净。

<p align="center"><img src="docs/assets/01-live-trace-and-steer.png" alt="BatonBird 实时 Components V2 进度卡与忙时中途 Steer" width="100%"></p>

---

## 快速上手

### 方式一：AI 引导式安装（推荐）

将 [`skills/batonbird/SKILL.md`](skills/batonbird/SKILL.md) 安装到你的 AI 编程工具（Codex、Antigravity、Claude Code 等），然后直接说：

> 「帮我初始化 BatonBird」

AI 会先执行 `batonbird init --check-env --json` 探测本机 CLI，引导你完成 Discord Developer Portal 配置、把 Token 安全录入 macOS Keychain（绝不回显密钥）、校验配置并通过 `--offline-check` / `--check` 验通启动。

### 方式二：5 分钟手动快速开始

```sh
# 1a. 快速安装（Apple Silicon macOS）：直接下载预编译包
mkdir -p ~/.local/share/batonbird/bin ~/.local/bin
curl -fsSL https://github.com/RayJiang4S/batonbird/releases/latest/download/batonbird-v0.24.6-macos-arm64.tar.gz \
  | tar -xz -C /tmp
install -m 755 /tmp/batonbird-v0.24.6-macos-arm64/batonbird-daemon ~/.local/share/batonbird/bin/batonbird-daemon
install -m 755 /tmp/batonbird-v0.24.6-macos-arm64/batonbird-shim   ~/.local/share/batonbird/bin/batonbird-shim
rm -rf /tmp/batonbird-v0.24.6-macos-arm64
ln -sf ~/.local/share/batonbird/bin/batonbird-daemon ~/.local/bin/batonbird

# 1b. Windows x64（PowerShell）：直接下载预编译压缩包
# Invoke-WebRequest -Uri "https://github.com/RayJiang4S/batonbird/releases/latest/download/batonbird-v0.24.6-windows-x86_64.zip" -OutFile "$env:TEMP\batonbird.zip"
# Expand-Archive -Path "$env:TEMP\batonbird.zip" -DestinationPath "$env:LOCALAPPDATA\BatonBird\bin" -Force
# Remove-Item "$env:TEMP\batonbird.zip"

# 1c. 或从源码编译（主程序约 9.8 MB + 冻结 TCC 启动壳 484 KB）
cargo build --release --bin batonbird-daemon --bin batonbird-shim
cp target/release/batonbird-daemon ~/.local/share/batonbird/bin/batonbird-daemon
cp target/release/batonbird-shim   ~/.local/share/batonbird/bin/batonbird-shim
ln -sf ~/.local/share/batonbird/bin/batonbird-daemon ~/.local/bin/batonbird

# 2. 探测本机 CLI 并生成 0600 初始配置模板
batonbird init

# 3. 将 Discord Bot Token 存入 macOS Keychain
security add-generic-password -s batonbird -a assistant -w '<YOUR_BOT_TOKEN>'

# 4. 在 ~/.config/batonbird/daemon.json 中填入 guild / owner / bot / channel ID 后验通
batonbird --offline-check ~/.config/batonbird/daemon.json
batonbird --check         ~/.config/batonbird/daemon.json

# 5. 启动守护进程，在 Discord 里试敲 /status、/quota、/model
batonbird --serve ~/.config/batonbird/daemon.json
```

---

## 为什么选择 BatonBird

| 维度 | 纯终端 CLI | 常见聊天机器人套壳 | BatonBird (`v0.24.6`) |
| :--- | :--- | :--- | :--- |
| **运行体积** | 终端窗口常驻 | Node.js / Python + 大量依赖 | **单个约 9.8 MB Rust 二进制**（7 个直接依赖 + `libc`） |
| **忙时中途 `Steer`** | 手动 Ctrl-C 或干等 | 直接中断重跑 | **原生 `turn/steer`**（`codex app-server`、`agy acp`） |
| **控制面 Token 消耗** | 靠聊天问进度 | 每次查状态都烧大模型 Token | **7 大 0-Token 仅自己可见斜线命令** |
| **多引擎热切换** | 工具与记忆割裂 | 锁死单一 CLI | **AGY ↔ Codex ↔ Grok** + **Canonical IR v1**（0 平时开销 + `L1`/`L2`/`L3` 透明保真） |
| **跨系统助理跃迁** | 手动复制摘要 | 不支持 | **5 阶段 AEAD `.bbtp`**、跨 OS 预检/四级零写入门禁、`fencing_epoch` 回滚与幂等冷档 `backfill` |
| **零中断平滑升级** | 直接打断在途任务 | 硬杀丢上下文 | **`drain --headless-only` + 跨平台 `shutdown` IPC** + `[SYSTEM_RECOVERY]` 自动续跑 |
| **桌面会话与镜像** | 绑死电脑屏幕 | 不支持 | **Antigravity Sidecar `desktop_push`（免 `wait`）+ 0-Token EOF 镜像 + 无损桌面轮转** |
| **多任务并发隔离** | 开一堆终端标签 | 共用频道互相串上下文 | **独立分身 Thread**，双向同步 Discord 归档/锁定 |
| **跨主机协同** | 手动 SSH | 依赖公网 Webhook | **可选 Reverse-WSS（`same_owner` 零入站端口）+ HMAC-SHA256 私网联邦** |
| **macOS TCC 权限** | 每次重编译重弹窗 | 每次重编译重弹窗 | **冻结 `batonbird-shim`** 跨升级保住磁盘/App 授权 |

---

<a id="能力全景"></a>

## 能力全景：核心开箱 vs 8 大可选进阶

新用户只需跑通**第一层 5 分钟核心开箱**；第二层全部**默认关闭**，等真有场景需求时再按需逐项开启。

### 第一层 · 核心开箱（5 分钟跑通，零额外基建）

1. **多引擎持久执行与原生中途 `Steer`**
   - 内置 **Codex**（`app-server`，保留 `codex exec --json` 回退）、**AGY**（`acp --stdio`，保留单次模式回退）与 **Grok Build**（`grok -p --output-format stream-json`），由声明式 15 项 [`EngineCapabilities` 契约](docs/engine-capabilities.md) 统一驱动。
   - 支持 `/model` 或 `batonbird clone switch` 原地热切引擎，各引擎 `session_id` 独立留存于 `runtime-overrides.json`（`0600`）；过长会话可通过 `batonbird session rotate <target>` 免重启无损轮换。
2. **0-Token 手机端控制面**
   - **7 大仅主人可见（`flags: 64`）斜线命令**统一挂在单个主协调 Bot 下（刻意不设 `/new`，防误清记忆）：`/status [current|all]`、`/quota`、`/model`、`/stop`、`/jobs`、`/compact [focus]`、`/cmd <command> [prompt]`。
   - 安静的 **Components V2 进度卡**完工自动删卡清场；**三级零打扰通知**（L1 人机直聊提醒 / L2 `--badge-only` 小红点 / L3 `flags: 4096` 静默机机协作——对后台/镜像频道开 **Mute Channel**，切勿 Mute Server，即可隐藏黑点并保留全部小红点）；支持流式附件（单轮 20 文件 / 单文件 25 MiB / 总量 100 MiB）与 `batonbird ask` 一键审批卡。
   - <p align="center"><img src="docs/assets/02-zero-token-control-plane.png" alt="0-Token /quota 彩色条、/status 上下文水位与 7 大斜线命令" width="100%"></p>
3. **隔离分身（Clone）Thread 与护栏 2.0 本地总线**
   - 完整生命周期（`spawn`、`adopt`、`rename`、`switch`、`link` / `unlink`、`archive`、无损 `revive`），默认 7 天自动隐藏，并双向同步 Discord `THREAD_UPDATE`（`Close` 保持冷备、`Lock` 归档并发 0-Token L3 静默回执、`Unlock` 自动复活）。
   - 本机 Unix Socket 结构化总线（`dispatch` / `followup` / `handback` / `escalate` / `notify`），严守 `trust_domain` 边界隔离与护栏 2.0 防死循环，附免特权 Intent 的 `batonbird members` 与多人 L1 `--mention`。
4. **桌面端协同与 0-Token EOF 镜像**
   - 通过 `desktop_pull`（`batonbird wait --replace` 自动重连）或官方 Sidecar `desktop_push`（免轮询，可选 `desktop_reply_mode: "auto"` 一写双显、桌面分身与无损桌面轮转）直连 Antigravity 桌面会话。
   - 按需开启 `mirror_desktop_turns: true` 即可从 EOF 起以 0 额外 Token 静默镜像桌面问答，内置密钥与本机路径脱敏。
5. **单二进制跨平台稳态**
   - macOS 冻结 **`batonbird-shim`** 跨升级保住 TCC 权限；Windows 原生 PAL 支持命名管道、Job Object、凭据管理器与 `BATONBIRD_HOME` 隔离。
   - 内置 `drain --headless-only` 零中断升级、跨平台协作停机 `batonbird shutdown [--grace <secs>]`、`[SYSTEM_RECOVERY]` 自动续跑、免重启 `batonbird reload`、16 MiB 日志原地轮转与 `status --stats` 指标。

<a id="可选进阶能力"></a>

### 第二层 · 8 大可选进阶能力（默认全关，按需开启）

| 能力 | 解决什么问题 | 难度与前置条件 | 直达指南 |
| :--- | :--- | :--- | :--- |
| **Emoji 反应钩子** | 0-Token 一键触发本地脚本（附 `examples/hooks/apple-reminders.py`） | `⚡ 简单 · 2 分钟（本地脚本）` | [`docs/recipes/reaction-hooks.md`](docs/recipes/reaction-hooks.md) |
| **实时运行中枢 Live Cockpit** | 0 未读黑点、0 推送、智能自动消项单卡多机状态板 | `⚡ 简单 · 2 分钟（1 个私有频道）` | [`docs/recipes/live-cockpit.md`](docs/recipes/live-cockpit.md) |
| **可信人类协管人** | `PrivateSolo` 频道显式 `@Bot` 临时协管与 `acting_user` 审计 | `⚡ 简单 · 2 分钟（仅配置）` | [`docs/recipes/trusted-delegates.md`](docs/recipes/trusted-delegates.md) |
| **语音转写 STT 与图片积压哨兵** | 全引擎通用高精度 Discord 语音 STT、`[heavy_image]` 与空闲自动 `/compact` | `🔧 中等 · 5 分钟（STT Key / CLI）` | [`docs/recipes/voice-transcription.md`](docs/recipes/voice-transcription.md) |
| **定时 `/jobs` 与延迟唤醒** | 多机 `/jobs` 看板与持久化单次 `batonbird wake` | `🔧 中等 · 5 分钟（jobs 目录）` | [`docs/recipes/scheduled-jobs.md`](docs/recipes/scheduled-jobs.md) |
| **多节点联邦** | 零入站端口 `same_owner` Reverse-WSS 与零信任 `cross_owner_peer` | `🔧 中等 · 10 分钟（第二台主机 + Tailscale/WSS）` | [`docs/recipes/multi-node-federation.md`](docs/recipes/multi-node-federation.md) |
| **助理跃迁与 Canonical IR v1** | 跨引擎/跨系统高保真分身迁移（`.bbtp`）与幂等冷档 `backfill` | `🚀 进阶 · 按需（跨引擎 / 第二台主机）` | [`docs/recipes/teleport-and-ir.md`](docs/recipes/teleport-and-ir.md) |
| **外部语音对讲与本地媒体留存** | iPhone Action Button / Raycast / Tasker 语音文字直入 + 本地旁路归档 | `🚀 进阶 · 渐进式 L1→L3（STT + 反代/Shortcuts）` | [`docs/recipes/external-voice-ingress.md`](docs/recipes/external-voice-ingress.md) |

---

## 助理跃迁与 Canonical IR v1

*可选进阶能力 —— 将长期运行的分身 Thread 跨引擎（`AGY` / `Codex` / `Grok`）、跨操作系统（`macOS` ↔ `Windows`）安全迁徙或无损补挂历史证据链：*

```mermaid
flowchart LR
    S1["1. 预检 plan (L1/L2/L3 · 跨 OS 扫描)"] --> S2["2. 静默打包 .bbtp (IR v1 · AEAD)"]
    S2 --> S3["3. 分块传输 (256 KiB / 离线 PBKDF2)"]
    S3 --> S4["4. 四级零写门禁 (校验 · 预算 · 冒烟)"]
    S4 --> S5["5. 切流观察 (fencing_epoch 回滚/归档)"]
```

```sh
# 1. 只读跨 OS 预检（显式披露 L1/L2/L3 保真等级 + 静态兼容检查）
batonbird teleport plan <clone_id> --to <node_id> --engine codex

# 2. 向现役活跃分身无损补挂冷 IR（不重建会话、不改工作区）
batonbird teleport backfill <source_clone_id> --to <node_id> --target-clone <target_clone_id>

# 3. 在目标机 0-Token 精确回查历史证据
batonbird ir search <target_clone_id> --query "<keyword>"
```

- **0 平时开销 Canonical IR v1**：按需抽取并私有落盘于 `<state_dir>/ir/<actor_id>/`（`0700`/`0600`，绝不写入 `cwd`），多跳去重且优先裁旧工具摘要保全对话轮次。
- **`L1`/`L2`/`L3` 透明保真（严禁静默降级）**：`L2` 以干净新会话保留完整脱敏语义证据链；`L3` 摘要兜底须显式传 `--allow-degraded` 才放行。
- **零密钥清单与跨 OS Gate 4**：`.batonbird/teleport.json` 仅核验密钥槽位存在性，扫描跨 OS 兼容隐患与预算上限，并在目标机执行零写入冒烟。
- **单向解锁 `desktop_proxy` 与幂等 `backfill`**：支持从活跃或已归档桌面会话单向抽取 IR 并幂等归并进现役无头分身。

完整示例与离线 `.bbtp` 流程详见 [`docs/recipes/teleport-and-ir.md`](docs/recipes/teleport-and-ir.md)。

### 外部语音对讲（可选进阶 · 渐进式 L1 → L3）

*默认关闭 —— 仅当你希望用手机实体键（iPhone Action Button、Raycast 或 Android Tasker）快捷投递语音/文字时，按需逐级开启：*

- **Level 1 · 极简语音/文字直发（~5 分钟）**：纯回环 `POST /v1/ingress/voice|text` + STT + `curl`/Raycast/Action Button → 默认频道或句首直呼 `voice_prefix` → 静默 L3 车主头像 Webhook 回显 + L1 手机推送回复。
- **Level 2 · 手机顶栏 OCR 自动感知 + 实时改名护航（+5 分钟）**：叠加可选 Shortcuts 顶部 12% Vision OCR（`screen_header`）+ Strategy Y 跨频道点名、零配置 `THREAD_UPDATE` / `CHANNEL_UPDATE` 实时改名同步与静默 L3 `-# ⚠️` 预警、`batonbird ingress test-header` 干跑核验与可选本地 `media.retain_media`。
- **Level 3 · 多机联邦跨主机语音（+5 分钟）**：单键直达 `same_owner` Reverse-WSS 远端主频道与活跃分身（`<1s` 跨机改名同步、`4 MiB` 音频上限、严守隐私隔离零落盘、公网零入站端口）。

按需分档指南见 [`docs/recipes/external-voice-ingress.md`](docs/recipes/external-voice-ingress.md)；逐版本演进细节请查阅 [`CHANGELOG.md`](CHANGELOG.md)。

## 系统架构

```mermaid
flowchart TB
    Discord["Discord (1:1 主频道、分身 Thread、斜线命令)"]
    Daemon["batonbird-daemon (单进程 Rust 守护)"]
    Headless["无头引擎 (Codex app-server、AGY acp、Grok -p)"]
    Desktop["桌面拉取 (0600 队列 + Unix Socket + 镜像)"]
    Local["纯本机节点 (无频道 Worker 队列)"]
    Peer["远端 batonbird-daemon (可选 Tailscale/私网)"]

    Discord <-->|"Gateway WSS + REST (TLS)"| Daemon
    Daemon <-->|"持久管道 / 单次执行"| Headless
    Daemon <-->|"IPC + 被动 EOF 尾随"| Desktop
    Daemon <-->|"本地总线 + 护栏 2.0"| Local
    Daemon <-->|"HMAC-SHA256 + 一次性 reply_token"| Peer
```

<p align="center"><img src="docs/assets/03-architecture-and-mirror.png" alt="BatonBird 单二进制架构、冻结 TCC 启动壳、桌面镜像与 Tailscale 联邦" width="100%"></p>

延伸阅读：[`docs/architecture.md`](docs/architecture.md) · [`docs/engine-capabilities.md`](docs/engine-capabilities.md) · [`docs/daemon.md`](docs/daemon.md) · [`docs/collab.md`](docs/collab.md) · [`docs/federation.md`](docs/federation.md) · [`docs/shim.md`](docs/shim.md)。

---

## 引擎兼容矩阵

| 运行模式 / 引擎 | 忙时中途 `Steer` | `/status` 上下文水位 | `/compact [focus]` | `/cmd <command> [prompt]` | 桌面端镜像 |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **Codex 持久** (`app-server`) | ✅ `turn/steer` | ✅ `last_token_usage / window` | ✅ `thread/compact/start` | ✅ `review`、`plan` | — |
| **AGY 持久** (`acp --stdio`) | ✅ 原生 Steer | ✅ `input + cache_read` | ✅ 原生 `/compact [focus]` | ✅ `goal`、`plan`、`grill-me`、`boost`、`learn` | — |
| **Codex 单次** (`codex exec`) | ❌ 需开 `persistent` | ✅ `last_token_usage / window` | ❌ 需开 `persistent` | ❌ 需开 `persistent` | — |
| **AGY 单次** (`agy -p`) | ❌ 需开 `persistent` | ✅ `input + cache_read` | ✅ 原生 `/compact [focus]` | ✅ `goal`、`plan`、`grill-me`、`boost`、`learn` | — |
| **Grok 无头** (`grok -p`) | ❌ 排队执行 | ➖ 优雅省略 | ❌ Fail-closed | ❌ Fail-closed | — |
| **桌面协同** (`desktop_pull`) | 桌面客户端内处理 | ✅ `input + cache_read` | ❌ 请在桌面端运行 | ❌ Fail-closed | ✅ 按需开启（0-Token） |

---

<details>
<summary><strong>macOS 分层权限指引（点击展开）</strong></summary>

- **Tier 1 — 基础运行（必开）**：将 Discord Bot Token 存入 macOS Keychain，并通过**冻结的 `batonbird-shim`**（`~/.local/share/batonbird/bin/batonbird-shim`）拉起 `batonbird-daemon`。升级主程序时**切勿覆写 `batonbird-shim`**，以便其签名哈希保持恒定，持续保留外置盘与完全磁盘访问权限。运行 `batonbird permissions warmup --open-fda` 可复制路径并直达系统设置。
- **Tier 2 — 原生 App 自动化（按需预热）**：仅当助手需要控制 Apple 原生 App（`calendar`、`reminders`、`messages`、`chrome`、`finder`、`system-events`、`contacts`）时，在屏幕前运行 `batonbird permissions warmup --apps <清单>`，通过一次性临时 `launchd` 任务执行纯只读探测点完系统弹窗，避免后台任务被隐形弹窗卡死。

</details>

<a id="cli-命令速查"></a>
<details>
<summary><strong>CLI 命令速查（点击展开）</strong></summary>

```sh
# 初始化、体检、排水升级与权限
batonbird --version
batonbird init [--output <path>] [--check-env] [--force] [--json]
batonbird status [--json] [--stats]
batonbird drain [--wait-idle <secs>] [--headless-only] [--timeout <secs>] [--cancel] [--json]
batonbird shutdown [--grace <secs>] [--json]
batonbird members <actor> [--channel <id|alias>] [--include-bots] [--refresh] [--json]
batonbird wake add --from <actor> [--to <dst>] (--at <RFC3339> | --in <secs>) [--title "<label>"] (--stdin | --body <text|->)
batonbird reload [--json]
batonbird delivery set <actor|all> <pull|push> [--json]
batonbird cockpit seen <channel_id|actor_key|clone_id|--all> [--json]
batonbird session rotate <bot|lane|clone|local_peer> [--engine <agy|codex|grok>] [--model <m>] [--title <t>] [--handoff <text|->] [--archive-old] [--json]
batonbird permissions check [--config <path>] [--shim <path>] [--json]
batonbird permissions warmup [--shim <path>] [--apps <csv|all>] [--open-fda] [--json]

# 桌面拉取与纯本机节点
batonbird wait <actor> [--replace] [--timeout <secs>]
batonbird sidecar install [--name <id>] [--socket <path>] [--enable] [--json]
batonbird sidecar run [--socket <path>] [--poll-secs <secs>] [--state-interval <secs>]
batonbird sidecar status [--socket <path>] [--json]
batonbird sidecar metadata <target> [--socket <path>] [--json]
batonbird hook agy-stop-guard [--socket <path>]
batonbird send <actor> [--channel <id|alias>] [--reply-to <id>] [--mention <owner|uid>] [--badge-only] [--silent] [--plain] [--stdin|--text <str>]
batonbird reply <actor> [--channel <id|alias>] [--reply-to <id>] [--badge-only] [--silent] [--plain] [--stdin|--text <str>]
batonbird progress <actor> [--for <msg_id>] --text <str>

# 交互式选择与高风险审批
batonbird ask <actor> --title "<标题>" [--option "<选项>" ... | --confirm [--danger]] [--body <text|->] [--timeout <secs>]

# 本地结构化总线与跨机联邦
batonbird peer send --from <src> --to <dst|node:actor> --intent <dispatch|followup|handback|escalate|notify> [--thread <id>] (--body <text>|--stdin) [--silent]
batonbird federation status [--json]

# 分身 Thread 生命周期
batonbird clone spawn --owner <bot> --name "<标题>" (--engine <agy|codex|grok> [--effort <e>] | --desktop [--project-id <id>] [--mirror-desktop] [--mirror-scope <all|user_only>]) [--model <m>] [--auto-archive <60|1440|4320|10080>] --brief <text|->
batonbird clone adopt --owner <bot> --name "<标题>" [--thread-id <id>] [--auto-archive <60|1440|4320|10080>] (--engine <agy|codex|grok> --session-id <sid> [--fork] | --desktop-actor <actor>) [--mirror-desktop]
batonbird clone delivery <clone_id> <pull|push>
batonbird clone rename <clone_id> --name "<新标题>"
batonbird clone switch <clone_id> --engine <agy|codex|grok> [--model <m>] [--effort <e>]
batonbird clone list [--owner <bot>] [--all]
batonbird clone link <clone_a> <clone_b>
batonbird clone unlink <clone_a> <clone_b>
batonbird clone archive <clone_id> [--summary <text>|--stdin]
batonbird clone revive <clone_id>

# Canonical IR v1 与 Phase 1 无头分身跃迁
batonbird ir search <target> --query "<kw>" [--kind <kind>] [--limit <n>] [--json]
batonbird ir show <target> [--last <n>] [--from-seq <n>] [--to-seq <n>] [--include-tools] [--json]
batonbird ir inspect <target> [--refresh] [--json]
batonbird teleport plan <clone_id> --to <node_id> [--owner <bot>] [--engine <agy|codex|grok>] [--cwd <path>] [--json]
batonbird teleport run <clone_id> --to <node_id> [--stage-only] [--allow-degraded] [--soak-hours 24] [--json]
batonbird teleport verify|rollback|commit <teleport_id> [--json]
batonbird teleport cutover <teleport_id> [--soak-hours 24] [--json]
batonbird teleport status [<teleport_id>] [--json]
batonbird teleport backfill <source_clone_id> --to <node_id> --target-clone <target_clone_id> [--allow-degraded] [--json]
batonbird teleport export <clone_id> --output <file.bbtp> [--passphrase-env <ENV>] [--allow-degraded] [--json]
batonbird teleport import --input <file.bbtp> (--owner <bot> [--activate] | --attach <target_clone_id>) [--cwd <path>] [--json]

# 外部语音对讲干跑探测（可选进阶）
batonbird ingress test-header [<ocr_text>] [--stdin] [--token <id>] [--json]
```

</details>

---

## 本地构建与验证

```sh
cargo fmt --check
cargo clippy --all-targets -- -D warnings
TMPDIR=/tmp cargo test -- --test-threads=4
```

当前仓库内置 **680+ 项离线单元测试**（684 核心库 + 3 项 `batonbird-shim`），覆盖协议状态机、Sidecar 双向命令、Reverse-WSS 与回环联邦攻防用例、Canonical IR v1 与跃迁全流程（含 `backfill` 与 `desktop_proxy` 单向抽取）、协作停机 IPC、语音 STT 回退、Gateway 实时改名同步与命名自检、受控成员查询、多机 `/jobs`、流式附件、镜像脱敏与安全日志轮转。

## 后续路线图

- [x] 提供 `macos-arm64` 与 `windows-x86_64` 预编译 Release 附件
- [ ] 提供 Homebrew 安装方式
- [x] 补充实时进度卡、中途 `Steer`、0-Token `/quota` 与 `/status` 及架构展示图
- [ ] 20s 实操 GIF 演示（中途 `Steer`）
- [ ] 可插拔桌面观察器接入 Codex 桌面 `rollout-*.jsonl`
- [ ] 基于零依赖 `src/i18n.rs` 扩展更多社区语言（`ja`、`ko`、`de`）

## 贡献与许可证

欢迎提交 Issue 与 Pull Request，规范详见 [`CONTRIBUTING.md`](CONTRIBUTING.md)，版本变化见 [`CHANGELOG.md`](CHANGELOG.md)。采用 [MIT 许可证](LICENSE)。

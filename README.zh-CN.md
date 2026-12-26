# BatonBird · 接力鸟

[English](README.md) · [架构总览](docs/architecture.md) · [守护进程](docs/daemon.md) · [协作护栏](docs/collab.md) · [跨机联邦](docs/federation.md) · [macOS Shim](docs/shim.md) · [AI 引导 Skill](skills/batonbird/SKILL.md) · [MIT](LICENSE)

轻量化、默认闭锁（fail-closed）的单进程 Rust 路由器，将 Discord 变成连接本地 AI CLI（**AGY**、**Codex**、**Grok Build**）与桌面 AI 会话的透明控制面。

```text
                       ┌──────────────────────────────────────────┐
                       │                 Discord                  │
                       │  1:1 主频道 · 分身 Thread · 斜线命令      │
                       └────────────────────┬─────────────────────┘
                                            │ Gateway WSS + REST (TLS)
                       ┌────────────────────▼─────────────────────┐
                       │             batonbird-daemon             │
                       │  多 Bot 连接池 · 安全域强隔离             │
                       │  0-Token /命令 · 蓝条实时进度卡           │
                       │  本地结构化总线 · 护栏 2.0 · 活动感知监控 │
                       └──────┬─────────────┬─────────────┬───────┘
                              │             │             │
              ┌───────────────▼──┐  ┌───────▼─────────┐  ┌▼──────────────────┐
              │   无头 CLI 引擎  │  │  桌面拉取会话    │  │   纯本地专项节点   │
              │ AGY · Codex ·    │  │  0600 持久化队列 │  │ 零 Discord 噪音    │
              │ Grok Build       │  │  + Unix Socket  │  │ 统一总线直投       │
              └──────────────────┘  └─────────────────┘  └───────────────────┘
```

## 核心能力（V2）

- **单 Rust 进程多 Bot 路由**：一个轻量常驻进程同时托管多路 Discord Bot，各自独立 Keychain 凭证、TLS Gateway 连接、水位线与 `ConversationLocks` 会话级互斥锁。
- **三引擎原生适配 + 热切换**：内置 **AGY**、**Codex**（`codex exec --json`）、**Grok Build**（`grok -p --output-format stream-json`）三套适配器。支持通过 `/model` 或 `batonbird clone switch` 跨引擎热切，各自独立保留 `session_id` 并自动注入精简记忆交接，切回原引擎无缝续聊。
- **7 大 0-Token 仅自己可见斜线命令**（刻意不提供 `/new`，避免与分身线程混淆及误清记忆）：
  - `/quota`：10 格彩色方块进度条，实时展示 AGY（Gemini + Claude/GPT）、Codex（`app-server`）与 Grok（原生 POSIX PTY `/usage`）额度，后台每 5 分钟静默 SWR 保活。
  - `/status [current|all]`：查看当前频道或全机运行状态、模型、**0-Token 上下文 Token 水位**（`<= 64 KiB` 只读尾段扫描）、在线态与所属额度池余量，主频道卡片底部内嵌 `🧬 新建分身` 原生弹窗按钮。
  - `/model`：零参数直弹彩色选型 Embed 卡，无头车道原地切换引擎/模型/思考强度，桌面车道诚实只读提示。
  - `/stop`：即时强停在途无头回合，或在协作频道触发主人急刹。
  - `/jobs`：多维度只读定时任务看板（读取 `quota.jobs_dir` 或 `BATONBIRD_JOBS_DIR`），支持异常置顶与一键派对应负责人排查。
  - `/compact [focus]`：仅主人、需会话空闲，在私人 1:1 主频道或活跃分身线程触发原生上下文压缩并对比压缩前后水位。
  - `/cmd <command> [prompt]`：仅主人，按当前频道/分身实际引擎动态过滤补全候选项并原生执行对应引擎命令。

### 斜线命令各引擎兼容矩阵

| 模式 / 引擎 | `/status` 上下文水位 | `/compact [focus]` | `/cmd <command> [prompt]` |
| --- | --- | --- | --- |
| **AGY 无头**（`persistent` / `one_shot`） | ✅ `input + cache_read` | ✅ 原生 `/compact [focus]` + checkpoint 说明 | ✅ `goal`、`plan`、`grill-me`、`boost`、`learn` |
| **Codex 持久**（`app-server`） | ✅ `last_token_usage / window` | ✅ 原生 `thread/compact/start`（忽略 `focus`） | ✅ `review`（未提交改动 / 自定义）、`plan`（`collaborationMode`） |
| **Codex 单次**（`codex exec`） | ✅ `last_token_usage / window` | ❌ 需启用 `persistent` | ❌ 需启用 `persistent` |
| **Grok 无头**（`grok -p`） | ➖ 优雅省略 | ❌ Fail-closed（CLI 会当普通聊天发出） | ❌ Fail-closed |
| **桌面协同**（`desktop_pull`） | ✅ `input + cache_read` | ❌ 请在桌面端直接输入 `/compact` | ❌ Fail-closed |
- **Components V2 蓝条实时进度卡（`v0.7.0`）**：执行中以科技蓝竖条卡片（`0x3498DB`, `IS_COMPONENTS_V2`）呈现任务清单、当前动作心跳与累计耗时；内置显式 `Idle → Active → Waiting → Completed / Stale` 状态机（派发子代理/后台任务后展示 `⏳ 等待子代理返回…` 且回调延续同一张卡，超过 10 分钟静默诚实坍缩为超时态，绝不谎报完成）；`batonbird progress` 支持省略 `--for` 并贯通被动观察卡；配合 `active-traces.json`（`0600`）防止重启留下僵尸卡。
- **Discord 三级小红点分级通知（`v0.7.0`）**：L1 人工回复首段启用原生 `replied_user: true`（正文零 `@owner` 污染，可用 `notify_replied_user` 关闭），主频道与分身 Thread 的 `batonbird ask`、失败/升级卡及 `send --mention owner` 在末尾附低调 `-# <@owner>`；L2 `send --badge-only` 组合 `flags: 4096` 与 `-# <@owner>` 实现静默留痕红标；L3 进度卡、续段与 `--silent` 严格零横幅零红标。
- **完整分身（Clone）Thread 生命周期**：支持 `spawn`（孵化隔离分身）、`adopt`（无损纳管已有 Thread、Codex/Grok `--fork` 或桌面实时代理）、`switch`（三引擎热切保会话）、`link` / `unlink`（同安全域双向协作）、`archive`（标题自动加 `✅ ` 前缀、锁定并回传摘要）与无损 `revive`（还原干净标题）。默认 7 天自动隐藏（`10080` 分钟，支持 `--auto-archive <60|1440|4320|10080>`）。双向同步 Discord 原生 `THREAD_UPDATE`：`Close Thread` 视作冷备休眠保持 `Active`，`Lock Thread` 自动归档并回传本尊，`Unlock` 自动复活并恢复原会话。分身 Thread 内仅在 `batonbird ask`、`--mention owner`、失败告警与升级通知时 `@owner`，把收在 Active 托盘的线程弹回 Joined。
- **统一本地结构化总线与护栏 2.0**：走本机 Unix Socket 直投 `dispatch` / `followup` / `handback` / `escalate` / `notify`，按 `trust_domain` 强隔离（永久锁死 `family_restricted` / `shared_room`）；按链核算 `max_hops` / `max_auto_turns`（无关新任务永不互相消耗全局额度），配套 60s 乒乓熔断、重复输出检测、显式回传去重与 `🟥` 急刹。
- **手机端零打字交互闭环（V2.3）**：分身 `[完结]` 或 `handback` 时附克制的 `📦 软归档回收` 按钮；统一 `batonbird ask` 单选/高风险审批卡（仅主人、一次性防重放、TTL）；`/status` 内嵌原生弹窗新建分身；可选纯 0-Token 通用 `reaction_hooks`（主人贴 Emoji → 本地脚本 stdin JSON → `ack_emoji`，可接 Apple Reminders / Notion / Todoist / Webhook）。
- **跨机零信任单向联邦（`v0.6.0`，默认关闭）**：通过回环、RFC1918 私网或 Tailscale（`100.64/10`）连接多台 `batonbird-daemon`，内置双向 HMAC-SHA256 验签、Nonce 防重放、有向角色白名单与仅存 SHA-256 的一次性 `reply_token` 仅可回复租约（详见 [`docs/federation.md`](docs/federation.md)）。
- **零证书 macOS TCC 稳定启动壳**：可选的 `batonbird-shim` 父壳在热更新主程序时永不替换自身，保持外置盘 / 完全磁盘访问权限长期有效，无需手工建自签名证书。

## 快速上手（任选其一）

### 方式一：AI 引导式安装（推荐）

将 [`skills/batonbird/SKILL.md`](skills/batonbird/SKILL.md) 安装到你的 AI 编程工具（Codex、Antigravity、Claude Code 等），然后直接说：

> 「帮我初始化 BatonBird」

AI 会自动执行 `batonbird init --check-env --json`，逐步引导你完成 Discord Developer Portal 配置、Keychain 凭证录入（绝不回显 Token）、填写配置 ID、`--offline-check` / `--check` 验通，并启动你的第一个助手。

### 方式二：5 分钟手动快速开始

```sh
# 1. 编译 release 二进制
cargo build --release --bin batonbird-daemon --bin batonbird-shim
mkdir -p ~/.local/share/batonbird/bin ~/.local/bin
cp target/release/batonbird-daemon ~/.local/share/batonbird/bin/batonbird-daemon
cp target/release/batonbird-shim   ~/.local/share/batonbird/bin/batonbird-shim
ln -sf ~/.local/share/batonbird/bin/batonbird-daemon ~/.local/bin/batonbird

# 2. 探测本机 CLI 并生成 0600 初始配置模板
batonbird init

# 3. 将 Discord Bot Token 存入 macOS Keychain
security add-generic-password -s batonbird -a assistant -w '<YOUR_BOT_TOKEN>'

# 4. 编辑 ~/.config/batonbird/daemon.json 填入真实 guild / owner / bot / channel ID 后验通
batonbird --offline-check ~/.config/batonbird/daemon.json
batonbird --check         ~/.config/batonbird/daemon.json

# 5. 启动守护进程，在 Discord 试敲 /status、/quota、/model
batonbird --serve ~/.config/batonbird/daemon.json
```

## macOS 分层权限引导

BatonBird 在 macOS 上遵循「最小权限、分层按需」原则：

- **Tier 1 — 基础运行（必开）**：将 Discord Bot Token 存入 macOS Keychain，并通过**冻结的 `batonbird-shim`**（`~/.local/share/batonbird/bin/batonbird-shim`）拉起 `batonbird-daemon`。升级 `batonbird-daemon` 时**切勿覆写 `batonbird-shim`**，以保持其代码签名哈希恒定、TCC 授权长期有效。若助手需要访问受保护目录或 `/Volumes/*` 外置卷，给 `batonbird-shim` 开启一次**完全磁盘访问权限**即可（运行 `batonbird permissions warmup --open-fda` 可自动复制路径并打开系统设置）。
- **Tier 2 — 原生 App 自动化（按需预热）**：仅当你的助手确实需要控制 Apple 原生 App（`calendar`、`reminders`、`messages`、`chrome`、`finder`、`system-events`、`contacts`）时，在安装阶段对着屏幕运行 `batonbird permissions warmup --apps <清单>`。该命令会通过一次性临时 `launchd` 任务以 `batonbird-shim` 为父进程执行纯只读探测（绝不修改数据或发消息），把官方 Allow 弹窗一次点完，避免后台无人值守任务被隐形弹窗卡死。

## 常用 CLI 速查

```sh
# 初始化与体检
batonbird --version
batonbird init [--output <path>] [--check-env] [--force] [--json]
batonbird status [--json] [--stats]
batonbird permissions check [--config <path>] [--shim <path>] [--json]
batonbird permissions warmup [--shim <path>] [--apps <csv|all>] [--open-fda] [--json]

# 桌面拉取与纯本机专项节点监听/回复
batonbird wait <actor> [--replace] [--timeout <secs>]
batonbird send <actor> [--channel <id|alias>] [--reply-to <id>] [--mention-bot <uid>] [--silent] [--plain] [--stdin|--text <str>]
batonbird reply <actor> [--channel <id|alias>] [--reply-to <id>] [--mention-bot <uid>] [--silent] [--plain] [--stdin|--text <str>]
batonbird progress <actor> --for <msg_id> --text <str>

# 交互式提问与高风险审批
batonbird ask <actor> --title "<标题>" [--option "<选项>" ... | --confirm [--danger]] [--body <text|->] [--timeout <secs>]

# 统一本地结构化总线与可选跨机联邦
batonbird peer send --from <src> --to <dst|node:actor> --intent <dispatch|followup|handback|escalate|notify> [--thread <id>] (--body <text>|--stdin) [--silent]
batonbird federation status [--json]

# 分身（Clone）Thread 生命周期
batonbird clone spawn --owner <bot> --name "<标题>" --engine <agy|codex|grok> [--model <m>] [--effort <e>] [--auto-archive <60|1440|4320|10080>] --brief <text|->
batonbird clone adopt --owner <bot> --name "<标题>" [--thread-id <id>] [--auto-archive <60|1440|4320|10080>] (--engine <agy|codex|grok> --session-id <sid> [--fork] | --desktop-actor <actor>)
batonbird clone switch <clone_id> --engine <agy|codex|grok> [--model <m>] [--effort <e>]
batonbird clone list [--owner <bot>] [--all]
batonbird clone link <clone_a> <clone_b>
batonbird clone unlink <clone_a> <clone_b>
batonbird clone archive <clone_id> [--summary <text>|--stdin]
batonbird clone revive <clone_id>
```

## 本地构建与验证

```sh
cargo fmt --check
cargo clippy --offline --all-targets -- -D warnings
cargo test --offline
```

## 许可证

MIT，详见 [LICENSE](LICENSE)。

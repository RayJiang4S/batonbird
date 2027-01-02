<div align="center">

<h1>BatonBird · 接力鸟</h1>

<p><strong>仅一个约 9.8 MB 的单进程 Rust 二进制，在 Discord 透明控盘本机 Codex、AGY、Grok Build 与桌面 AI——原生支持中途 Steer、Canonical IR v1 与跨系统助理跃迁（Assistant Teleport）。</strong></p>

<p>
  <a href="https://github.com/RayJiang4S/batonbird/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/RayJiang4S/batonbird/ci.yml?style=flat-square&label=CI" alt="CI Status"></a>
  <a href="https://github.com/RayJiang4S/batonbird/releases/latest"><img src="https://img.shields.io/badge/version-v0.24.4-2563EB?style=flat-square" alt="Version v0.24.4"></a>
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
  <a href="#助理跃迁与-canonical-ir-v1">助理跃迁与 IR</a> ·
  <a href="#核心能力">核心能力</a> ·
  <a href="#系统架构">系统架构</a> ·
  <a href="#引擎兼容矩阵">兼容矩阵</a> ·
  <a href="#cli-命令速查">CLI 速查</a> ·
  <a href="CHANGELOG.md">更新日志</a>
</p>

</div>

---

终端里的 AI 助手在电脑前很好用，离开工位就非常憋屈。BatonBird 把 Discord 直接连到你本机的 AI CLI（**Codex**、**AGY**、**Grok Build**）和桌面会话上，让你在手机上派任务、看实时进度、忙时中途插话转向、借助 **Canonical IR v1** 跨引擎热切不丢证据链、通过 **5 阶段助理跃迁（Assistant Teleport）** 跨 macOS/Windows 安全迁徙与无损补挂（`backfill`），还能以 **0 额外 Token** 把桌面端对话透明镜像到频道里。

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
curl -fsSL https://github.com/RayJiang4S/batonbird/releases/latest/download/batonbird-v0.24.4-macos-arm64.tar.gz \
  | tar -xz -C /tmp
install -m 755 /tmp/batonbird-v0.24.4-macos-arm64/batonbird-daemon ~/.local/share/batonbird/bin/batonbird-daemon
install -m 755 /tmp/batonbird-v0.24.4-macos-arm64/batonbird-shim   ~/.local/share/batonbird/bin/batonbird-shim
rm -rf /tmp/batonbird-v0.24.4-macos-arm64
ln -sf ~/.local/share/batonbird/bin/batonbird-daemon ~/.local/bin/batonbird

# 1b. Windows x64（PowerShell）：直接下载预编译压缩包
# Invoke-WebRequest -Uri "https://github.com/RayJiang4S/batonbird/releases/latest/download/batonbird-v0.24.4-windows-x86_64.zip" -OutFile "$env:TEMP\batonbird.zip"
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

| 维度 | 纯终端 CLI | 常见聊天机器人套壳 | BatonBird (`v0.24.4`) |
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

## 助理跃迁与 Canonical IR v1

将长期运行的分身 Thread 跨引擎（`AGY` / `Codex` / `Grok`）、跨操作系统（`macOS` ↔ `Windows`）安全迁徙或无损补挂历史证据链，完整保留决策、SOP、约束与工具记录：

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

- **0 平时开销 Canonical IR v1**：仅在切换/跃迁时按需抽取并私有落盘于 `<state_dir>/ir/<actor_id>/`（`0700`/`0600`，绝不写入 `cwd`）；多跳防嵌套去重，智能优先裁旧工具摘要保全对话轮次（完整兼容 Codex `compacted.replacement_history`、`CommandExecution` 与 `FileChange`）。
- **`L1`/`L2`/`L3` 透明保真（严禁静默降级）**：`L2` 以干净新会话保留完整脱敏语义证据链（明确不含旧桌面侧边栏气泡与厂商加密思维链/云端缓存）；`L3` 摘要兜底缺省拦截，须显式传 `--allow-degraded` 才放行。
- **零密钥清单与跨 OS Gate 4 门禁**：`.batonbird/teleport.json` 仅核验密钥槽位存在性（绝不读取明文），自动扫描 POSIX/Windows 独占导入、编码隐患、硬编码路径与引擎输入上限，并在目标机执行零写入语法/导入/`PYTHONUTF8=1` 冒烟。
- **单向解锁 `desktop_proxy` 与幂等 `backfill`**：支持从活跃或已归档的 `desktop_proxy` / `local_peer` `transcript.jsonl` 单向抽取 Canonical IR，在线（`teleport backfill`）或离线（`teleport import --attach`）按 `event_id` 幂等归并进现役无头分身（二次执行 `added_events=0`）。

完整 `.batonbird/teleport.json` 示例、回滚/提交与离线 `.bbtp` 流程详见 [`docs/recipes/teleport-and-ir.md`](docs/recipes/teleport-and-ir.md)。

---

## 核心能力

### 1. 持久化三引擎适配与原生中途 `Steer`
- 内置 **Codex**（`app-server` 持久传输，保留 `codex exec --json` 一键回退）、**AGY**（`acp --stdio` 持久传输，保留单次模式回退）与 **Grok Build**（`grok -p --output-format stream-json`）。
- **声明式能力矩阵与可插拔引擎注册表（`v0.14.0`–`v0.15.0`）**：通过强类型 15 项 [`EngineCapabilities` 契约](docs/engine-capabilities.md)（`native` / `compensated` / `unsupported`）与对象安全 `EngineAdapter` 注册表（`src/daemon/engines/`）统一驱动 `/model`、`/compact`、`/cmd` 与分身 `--fork` 门控，`EngineSessionPool`（`src/daemon/session_pool.rs`）确保各引擎驱动物理零互引；持久化 `agy acp` 另支持延迟段翻转（`v0.13.2`），消除工具调用前的等待过渡废话并保留最终回复与多纪元 `Steer` 结果。
- 通过 `/model` 或 `batonbird clone switch` 原地热切引擎。各引擎的 `session_id` 独立保存于 `runtime-overrides.json`（`0600`），自动落盘 **Canonical IR v1** 提供三层水合注入与 0-Token 冷档检索（`batonbird ir search|show`），显式披露 `L1`/`L2`/`L3` 保真等级，切回原引擎无缝续聊。
- 可通过 `batonbird session rotate <target>` 在不重启守护进程、不改写 `daemon.json` 的前提下无损轮换过长会话，同时覆盖无头车道/分身与桌面会话（`routes`、桌面分身、`local_peers`），旧会话以只读形式完整保留在磁盘上。

### 2. 0-Token 手机端控制面
7 大仅主人可见（`flags: 64`）斜线命令统一挂在单个主协调 Bot 下，避免多 Bot 频道出现重复 `/` 菜单（刻意不提供 `/new`，防止与分身线程混淆及误清记忆）：
- `/status [current|all]`：查看在线态、模型、额度池余量、**0-Token 上下文 Token 水位**（`<= 64 KiB` 只读尾段扫描）、联邦监听状态，并在主频道底部内嵌 `Spawn Clone` 原生弹窗按钮。
- `/quota`：平铺式 Components V2 视图（`v0.13.3`–`v0.22.0`），10 格彩色进度条直观展示 AGY（Gemini + Claude/GPT）、Codex（`app-server`）与 Grok（原生 PTY `/usage`）实时余量，5 分钟 SWR 静默保活，支持热重载 `quota.disabled_pools` 禁用指定池，自动隐藏未登录孤立二进制，并支持跨机 `force: true` 强刷。
- `/model`：零参数直弹选型卡片，无头车道原地切模型/思考强度/Fast/引擎（跨引擎带两步确认），桌面车道支持经校验的双向时间戳 LWW 目标模型切换（`v0.20.1`）。
- `/stop`：即时中断在途无头回合，或在协作频道触发急刹。
- `/jobs`：多机（`same_owner`）定时任务看板（热重载 `quota.jobs_dir` 或 `BATONBIRD_JOBS_DIR`），复用热重载节点 `display_name`，支持节点切换、频率/近况/自适应档位三级子筛选（`v0.23.2`）、`🟢 T0 / 🔵 T1 / 🟣 T2` 分级圆点、通用短 `engine` 标签、脱敏远端条目与一键本地/跨机派单排查，并自动附带待触发单次唤醒（`batonbird wake add|list|cancel`）。
- `/compact [focus]`：仅主人、需空闲，在私人 1:1 频道或活跃分身线程触发原生上下文压缩并对比压缩前后水位。
- `/cmd <command> [prompt]`：按当前频道/分身实际引擎动态过滤补全候选项并原生执行。

配套手机端减噪与交互细节：
- **四格智能 Components V2 进度卡（`0x3498DB`）**：内置显式 `Idle → Active → Waiting → Completed / Stale` 状态机，被动观察自带 3s 防闪烁延迟；发正文回复时自动删卡清场，无正文但有事由的静默任务折叠为 1 行带事由灰小字，无事由回调直接静默收起，异常或 10 分钟超时则保留警示卡。
- **三级零打扰 Discord 通知矩阵（`v0.10.14`）**：人机直聊回复、`batonbird ask` 审批、`escalate` 升级与主人向故障正常提醒（L1）；`send --badge-only` 静默留痕小红点（L2）；一切内部机机协作（`peer_bus`、联邦、分身孵化首轮与归档回传、机器人触发的 collab 收尾、裸 `send --mention-bot`、进度卡、续段与 `--silent`）开箱即全段强制 `flags: 4096`，彻底消除私有服 iOS 推送横幅噪音。`peer send --silent` 仅控制发件方频道的 `-# 📤 已交由…` 灰字回执显隐。
- **零打字互动与生命周期钩子（`batonbird ask`、`reaction_hooks`、`lifecycle_hooks`）**：支持仅主人可点的单选按钮/下拉与防重放高风险审批卡；可选 0-Token Emoji 钩子（`v0.12.2` 自动提取 `Embed`、Components V2、转发 `message_snapshots` 与附件可读正文，并支持可热重载 `fail_emoji`）与分身归档/复活钩子将上下文以 stdin JSON 投递至本地脚本（可接 Reminders、Todoist、Webhook），支持原地灰字附注结果且无新消息打扰。
- **流式附件护栏（`v0.8.3`）**：单轮最多 20 个附件 / 单文件 25 MiB / 总量 100 MiB，64 KiB 分块流式落盘并在超限时立即删除半成品，单车道 256 MiB 滚动清理，纯附件失败返回 0-Token 双语提示，不再静默吞消息。

<p align="center"><img src="docs/assets/02-zero-token-control-plane.png" alt="0-Token /quota 彩色条、/status 上下文水位与 7 大斜线命令" width="100%"></p>

### 3. Antigravity 官方 Sidecar 推送与 0-Token 桌面镜像（`v0.8.2`–`v0.15.0`）
- **统一单读与可靠回执（`v0.13.4`–`v0.15.0`）**：模块化 `src/desktop_pull/` 运行时内置 `IncrementalTranscriptReader`，`passive-obs-<bot>` 每 1s 仅读盘一次并同时扇出至 `PassiveObserverState` 与 `DesktopMirrorState`（彻底消除重复读盘与静默收口重读）；同时结合发件侧权威 `peer_bus` 结果台账与截断 JSON 反转义，确保长命令被截断时仍完整保留静默进度卡回执。
- **Antigravity 官方 Sidecar `desktop_push`（`v0.11.0`–`v0.11.6`）**：按路线、`local_peer` 或桌面分身（`batonbird clone delivery`）显式开启 `"delivery": "push"` 后，Discord 与总线消息通过 `agentapi send-message`（免 `batonbird wait` 轮询；`peer_bus` 与旧 `manual` 模式绝不传 `--as-user`）直推唤醒桌面会话，并实时上报权威 `GetConversation.runState`。配套 fail-open 的 `batonbird hook agy-stop-guard` 守护 `pull` 监听与未回复的主人消息。
- **一写双显 Single-Write Bridge（`desktop_reply_mode: "auto"`，`v0.13.0`–`v0.20.1`）**：按 `desktop_push` 路线、桌面分身或 `local_peer` 显式开启（默认 `"manual"`，支持 `batonbird reload` 热重载，受限域 fail-closed）。仅真人 Discord 消息走 `agentapi send-message --as-user --model=<exact_id>`（不传 `--title`，无法解析模型时 fail-closed，首行极简 `📱 Discord`），认领时刻写入规范化 FNV-1a 防回声指纹台账，自动将最终 `PLANNER_RESPONSE`（兼容 Orchestrator 两阶段与异步子代理续跑）作为 L1 `reply_to` 回传 Discord（续段 `flags: 4096`），防双发并抑制 `DesktopGuard` 催促。
- **Sidecar 双向命令、桌面分身全生命周期与无损轮转（`v0.12.0`）**：支持 `batonbird clone spawn --desktop --brief -` 直接创建桌面分身 Thread（自动继承 `projectId`/`environmentId`、强制携带非空引导 `prompt` 确保后续推送稳唤醒，并将 `rename`/`archive`/`revive` 异步同步至 `UpdateConversation` 注解）；支持 `batonbird sidecar metadata <target>` 查询实时元数据；支持 `batonbird session rotate <target> [--handoff <text|->] [--archive-old]` 无损轮换桌面会话（结果落盘 `runtime-overrides.json` / `clones.json`，自动热重绑观察器、镜像游标、`/status`、`/model` 与 `DesktopGuard`）。
- **0-Token EOF 桌面镜像**：按需开启 `mirror_desktop_turns: true`（`mirror_scope: "user_only" | "all"`）后，桌面端提问与最终答复会以 L3 静默消息镜像到 Discord，内置脱敏器自动清洗 Bearer Token、API Key、PEM 私钥与本地路径，支持 `[SILENT]`/`[NO_MIRROR]` 静默跳过与引导 `prompt` 防回声。严格从 EOF 起读（零历史回放），`mirror-cursors.json`（`0600`）保证幂等，并跳过已通过 `batonbird reply`/`send` 发送的答复。
- **`pull` 自动重连兜底**：`batonbird wait <actor> --replace` 在守护进程重启时自动指数退避重连；Gateway 启动/重连后自动执行 REST 补扫，消除重启瞬间漏消息窗口。

### 4. 隔离分身（Clone）Thread 与护栏 2.0 总线
- 完整生命周期：`spawn`、`adopt`（原地接管已有 Thread、Codex/Grok `--fork` 或桌面实时代理）、`rename`、`switch`、`link` / `unlink`、`archive`（加完成前缀、锁定并回传摘要）与无损 `revive`。
- 默认 7 天自动隐藏（`10080` 分钟，支持 `--auto-archive <60|1440|4320|10080>`）。双向同步 Discord 原生 `THREAD_UPDATE`：`Close Thread` 保持冷备 `Active`，`Lock Thread` 自动归档并向父频道发 0-Token L3 静默回执（`v0.13.0`，不唤醒主脑 LLM；`lifecycle_hooks` 照常补注，CLI `clone archive` 保留正常 `handback`），`Unlock` 自动复活恢复原会话。
- 本机 Unix Socket 结构化总线（`dispatch` / `followup` / `handback` / `escalate` / `notify`）按 `trust_domain` 强隔离（永久锁死 `family_restricted` / `shared_room`），配套护栏 2.0（按链核算跳数与轮次、60s 乒乓熔断、重复输出检测、显式回传去重与急刹反应）。

### 5. 面向长期稳态的多主机运维（`v0.6.0`–`v0.15.0`）
- **实时运行中枢 Live Cockpit（`v0.10.0`–`v0.23.5`）**：可选单消息 Components V2 原地刷新看板（独立私有频道，**0 未读黑点、0 推送、空闲 0 `PATCH`**），支持红/琥珀/蓝/绿四态语义色条、**单中枢多节点（`same_owner`）统一视图**：汇总本机与可达远端 KPI、待主人处理审批与 24 小时/上限 12 条「待查看完成」收件箱（带节点 `display_name` 标签与 Discord 直达跳转链接、`✓ 全部已读` 同步远端水位与 `PATH_CONTROL_COCKPIT_CLEAR_RECENT`、回复及主人 `✅`/`☑️`/`✔️` 勾选自动消项、`batonbird cockpit seen <target|--all>`、`✅`/`⚠️`/`❌` 三态图标配 `soft_stale` 自愈）、按节点对等展示「主频道 → 名下分身」运行树（`├`/`└` 缩进，含 headless 与桌面代理）、多节点时提供仅主人可见 `bb:cockpit_node:<local|node_id>` 详情下钻按钮、独立折叠抽屉 ID、防手机端截断两行下拉（`bb:cockpit_browse_clones`：`label` 仅留纯净助理名、`description` 放节点与空闲分身数）及 390px 手机端主频道去重名排版。
- **未读黑点与小红点治理建议**：Discord 协议层 `SUPPRESS_NOTIFICATIONS`（`4096`）无法隐藏未读黑点；建议对后台/镜像频道使用 **Mute Channel（按频道静音，切勿 Mute Server 静音整个服务器）**，即可彻底隐藏 L3 普通小黑点，同时 100% 保留 L1（`replied_user: true`）与 L2（`<@owner>`）带数字小红点。
- **跨机零信任单向联邦**（默认关闭）：通过回环、RFC1918 私网或 Tailscale（`100.64/10`）连接多台 `batonbird-daemon`，采用双向 HMAC-SHA256 验签、Nonce 防重放、有向角色白名单及仅存 SHA-256 摘要的一次性 `reply_token` 仅可回复租约（详见 [`docs/federation.md`](docs/federation.md)）。
- **冷启动与 Tailscale 闪断抗性（`v0.8.4`）**：合法私网/Tailscale `listen_addr` 暂不可绑时，主进程与 Discord 通道照常运行，后台独立监听线程按 `2s → 5s → 15s → 30s` 指数退避自动重绑；`status --json` 与 `federation status --json` 如实暴露 `listener_bound`、`last_bind_error`、`bind_attempts`、`rebind_count`。
- **免重启热重载、内存急刹与零中断升级（`v0.11.2` / `v0.13.0` / `v0.23.5`）**：修改 `daemon.json` 后可通过 `batonbird reload [--json]` 原子热重载安全字段（`routes.delivery`、`routes.desktop_reply_mode`、`federation.display_name`、`federation.nodes[].display_name`、`local_peers`、`lifecycle_hooks`、`reaction_hooks`、`peer_bus`，永不回写配置文件）；通过 `batonbird delivery set <actor|all> <pull|push>` 可随时执行纯内存态投递急刹；配合两阶段 `batonbird drain --wait-idle <secs>`（及 `status --json` 的 `in_flight_details`），暂停接新活并对新联邦派单返回 HTTP `503` 后平稳重启。
- **握手自愈、富引用与桌面模型识别（`v0.12.3`）**：无头 `agy acp` 在 `session/prompt` 前遇瞬态报错自动幂等重试 1 次（`1.5s` 退避）并输出脱敏 `agy_rpc_error` 日志（绝不重试 prompt 后的报错）；引用 Components V2/Embed/转发快照卡片自动 0-Token 提取可读正文；桌面 `transcript.jsonl` 模型检测支持 `>768 KiB` 缓存分块逆向回扫与原生 Plan/Execute `Orchestrator` 识别。
- **共享服务器与集中告警**：支持可选 `guild_owner`、默认空的可选 `trusted_admin_bots`（上限 `2`，仅精确钉选 `managed: true` + `tags.bot_id` 托管总管机器人，任意未钉选 `ADMIN` 角色仍立即 fail-closed 拦截并在 `status --json` / `/v1/federation/health` 暴露审计字段）、`readonly_slash_viewers`、`slash_description_prefix` 及 Pull 模式集中 `watchdog`（边缘节点设 `notify_discord: false`，中心节点统一告警）。
- **轻量可观测、长回复与容错体验（`v0.8.5` / `v0.10.5`）**：`--serve` 模式事件带毫秒时间戳，暴露 12 项无锁 `runtime_stats` 计数器与 16 MiB `stdout.log` 原地轮转；Codex `thread/resume` 启用 `excludeTurns: true` 与 `4 MiB` RPC 行上限；只读权限校验遇瞬断 3 次退避重试并显式提醒主人；正文默认 `12,000` 字以内无损分段直出（`delivery.max_inline_chars` 可配，单个长代码块单独抽附件不连坐正文），超限时自动附 0-Token 章节目录。
- **分身直连本尊策略（`v0.10.5`）**：支持可选 `peer_bus.clone_to_root_policy`（默认 `owner_only` / `allowlist` + `allow_clone_to_roots` / `same_domain`），同域分身可 1 跳直连公共本尊；异本尊分身互连仍需显式 `clone link`，`family_restricted` / `shared_room` 永久硬锁。

### 6. Windows 原生 PAL、Reverse-WSS 与外部语音对讲（`v0.16`–`v0.24.4`）
- **Windows 原生 PAL（`v0.17.0`–`v0.20.5`）**：`src/platform/` 统一封装命名管道、Job Object、凭据管理器、`statvfs`/`GetDiskFreeSpaceExW` `disk_free_bytes`、`BATONBIRD_HOME` 隔离与 `sidecar install` `--socket` 固化。
- **同主人多节点 Reverse-WSS（`v0.18.0`–`v0.23.5`）**：模块化 `src/daemon/federation/` 支持零入站端口节点主动外连 Hub，内置热重载节点 `display_name`（`#运行中枢` 与 `/jobs` 复用），精确路由跨机 `/status`、`/model`、`/quota`、`/stop`、`/compact`、`/cmd`、`/jobs`（含脱敏条目与跨机派单）与单中枢 Live Cockpit 统一视图，严格隔离 `cross_owner_peer`，并在 `403` 跨域拒绝时回显非敏感 `source_trust_domain` / `target_trust_domain`。
- **可信人类协管人（`v0.19.0`）**：可选 `trusted_delegates`（上限 `4`，显式 `@Bot` 触发、身份头归因、`acting_user` + `resource_owner` JSONL 审计，绝不绕过审批与钩子边界）。
- **入站语音 STT、图片轻元数据与图片积压哨兵（`v0.20.0`–`v0.23.6`）**：可选 `media.audio` 有序回退（`gemini_interactions` / `openai_compatible` / 无 Shell `cli`）配可展开 L3 转写小字；常驻 0-Token `WxH` 与 `[heavy_image]` 标注；热重载 `media.image_guard`（`256 KiB` 逆向分块扫描 AGY `transcript.jsonl` 累计图片，100 张单次轻提醒、桌面 200 张每轮强提醒、无头 AGY 五道安全门空闲自动 `/compact` 配 60 分钟熔断冷却与 L3 静默回执）。
- **受控成员查询与多人 `--mention`（`v0.21.0`）**：`batonbird members` 免特权 `GUILD_MEMBERS` Intent 精确查成员；`--mention <owner|uid[,uid...]>` 保持 L1 推送并与静默 `--mention-bot` 解耦。
- **平滑升级与稳态加固（`v0.20.2`–`v0.23.1`）**：跨 `setsid()` 子进程树 / Job Object 活性采样、入站回读/交互回调/CDN 附件重试、两阶段 `drain --headless-only`、跨平台协作停机 IPC `batonbird shutdown [--grace <secs>]`（对齐 macOS `SIGTERM` 告别 `TerminateProcess` 硬杀），以及覆盖个人直聊与本机 `peer_bus` `dispatch`/`followup` 的 `[SYSTEM_RECOVERY]` 自动续跑。
- **外部语音对讲入口与可选本地媒体留存（`v0.24.0`–`v0.24.4`）**：可选纯回环 `POST /v1/ingress/voice|text` 适配 iPhone Action Button / Raycast / Tasker（魔数嗅探、持久化日预算 50% 软提醒 + 100% `429` 熔断、4 级 0-Token 别名/OCR 抗噪 `screen_header` 与移动端无 `#` 子区隔离、最长 `25s` 等待上限回传 `matched_by`/`in_target_channel`/`deep_link`/`open_url`、`0ms` 输入提示 + `0.8s` L3 Webhook 占位原地 `PATCH`/干净 `DELETE`、4 次 STT 退避重试 + `Retry-After` 上限 + 本地 `-# ` 小灰字直传原声 Fail-Open、远端严格 Fail-Closed 零落盘、非阻塞 `name_warnings` 命名自检、`batonbird ingress test-header` 只读干跑 CLI、`THREAD_UPDATE` / `CHANNEL_UPDATE` 实时改名同步（`<1s` 跨机 `TopologySync` + 静默 L3 `-# ⚠️` 预警）、L3 静默回显带 `<= 9.5 MiB` `.m4a` 原声与 L1 手机推送、临时目录零残留清理，以及 `same_owner` Reverse-WSS 联邦语音转发），配合可选旁路 `media.retain_media` / `media.retain_dir`（同盘硬链接优先、macOS `/Volumes/*` 未挂载 fail-closed、零云盘耦合）。

## 按需扩展配方（Optional Recipes）

初次接入只需完成最小启动，后续按需开启以下配方即可：

| 配方 | 适用场景 | 指南 |
| :--- | :--- | :--- |
| **Emoji 反应钩子** | 0-Token 一键触发本地脚本（附 `examples/hooks/apple-reminders.py`） | [`docs/recipes/reaction-hooks.md`](docs/recipes/reaction-hooks.md) |
| **语音转写与图片标注** | 全引擎通用高精度 Discord 语音 STT + `[heavy_image]` 提示 | [`docs/recipes/voice-transcription.md`](docs/recipes/voice-transcription.md) |
| **实时运行中枢** | 0 未读黑点、0 推送、智能自动消项单卡状态板 | [`docs/recipes/live-cockpit.md`](docs/recipes/live-cockpit.md) |
| **定时任务与延迟唤醒** | 多机 `/jobs` 看板 + 持久化 `batonbird wake` | [`docs/recipes/scheduled-jobs.md`](docs/recipes/scheduled-jobs.md) |
| **多节点联邦** | 零入站端口 Reverse-WSS 同主人多机 & 跨主人隔离联邦 | [`docs/recipes/multi-node-federation.md`](docs/recipes/multi-node-federation.md) |
| **可信协管人** | `PrivateSolo` 频道显式 `@Bot` 临时协管与审计归因 | [`docs/recipes/trusted-delegates.md`](docs/recipes/trusted-delegates.md) |
| **助理跃迁与 Canonical IR** | 跨引擎/跨节点高保真分身迁移与离线 `.bbtp` 导入导出 | [`docs/recipes/teleport-and-ir.md`](docs/recipes/teleport-and-ir.md) |
| **外部语音对讲与本地留存** | Action Button / Raycast / Tasker 纯回环入口与旁路媒体归档 | [`docs/recipes/external-voice-ingress.md`](docs/recipes/external-voice-ingress.md) |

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
```

</details>

---

## 本地构建与验证

```sh
cargo fmt --check
cargo clippy --all-targets -- -D warnings
TMPDIR=/tmp cargo test -- --test-threads=4
```

当前仓库内置 **630+ 项离线单元测试**（macOS/Linux/Windows 核心库 + 3 项 `batonbird-shim`），覆盖协议状态机、Sidecar 双向命令、Reverse-WSS 与回环联邦攻防用例、Canonical IR v1 与跃迁全流程（含 `backfill` 与 `desktop_proxy` 单向抽取）、协作停机 IPC、语音 STT 回退、受控成员查询、多机 `/jobs`、流式附件、镜像脱敏与安全日志轮转。

## 后续路线图

- [x] 提供 `macos-arm64` 与 `windows-x86_64` 预编译 Release 附件
- [ ] 提供 Homebrew 安装方式
- [x] 补充实时进度卡、中途 `Steer`、0-Token `/quota` 与 `/status` 及架构展示图
- [ ] 20s 实操 GIF 演示（中途 `Steer`）
- [ ] 可插拔桌面观察器接入 Codex 桌面 `rollout-*.jsonl`
- [ ] 基于零依赖 `src/i18n.rs` 扩展更多社区语言（`ja`、`ko`、`de`）

## 贡献与许可证

欢迎提交 Issue 与 Pull Request，规范详见 [`CONTRIBUTING.md`](CONTRIBUTING.md)，版本变化见 [`CHANGELOG.md`](CHANGELOG.md)。采用 [MIT 许可证](LICENSE)。

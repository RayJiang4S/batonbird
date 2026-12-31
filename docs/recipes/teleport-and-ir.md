# Assistant Teleport & Canonical IR (`v0.23.1`)

`v0.23.1` builds on **Canonical IR v1** (high-fidelity, zero-runtime-tax conversation memory) and **Phase 1 Assistant Teleport** (five-stage migration for Clone Threads across engines and `same_owner` nodes) with **unidirectional `desktop_proxy` IR extraction**, **lossless cold-IR backfill** into existing active headless clones, **trust-domain conflict diagnostics**, and **Codex compaction/tool extraction fixes**.

> Non-restricted `desktop_proxy` clones (active or archived) and `local_peers` can now be read **unidirectionally** as Canonical IR sources for `ir inspect --refresh`, `teleport plan|run|export|backfill`. Live bidirectional desktop-proxy targets and root-bot teleport remain Phase 2 (`teleport_target_desktop_unsupported`).

### Which command should I use?

| Goal | Recommended Command |
| :--- | :--- |
| Switch engine on the same host (`AGY` / `Codex` / `Grok`) | `batonbird clone switch <clone_id> --engine <engine>` |
| Migrate a clone to another `same_owner` node (with rollback) | `batonbird teleport plan` → `batonbird teleport run` |
| Backfill history into an already-active headless clone (no rebuild) | `batonbird teleport backfill` (online) or `teleport import --attach` (offline) |

## 1. Canonical IR v1 (Zero Runtime Tax)

- **On-demand extraction**: BatonBird never duplicates transcripts during normal turns. Canonical IR extracts on demand from native engine transcripts (`AGY`, `Codex`, `Grok Build`) during cross-engine `clone switch` or `teleport`.
- **Private storage only**: Archives live strictly under `<state_dir>/ir/<safe_actor_id>/` (`0700` dir, `0600` `manifest.json` + `events.ndjson`), never inside an assistant's workspace (`cwd`).
- **Multi-hop anti-nesting**: Repeated switches or migrations (`node-a -> node-b -> node-a`) strip prior handoff/teleport envelopes and merge chronologically by content-addressed event IDs without duplicate buildup.
- **3-tier hydration prompt**: Fresh sessions load (1) Identity/SOP contract, (2) Hot working set (decisions, open tasks, recent turns), and (3) a 0-token cold-archive pointer searchable on demand:

```sh
batonbird ir inspect <target> [--refresh] [--json]
batonbird ir search <target> --query "<keyword>" [--kind <user|assistant|tool|decision|task>] [--limit <n>] [--json]
batonbird ir show <target> [--last <n>] [--from-seq <n>] [--to-seq <n>] [--include-tools] [--json]
```

## 2. Explicit Fidelity Levels (No Silent Downgrades)

Every `teleport plan`, `teleport export`, and cross-engine `clone switch` explicitly reports its fidelity tier:

| Tier | Meaning | Gate Behavior |
| :--- | :--- | :--- |
| **`L1`** | Native resume (reserved for Phase 2 live attachments) | Allowed |
| **`L2`** | Semantic full-fidelity IR (SOP, decisions, tasks, tool summaries, full redacted NDJSON evidence; target starts a clean session without vendor encrypted reasoning or desktop sidebar bubbles) | Allowed |
| **`L3`** | Summary fallback (source lacks full native transcript and persisted IR) | Fails closed (`teleport_degraded_ack_required`) unless `--allow-degraded` is passed |

## 3. Declarative Zero-Secret Manifest (`.batonbird/teleport.json`)

Optionally place a manifest inside the assistant's workspace. Secret values are **never** placed in the manifest or carried in bundles; only slot references are checked for existence on the target host:

```json
{
  "required_tools": ["git", "python3"],
  "required_skills": ["my-skill"],
  "required_secrets": [
    { "kind": "keychain", "service": "batonbird", "account": "api-token" },
    { "kind": "env", "name": "MY_API_KEY" },
    { "kind": "file_exists", "path": "${HOME}/.config/my-tool/config.json" }
  ],
  "carry_paths": ["notes/sop.md", "templates/", "scripts/"],
  "bound_jobs": ["daily-summary"],
  "scripts": [
    {
      "path": "scripts/helper.py",
      "kind": "python",
      "check_mode": "syntax_and_import"
    },
    {
      "path": "scripts/report.py",
      "kind": "python",
      "check_mode": "dry_run",
      "dry_run_args": ["--dry-run"]
    }
  ],
  "max_hydration_tokens": 120000
}
```

Optional `scripts[]` and `max_hydration_tokens` fields unlock **cross-OS compatibility preflight** (whenever `source_os != target_os`) and **Gate 4 target-OS smoke checks**:
- **Preflight (Stage 1)**: prints a path mapping table (`${WORKSPACE_ROOT}`, `${HOME}`, `${BATONBIRD_HOME}`), flags Windows GBK/CP936 encoding requirements (`PYTHONUTF8=1` / `encoding="utf-8"`), checks target engine input window budgets (`AGY`: `1M` / `Claude` `200K`; `Codex`: `1M` on `gpt-5.4*` / `272K` default; `Grok`: `256K`), and statically scans declared scripts & carried text/script files for unconditional OS-only imports (`fcntl`, `termios`, `pty`, `pwd`, `grp`, etc. targeting Windows -> **red blocker**; guarded imports -> yellow warning), missing `encoding="utf-8"` on Python text I/O/subprocess calls, `.sh` scripts on Windows, and hardcoded source-OS paths (`/Users/`, `/Volumes/`, `C:\`, `D:\`).
- **Gate 4 (Stage 4)**: runs bounded, zero-write target-OS probes on every declared script and carried `.py`/`.js`/`.mjs`/`.sh` asset (Python AST + top-level unconditional `importlib.util.find_spec` with `PYTHONUTF8=1`, `PYTHONIOENCODING=utf-8`, `PYTHONDONTWRITEBYTECODE=1`, strict UTF-8 stdout/stderr validation, plus optional `--dry-run` execution when `check_mode: "dry_run"`), and blocks cutover if hydration exceeds the effective engine input budget.

Use an optional `.teleportignore` file to exclude additional paths. Built-in rules always reject `node_modules`, `target`, `.git`, `.env*`, `*.env`, `auth.json`, `*.pem`, `*.key`, symlinks, and high-confidence token patterns (`sk-`, `ghp_`, `xoxb-`, `AIzaSy`, `Bearer `, PEM private keys, Discord bot tokens).

## 4. Online Same-Owner 5-Stage Teleport

Online Teleport moves a headless Clone Thread between `trust_tier: "same_owner"` nodes over existing authenticated Reverse-WSS or Direct HTTP transports (`256 KiB` chunks, `100 MiB` cap, `HKDF-SHA256` + `AES-256-GCM` `.bbtp` bundles):

```sh
# 1. Read-only preflight (3-column diff: satisfied / auto_carry / manual_required + L1/L2/L3 badge)
batonbird teleport plan <clone_id> --to <node_id> [--owner <bot>] [--engine <agy|codex|grok>] [--cwd <path>] [--json]

# 2. Full 5-stage run (quiesce -> bundle -> chunked transfer -> 4-tier verify -> cutover to Soaking)
batonbird teleport run <clone_id> --to <node_id> [--owner <bot>] [--engine <agy|codex|grok>] [--cwd <path>] [--stage-only] [--allow-degraded] [--soak-hours 24] [--json]

# 3. Inspect / verify / cutover (when using --stage-only)
batonbird teleport status [<teleport_id>] [--json]
batonbird teleport verify <teleport_id> [--json]
batonbird teleport cutover <teleport_id> [--soak-hours 24] [--json]

# 4. Safe cold-backup soak window: one-click rollback or final archive commit
batonbird teleport rollback <teleport_id> [--json]
batonbird teleport commit <teleport_id> [--json]
```

**4-Tier Zero-Write Verification Gate**:
1. **Tier 1 (Integrity)**: IR files present + Layer-C asset SHA-256 match.
2. **Tier 2 (Readiness)**: Target engine CLI, `required_tools`, `required_skills`, `required_secrets` slot existence (never reads plaintext), workspace dir, and `>= 100 MiB` free disk space.
3. **Tier 3 (Jobs Dry-Run)**: Read-only check that declared `bound_jobs` exist on the target (zero execution).
4. **Tier 4 (Semantic Probe, Budget & Script Smoke)**: Canonical IR parses cleanly and builds a valid 3-tier hydration prompt (zero LLM call), estimated hydration stays within the target engine input budget, and declared/carried scripts pass target-OS zero-write syntax/import/UTF-8 (or `dry_run`) smoke checks.

If any pre-cutover stage fails, the source clone automatically unfreezes (`Standby -> Active`). After cutover, `fencing_epoch` increments monotonically; `rollback` deactivates the target **first** before restoring the source to prevent split-brain writes.

## 5. Offline Air-Gapped `.bbtp` Bundles

Move a clone without direct network reachability using `PBKDF2-HMAC-SHA256` (`600,000` iterations) + `gzip` + `AES-256-GCM`. Supply the passphrase via an environment variable (never as a CLI argument; resolved on the CLI side and forwarded over the local `0600`/SDDL IPC socket):

```sh
export BATONBIRD_TELEPORT_PASSPHRASE='<strong-passphrase>'
batonbird teleport export <clone_id> --output ./assistant.bbtp [--engine <agy|codex|grok>] [--allow-degraded] [--json]

# On the target host:
export BATONBIRD_TELEPORT_PASSPHRASE='<strong-passphrase>'
batonbird teleport import --input ./assistant.bbtp --owner <bot> [--cwd <path>] [--engine <agy|codex|grok>] [--activate] [--json]
```

Without `--activate`, imported clones remain safely in `standby` after running the 4-tier verification gate.

## 6. Lossless Cold-IR Backfill (`v0.23.1`)

When a target headless clone already exists and has live progress, **never rebuild it**. Merge historical Canonical IR from an active or archived source clone (headless or `desktop_proxy`) directly into the target clone's private `<state_dir>/ir/<target_clone_id>/` archive without touching `clones.json`, active engine sessions, or workspace files:

```sh
# Online SameOwner backfill (idempotent by event_id; 2nd run reports added_events=0):
batonbird teleport backfill <source_clone_id> --to <node_id> --target-clone <target_clone_id> [--allow-degraded] [--json]

# Offline `.bbtp` attach into an existing active headless clone:
export BATONBIRD_TELEPORT_PASSPHRASE='<strong-passphrase>'
batonbird teleport import --input ./assistant.bbtp --attach <target_clone_id> [--json]
```

Cross-domain requests remain strictly fail-closed (`403 federation_trust_domain_denied` / `teleport_trust_domain_mismatch`) and now report `source_trust_domain`, `target_trust_domain`, and `allowed_trust_domains` for quick alignment.

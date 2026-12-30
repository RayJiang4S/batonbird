# AI Engine Capability Matrix (`v0.22.0`)

BatonBird decouples Discord control-plane logic (`/model`, `/compact`, `/cmd`, `/quota`, Clone Thread adoption, live tracing, and wakeups) from individual AI CLIs using a single declarative capability contract defined in [`src/daemon/engine_capabilities.rs`](../src/daemon/engine_capabilities.rs).

## Three-State Capability Contract

Every capability slot for an engine runtime uses one of three explicit states:

- **`native`**: Implemented directly by the upstream engine runtime.
- **`compensated`**: Provided via a BatonBird-owned fallback or adapter wrapper so users keep a consistent experience without changing engine internals.
- **`unsupported`**: Intentionally unavailable on this runtime. UI controls hide or refuse fail-closed with a localized explanation instead of guessing or sending invalid commands.

## Capability Matrix

| # | Capability | AGY Headless (`persistent` / `one_shot`) | AGY Desktop (`Sidecar`) | Codex Headless (`persistent` / `one_shot`) | Grok Build (`one_shot`) |
|---|---|---|---|---|---|
| 1 | `persistent_session` | `native` / `native` | `native` | `native` / `native` | `unsupported` |
| 2 | `mid_turn_steer` | `native` / `compensated` | `native` | `native` / `compensated` | `compensated` |
| 3 | `live_trace` | `native` | `native` | `native` | `compensated` |
| 4 | `narration_filter` | `compensated` / `native` | `native` | `native` | `native` |
| 5 | `model_switch` | `native` | `native` (LWW target) | `native` | `native` |
| 6 | `effort_levels` | `low, medium, high, xhigh` *(Orchestrator ACP: fixed `high`)* | *(app settings / `high` for Orchestrator)* | `low, medium, high, xhigh` | `low, medium, high` |
| 7 | `fast_mode` | `unsupported` | `unsupported` | `native` | `unsupported` |
| 8 | `compact` | `native_with_focus` | `unsupported` | `native` / `unsupported` | `unsupported` |
| 9 | `native_commands` | `goal, plan, grill-me, boost, learn` | *(none)* | `review, plan` / *(none)* | *(none)* |
| 10 | `session_fork` | `native` / `unsupported` | `unsupported` | `native` | `unsupported` |
| 11 | `session_rotate` | `native` | `native` | `native` | `compensated` |
| 12 | `context_tokens` | `native` | `native` | `native` | `unsupported` |
| 13 | `quota_readout` | `native` | `native` | `native` | `compensated` |
| 14 | `delayed_wake` | `compensated` (`wake`) | `native` | `compensated` (`wake`) | `compensated` (`wake`) |
| 15 | `desktop_bridge` | `unsupported` | `native` | `unsupported` | `unsupported` |

## Evolving the Matrix

When an existing or new engine introduces a capability worth supporting across BatonBird:

1. Add a typed field to `EngineCapabilities` in `src/daemon/engine_capabilities.rs`.
2. Explicitly declare `native`, `compensated`, or `unsupported` for **every** existing `EngineRuntimeKind` so Rust's exhaustive matching guarantees no runtime silently inherits an assumption.
3. Gate shared control-plane handlers (slash commands, clone lifecycle, UI rendering) on the capability field rather than matching concrete engine names.
4. Update the table above and add unit assertions in `engine_capabilities::tests`.

## Adding a New Engine

1. Implement the engine driver (transport, model discovery, optional quota collector, and session cleanup) in its own module under `src/daemon/engines/` (plus an optional persistent driver module) without importing sibling engine drivers.
2. Implement `EngineAdapter` in `src/daemon/engines/adapter.rs` and register it in `adapter_for(...)` / `ALL_ADAPTERS`.
3. Add the new `EngineRuntimeKind` variant and complete all 15 slots in `capabilities_for(...)` inside `src/daemon/engine_capabilities.rs`.
4. Register persistent session handles in `src/daemon/session_pool.rs` (if persistent transport is supported).
5. Wire configuration, runtime overrides, and `ActiveEngine` mapping, then run dual-TZ unit tests plus decoupling, privacy, and binary checks.

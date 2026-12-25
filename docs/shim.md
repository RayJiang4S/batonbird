# `batonbird-shim` — Zero-Certificate macOS TCC Launcher

## Why it exists

On macOS, a locally built Rust binary receives an ad-hoc `linker-signed`
signature whose `CDHash` changes on every `cargo build`. When `launchd` starts
that binary directly (especially with `ProcessType = Background`), any TCC
grant for Removable Volumes (`/Volumes/*`) or protected folders is invalidated
on every hot deploy and can silently hang under headless launchd.

By contrast, a long-lived interpreter such as Homebrew `node` keeps a constant
`CDHash` across JS code updates, so a single TCC grant persists forever.

`batonbird-shim` brings that exact stability to pure-Rust BatonBird without
requiring Node, Python, or a self-signed keychain certificate.

## Tiered Open-Source Setup

1. **Tier 1 — Default internal disk (zero config)**
   - Keep BatonBird state, `TMPDIR`, logs, locks, and build caches on the
     internal disk (the default). No `batonbird-shim` or TCC grant is needed.
2. **Tier 2 — Local source build accessing `/Volumes/*` (zero certificate)**
   - Build `batonbird-shim` **once** (`cargo build --release --bin batonbird-shim`)
     and install it to a fixed path such as
     `~/.local/share/batonbird/bin/batonbird-shim`.
   - Never overwrite `batonbird-shim` during hot deploys of `batonbird-center`
     or `batonbird-daemon` — only replace the target executable.
   - Launch via `batonbird-shim` and **omit `ProcessType = Background`** from
     the LaunchAgent plist (standard daemon process type).
   - Grant **Removable Volumes** once in *System Settings → Privacy & Security →
     Files and Folders* to `batonbird-shim`. Because `batonbird-shim` spawns
     the target as a child process (and **never** calls `exec` to replace
     itself), the TCC responsible-process identity stays constant across
     every future rebuild of the main binary.
3. **Tier 3 — Public releases (ordinary end users)**
   - Official GitHub Releases / Homebrew Cask artifacts should be signed with
     Apple Developer ID Application + Notarization (stable bundle identifier),
     requiring zero manual certificates or shim setup.

## Usage & Security Contract

```sh
batonbird-shim --check /abs/path/to/batonbird-center
batonbird-shim /abs/path/to/batonbird-center --standalone /path/to/center.json
```

- Rejects empty, relative, `..`-containing, control-character, non-file, or
  non-executable target paths and NUL bytes in arguments.
- Forwards `SIGTERM`, `SIGINT`, and `SIGHUP` to the spawned child and passes
  through its exit code (or `128 + signal`).

## Host Verification Checklist (Phase 2.0)

1. Build `batonbird-shim` and copy to `~/.local/share/batonbird/bin/batonbird-shim`.
2. Run `batonbird-shim --check ~/.local/share/batonbird/bin/batonbird-center`.
3. Update `com.batonbird.daemon.plist`: prepend `batonbird-shim` to
   `ProgramArguments` and remove `<key>ProcessType</key><string>Background</string>`.
4. Approve `batonbird-shim` once when macOS prompts for Removable Volumes access
   (or under *System Settings → Privacy & Security → Files and Folders*).
5. Run a bounded `/Volumes/*` probe via `batonbird-center --standalone-check`,
   hot-replace `batonbird-center` twice (leaving `batonbird-shim` untouched),
   and confirm probes keep passing immediately without hanging or re-prompting.
6. Only after verification passes, remove `BATONBIRD_AGY_BLOCKED_SKILL_DIR`
   from the plist if no longer needed.

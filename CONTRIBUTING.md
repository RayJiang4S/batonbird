# Contributing to BatonBird

Thanks for helping improve BatonBird. Keep changes focused, minimal, and free of personal or environment-specific data.

## Pull Request Checklist

1. **Formatting & lints**
   ```sh
   cargo fmt --check
   cargo clippy --all-targets -- -D warnings
   ```
2. **Offline unit tests**
   ```sh
   TMPDIR=/tmp cargo test -- --test-threads=4
   ```
   Using `TMPDIR=/tmp` avoids macOS 104-byte Unix socket path limits in local environments with long temp directories.
3. **Code & security hygiene**
   - Avoid `.unwrap()` outside `#[cfg(test)]` modules.
   - Keep zero personal paths, real Discord IDs, private IPs, hostnames, or tokens in code, tests, and docs.
   - Keep all user-facing strings localized in both `en` and `zh-CN` (`src/i18n.rs`).
   - Keep English documentation (`README.md`, `docs/*.md`, `CHANGELOG.md`, `CONTRIBUTING.md`) free of stray CJK characters (except the language switcher link in `README.md`).
   - Do not modify `batonbird-shim` unless a TCC/launcher change is explicitly required, as changing its binary hash invalidates existing macOS TCC grants.
4. **Scoped commits**
   - One logical change per commit/PR with matching regression tests.
   - Update `CHANGELOG.md` and relevant docs when changing CLI flags, config schema, or wire protocols.

## Reporting Security Issues

If you discover a vulnerability involving Keychain handling, federation signatures, `reply_token` leases, trust-domain boundaries, or attachment safety, please open a minimal issue without posting real tokens or private network data, or contact the maintainer privately before public disclosure.

//! Multi-bot BatonBird daemon entrypoint.
//!
//! All runtime modules live under `batonbird::daemon`.
use std::process::ExitCode;

fn main() -> ExitCode {
    batonbird::daemon::main_entry()
}

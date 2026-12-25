//! Multi-bot BatonBird daemon entrypoint.
//!
//! All runtime modules live under `batonbird::daemon`.
use std::process::ExitCode;

fn main() -> ExitCode {
    #[cfg(not(unix))]
    {
        eprintln!("daemon: unsupported_platform");
        return ExitCode::FAILURE;
    }
    #[cfg(unix)]
    batonbird::daemon::main_entry()
}

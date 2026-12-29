//! Cross-platform process-watch backend (POSIX poll/killpg vs Windows Job Object + channels).
#[cfg(unix)]
mod unix;
#[cfg(windows)]
mod windows;

#[cfg(unix)]
pub(crate) use unix::{Capture, execute};
#[cfg(windows)]
pub(crate) use windows::{Capture, execute};

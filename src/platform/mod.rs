//! Cross-platform operating-system abstraction layer (PAL).
//!
//! Keeps Unix runtime behavior unchanged while providing native Windows
//! primitives (Named Pipes with user-SID SDDL ACLs, Credential Manager,
//! Job Objects, `MoveFileExW` atomic replacement, `CreateMutexW` instance
//! locks, console control handlers, and `BATONBIRD_HOME` path resolution).
pub mod fs;
pub mod instance;
pub mod ipc;
pub mod liveness;
pub mod log_rotate;
pub mod paths;
pub mod process;
pub mod process_watch;
pub mod secrets;
pub mod signals;
pub mod time;

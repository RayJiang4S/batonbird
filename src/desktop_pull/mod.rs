//! Phase 2.2 desktop-pull runtime: persistent local FIFO queue, Unix-socket
//! IPC (`wait` / `send` / `reply` / `progress`), and zero-token Antigravity
//! `transcript.jsonl` tailing driving `LiveTraceCard` without ever exposing
//! `thinking` blocks.
mod hub;
mod ipc;
mod queue;
#[cfg(test)]
mod tests;
mod trace;
mod transcript;

pub use hub::*;
pub use ipc::*;
pub use queue::*;
pub use trace::*;
pub use transcript::*;

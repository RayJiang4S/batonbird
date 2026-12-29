//! BatonBird multi-bot local router for AI assistants.
// Legacy Unix-specific unit test modules are gated `#[cfg(all(test, unix))]`;
// keep non-test builds and Unix tests strictly checked while allowing
// test-only helpers that have no non-Unix callers yet.
#![cfg_attr(all(test, not(unix)), allow(dead_code))]
pub mod collab;
pub mod components_v2;
pub mod daemon;
pub mod daemon_config;
pub mod desktop_pull;
pub mod diagram_render;
pub mod discord_interactions;
pub mod discord_projection;
mod gateway;
pub use gateway::audience::{private_collab_channel, private_collab_thread};
pub use gateway::wire::discord;
pub mod heartbeat;
pub mod i18n;
pub mod lane_runtime;
pub mod live_trace;
pub mod liveness;
pub mod multi_gateway;
pub mod neon;
pub mod platform;
pub mod presentation;
pub mod preview;
pub mod private_root;
pub mod process_watch;
pub mod turn_stream;

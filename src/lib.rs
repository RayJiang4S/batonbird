//! BatonBird multi-bot local router for AI assistants.
pub mod collab;
pub mod components_v2;
#[cfg(unix)]
pub mod daemon;
#[cfg(unix)]
pub mod daemon_config;
#[cfg(unix)]
pub mod desktop_pull;
pub mod diagram_render;
pub mod discord_interactions;
pub mod discord_projection;
#[cfg(unix)]
mod gateway;
#[cfg(unix)]
pub use gateway::audience::{private_collab_channel, private_collab_thread};
#[cfg(unix)]
pub use gateway::wire::discord;
pub mod heartbeat;
pub mod i18n;
#[cfg(unix)]
pub mod lane_runtime;
pub mod live_trace;
pub mod liveness;
#[cfg(unix)]
pub mod multi_gateway;
pub mod neon;
pub mod presentation;
pub mod preview;
pub mod private_root;
#[cfg(unix)]
pub mod process_watch;
pub mod turn_stream;

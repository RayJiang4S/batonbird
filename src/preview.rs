//! Supervisor Discord HTTP client.
mod http;
#[cfg(unix)]
pub(crate) use http::ScopeCheckFailure;
pub use http::{DiscordPreview, PatchV2Outcome, PreviewHttp, ThreadRenameOutcome};

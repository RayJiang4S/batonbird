//! Supervisor Discord HTTP client.
mod http;
pub use http::{DiscordPreview, PatchV2Outcome, PreviewHttp, ThreadRenameOutcome};
#[cfg(unix)]
pub(crate) use http::{ScopeCheckFailure, ScopeFetchError};

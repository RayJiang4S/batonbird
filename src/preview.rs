//! Supervisor Discord HTTP client.
mod http;
pub use http::{DiscordPreview, PatchV2Outcome, PreviewHttp, ThreadRenameOutcome};
pub(crate) use http::{ScopeCheckFailure, ScopeFetchError};

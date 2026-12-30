//! Supervisor Discord HTTP client.
mod http;
pub use http::{
    DiscordHttpError, DiscordPreview, PatchV2Outcome, PreviewHttp, ThreadRenameOutcome,
    TracePatchOutcome,
};
pub(crate) use http::{GuildMemberProfile, ScopeCheckFailure, ScopeFetchError};

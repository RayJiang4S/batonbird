//! Supervisor Discord HTTP client.
mod http;
pub(crate) use http::{
    ChannelWebhookCreds, DiscordUserProfile, GuildMemberProfile, ScopeCheckFailure,
    ScopeFetchError, VOICE_ECHO_WEBHOOK_NAME, WebhookResolveOutcome, WebhookSendOutcome,
};
pub use http::{
    DiscordHttpError, DiscordPreview, PatchV2Outcome, PreviewHttp, ThreadRenameOutcome,
    TracePatchOutcome,
};

//! Shared Owner-branded Channel Webhook cache and helpers for both External Voice Ingress
//! and native Discord voice transcript echoes (`BatonBird Voice Echo`).
//!
//! Ensures every channel reuses at most one application-owned webhook instance and shares
//! owner profile caching, `403` cooldowns, and strict owner-only scoping.
use crate::{
    i18n::Locale,
    lane_runtime::InboundOrigin,
    preview::{
        ChannelWebhookCreds, DiscordPreview, DiscordUserProfile, VOICE_ECHO_WEBHOOK_NAME,
        WebhookResolveOutcome,
    },
};
use serde_json::json;
use std::{
    collections::BTreeMap,
    num::NonZeroU64 as Id,
    sync::Mutex,
    time::{Duration, Instant},
};

const OWNER_PROFILE_HIT_TTL: Duration = Duration::from_secs(3600);
const OWNER_PROFILE_MISS_TTL: Duration = Duration::from_secs(300);
const WEBHOOK_FORBIDDEN_COOLDOWN: Duration = Duration::from_secs(15 * 60);
const WEBHOOK_TRANSIENT_COOLDOWN: Duration = Duration::from_secs(30);

enum CachedWebhookEntry {
    Ready(ChannelWebhookCreds),
    DeniedUntil(Instant),
}

/// Target descriptor authorizing Owner-branded Channel Webhook delivery for a native
/// Discord voice transcript echo.
#[derive(Clone, Copy, Debug)]
pub struct OwnerTranscriptWebhookTarget<'a> {
    pub actor_key: &'a str,
    pub owner_id: Id,
    pub parent_channel: Id,
    pub thread_id: Option<Id>,
}

/// Strict owner-only gate: never allow non-owner senders (`trusted_delegates`, other
/// `shared_room`/`family_restricted` members, or peer bots) to emit messages under the
/// owner's avatar and display name.
pub fn is_owner_inbound_origin(origin: &InboundOrigin, owner: Id) -> bool {
    match origin {
        InboundOrigin::SoloOwner | InboundOrigin::CollabOwner => true,
        InboundOrigin::SharedHuman { sender_id, .. }
        | InboundOrigin::SoloDelegate { sender_id } => *sender_id == owner,
        InboundOrigin::CollabPeer { .. } => false,
    }
}

pub(crate) fn format_native_transcript_webhook_username(
    owner_name: &str,
    locale: Locale,
) -> String {
    match locale {
        Locale::ZhCn => format!("{owner_name} · 语音转写"),
        Locale::En => format!("{owner_name} · Voice Transcript"),
    }
}

pub(crate) fn format_voice_placeholder_username(
    owner_name: &str,
    is_ingress: bool,
    locale: Locale,
) -> String {
    if is_ingress {
        match locale {
            Locale::ZhCn => format!("{owner_name} · 快捷语音"),
            Locale::En => format!("{owner_name} · Voice"),
        }
    } else {
        format_native_transcript_webhook_username(owner_name, locale)
    }
}

/// Shared in-memory cache for the owner's Discord profile and per-channel echo webhook
/// credentials (`BatonBird Voice Echo`). Never logs webhook tokens.
#[derive(Default)]
pub(crate) struct EchoWebhookCache {
    owner_profile: Mutex<Option<(Instant, Option<DiscordUserProfile>)>>,
    webhooks: Mutex<BTreeMap<(String, u64), CachedWebhookEntry>>,
}

impl EchoWebhookCache {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn get_or_fetch_owner_profile(
        &self,
        api: &DiscordPreview,
        owner_id: Id,
    ) -> Option<DiscordUserProfile> {
        let now = Instant::now();
        if let Ok(g) = self.owner_profile.lock()
            && let Some((expires_at, ref prof)) = *g
            && expires_at > now
        {
            return prof.clone();
        }
        let fetched = api.fetch_user_profile(owner_id);
        let ttl = if fetched.is_some() {
            OWNER_PROFILE_HIT_TTL
        } else {
            OWNER_PROFILE_MISS_TTL
        };
        if let Ok(mut g) = self.owner_profile.lock() {
            *g = Some((now + ttl, fetched.clone()));
        }
        fetched
    }

    pub(crate) fn resolve_webhook(
        &self,
        api: &DiscordPreview,
        actor_key: &str,
        parent_channel: Id,
    ) -> Option<ChannelWebhookCreds> {
        let key = (actor_key.to_owned(), parent_channel.get());
        let now = Instant::now();
        if let Ok(mut g) = self.webhooks.lock()
            && let Some(entry) = g.get(&key)
        {
            match entry {
                CachedWebhookEntry::Ready(creds) => return Some(creds.clone()),
                CachedWebhookEntry::DeniedUntil(until) if *until > now => return None,
                CachedWebhookEntry::DeniedUntil(_) => {
                    g.remove(&key);
                }
            }
        }
        match api.resolve_or_create_channel_webhook(parent_channel, VOICE_ECHO_WEBHOOK_NAME) {
            WebhookResolveOutcome::Ready(creds) => {
                if let Ok(mut g) = self.webhooks.lock() {
                    g.insert(key, CachedWebhookEntry::Ready(creds.clone()));
                }
                Some(creds)
            }
            WebhookResolveOutcome::Forbidden => {
                if let Ok(mut g) = self.webhooks.lock() {
                    g.insert(
                        key,
                        CachedWebhookEntry::DeniedUntil(now + WEBHOOK_FORBIDDEN_COOLDOWN),
                    );
                }
                let _ = crate::daemon::emit(json!({
                    "ingress_webhook_forbidden": true,
                    "channel": parent_channel.get(),
                }));
                None
            }
            WebhookResolveOutcome::Transient => {
                if let Ok(mut g) = self.webhooks.lock() {
                    g.insert(
                        key,
                        CachedWebhookEntry::DeniedUntil(now + WEBHOOK_TRANSIENT_COOLDOWN),
                    );
                }
                None
            }
        }
    }

    pub(crate) fn invalidate_webhook(&self, actor_key: &str, parent_channel: u64) {
        if let Ok(mut g) = self.webhooks.lock() {
            g.remove(&(actor_key.to_owned(), parent_channel));
        }
    }
}

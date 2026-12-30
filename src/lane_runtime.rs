//! Shared operational, rich-chat, live-trace, presentation, multipart, and
//! collaboration helpers used by `batonbird-daemon`.
use crate::{
    collab::{
        ActorKind, ActorRef, ActorRules, CAP_REACHED_NOTICE, CollabLimits, CollabPolicy,
        CollabSurface, DEFAULT_MAX_AUTO_TURNS, DEFAULT_MAX_HOPS, EscalationReason, InboundActor,
        OutboundDirective, is_restricted_shared_domain, select_collab_sender,
    },
    discord_projection::{SplitReplyError, split_reply_typed},
    live_trace::{LiveEvent, LiveTraceCard, now_epoch_secs},
    liveness::LivenessPolicy,
    neon::{
        AGY_ALLOWED_MODELS, MODEL, NeonRoot, PLANNER, RootRoute, default_planner_for_agy_model,
        is_agy_orchestrator, is_valid_effort, resolve_agy_model_alias,
        stream::{self, Target},
    },
    presentation::{RenderContext, RenderEngine, render_for_discord},
    preview::DiscordPreview,
    private_root::{Engine, Grant, Root},
    process_watch as watch,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::OsString,
    fs::{self, File},
    io::{self, BufReader, Write},
    num::NonZeroU64 as Id,
    path::{Path, PathBuf},
    process::Command,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};
use ureq::Agent;

pub type Result<T> = std::result::Result<T, &'static str>;

pub const MAX_ATTACHMENTS: usize = 20;
pub const MAX_ATTACHMENT_BYTES: u64 = 25 * 1024 * 1024;
pub const MAX_TOTAL_ATTACHMENT_BYTES: u64 = 100 * 1024 * 1024;
pub const KEEP_ATTACHMENT_TURNS: usize = 20;
pub const MAX_RETAINED_ATTACHMENT_DIR_BYTES: u64 = 256 * 1024 * 1024;
pub const ATTACHMENT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
pub const ATTACHMENT_DOWNLOAD_TIMEOUT: Duration = Duration::from_secs(30);
pub const ATTACHMENT_RETRY_BACKOFF_MS: [u64; 3] = [400, 1200, 2500];
pub const ATTACHMENT_MAX_RETRY_AFTER_SECS: u64 = 5;
const ATTACHMENT_STREAM_CHUNK_BYTES: usize = 64 * 1024;
pub const PROGRESS_CARD_DELAY: Duration = Duration::from_secs(3);
pub const TYPING_INTERVAL: Duration = Duration::from_secs(8);
pub const PROGRESS_PATCH_INTERVAL: Duration = Duration::from_millis(2500);
pub const EXTERNAL_VOLUME_PROBE_TIMEOUT: Duration = Duration::from_secs(2);

pub fn default_actor_key() -> String {
    "batonbird".to_owned()
}

pub fn default_trust_domain() -> String {
    "personal".to_owned()
}

pub fn default_max_hops() -> u32 {
    DEFAULT_MAX_HOPS
}

pub const MAX_BRIDGE_RECEIPT_CHARS: usize = 380;

pub fn default_max_auto_turns() -> u32 {
    DEFAULT_MAX_AUTO_TURNS
}

pub fn default_deliver_to_home() -> bool {
    true
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CollabPeerConfig {
    pub actor_key: String,
    pub bot: Id,
    #[serde(default)]
    pub display_name: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CollabChannelConfig {
    pub channel: Id,
    #[serde(default = "default_trust_domain")]
    pub trust_domain: String,
    pub peers: Vec<CollabPeerConfig>,
    #[serde(default = "default_max_hops")]
    pub max_hops: u32,
    #[serde(default = "default_max_auto_turns")]
    pub max_auto_turns: u32,
    #[serde(default = "default_deliver_to_home")]
    pub deliver_to_home: bool,
    #[serde(default)]
    pub escalation_channel_id: Option<Id>,
}

#[derive(Clone, Debug)]
pub struct CollabRoute {
    pub channel: Id,
    pub self_actor: ActorRef,
    pub surface: CollabSurface,
    pub policy: CollabPolicy,
    pub limits: CollabLimits,
    pub allowed_bots: BTreeSet<u64>,
    pub peers: BTreeMap<String, ActorRef>,
    pub peer_names: BTreeMap<String, String>,
    pub deliver_to_home: bool,
    pub escalation_channel_id: Option<Id>,
}

pub fn build_collab_route(
    guild: Id,
    owner: Id,
    self_bot: Id,
    self_actor_key: &str,
    solo_channel: Option<Id>,
    cc: &CollabChannelConfig,
) -> Result<CollabRoute> {
    if solo_channel == Some(cc.channel)
        || is_restricted_shared_domain(&cc.trust_domain)
        || cc.peers.is_empty()
    {
        return Err("collab_config");
    }
    if let Some(esc_ch) = cc.escalation_channel_id
        && (esc_ch == guild || esc_ch == owner || esc_ch == self_bot)
    {
        return Err("collab_config");
    }
    let limits = CollabLimits {
        max_hops: cc.max_hops,
        max_auto_turns: cc.max_auto_turns,
    };
    if !limits.valid() {
        return Err("collab_config");
    }
    let self_actor = ActorRef {
        kind: ActorKind::Root,
        actor_key: self_actor_key.to_owned(),
        transport_bot_id: self_bot.get(),
        parent_actor: None,
        trust_domain: cc.trust_domain.clone(),
    };
    if !self_actor.valid() {
        return Err("collab_config");
    }
    let mut policy = CollabPolicy::new();
    if !policy.register_actor(self_actor.clone()) {
        return Err("collab_config");
    }
    let mut allowed_bots = BTreeSet::from([self_bot.get()]);
    let mut peers = BTreeMap::new();
    let mut peer_names = BTreeMap::new();
    let mut self_rules = ActorRules::default();
    for peer in &cc.peers {
        if peer.bot == self_bot
            || peer.actor_key == self_actor_key
            || !allowed_bots.insert(peer.bot.get())
            || peers.contains_key(&peer.actor_key)
        {
            return Err("collab_config");
        }
        let actor = ActorRef {
            kind: ActorKind::Root,
            actor_key: peer.actor_key.clone(),
            transport_bot_id: peer.bot.get(),
            parent_actor: None,
            trust_domain: cc.trust_domain.clone(),
        };
        if !actor.valid() || !policy.register_actor(actor.clone()) {
            return Err("collab_config");
        }
        self_rules.allow_to.insert(peer.actor_key.clone());
        self_rules.allow_from.insert(peer.actor_key.clone());
        policy.set_rules(
            peer.actor_key.clone(),
            ActorRules {
                deny_to: BTreeSet::new(),
                allow_to: BTreeSet::from([self_actor_key.to_owned()]),
                allow_from: BTreeSet::from([self_actor_key.to_owned()]),
            },
        );
        if let Some(name) = peer
            .display_name
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            peer_names.insert(peer.actor_key.clone(), name.to_owned());
        }
        peers.insert(peer.actor_key.clone(), actor);
    }
    policy.set_rules(self_actor_key.to_owned(), self_rules);
    let surface = CollabSurface::PrivateCollab {
        guild: guild.get(),
        channel: cc.channel.get(),
        owner: owner.get(),
        allowed_bots: allowed_bots.clone(),
        trust_domain: cc.trust_domain.clone(),
    };
    if !surface.valid() {
        return Err("collab_config");
    }
    Ok(CollabRoute {
        channel: cc.channel,
        self_actor,
        surface,
        policy,
        limits,
        allowed_bots,
        peers,
        peer_names,
        deliver_to_home: cc.deliver_to_home,
        escalation_channel_id: cc.escalation_channel_id,
    })
}

pub fn build_collab_routes_for_bot(
    guild: Id,
    owner: Id,
    self_bot: Id,
    self_actor_key: &str,
    solo_channel: Id,
    channels: &[CollabChannelConfig],
) -> Result<Vec<CollabRoute>> {
    if channels.is_empty() {
        return Ok(Vec::new());
    }
    let mut seen_channels = BTreeSet::new();
    let mut routes = Vec::with_capacity(channels.len());
    for cc in channels {
        if !seen_channels.insert(cc.channel.get()) {
            return Err("collab_config");
        }
        routes.push(build_collab_route(
            guild,
            owner,
            self_bot,
            self_actor_key,
            Some(solo_channel),
            cc,
        )?);
    }
    Ok(routes)
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct AttachmentMeta {
    pub id: Id,
    pub filename: String,
    pub content_type: Option<String>,
    pub size: u64,
    pub url: String,
    pub duration_secs: Option<u32>,
    pub is_voice_message: bool,
}

impl AttachmentMeta {
    pub fn is_audio(&self) -> bool {
        if self.is_voice_message {
            return true;
        }
        let ct_match = self.content_type.as_deref().is_some_and(|ct| {
            let base = ct
                .split(';')
                .next()
                .unwrap_or("")
                .trim()
                .to_ascii_lowercase();
            base.starts_with("audio/") || base == "application/ogg"
        });
        if ct_match {
            return true;
        }
        let lower = self.filename.to_ascii_lowercase();
        [
            ".ogg", ".opus", ".mp3", ".wav", ".m4a", ".aac", ".flac", ".aiff",
        ]
        .iter()
        .any(|ext| lower.ends_with(ext))
    }

    pub fn is_image(&self) -> bool {
        let ct_match = self.content_type.as_deref().is_some_and(|ct| {
            let base = ct
                .split(';')
                .next()
                .unwrap_or("")
                .trim()
                .to_ascii_lowercase();
            base.starts_with("image/")
        });
        if ct_match {
            return true;
        }
        let lower = self.filename.to_ascii_lowercase();
        [".png", ".jpg", ".jpeg", ".webp", ".gif", ".heic", ".heif"]
            .iter()
            .any(|ext| lower.ends_with(ext))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InboundOrigin {
    SoloOwner,
    SoloDelegate {
        sender_id: Id,
    },
    CollabOwner,
    CollabPeer {
        actor_key: String,
        bot_id: Id,
        is_notify: bool,
    },
    SharedHuman {
        sender_id: Id,
        require_mention: bool,
    },
}

#[derive(Clone, Debug)]
pub struct InboundMessage {
    pub channel: Id,
    pub id: Id,
    pub content: String,
    pub msg_type: u64,
    pub reference_id: Option<Id>,
    pub attachments: Vec<AttachmentMeta>,
    pub origin: InboundOrigin,
    pub recovery_replay_attempt: u8,
}

pub fn check_private_file(path: &Path) -> Result<()> {
    crate::platform::fs::check_private_file(path)
}

pub fn ensure_private_dir(dir: &Path) -> Result<()> {
    crate::platform::fs::ensure_private_dir(dir)
}

pub fn bot_token_ref_matches_self(value: &Value, self_keychain: Option<(&str, &str)>) -> bool {
    if value.is_null() {
        return false;
    }
    let Some((self_svc, self_acct)) = self_keychain else {
        return true;
    };
    if self_svc.is_empty() || self_acct.is_empty() {
        return true;
    }
    if let Some(raw) = value.as_str() {
        let trimmed = raw.trim();
        let stripped = trimmed
            .strip_prefix("keychain://")
            .or_else(|| trimmed.strip_prefix("keychain:"))
            .unwrap_or(trimmed);
        return stripped == format!("{self_svc}:{self_acct}")
            || stripped == format!("{self_svc}/{self_acct}")
            || stripped == self_acct;
    }
    if let Some(obj) = value.as_object() {
        let svc = obj
            .get("service")
            .or_else(|| obj.get("keychain_service"))
            .and_then(Value::as_str)
            .map(str::trim);
        let acct = obj
            .get("account")
            .or_else(|| obj.get("keychain_account"))
            .and_then(Value::as_str)
            .map(str::trim);
        if svc.is_none() && acct.is_none() {
            return true;
        }
        return (svc == Some(self_svc) && acct == Some(self_acct))
            || (svc.is_none() && acct == Some(self_acct));
    }
    true
}

pub fn check_all_legacy_disabled(
    path: Option<&Path>,
    solo_channel: Id,
    collab_routes: &[CollabRoute],
    self_keychain: Option<(&str, &str)>,
) -> Result<()> {
    let Some(path) = path else {
        return Ok(());
    };
    if !path.exists() {
        return Ok(());
    }
    let raw = fs::read(path).map_err(|_| "legacy_read")?;
    let parsed: Value = serde_json::from_slice(&raw).map_err(|_| "legacy_json")?;
    let Some(bindings) = parsed
        .pointer("/channels/discord/bindings")
        .and_then(Value::as_array)
    else {
        return Err("legacy_schema");
    };
    let solo_str = solo_channel.to_string();
    for binding in bindings {
        if binding["enabled"] == false {
            continue;
        }
        let Some(channel_id) = binding["channel_id"].as_str() else {
            continue;
        };
        if channel_id == solo_str {
            return Err("legacy_conflict");
        }
        if let Some(route) = collab_routes
            .iter()
            .find(|r| r.channel.to_string() == channel_id)
        {
            let peer_allowed = binding["agent"]
                .as_str()
                .is_some_and(|agent| route.peers.contains_key(agent));
            let token_safe = binding
                .get("bot_token_ref")
                .is_none_or(|v| !bot_token_ref_matches_self(v, self_keychain));
            if !peer_allowed || !token_safe {
                return Err("legacy_conflict");
            }
        }
    }
    Ok(())
}

pub fn check_legacy_disabled(path: Option<&Path>, channel: Id) -> Result<()> {
    let Some(path) = path else {
        return Ok(());
    };
    if !path.exists() {
        return Ok(());
    }
    let raw = fs::read(path).map_err(|_| "legacy_read")?;
    let parsed: Value = serde_json::from_slice(&raw).map_err(|_| "legacy_json")?;
    let Some(bindings) = parsed
        .pointer("/channels/discord/bindings")
        .and_then(Value::as_array)
    else {
        return Err("legacy_schema");
    };
    let channel_str = channel.to_string();
    for binding in bindings {
        if binding["channel_id"] == channel_str && binding["enabled"] != false {
            return Err("legacy_conflict");
        }
    }
    Ok(())
}

pub fn load_keychain_token(service: &str, account: &str) -> Result<String> {
    crate::platform::secrets::load_secret(service, account)
}

pub fn load_watermark(state_dir: &Path) -> Option<u64> {
    let path = state_dir.join("watermark.json");
    let raw = fs::read(&path).ok()?;
    let val: Value = serde_json::from_slice(&raw).ok()?;
    val["floor"].as_u64()
}

pub fn save_watermark(state_dir: &Path, floor: u64) -> Result<()> {
    let target = state_dir.join("watermark.json");
    let temp = state_dir.join(format!(".watermark-{}-{}", std::process::id(), floor));
    let payload = json!({"floor": floor}).to_string();
    let mut f = crate::platform::fs::open_private_write(&temp, true).map_err(|_| "watermark")?;
    if f.write_all(payload.as_bytes()).is_err() || f.sync_all().is_err() {
        drop(f);
        let _ = fs::remove_file(&temp);
        return Err("watermark");
    }
    drop(f);
    if crate::platform::fs::replace_file_atomic(&temp, &target).is_err() {
        let _ = fs::remove_file(&temp);
        return Err("watermark");
    }
    let _ = crate::platform::fs::sync_dir(state_dir);
    Ok(())
}

pub const TURN_MARKER_RETENTION_SECS: u64 = 7 * 24 * 3600;
pub const TURN_MARKER_MAX_KEEP: usize = 200;

pub fn reserve_turn_phase(dir: &Path, id: Id, phase: &str) -> io::Result<bool> {
    let file = dir.join(format!("turn-{id}-{phase}"));
    match File::create_new(file) {
        Ok(f) => {
            f.sync_all()?;
            crate::platform::fs::sync_dir(dir)?;
            Ok(true)
        }
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => Ok(false),
        Err(e) => Err(e),
    }
}

/// Prune historical `turn-<id>-<phase>` markers older than `max_age` or beyond
/// the newest `max_keep` turns. Returns the number of deleted marker files.
pub fn prune_turn_phase_markers(
    state_dir: &Path,
    now: std::time::SystemTime,
    max_age: Duration,
    max_keep: usize,
) -> usize {
    let Ok(entries) = fs::read_dir(state_dir) else {
        return 0;
    };
    let mut by_turn: BTreeMap<u64, (std::time::SystemTime, Vec<PathBuf>)> = BTreeMap::new();
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(meta) = entry.metadata() else {
            continue;
        };
        if !meta.file_type().is_file() {
            continue;
        }
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        let Some(rest) = name.strip_prefix("turn-") else {
            continue;
        };
        let Some((id_str, _phase)) = rest.split_once('-') else {
            continue;
        };
        let Ok(turn_id) = id_str.parse::<u64>() else {
            continue;
        };
        let mtime = meta.modified().unwrap_or(std::time::UNIX_EPOCH);
        let entry_ref = by_turn
            .entry(turn_id)
            .or_insert_with(|| (std::time::UNIX_EPOCH, Vec::new()));
        if mtime > entry_ref.0 {
            entry_ref.0 = mtime;
        }
        entry_ref.1.push(path);
    }
    let mut turns: Vec<(u64, std::time::SystemTime, Vec<PathBuf>)> = by_turn
        .into_iter()
        .map(|(id, (mtime, files))| (id, mtime, files))
        .collect();
    turns.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| b.0.cmp(&a.0)));
    let mut removed = 0usize;
    for (idx, (_, mtime, files)) in turns.into_iter().enumerate() {
        let too_old = now.duration_since(mtime).is_ok_and(|age| age > max_age);
        if idx >= max_keep || too_old {
            for p in files {
                if fs::remove_file(p).is_ok() {
                    removed += 1;
                }
            }
        }
    }
    removed
}

/// Ensure `<@uid> ` appears in `text` whenever an explicit bot mention target is requested.
pub fn ensure_mention_prefix(text: &str, mention_bot: Option<u64>) -> String {
    let Some(uid) = mention_bot.filter(|id| *id != 0) else {
        return text.to_owned();
    };
    let tag = format!("<@{uid}>");
    if text.contains(&tag) {
        return text.to_owned();
    }
    let trimmed = text.trim_start();
    if trimmed.is_empty() {
        tag
    } else {
        format!("{tag} {trimmed}")
    }
}

/// Hard upper bound for explicit human user mentions on a single `send`/`reply`.
pub const MAX_USER_MENTIONS: usize = 10;

/// Keep non-zero user IDs in first-seen order, deduplicated and capped at `MAX_USER_MENTIONS`.
pub fn dedup_mention_users(ids: &[u64]) -> Vec<u64> {
    let mut out = Vec::with_capacity(ids.len().min(MAX_USER_MENTIONS));
    for &id in ids {
        if id != 0 && !out.contains(&id) {
            out.push(id);
            if out.len() >= MAX_USER_MENTIONS {
                break;
            }
        }
    }
    out
}

/// Low-key gray subtext line mentioning the owner (`-# <@owner_id>`).
pub fn owner_subtext_mention(owner_id: u64) -> String {
    format!("-# <@{owner_id}>")
}

/// Low-key gray subtext line mentioning one or more users (`-# <@u1> <@u2>`).
pub fn users_subtext_mention(user_ids: &[u64]) -> Option<String> {
    let deduped = dedup_mention_users(user_ids);
    if deduped.is_empty() {
        return None;
    }
    let tags: Vec<String> = deduped.into_iter().map(|id| format!("<@{id}>")).collect();
    Some(format!("-# {}", tags.join(" ")))
}

/// Append a single bottom `-# <@missing...>` subtext line for every deduped UID
/// whose `<@uid>` tag does not already appear in `text`.
pub fn append_user_subtext_mentions(text: &str, user_ids: &[u64]) -> String {
    let missing: Vec<u64> = dedup_mention_users(user_ids)
        .into_iter()
        .filter(|uid| !text.contains(&format!("<@{uid}>")))
        .collect();
    let Some(sub) = users_subtext_mention(&missing) else {
        return text.to_owned();
    };
    let trimmed = text.trim_end();
    if trimmed.is_empty() {
        sub
    } else {
        format!("{trimmed}\n{sub}")
    }
}

/// Append missing user subtext mentions to segment 0 only (callers reserve UTF-16 budget).
pub fn append_user_subtext_to_first_segment(
    mut parts: Vec<String>,
    user_ids: &[u64],
) -> Vec<String> {
    if let Some(first) = parts.first_mut() {
        *first = append_user_subtext_mentions(first, user_ids);
    }
    parts
}

/// Append a bottom `-# <@owner_id>` subtext mention unless `<@owner_id>` is already present.
pub fn append_owner_subtext_mention(text: &str, owner_id: Option<u64>) -> String {
    match owner_id.filter(|id| *id != 0) {
        Some(uid) => append_user_subtext_mentions(text, &[uid]),
        None => text.to_owned(),
    }
}

/// Append `-# <@owner_id>` to segment 0 only (callers reserve UTF-16 budget on segment 0).
pub fn append_owner_subtext_to_first_segment(
    parts: Vec<String>,
    owner_id: Option<u64>,
) -> Vec<String> {
    match owner_id.filter(|id| *id != 0) {
        Some(uid) => append_user_subtext_to_first_segment(parts, &[uid]),
        None => parts,
    }
}

pub use crate::discord_interactions::*;

pub fn resolve_tmpdir(state_dir: Option<&Path>) -> PathBuf {
    crate::platform::paths::resolve_tmpdir(state_dir)
}

pub fn probe_command_bounded(cmd: &mut Command, timeout: Duration) -> Result<()> {
    crate::platform::fs::probe_command_bounded(cmd, timeout)
}

pub fn probe_external_volume_dir(path: &Path, timeout: Duration) -> Result<()> {
    crate::platform::fs::probe_external_volume(path, timeout)
}

pub fn valid_discord_cdn_url(url: &str) -> bool {
    let rest = if let Some(r) = url.strip_prefix("https://cdn.discordapp.com/") {
        r
    } else if let Some(r) = url.strip_prefix("https://media.discordapp.net/") {
        r
    } else {
        return false;
    };
    !rest.is_empty() && !url.contains('\0') && !url.chars().any(char::is_whitespace)
}

pub fn sanitize_filename(raw: &str) -> String {
    let base = raw.rsplit(['/', '\\']).next().unwrap_or("");
    let cleaned: String = base
        .chars()
        .filter(|c| {
            c.is_ascii_alphanumeric()
                || matches!(c, '.' | '-' | '_')
                || ('\u{4e00}'..='\u{9fff}').contains(c)
        })
        .collect();
    let trimmed = cleaned.trim_start_matches('.').replace("..", ".");
    let trimmed = trimmed.trim_matches(['.', ' ']);
    if trimmed.is_empty() {
        return "attachment.bin".to_owned();
    }
    trimmed.chars().take(80).collect()
}

pub fn truncate_chars(text: &str, max_chars: usize) -> String {
    let mut chars = text.chars();
    let taken: String = chars.by_ref().take(max_chars).collect();
    if chars.next().is_some() {
        format!("{taken}…")
    } else {
        taken
    }
}

pub fn parse_attachment_meta(item: &Value) -> Option<AttachmentMeta> {
    parse_attachment_meta_with_msg_flags(item, 0)
}

pub fn parse_attachment_meta_with_msg_flags(
    item: &Value,
    msg_flags: u64,
) -> Option<AttachmentMeta> {
    let obj = item.as_object()?;
    let id: Id = obj.get("id")?.as_str()?.parse().ok()?;
    let filename = obj.get("filename")?.as_str()?.trim();
    if filename.is_empty() || filename.contains('\0') {
        return None;
    }
    let size = obj.get("size")?.as_u64()?;
    let url = obj.get("url")?.as_str()?.trim();
    if url.is_empty() || url.contains('\0') {
        return None;
    }
    let content_type = obj
        .get("content_type")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let duration_secs = obj
        .get("duration_secs")
        .and_then(Value::as_f64)
        .filter(|v| v.is_finite() && *v >= 0.0)
        .map(|v| v.round().clamp(0.0, u32::MAX as f64) as u32);
    let is_voice_message = (msg_flags & (1 << 13)) != 0 || obj.get("waveform").is_some();
    Some(AttachmentMeta {
        id,
        filename: filename.to_owned(),
        content_type,
        size,
        url: url.to_owned(),
        duration_secs,
        is_voice_message,
    })
}

/// Return `true` only when `self_bot` appears explicitly in Discord's `mentions` array.
/// Default Replies (Ping ON) include the target bot in `mentions`; Replies with Ping OFF do not.
pub fn verify_explicit_bot_mention(message: &Value, self_bot: Id) -> bool {
    let self_bot_str = self_bot.to_string();
    message["mentions"].as_array().is_some_and(|list| {
        list.iter()
            .any(|u| u["id"].as_str() == Some(self_bot_str.as_str()))
    })
}

/// Select an inbound message on a `PrivateSolo` channel from either the primary
/// `owner` (no mention required) or a configured `trusted_delegates` human
/// (strictly requiring an explicit `@self_bot` mention).
pub fn select_solo_or_delegate_inbound(
    f: &Value,
    guild: Id,
    channel: Id,
    owner: Id,
    self_bot: Id,
    delegates: &std::collections::BTreeSet<u64>,
    min_id: u64,
) -> Option<InboundMessage> {
    if f["t"] != "MESSAGE_CREATE" {
        return None;
    }
    let d = &f["d"];
    let id: Id = d["id"].as_str()?.parse().ok()?;
    if id.get() <= min_id {
        return None;
    }
    if d["guild_id"] != guild.to_string()
        || d["channel_id"] != channel.to_string()
        || d["author"].get("bot").is_some_and(|b| b != false)
        || d.get("webhook_id").is_some()
        || !d["edited_timestamp"].is_null()
    {
        return None;
    }
    let author_id: Id = d["author"]["id"].as_str()?.parse().ok()?;
    let origin = if author_id == owner {
        InboundOrigin::SoloOwner
    } else if delegates.contains(&author_id.get()) {
        if !verify_explicit_bot_mention(d, self_bot) {
            return None;
        }
        InboundOrigin::SoloDelegate {
            sender_id: author_id,
        }
    } else {
        return None;
    };
    let msg_type = d["type"].as_u64()?;
    let reference_id = match msg_type {
        0 => {
            if d.get("message_reference").is_some() {
                return None;
            }
            None
        }
        19 => {
            let ref_obj = d.get("message_reference")?.as_object()?;
            if ref_obj
                .get("channel_id")
                .is_some_and(|c| c != &channel.to_string())
                || ref_obj
                    .get("guild_id")
                    .is_some_and(|g| g != &guild.to_string())
            {
                return None;
            }
            let ref_id: Id = ref_obj.get("message_id")?.as_str()?.parse().ok()?;
            if ref_id.get() >= id.get() {
                return None;
            }
            Some(ref_id)
        }
        _ => return None,
    };
    let msg_flags = d["flags"].as_u64().unwrap_or(0);
    let arr = d["attachments"].as_array()?;
    let mut attachments = Vec::with_capacity(arr.len());
    for item in arr {
        attachments.push(parse_attachment_meta_with_msg_flags(item, msg_flags)?);
    }
    let content = d["content"].as_str()?.to_owned();
    if (content.trim().is_empty() && attachments.is_empty())
        || content.contains('\0')
        || content.encode_utf16().count() > 2000
    {
        return None;
    }
    Some(InboundMessage {
        channel,
        id,
        content,
        msg_type,
        reference_id,
        attachments,
        origin,
        recovery_replay_attempt: 0,
    })
}

pub fn resolve_delegate_display_label(
    configured_label: Option<&str>,
    authoritative: &Value,
    sender_id: Id,
) -> String {
    configured_label
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            authoritative
                .pointer("/author/global_name")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
        })
        .or_else(|| {
            authoritative
                .pointer("/author/username")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
        })
        .map(str::to_owned)
        .unwrap_or_else(|| format!("user:{sender_id}"))
}

pub fn format_delegate_prompt_prefix(
    sender_id: Id,
    speaker_label: &str,
    owner_id: Id,
    locale: crate::i18n::Locale,
) -> String {
    match locale {
        crate::i18n::Locale::En => format!(
            "[TRUSTED_DELEGATE | speaker={speaker_label}(uid={sender_id}) | channel_owner=Owner(uid={owner_id})]\n(Notice: this message is from a trusted delegate stepping in via @mention, NOT the primary channel owner. Assist directly, but keep primary-owner approvals and personal preference changes gated to the owner.)"
        ),
        crate::i18n::Locale::ZhCn => format!(
            "[受托协管人介入 | 发言人={speaker_label}(uid={sender_id}) | 原频道主人=Owner(uid={owner_id})]\n（提示：本消息由受托协管人通过 @Bot 临时介入代处理，并非频道原主人本人发言；请协助处理当前技术/协作问题，但涉及原主人专属高风险审批或修改原主人个人长期偏好时仍需原主人确认。）"
        ),
    }
}

pub fn select_solo_inbound(
    f: &Value,
    guild: Id,
    channel: Id,
    owner: Id,
    min_id: u64,
) -> Option<InboundMessage> {
    if f["t"] != "MESSAGE_CREATE" {
        return None;
    }
    let d = &f["d"];
    let id: Id = d["id"].as_str()?.parse().ok()?;
    if id.get() <= min_id {
        return None;
    }
    if d["guild_id"] != guild.to_string()
        || d["channel_id"] != channel.to_string()
        || d["author"]["id"] != owner.to_string()
        || d["author"].get("bot").is_some_and(|b| b != false)
        || d.get("webhook_id").is_some()
        || !d["edited_timestamp"].is_null()
    {
        return None;
    }
    let msg_type = d["type"].as_u64()?;
    let reference_id = match msg_type {
        0 => {
            if d.get("message_reference").is_some() {
                return None;
            }
            None
        }
        19 => {
            let ref_obj = d.get("message_reference")?.as_object()?;
            if ref_obj
                .get("channel_id")
                .is_some_and(|c| c != &channel.to_string())
                || ref_obj
                    .get("guild_id")
                    .is_some_and(|g| g != &guild.to_string())
            {
                return None;
            }
            let ref_id: Id = ref_obj.get("message_id")?.as_str()?.parse().ok()?;
            if ref_id.get() >= id.get() {
                return None;
            }
            Some(ref_id)
        }
        _ => return None,
    };
    let msg_flags = d["flags"].as_u64().unwrap_or(0);
    let arr = d["attachments"].as_array()?;
    let mut attachments = Vec::with_capacity(arr.len());
    for item in arr {
        attachments.push(parse_attachment_meta_with_msg_flags(item, msg_flags)?);
    }
    let content = d["content"].as_str()?.to_owned();
    if (content.trim().is_empty() && attachments.is_empty())
        || content.contains('\0')
        || content.encode_utf16().count() > 2000
    {
        return None;
    }
    Some(InboundMessage {
        channel,
        id,
        content,
        msg_type,
        reference_id,
        attachments,
        origin: InboundOrigin::SoloOwner,
        recovery_replay_attempt: 0,
    })
}

/// Select an inbound message on a `SharedLocked` human-only channel.
///
/// Permanently rejects all bots, webhooks, edits, and senders outside
/// `allowed_senders`. When `require_mention` is `true`, only accepts messages
/// that explicitly `@self_bot` or reply (`type == 19`) to `self_bot` (if the
/// Gateway omitted `referenced_message`, the message is allowed through so the
/// caller verifies the reply target authoritatively via REST readback).
pub fn select_shared_inbound(
    f: &Value,
    guild: Id,
    channel: Id,
    self_bot: Id,
    allowed_senders: &[Id],
    require_mention: bool,
    min_id: u64,
) -> Option<InboundMessage> {
    if f["t"] != "MESSAGE_CREATE" {
        return None;
    }
    let d = &f["d"];
    let id: Id = d["id"].as_str()?.parse().ok()?;
    if id.get() <= min_id {
        return None;
    }
    if d["guild_id"] != guild.to_string()
        || d["channel_id"] != channel.to_string()
        || d["author"].get("bot").is_some_and(|b| b != false)
        || d.get("webhook_id").is_some()
        || !d["edited_timestamp"].is_null()
    {
        return None;
    }
    let sender_id: Id = d["author"]["id"].as_str()?.parse().ok()?;
    if !allowed_senders.contains(&sender_id) {
        return None;
    }
    let msg_type = d["type"].as_u64()?;
    let reference_id = match msg_type {
        0 => {
            if d.get("message_reference").is_some() {
                return None;
            }
            None
        }
        19 => {
            let ref_obj = d.get("message_reference")?.as_object()?;
            if ref_obj
                .get("channel_id")
                .is_some_and(|c| c != &channel.to_string())
                || ref_obj
                    .get("guild_id")
                    .is_some_and(|g| g != &guild.to_string())
            {
                return None;
            }
            let ref_id: Id = ref_obj.get("message_id")?.as_str()?.parse().ok()?;
            if ref_id.get() >= id.get() {
                return None;
            }
            Some(ref_id)
        }
        _ => return None,
    };
    if require_mention {
        let self_bot_str = self_bot.to_string();
        let explicitly_mentioned = d["mentions"].as_array().is_some_and(|list| {
            list.iter()
                .any(|u| u["id"].as_str() == Some(self_bot_str.as_str()))
        });
        match msg_type {
            0 => {
                if !explicitly_mentioned {
                    return None;
                }
            }
            19 => {
                if let Some(ref_author) = d
                    .pointer("/referenced_message/author/id")
                    .and_then(Value::as_str)
                    && !explicitly_mentioned
                    && ref_author != self_bot_str
                {
                    return None;
                }
            }
            _ => return None,
        }
    }
    let msg_flags = d["flags"].as_u64().unwrap_or(0);
    let arr = d["attachments"].as_array()?;
    let mut attachments = Vec::with_capacity(arr.len());
    for item in arr {
        attachments.push(parse_attachment_meta_with_msg_flags(item, msg_flags)?);
    }
    let content = d["content"].as_str()?.to_owned();
    if (content.trim().is_empty() && attachments.is_empty())
        || content.contains('\0')
        || content.encode_utf16().count() > 2000
    {
        return None;
    }
    Some(InboundMessage {
        channel,
        id,
        content,
        msg_type,
        reference_id,
        attachments,
        origin: InboundOrigin::SharedHuman {
            sender_id,
            require_mention,
        },
        recovery_replay_attempt: 0,
    })
}

pub fn select_collab_inbound(
    frame: &Value,
    route: &CollabRoute,
    min_id: u64,
) -> Option<InboundMessage> {
    if frame["t"] != "MESSAGE_CREATE" {
        return None;
    }
    let d = &frame["d"];
    let id: Id = d["id"].as_str()?.parse().ok()?;
    if id.get() <= min_id {
        return None;
    }
    let guild_str = route.surface.guild_id().to_string();
    let ch_str = route.channel.to_string();
    let msg_type = d["type"].as_u64()?;
    let (reference_id, reply_target_author_id) = match msg_type {
        0 => {
            if d.get("message_reference").is_some() {
                return None;
            }
            (None, None)
        }
        19 => {
            let ref_obj = d.get("message_reference")?.as_object()?;
            if ref_obj.get("channel_id").is_some_and(|c| c != &ch_str)
                || ref_obj.get("guild_id").is_some_and(|g| g != &guild_str)
            {
                return None;
            }
            let ref_id: Id = ref_obj.get("message_id")?.as_str()?.parse().ok()?;
            if ref_id.get() >= id.get() {
                return None;
            }
            let ref_author = d
                .pointer("/referenced_message/author/id")
                .and_then(Value::as_str)
                .and_then(|s| s.parse::<u64>().ok());
            (Some(ref_id), ref_author)
        }
        _ => return None,
    };
    let (sender, is_notify) = select_collab_sender(
        frame,
        &route.surface,
        &route.self_actor,
        &route.policy,
        reply_target_author_id,
    )?;
    let msg_flags = d["flags"].as_u64().unwrap_or(0);
    let arr = d["attachments"].as_array()?;
    let mut attachments = Vec::with_capacity(arr.len());
    for item in arr {
        attachments.push(parse_attachment_meta_with_msg_flags(item, msg_flags)?);
    }
    let content = d["content"].as_str()?.to_owned();
    if (content.trim().is_empty() && attachments.is_empty())
        || content.contains('\0')
        || content.encode_utf16().count() > 2000
    {
        return None;
    }
    let origin = match sender {
        InboundActor::Owner(_) => InboundOrigin::CollabOwner,
        InboundActor::PeerBot { actor_key, bot_id } => InboundOrigin::CollabPeer {
            actor_key,
            bot_id: Id::new(bot_id)?,
            is_notify,
        },
    };
    Some(InboundMessage {
        channel: route.channel,
        id,
        content,
        msg_type,
        reference_id,
        attachments,
        origin,
        recovery_replay_attempt: 0,
    })
}

pub fn parse_owner_brake_reaction(
    frame: &Value,
    guild: Id,
    owner: Id,
    routes: &[CollabRoute],
) -> Option<(Id, Id)> {
    if frame["t"] != "MESSAGE_REACTION_ADD" {
        return None;
    }
    let d = &frame["d"];
    if d["guild_id"] != guild.to_string()
        || d["user_id"] != owner.to_string()
        || d["emoji"]["name"] != "🟥"
    {
        return None;
    }
    let ch: Id = d["channel_id"].as_str()?.parse().ok()?;
    let msg_id: Id = d["message_id"].as_str()?.parse().ok()?;
    routes
        .iter()
        .any(|r| r.channel == ch)
        .then_some((ch, msg_id))
}

fn is_mention_boundary(rest: &str) -> bool {
    rest.is_empty()
        || rest.starts_with(|c: char| {
            c.is_whitespace() || matches!(c, ':' | '：' | ',' | '，' | ';' | '；' | '!' | '！')
        })
}

pub fn parse_collab_handoff<'a>(
    text: &str,
    route: &'a CollabRoute,
) -> (Option<&'a ActorRef>, bool) {
    let first = text
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .unwrap_or("");
    if first.starts_with("[完结]")
        || first.starts_with("[通知]")
        || first.contains("[已达协作跳数上限")
    {
        return (None, true);
    }
    for peer in route.peers.values() {
        let key_tag = format!("@{}", peer.actor_key);
        let id_tag = format!("<@{}>", peer.transport_bot_id);
        let nick_tag = format!("<@!{}>", peer.transport_bot_id);
        for tag in [&key_tag, &id_tag, &nick_tag] {
            if let Some(rest) = first.strip_prefix(tag.as_str())
                && is_mention_boundary(rest)
            {
                return (Some(peer), false);
            }
        }
    }
    (None, false)
}

pub fn strip_peer_bot_mentions(text: &str, route: &CollabRoute) -> String {
    let mut out = text.to_owned();
    for peer in route.peers.values() {
        let safe = format!("@{}", peer.actor_key);
        out = out
            .replace(&format!("<@!{}>", peer.transport_bot_id), &safe)
            .replace(&format!("<@{}>", peer.transport_bot_id), &safe);
    }
    out
}

pub fn apply_collab_directive(
    text: &str,
    target: Option<&ActorRef>,
    directive: &OutboundDirective,
    route: &CollabRoute,
    hop_badge: Option<(u32, u32)>,
) -> String {
    let trimmed = text.trim();
    if let (Some(bot_id), Some(peer)) = (directive.mention_bot, target) {
        let mention = format!("<@{bot_id}>");
        let badge = match hop_badge {
            Some((hop, max_hops)) if hop >= 1 => format!(" [协作 {hop}/{max_hops}]"),
            _ => " [协作发起]".to_owned(),
        };
        let key_tag = format!("@{}", peer.actor_key);
        let id_tag = format!("<@{bot_id}>");
        let nick_tag = format!("<@!{bot_id}>");
        for tag in [&key_tag, &id_tag, &nick_tag] {
            if let Some(rest) = trimmed.strip_prefix(tag.as_str())
                && is_mention_boundary(rest)
            {
                let rest = rest.trim_start();
                return if rest.is_empty() {
                    format!("{mention}{badge}")
                } else {
                    format!("{mention}{badge} {rest}")
                };
            }
        }
        return format!("{mention}{badge}\n{trimmed}");
    }
    let mut safe = strip_peer_bot_mentions(trimmed, route);
    if directive.cap_reached
        && let Some(notice) = directive.append_notice
        && !safe.contains("[已达协作跳数上限")
    {
        safe.push_str("\n\n");
        safe.push_str(notice);
    }
    safe
}

pub fn verify_peer_target(
    api: &DiscordPreview,
    channel: Id,
    self_bot: Id,
    authoritative: &Value,
    ref_id: Option<Id>,
) -> bool {
    let self_bot_str = self_bot.to_string();
    let explicitly_mentioned = authoritative["mentions"].as_array().is_some_and(|list| {
        list.iter()
            .any(|u| u["id"].as_str() == Some(self_bot_str.as_str()))
    });
    if explicitly_mentioned {
        return true;
    }
    let Some(rid) = ref_id else {
        return false;
    };
    let inline = authoritative
        .get("referenced_message")
        .filter(|v| {
            v.is_object()
                && v["id"].as_str() == Some(rid.to_string().as_str())
                && v["channel_id"].as_str() == Some(channel.to_string().as_str())
        })
        .cloned();
    let quote = inline.or_else(|| api.fetch_message_optional(channel, rid));
    quote.is_some_and(|q| q["author"]["id"].as_str() == Some(self_bot_str.as_str()))
}

pub fn verify_authoritative_matches(authoritative: &Value, inbound: &InboundMessage) -> bool {
    if authoritative["content"].as_str() != Some(inbound.content.as_str())
        || authoritative["type"].as_u64() != Some(inbound.msg_type)
    {
        return false;
    }
    match inbound.reference_id {
        None => {
            if authoritative.get("message_reference").is_some() {
                return false;
            }
        }
        Some(expected_ref) => {
            if authoritative
                .pointer("/message_reference/message_id")
                .and_then(Value::as_str)
                != Some(expected_ref.to_string().as_str())
            {
                return false;
            }
        }
    }
    let Some(arr) = authoritative["attachments"].as_array() else {
        return false;
    };
    if arr.len() != inbound.attachments.len() {
        return false;
    }
    for (auth_item, expected) in arr.iter().zip(&inbound.attachments) {
        if auth_item["id"].as_str() != Some(expected.id.to_string().as_str())
            || auth_item["size"].as_u64() != Some(expected.size)
        {
            return false;
        }
    }
    true
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AttachmentError {
    CountLimitExceeded,
    EmptyFile,
    FileTooLarge,
    TotalBudgetExceeded,
    DisallowedUrl,
    RequestBuildFailed,
    DownloadFailed,
    HttpStatus(u16),
    IoFailed,
}

impl AttachmentError {
    pub fn describe(self, locale: crate::i18n::Locale) -> String {
        use crate::i18n::Locale;
        let single_mib = MAX_ATTACHMENT_BYTES / (1024 * 1024);
        let total_mib = MAX_TOTAL_ATTACHMENT_BYTES / (1024 * 1024);
        match (self, locale) {
            (Self::CountLimitExceeded, Locale::En) => {
                format!("exceeds max {MAX_ATTACHMENTS} attachments per message")
            }
            (Self::CountLimitExceeded, Locale::ZhCn) => {
                format!("超过单条消息 {MAX_ATTACHMENTS} 个附件上限")
            }
            (Self::EmptyFile, Locale::En) => "empty file (0 bytes)".to_owned(),
            (Self::EmptyFile, Locale::ZhCn) => "空文件（0 字节）".to_owned(),
            (Self::FileTooLarge, Locale::En) => {
                format!("exceeds {single_mib} MiB single-file limit")
            }
            (Self::FileTooLarge, Locale::ZhCn) => {
                format!("超过单文件 {single_mib} MiB 上限")
            }
            (Self::TotalBudgetExceeded, Locale::En) => {
                format!("exceeds {total_mib} MiB per-turn total budget")
            }
            (Self::TotalBudgetExceeded, Locale::ZhCn) => {
                format!("超过单轮总大小 {total_mib} MiB 上限")
            }
            (Self::DisallowedUrl, Locale::En) => {
                "URL is not an allowed Discord CDN host".to_owned()
            }
            (Self::DisallowedUrl, Locale::ZhCn) => "附件地址不在允许的 Discord CDN 域名".to_owned(),
            (Self::RequestBuildFailed, Locale::En) => "failed to build request".to_owned(),
            (Self::RequestBuildFailed, Locale::ZhCn) => "附件请求构建失败".to_owned(),
            (Self::DownloadFailed, Locale::En) => "download failed or timed out".to_owned(),
            (Self::DownloadFailed, Locale::ZhCn) => "附件下载失败或超时".to_owned(),
            (Self::HttpStatus(code), Locale::En) => format!("unexpected HTTP status {code}"),
            (Self::HttpStatus(code), Locale::ZhCn) => format!("附件下载状态异常（HTTP {code}）"),
            (Self::IoFailed, Locale::En) => "failed to write attachment to disk".to_owned(),
            (Self::IoFailed, Locale::ZhCn) => "附件落盘失败".to_owned(),
        }
    }

    pub fn reason_tag(&self) -> String {
        match self {
            Self::CountLimitExceeded => "count_limit_exceeded".to_owned(),
            Self::EmptyFile => "empty_file".to_owned(),
            Self::FileTooLarge => "file_too_large".to_owned(),
            Self::TotalBudgetExceeded => "total_budget_exceeded".to_owned(),
            Self::DisallowedUrl => "disallowed_url".to_owned(),
            Self::RequestBuildFailed => "request_build_failed".to_owned(),
            Self::DownloadFailed => "download_failed".to_owned(),
            Self::HttpStatus(code) => format!("http_{code}"),
            Self::IoFailed => "io_failed".to_owned(),
        }
    }
}

pub fn summarize_attachment_failures(
    downloaded: &[(
        AttachmentMeta,
        std::result::Result<PathBuf, AttachmentError>,
    )],
) -> Value {
    let mut failed_count = 0usize;
    let mut reasons = Vec::new();
    for (_, res) in downloaded {
        if let Err(err) = res {
            failed_count += 1;
            if reasons.len() < 8 {
                let tag = err.reason_tag();
                if !reasons.contains(&tag) {
                    reasons.push(tag);
                }
            }
        }
    }
    json!({
        "failed_count": failed_count,
        "reasons": reasons,
    })
}

fn classify_ureq_error(err: &ureq::Error) -> &'static str {
    match err {
        ureq::Error::Timeout(_) => "timeout",
        ureq::Error::Io(_) => "io",
        ureq::Error::HostNotFound => "dns",
        ureq::Error::Protocol(_) => "protocol",
        other => {
            let msg = other.to_string().to_ascii_lowercase();
            if msg.contains("tls") || msg.contains("ssl") || msg.contains("cert") {
                "tls"
            } else {
                "transport"
            }
        }
    }
}

fn attachment_retry_delay(
    status: Option<u16>,
    retry_after_header: Option<&str>,
    fallback_ms: u64,
) -> Duration {
    if status == Some(429)
        && let Some(raw) = retry_after_header
        && let Ok(secs) = raw.trim().parse::<u64>()
        && secs <= ATTACHMENT_MAX_RETRY_AFTER_SECS
    {
        return Duration::from_secs(secs);
    }
    Duration::from_millis(fallback_ms)
}

fn is_retryable_attachment_http_status(status: u16) -> bool {
    status == 408 || status == 429 || (500..=599).contains(&status)
}

fn stream_reader_to_private_file<R: io::Read>(
    reader: &mut R,
    dest: &Path,
    single_limit: u64,
    remaining_budget: u64,
) -> std::result::Result<u64, AttachmentError> {
    let mut file = crate::platform::fs::open_private_write(dest, false)
        .map_err(|_| AttachmentError::IoFailed)?;
    let mut buf = vec![0u8; ATTACHMENT_STREAM_CHUNK_BYTES];
    let mut written: u64 = 0;
    loop {
        let n = match reader.read(&mut buf) {
            Ok(n) => n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => {
                drop(file);
                let _ = fs::remove_file(dest);
                return Err(AttachmentError::DownloadFailed);
            }
        };
        if n == 0 {
            break;
        }
        let next = written.saturating_add(n as u64);
        if next > single_limit {
            drop(file);
            let _ = fs::remove_file(dest);
            return Err(AttachmentError::FileTooLarge);
        }
        if next > remaining_budget {
            drop(file);
            let _ = fs::remove_file(dest);
            return Err(AttachmentError::TotalBudgetExceeded);
        }
        if file.write_all(&buf[..n]).is_err() {
            drop(file);
            let _ = fs::remove_file(dest);
            return Err(AttachmentError::IoFailed);
        }
        written = next;
    }
    if written == 0 {
        drop(file);
        let _ = fs::remove_file(dest);
        return Err(AttachmentError::EmptyFile);
    }
    if file.sync_all().is_err() {
        drop(file);
        let _ = fs::remove_file(dest);
        return Err(AttachmentError::IoFailed);
    }
    Ok(written)
}

fn build_attachment_download_agent() -> Agent {
    Agent::config_builder()
        .https_only(true)
        .proxy(None)
        .max_redirects(0)
        .http_status_as_error(false)
        .timeout_connect(Some(ATTACHMENT_CONNECT_TIMEOUT))
        .timeout_global(Some(ATTACHMENT_DOWNLOAD_TIMEOUT))
        .build()
        .into()
}

pub fn download_attachments(
    state_dir: &Path,
    turn_id: Id,
    attachments: &[AttachmentMeta],
) -> Vec<(
    AttachmentMeta,
    std::result::Result<PathBuf, AttachmentError>,
)> {
    download_attachments_with_agent_factory(
        state_dir,
        turn_id,
        attachments,
        build_attachment_download_agent,
        &ATTACHMENT_RETRY_BACKOFF_MS,
    )
}

fn download_attachments_with_agent_factory<F>(
    state_dir: &Path,
    turn_id: Id,
    attachments: &[AttachmentMeta],
    mut make_agent: F,
    backoff_ms: &[u64],
) -> Vec<(
    AttachmentMeta,
    std::result::Result<PathBuf, AttachmentError>,
)>
where
    F: FnMut() -> Agent,
{
    if attachments.is_empty() {
        return Vec::new();
    }
    let root = state_dir.join("attachments");
    let turn_dir = root.join(format!("turn-{turn_id}"));
    if ensure_private_dir(&turn_dir).is_err() {
        return attachments
            .iter()
            .cloned()
            .map(|a| (a, Err(AttachmentError::IoFailed)))
            .collect();
    }
    let mut agent = make_agent();
    let mut results = Vec::with_capacity(attachments.len());
    let mut used_bytes: u64 = 0;
    let mut any_saved = false;
    for (idx, meta) in attachments.iter().enumerate() {
        if idx >= MAX_ATTACHMENTS {
            results.push((meta.clone(), Err(AttachmentError::CountLimitExceeded)));
            continue;
        }
        if meta.size == 0 {
            results.push((meta.clone(), Err(AttachmentError::EmptyFile)));
            continue;
        }
        if meta.size > MAX_ATTACHMENT_BYTES {
            results.push((meta.clone(), Err(AttachmentError::FileTooLarge)));
            continue;
        }
        if used_bytes.saturating_add(meta.size) > MAX_TOTAL_ATTACHMENT_BYTES {
            results.push((meta.clone(), Err(AttachmentError::TotalBudgetExceeded)));
            continue;
        }
        if !valid_discord_cdn_url(&meta.url) {
            results.push((meta.clone(), Err(AttachmentError::DisallowedUrl)));
            continue;
        }
        let safe_name = sanitize_filename(&meta.filename);
        let dest = turn_dir.join(format!("{idx}-{safe_name}"));
        let remaining_budget = MAX_TOTAL_ATTACHMENT_BYTES.saturating_sub(used_bytes);
        let started = Instant::now();
        let mut last_err = AttachmentError::DownloadFailed;
        let mut last_reason: &'static str = "transport";
        let mut last_status: Option<u16> = None;
        let mut attempts_used: u8 = 0;
        let mut saved_bytes: Option<u64> = None;

        for attempt in 0..=backoff_ms.len() {
            attempts_used = (attempt + 1) as u8;
            if attempt > 0 {
                let _ = fs::remove_file(&dest);
                agent = make_agent();
            }
            let Ok(req) = ureq::http::Request::builder()
                .method("GET")
                .uri(&meta.url)
                .body(())
            else {
                last_err = AttachmentError::RequestBuildFailed;
                last_reason = "request_build";
                break;
            };
            let mut retry_after_owned: Option<String> = None;
            let attempt_res = match agent.run(req) {
                Ok(mut resp) => {
                    let status = resp.status().as_u16();
                    if status != 200 {
                        last_status = Some(status);
                        last_reason = "http_status";
                        retry_after_owned = resp
                            .headers()
                            .get("retry-after")
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_owned);
                        Err((
                            AttachmentError::HttpStatus(status),
                            is_retryable_attachment_http_status(status),
                        ))
                    } else {
                        last_status = Some(200);
                        let mut reader = resp.body_mut().as_reader();
                        match stream_reader_to_private_file(
                            &mut reader,
                            &dest,
                            MAX_ATTACHMENT_BYTES,
                            remaining_budget,
                        ) {
                            Ok(written) => Ok(written),
                            Err(e) => {
                                let retryable = matches!(e, AttachmentError::DownloadFailed);
                                last_reason = if retryable { "stream" } else { "file_error" };
                                Err((e, retryable))
                            }
                        }
                    }
                }
                Err(err) => {
                    last_status = None;
                    last_reason = classify_ureq_error(&err);
                    Err((AttachmentError::DownloadFailed, true))
                }
            };
            match attempt_res {
                Ok(written) => {
                    saved_bytes = Some(written);
                    break;
                }
                Err((err, retryable)) => {
                    last_err = err;
                    if !retryable || attempt >= backoff_ms.len() {
                        break;
                    }
                    let delay = attachment_retry_delay(
                        last_status,
                        retry_after_owned.as_deref(),
                        backoff_ms[attempt],
                    );
                    if !delay.is_zero() {
                        thread::sleep(delay);
                    }
                }
            }
        }

        match saved_bytes {
            Some(written) => {
                used_bytes = used_bytes.saturating_add(written);
                any_saved = true;
                results.push((meta.clone(), Ok(dest)));
            }
            None => {
                let mut log = json!({
                    "attachment_download_failed": true,
                    "turn_id": turn_id.get(),
                    "reason": last_reason,
                    "attempts": attempts_used,
                    "elapsed_ms": started.elapsed().as_millis(),
                    "size_bytes": meta.size,
                    "is_voice": meta.is_voice_message,
                });
                if let Some(code) = last_status {
                    log["status"] = json!(code);
                }
                let _ = crate::daemon::emit(log);
                results.push((meta.clone(), Err(last_err)));
            }
        }
    }
    if !any_saved {
        let _ = fs::remove_dir(&turn_dir);
    }
    prune_old_attachments_with_budget(
        &root,
        KEEP_ATTACHMENT_TURNS,
        MAX_RETAINED_ATTACHMENT_DIR_BYTES,
        any_saved.then_some(turn_id.get()),
    );
    results
}

fn dir_regular_file_bytes(dir: &Path) -> u64 {
    let Ok(entries) = fs::read_dir(dir) else {
        return 0;
    };
    let mut total = 0u64;
    for entry in entries.flatten() {
        let Ok(meta) = fs::symlink_metadata(entry.path()) else {
            continue;
        };
        if meta.file_type().is_file() {
            total = total.saturating_add(meta.len());
        }
    }
    total
}

pub fn prune_old_attachments(root: &Path, keep: usize) {
    prune_old_attachments_with_budget(root, keep, MAX_RETAINED_ATTACHMENT_DIR_BYTES, None);
}

pub fn prune_old_attachments_with_budget(
    root: &Path,
    keep: usize,
    max_total_bytes: u64,
    protected_turn_id: Option<u64>,
) {
    let Ok(entries) = fs::read_dir(root) else {
        return;
    };
    let mut turns: Vec<(u64, PathBuf, u64)> = entries
        .filter_map(std::result::Result::ok)
        .filter_map(|e| {
            let path = e.path();
            let meta = fs::symlink_metadata(&path).ok()?;
            if !meta.file_type().is_dir() {
                return None;
            }
            let name = e.file_name().into_string().ok()?;
            let id_str = name.strip_prefix("turn-")?;
            let id = id_str.parse::<u64>().ok()?;
            let bytes = dir_regular_file_bytes(&path);
            Some((id, path, bytes))
        })
        .collect();
    turns.sort_by_key(|(id, _, _)| *id);
    let mut remaining_count = turns.len();
    let mut remaining_bytes: u64 = turns.iter().map(|(_, _, b)| *b).sum();
    for (id, path, bytes) in turns {
        if remaining_count <= keep && remaining_bytes <= max_total_bytes {
            break;
        }
        if Some(id) == protected_turn_id {
            continue;
        }
        if fs::remove_dir_all(&path).is_ok() {
            remaining_count = remaining_count.saturating_sub(1);
            remaining_bytes = remaining_bytes.saturating_sub(bytes);
        }
    }
}

pub fn format_quote_block(quote: &Value, owner: Id, bot: Id) -> String {
    format_quote_block_named(quote, owner, bot, None)
}

pub fn format_quote_block_named(
    quote: &Value,
    owner: Id,
    bot: Id,
    bot_label: Option<&str>,
) -> String {
    let empty = std::collections::BTreeMap::new();
    format_quote_block_with_delegates(quote, owner, bot, bot_label, &empty)
}

pub fn format_quote_block_with_delegates(
    quote: &Value,
    owner: Id,
    bot: Id,
    bot_label: Option<&str>,
    delegate_labels: &std::collections::BTreeMap<u64, Option<String>>,
) -> String {
    let author_id = quote["author"]["id"].as_str().unwrap_or("");
    let is_bot = quote["author"]["bot"] == true || author_id == bot.to_string();
    let role = if author_id == owner.to_string() {
        "我(用户)".to_owned()
    } else if !is_bot
        && let Ok(uid) = author_id.parse::<u64>()
        && let Some(cfg_lbl) = delegate_labels.get(&uid)
        && let Some(uid_nz) = Id::new(uid)
    {
        let lbl = resolve_delegate_display_label(cfg_lbl.as_deref(), quote, uid_nz);
        format!("{lbl}(协管人)")
    } else if is_bot {
        let from_author = quote["author"]["global_name"]
            .as_str()
            .or_else(|| quote["author"]["username"].as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let name = from_author.or_else(|| {
            (author_id == bot.to_string())
                .then_some(bot_label)
                .flatten()
                .map(str::trim)
                .filter(|s| !s.is_empty())
        });
        match name {
            Some(n) => format!("{n}(助手)"),
            None => "助手".to_owned(),
        }
    } else {
        "其他".to_owned()
    };
    let raw_content = quote["content"].as_str().unwrap_or("");
    let has_rich = quote["embeds"].as_array().is_some_and(|a| !a.is_empty())
        || quote["components"]
            .as_array()
            .is_some_and(|a| !a.is_empty())
        || quote["message_snapshots"]
            .as_array()
            .is_some_and(|a| !a.is_empty());
    let extracted_rich = if raw_content.trim().is_empty()
        || (has_rich && crate::daemon::reaction_hooks::is_mention_only_content(raw_content))
    {
        let extracted =
            crate::daemon::reaction_hooks::extract_discord_message_display_text(quote, 4096);
        (!extracted.is_empty()).then_some(extracted)
    } else {
        None
    };
    let text = extracted_rich.as_deref().unwrap_or(raw_content);
    let truncated = truncate_chars(text, 2000);
    let att_count = quote["attachments"].as_array().map(Vec::len).unwrap_or(0);
    let att_note = if att_count > 0 {
        format!("\n（被引用的消息还包含 {att_count} 个附件）")
    } else {
        String::new()
    };
    let msg_id = quote["id"].as_str().unwrap_or("-");
    format!("[引用消息 | 来自={role} | id={msg_id}]\n{truncated}{att_note}")
}

pub fn attachment_only_failure_notice(
    content: &str,
    downloaded: &[(
        AttachmentMeta,
        std::result::Result<PathBuf, AttachmentError>,
    )],
    locale: crate::i18n::Locale,
) -> Option<String> {
    use crate::i18n::Locale;
    if !content.trim().is_empty()
        || downloaded.is_empty()
        || downloaded.iter().any(|(_, res)| res.is_ok())
    {
        return None;
    }
    let single_mib = MAX_ATTACHMENT_BYTES / (1024 * 1024);
    let total_mib = MAX_TOTAL_ATTACHMENT_BYTES / (1024 * 1024);
    let mut lines = vec![match locale {
        Locale::En => "⚠️ No attachment could be downloaded (this turn was skipped without invoking the model):".to_owned(),
        Locale::ZhCn => "⚠️ 附件均未能下载，已跳过本轮处理（未调用模型）：".to_owned(),
    }];
    let show_limit = 5usize;
    for (meta, res) in downloaded.iter().take(show_limit) {
        if let Err(err) = res {
            lines.push(format!("- `{}`: {}", meta.filename, err.describe(locale)));
        }
    }
    if downloaded.len() > show_limit {
        let extra = downloaded.len() - show_limit;
        lines.push(match locale {
            Locale::En => format!("- …and {extra} more"),
            Locale::ZhCn => format!("- …其余 {extra} 个附件同样失败"),
        });
    }
    let any_limit_error = downloaded.iter().any(|(_, r)| {
        matches!(
            r,
            Err(AttachmentError::CountLimitExceeded
                | AttachmentError::FileTooLarge
                | AttachmentError::TotalBudgetExceeded)
        )
    });
    if any_limit_error {
        lines.push(match locale {
            Locale::En => format!(
                "Limits: up to {MAX_ATTACHMENTS} files, {single_mib} MiB per file, {total_mib} MiB per turn. Please compress or split and resend."
            ),
            Locale::ZhCn => format!(
                "当前上限：单条最多 {MAX_ATTACHMENTS} 个、单文件 {single_mib} MiB、单轮总计 {total_mib} MiB。请压缩或分批重发。"
            ),
        });
    } else {
        lines.push(match locale {
            Locale::En => {
                "A temporary network hiccup prevented downloading the attachment. Please resend it."
                    .to_owned()
            }
            Locale::ZhCn => "网络抖动导致附件下载失败，请直接重发该语音或附件。".to_owned(),
        });
    }
    Some(lines.join("\n"))
}

pub fn build_prompt(
    content: &str,
    quote_block: Option<&str>,
    attachments: &[(
        AttachmentMeta,
        std::result::Result<PathBuf, AttachmentError>,
    )],
) -> String {
    build_prompt_in(content, quote_block, attachments, crate::i18n::Locale::ZhCn)
}

pub fn build_prompt_in(
    content: &str,
    quote_block: Option<&str>,
    attachments: &[(
        AttachmentMeta,
        std::result::Result<PathBuf, AttachmentError>,
    )],
    locale: crate::i18n::Locale,
) -> String {
    let items: Vec<crate::daemon::media::PreprocessedAttachment> = attachments
        .iter()
        .map(|(meta, res)| crate::daemon::media::PreprocessedAttachment {
            meta: meta.clone(),
            download: res.clone(),
            audio: None,
            image: None,
        })
        .collect();
    build_prompt_with_media_in(content, quote_block, &items, locale)
}

pub fn build_prompt_with_media_in(
    content: &str,
    quote_block: Option<&str>,
    media_items: &[crate::daemon::media::PreprocessedAttachment],
    locale: crate::i18n::Locale,
) -> String {
    use crate::daemon::media::AudioPreprocessOutcome;
    use crate::i18n::Locale;
    if quote_block.is_none() && media_items.is_empty() {
        return content.to_owned();
    }
    let mut sections = Vec::new();
    if let Some(q) = quote_block {
        sections.push(q.to_owned());
    }
    let mut any_audio_transcribed = false;
    for item in media_items {
        if let (Ok(path), Some(AudioPreprocessOutcome::Transcribed(t))) =
            (&item.download, &item.audio)
        {
            any_audio_transcribed = true;
            let dur_part = t
                .duration_secs
                .map(|d| format!(" · {d}s"))
                .unwrap_or_default();
            let header = match locale {
                Locale::En => format!(
                    "[VOICE_TRANSCRIPT | {}{} · {}]",
                    item.meta.filename, dur_part, t.model
                ),
                Locale::ZhCn => format!(
                    "[语音转写 | {}{} · {}]",
                    item.meta.filename, dur_part, t.model
                ),
            };
            let hint = match locale {
                Locale::En => format!(
                    "(Handle normal tasks directly from this transcript without re-reading the raw audio file; raw fallback path: {})",
                    path.display()
                ),
                Locale::ZhCn => format!(
                    "（常规任务请直接按上述转写文本处理，无需重读原始音频文件以节省上下文；原始音频兜底路径: {}）",
                    path.display()
                ),
            };
            let trunc_note = if t.truncated {
                match locale {
                    Locale::En => {
                        "\n(Note: transcript reached configured character limit and was truncated.)"
                    }
                    Locale::ZhCn => "\n（提示：转写文本已达长度上限并被截断。）",
                }
            } else {
                ""
            };
            sections.push(format!("{header}\n{}\n{hint}{trunc_note}", t.text));
        }
    }
    if !media_items.is_empty() {
        let mut lines = vec![match locale {
            Locale::En => "[User Attachments]".to_owned(),
            Locale::ZhCn => "[用户附件]".to_owned(),
        }];
        for item in media_items {
            let meta = &item.meta;
            let ct = meta.content_type.as_deref().unwrap_or("unknown");
            let img_suffix = match &item.image {
                Some(info) => {
                    let mut parts = Vec::new();
                    if let Some(d) = info.dimensions {
                        parts.push(format!("{}x{}", d.width, d.height));
                    }
                    if info.heavy {
                        parts.push("[heavy_image]".to_owned());
                    }
                    if parts.is_empty() {
                        String::new()
                    } else {
                        format!(", {}", parts.join(", "))
                    }
                }
                None => String::new(),
            };
            let audio_note = match &item.audio {
                Some(AudioPreprocessOutcome::Failed { reason }) => match locale {
                    Locale::En => format!(
                        " (voice transcription failed: {reason}; raw audio kept as fallback)"
                    ),
                    Locale::ZhCn => {
                        format!(" (语音转写未成功: {reason}，已保留原始音频兜底)")
                    }
                },
                Some(AudioPreprocessOutcome::Skipped { reason })
                    if reason == "exceeds_max_bytes" || reason == "exceeds_max_duration" =>
                {
                    match locale {
                        Locale::En => format!(
                            " (voice transcription skipped: {reason}; raw audio kept as fallback)"
                        ),
                        Locale::ZhCn => {
                            format!(" (已跳过语音转写: {reason}，已保留原始音频兜底)")
                        }
                    }
                }
                _ => String::new(),
            };
            match &item.download {
                Ok(path) => {
                    lines.push(match locale {
                        Locale::En => format!(
                            "- {} ({}, {} bytes{}) -> local path: {}{}",
                            meta.filename,
                            ct,
                            meta.size,
                            img_suffix,
                            path.display(),
                            audio_note
                        ),
                        Locale::ZhCn => format!(
                            "- {} ({}, {} bytes{}) -> 本地路径: {}{}",
                            meta.filename,
                            ct,
                            meta.size,
                            img_suffix,
                            path.display(),
                            audio_note
                        ),
                    });
                }
                Err(err) => {
                    let reason = err.describe(locale);
                    lines.push(match locale {
                        Locale::En => format!(
                            "- {} ({}, {} bytes) -> skipped: {}",
                            meta.filename, ct, meta.size, reason
                        ),
                        Locale::ZhCn => format!(
                            "- {} ({}, {} bytes) -> 未下载: {}",
                            meta.filename, ct, meta.size, reason
                        ),
                    });
                }
            }
        }
        lines.push(match locale {
            Locale::En => "Attachments are saved at the local paths above; inspect or process them according to your available tools and role instructions (mind context size for multiple images or large files).".to_owned(),
            Locale::ZhCn => "附件已保存至上述本地路径；请按自身可用工具与角色规范读取或处理（多图或大文件请注意控制上下文体积）。".to_owned(),
        });
        sections.push(lines.join("\n"));
    }
    let body = if content.trim().is_empty() {
        if any_audio_transcribed {
            match locale {
                Locale::En => "(See the voice transcript above.)",
                Locale::ZhCn => "(见上方语音转写内容)",
            }
        } else {
            match locale {
                Locale::En => "(No accompanying text; see the attachments above.)",
                Locale::ZhCn => "(无附带文字，请查看上述附件)",
            }
        }
    } else {
        content
    };
    let msg_hdr = match locale {
        Locale::En => "[Current Message]",
        Locale::ZhCn => "[当前消息]",
    };
    sections.push(format!("{msg_hdr}\n{body}"));
    sections.join("\n\n")
}

pub fn failure_notice_in(reason: &str, locale: crate::i18n::Locale) -> &'static str {
    match reason {
        "first_timeout" => locale.pick(
            "Timed out waiting for the first step (context may be large or the model is busy). Stopped safely without auto-retry; your message is preserved and you may retry anytime.",
            "首步等待超时（可能是上下文较大或模型繁忙），我已安全停止本轮且未自动重试。原消息已保留，请稍后重试或继续发消息。",
        ),
        "idle_timeout" => locale.pick(
            "No new output or subprocess-tree CPU activity for 10m (likely blocked or waiting for interactive input, e.g. y/n); stopped safely without auto-retry. External tasks may still be running—please verify before retrying.",
            "连续 10 分钟无新输出且子进程树无 CPU 活性增长（疑似阻塞或等待交互输入，如 y/n 确认），已安全停止本轮且未自动重试。外部任务可能仍在运行，请先核对状态。",
        ),
        "idle_timeout_schedule" => locale.pick(
            "Stopped after idle timeout: headless `agy acp` invoked native `schedule`, which keeps the turn open until the timer fires and blocks reply delivery. For delayed or overnight follow-ups, use `batonbird wake add` instead of native `schedule`.",
            "无头会话超时已停止：当前回合调用了原生 `schedule` 定时器，导致 `agy acp` 挂起未结束回合、回复无法发出。跨分钟或隔夜延迟唤醒请改用 `batonbird wake add`（守护进程持久化定时唤醒）。",
        ),
        "rpc_error" => locale.pick(
            "The AI engine returned an RPC error during session initialization or execution (often a transient upstream/network EOF). Stopped safely without replaying side effects; please retry shortly.",
            "AI 引擎在会话握手或调用阶段返回了 RPC 错误（常见于上游接口或代理瞬时 EOF 抖动），已安全停止且未重放有副作用的操作，请稍后重试。",
        ),
        "model_mismatch" => locale.pick(
            "The backend engine reported a different model, effort, or service tier than requested; stopped fail-closed without silently using the wrong model. Check logs (`engine_model_mismatch`) or re-verify `/model`.",
            "后端引擎实际回报的模型、思考强度或服务档位与预期不一致，已安全熔断且未静默放行错误模型。请检查 `engine_model_mismatch` 日志或核对 `/model` 配置。",
        ),
        "kernel_io_hang" => locale.pick(
            "The worker entered an uninterruptible kernel wait (possibly an external volume or driver hang); stopped this turn without auto-retry. Check mount/permissions first.",
            "子进程陷入内核不可中断等待（疑为外置卷或驱动挂起），我已停止本轮且未自动重试。请先检查权限或挂载状态。",
        ),
        "active_wall_limit" => locale.pick(
            "Reached the fixed maximum runtime limit for this operation; stopped safely without auto-retry. Prior external actions were not replayed; please check current state before retrying.",
            "本操作已达固定最大运行总时长上限，我已安全停止且未自动重试。已执行的外部操作不会被自动重放，请先核对当前状态。",
        ),
        "stalled_spin_limit" => locale.pick(
            "Subprocess activity or heartbeats continued for an extended period with no substantive model/tool progress (possible spin loop); stopped safely without auto-retry. Prior external actions were not replayed; please check current state before retrying.",
            "子进程或心跳长时间持续但无实质模型/工具进展（疑为空转循环），我已安全停止本轮且未自动重试。已执行的外部操作不会被自动重放，请先核对当前状态再决定是否继续。",
        ),
        "api_retry_loop" => locale.pick(
            "Upstream AI API timed out or failed repeatedly across consecutive retries; stopped this turn safely without auto-retry. Consider retrying later, running /compact if context is very large, or switching models with /model.",
            "云端 AI 接口连续多次超时或报错重试仍未恢复，我已安全停止本轮且未自动重跑。可稍后重试；若上下文/原图较大，可先分批处理、执行 /compact 或用 /model 切换模型。",
        ),
        "compact_timeout" => locale.pick(
            "Context compaction timed out before Discord's 15-minute limit (session history or high-res images may be too large for one summary pass); stopped safely. Try switching to a lighter model with /model or handing off to a fresh session with a text summary.",
            "上下文压缩超时（会话历史或高清原图过大，单次摘要耗时超出上限），已安全停止。建议临时用 /model 切至轻模型重试，或改用全新纯净会话带纯文字摘要接力。",
        ),
        "exit_timeout" => locale.pick(
            "Received output, but the worker did not exit cleanly; stopped this turn without auto-retry. Please confirm the final state.",
            "已返回部分结果，但进程没有正常结束。我已停止本轮且未自动重试，请核对实际状态。",
        ),
        _ => locale.pick(
            "Could not confirm the execution result. No auto-retry was performed; please check actual progress first.",
            "这次没能确认执行结果。我没有重跑，请先核对实际进度。",
        ),
    }
}

pub fn failure_notice(reason: &str) -> &'static str {
    failure_notice_in(reason, crate::i18n::process_locale())
}

pub fn wire_text(text: &str) -> &str {
    text.trim()
}

pub fn prepare_reply_segments(
    body: &str,
    engine: RenderEngine,
    workspace_root: Option<&Path>,
    home_dir: Option<&Path>,
) -> Result<Vec<String>> {
    let formatted = render_for_discord(
        body,
        &RenderContext {
            engine,
            workspace_root,
            home_dir,
        },
    );
    split_reply_typed(wire_text(&formatted)).map_err(SplitReplyError::as_code)
}

pub fn discord_jump_url(guild: Id, channel: Id, message: Id) -> String {
    format!("https://discord.com/channels/{guild}/{channel}/{message}")
}

pub fn peer_display_label(actor_key: &str, custom_name: Option<&str>) -> String {
    if let Some(name) = custom_name.map(str::trim).filter(|s| !s.is_empty()) {
        return name.to_owned();
    }
    match actor_key {
        "batonbird" => "🐦 接力鸟".to_owned(),
        other => format!("@{other}"),
    }
}

pub fn format_home_collab_header(
    sender_label: &str,
    bridge_url: &str,
    hop_badge: Option<(u32, u32)>,
) -> String {
    let badge = match hop_badge {
        Some((hop, max_hops)) if hop >= 1 => format!(" · 协作 {hop}/{max_hops}"),
        _ => String::new(),
    };
    format!("-# 📥 来自 {sender_label} 协作派单{badge} · [桥接原帖]({bridge_url})")
}

pub fn leading_terminal_prefix(text: &str) -> Option<&'static str> {
    let first = text
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .unwrap_or("");
    if first.starts_with("[完结]") {
        Some("[完结]")
    } else if first.starts_with("[通知]") {
        Some("[通知]")
    } else {
        None
    }
}

fn clean_summary_line(raw: &str) -> String {
    let mut s = raw.trim();
    loop {
        if let Some(rest) = s.strip_prefix('#') {
            s = rest.trim_start();
            continue;
        }
        if let Some(rest) = s
            .strip_prefix("[完结]")
            .or_else(|| s.strip_prefix("[通知]"))
        {
            s = rest.trim_start();
            continue;
        }
        if s.starts_with("<@")
            && let Some(end) = s.find('>')
        {
            s = s[end + 1..].trim_start();
            continue;
        }
        if s.starts_with('@') {
            let cut = s.find(|c: char| c.is_whitespace() || matches!(c, ':' | '：' | ',' | '，'));
            if let Some(idx) = cut {
                s = s[idx..].trim_start_matches(|c: char| {
                    c.is_whitespace() || matches!(c, ':' | '：' | ',' | '，')
                });
                continue;
            }
            return String::new();
        }
        break;
    }
    s.trim_start_matches(['-', '*', '•', ' ']).trim().to_owned()
}

fn looks_like_commit_or_conclusion(line: &str) -> bool {
    let lower = line.to_ascii_lowercase();
    line.contains("提交")
        || line.contains("结论")
        || line.contains("通过")
        || line.contains("已修复")
        || line.contains("已完成")
        || lower.contains("commit")
        || lower.contains("passed")
        || line.contains('`')
}

/// Pure deterministic 0-token summary extractor (1–2 short lines) from a reply body.
pub fn extract_deterministic_summary(body: &str, max_chars: usize) -> String {
    if max_chars == 0 {
        return String::new();
    }
    let mut in_fence = false;
    let mut candidates = Vec::new();
    for raw in body.lines() {
        let trimmed = raw.trim();
        if trimmed.starts_with("```") {
            in_fence = !in_fence;
            continue;
        }
        if in_fence
            || trimmed.is_empty()
            || trimmed.bytes().all(|b| matches!(b, b'-' | b'=' | b'*'))
        {
            continue;
        }
        let cleaned = clean_summary_line(trimmed);
        if !cleaned.is_empty() {
            candidates.push(cleaned);
        }
    }
    if candidates.is_empty() {
        return String::new();
    }
    let mut picked: Vec<String> = Vec::new();
    picked.push(candidates[0].clone());
    if candidates.len() > 1 {
        let second = candidates
            .iter()
            .skip(1)
            .find(|l| looks_like_commit_or_conclusion(l))
            .unwrap_or(&candidates[1]);
        if second != &picked[0] {
            picked.push(second.clone());
        }
    }
    let joined = picked.join("；");
    truncate_chars(&joined, max_chars)
}

fn clip_chars_inclusive(text: &str, max_chars: usize) -> String {
    if max_chars == 0 {
        return String::new();
    }
    if text.chars().count() <= max_chars {
        return text.to_owned();
    }
    let keep = max_chars.saturating_sub(1);
    let mut out: String = text.chars().take(keep).collect();
    out.push('…');
    out
}

/// Format a single-segment bridge handshake receipt guaranteed to be
/// `<= MAX_BRIDGE_RECEIPT_CHARS` (380) characters.
/// - Budget handoffs carry `<@target_bot>`.
/// - `[完结]` carries `<@initiator_bot>` for one-way terminal wakeup (while
///   the caller closes the chain to forbid further auto-looping).
/// - `[通知]`, cap/brake, and generic failure receipts strip `<@bot>`.
#[allow(clippy::too_many_arguments)]
pub fn format_bridge_receipt(
    home_channel: Id,
    jump_url: Option<&str>,
    target_peer: Option<&ActorRef>,
    directive: &OutboundDirective,
    hop_badge: Option<(u32, u32)>,
    terminal_prefix: Option<&str>,
    summary: &str,
    failure_reason: Option<&str>,
    initiator_bot: Option<u64>,
) -> String {
    let link = match jump_url {
        Some(url) if !url.is_empty() => format!("：[直达详情]({url})"),
        _ => String::new(),
    };
    let clean_summary = summary.trim().replace(['\r', '\n'], " ");
    let badge = match hop_badge {
        Some((hop, max_hops)) if hop >= 1 => format!("[回执 {hop}/{max_hops}]"),
        _ => "[回执 发起]".to_owned(),
    };

    let (head, tail) = if let Some(reason) = failure_reason {
        let base = format!("[失败回执] 执行异常（{reason}），详情已输出至 <#{home_channel}>{link}");
        return clip_chars_inclusive(&base, MAX_BRIDGE_RECEIPT_CHARS);
    } else if let Some(bot_id) = directive.mention_bot.filter(|id| *id != 0)
        && (target_peer.is_some() || terminal_prefix.is_none())
    {
        (
            format!("<@{bot_id}> {badge} 已完成并输出至 <#{home_channel}>{link}"),
            None,
        )
    } else if directive.cap_reached {
        let notice = directive.append_notice.unwrap_or(CAP_REACHED_NOTICE);
        (
            format!("{badge} 已完成并输出至 <#{home_channel}>{link}"),
            Some(notice.to_owned()),
        )
    } else if terminal_prefix == Some("[完结]") {
        let mention = match initiator_bot.filter(|id| *id != 0) {
            Some(bot_id) => format!("<@{bot_id}> "),
            None => String::new(),
        };
        (
            format!("{mention}[完结] 已完成并输出至 <#{home_channel}>{link}"),
            None,
        )
    } else {
        let prefix = terminal_prefix.unwrap_or("[回执]");
        (
            format!("{prefix} 已完成并输出至 <#{home_channel}>{link}"),
            None,
        )
    };

    let tail_len = tail.as_ref().map(|t| 1 + t.chars().count()).unwrap_or(0);
    let head_len = head.chars().count();
    let max_body = MAX_BRIDGE_RECEIPT_CHARS.saturating_sub(head_len + tail_len);

    let mut out = head;
    if !clean_summary.is_empty() && max_body > 6 {
        let label = "\n摘要：";
        let budget = max_body.saturating_sub(label.chars().count());
        if budget > 0 {
            out.push_str(label);
            out.push_str(&clip_chars_inclusive(&clean_summary, budget));
        }
    }
    if let Some(t) = tail {
        out.push('\n');
        out.push_str(&t);
    }
    clip_chars_inclusive(&out, MAX_BRIDGE_RECEIPT_CHARS)
}

/// Format a structured human-escalation notice (`<= 380` chars) waking the
/// initiator bot/owner with reason, home jump URL, latest progress, and resume hint.
pub fn format_escalation_notice(
    initiator_bot: Option<u64>,
    reason: &EscalationReason,
    home_channel: Id,
    jump_url: Option<&str>,
    last_progress: &str,
) -> String {
    format_escalation_notice_in(
        initiator_bot,
        reason,
        home_channel,
        jump_url,
        last_progress,
        crate::i18n::Locale::ZhCn,
    )
}

pub fn format_escalation_notice_in(
    initiator_bot: Option<u64>,
    reason: &EscalationReason,
    home_channel: Id,
    jump_url: Option<&str>,
    last_progress: &str,
    locale: crate::i18n::Locale,
) -> String {
    let mention = match initiator_bot.filter(|id| *id != 0) {
        Some(bot_id) => format!("<@{bot_id}> "),
        None => String::new(),
    };
    let link = match jump_url {
        Some(url) if !url.is_empty() => match locale {
            crate::i18n::Locale::En => format!(": [Jump]({url})"),
            crate::i18n::Locale::ZhCn => format!("：[直达详情]({url})"),
        },
        _ => String::new(),
    };
    let head = match locale {
        crate::i18n::Locale::En => format!(
            "{mention}[Escalated] Reason: {} · Channel: <#{home_channel}>{link}",
            reason.summary_zh()
        ),
        crate::i18n::Locale::ZhCn => format!(
            "{mention}[升级人工] 原因：{} · 详情：<#{home_channel}>{link}",
            reason.summary_zh()
        ),
    };
    let tail = locale.pick(
        "Owner: reply \"continue\" (+10 turns) or \"🟥\" to close.",
        "Owner 回复「继续」放行 +10 轮，回复「🟥」彻底关闭。",
    );
    let clean_progress = last_progress.trim().replace(['\r', '\n'], " ");
    let tail_len = 1 + tail.chars().count();
    let max_body = MAX_BRIDGE_RECEIPT_CHARS.saturating_sub(head.chars().count() + tail_len);
    let mut out = head;
    if !clean_progress.is_empty() && max_body > 8 {
        let label = locale.pick("\nLast progress: ", "\n最后进展：");
        let budget = max_body.saturating_sub(label.chars().count());
        if budget > 0 {
            out.push_str(label);
            out.push_str(&clip_chars_inclusive(&clean_progress, budget));
        }
    }
    out.push('\n');
    out.push_str(tail);
    clip_chars_inclusive(&out, MAX_BRIDGE_RECEIPT_CHARS)
}

/// Format an immediate event-driven failure wakeup notice (`<= 380` chars) for
/// the initiator bot on subprocess timeout/crash/non-zero exit.
pub fn format_failure_wakeup_notice(
    initiator_bot: Option<u64>,
    reason: &str,
    home_channel: Id,
    jump_url: Option<&str>,
    escalated: bool,
) -> String {
    let mention = match initiator_bot.filter(|id| *id != 0) {
        Some(bot_id) => format!("<@{bot_id}> "),
        None => String::new(),
    };
    let link = match jump_url {
        Some(url) if !url.is_empty() => format!("：[直达详情]({url})"),
        _ => String::new(),
    };
    let (tag, tail) = if escalated {
        (
            "[失败升级]",
            "已冻结链路，Owner 回复「继续」放行 +10 轮或「🟥」关闭。",
        )
    } else {
        ("[失败通知]", "未自动重试，请核对进展。")
    };
    let text = format!(
        "{mention}{tag} 执行异常（{reason}），详情已输出至 <#{home_channel}>{link}\n{tail}"
    );
    clip_chars_inclusive(&text, MAX_BRIDGE_RECEIPT_CHARS)
}

pub const AGY_MODELS: &[&str] = &[MODEL, PLANNER];
const BLOCKED_SKILL_ENV: &str = "BATONBIRD_AGY_BLOCKED_SKILL_DIR";

/// Build a launch command honoring optional macOS `BATONBIRD_AGY_BLOCKED_SKILL_DIR`
/// single-directory denial.
pub fn build_sandboxed_command(executable: &Path, standalone: bool) -> Result<Command> {
    let blocked: Option<OsString> = standalone
        .then(|| std::env::var_os(BLOCKED_SKILL_ENV))
        .flatten();
    let Some(dir) = blocked else {
        return Ok(Command::new(executable));
    };
    let raw = dir.to_str().ok_or("skill_dir")?;
    let path = Path::new(raw);
    if !cfg!(target_os = "macos")
        || !path.is_absolute()
        || !path.parent().is_some_and(|p| p.ends_with("skills"))
        || raw.len() > 1024
        || raw.chars().any(char::is_control)
        || raw.split('/').skip(1).any(|s| matches!(s, "" | "." | ".."))
    {
        return Err("skill_dir");
    }
    let mut cmd = Command::new("/usr/bin/sandbox-exec");
    cmd.arg("-D")
        .arg(format!("SKILL_DIR={raw}"))
        .arg("-p")
        .arg(r#"(version 1)(allow default)(deny file-read-data (literal (param "SKILL_DIR")))"#)
        .arg(executable);
    Ok(cmd)
}

/// Read an optional UTF-8 system-prompt file to prepend to each turn's prompt.
pub fn load_system_prompt_prefix(path: Option<&Path>) -> Result<Option<String>> {
    let Some(path) = path else {
        return Ok(None);
    };
    let raw = fs::read_to_string(path).map_err(|_| "system_prompt_missing")?;
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        Ok(None)
    } else {
        Ok(Some(trimmed.to_owned()))
    }
}

/// Parameters for executing a single headless AGY CLI turn under
/// `process_watch` + `ProcessTreeLiveness`.
#[derive(Clone, Debug)]
pub struct AgyTurnSpec<'a> {
    pub guild: Id,
    pub owner: Id,
    pub bot: Id,
    pub channel: Id,
    pub profile: Id,
    pub worker: Id,
    pub conversation: &'a str,
    pub models: &'a [String],
    pub executable: &'a Path,
    pub cwd: &'a Path,
    pub state_dir: &'a Path,
    pub add_dirs: &'a [PathBuf],
    pub system_prompt_file: Option<&'a Path>,
    pub sandbox: bool,
    pub model_override: Option<&'a str>,
    pub planner_override: Option<&'a str>,
    pub effort_override: Option<&'a str>,
    pub dynamic_models: &'a [String],
}

fn has_effort_suffix(id: &str) -> bool {
    for suffix in ["none", "low", "medium", "high", "xhigh", "max"] {
        if id
            .strip_suffix(suffix)
            .is_some_and(|rest| rest.ends_with('-') && rest.len() > 1)
        {
            return true;
        }
    }
    false
}

fn prepare_agy_plan<'a>(spec: &AgyTurnSpec<'a>) -> Result<(NeonRoot<'a>, RootRoute<'a>, Root)> {
    let grant = Grant {
        owner: spec.owner.get(),
        guild: spec.guild.get(),
        parent: spec.bot.get(),
        channel: spec.channel.get(),
        engine: Engine::Antigravity,
        worker: spec.worker.get(),
        version: spec.profile.get(),
    };
    let route = RootRoute {
        grant,
        profile: spec.profile.get(),
        conversation: spec.conversation,
    };
    let has_override = spec.model_override.is_some()
        || spec.planner_override.is_some()
        || spec.effort_override.is_some();
    if !has_override {
        let root = Root {
            grant: Some(grant),
            enabled: true,
            unique: true,
            owner_only: true,
            inherits_threads: true,
            isolated: true,
            worker_enabled: AGY_MODELS
                .iter()
                .all(|m| spec.models.iter().any(|v| v == m)),
        };
        let plan = NeonRoot::prepare(route, root, AGY_MODELS, AGY_MODELS).ok_or("policy")?;
        return Ok((plan, route, root));
    }
    let mut allowed: Vec<&str> = AGY_ALLOWED_MODELS.to_vec();
    for m in spec.models.iter().chain(spec.dynamic_models.iter()) {
        let s = m.as_str();
        if !s.is_empty()
            && !s.starts_with('-')
            && !s.chars().any(char::is_control)
            && !allowed.contains(&s)
        {
            allowed.push(s);
        }
    }
    let selected_model = match spec.model_override {
        Some(raw) => resolve_agy_model_alias(raw).unwrap_or(raw),
        None => MODEL,
    };
    let is_orch = is_agy_orchestrator(selected_model);
    let selected_planner = if is_orch {
        spec.planner_override
            .or_else(|| default_planner_for_agy_model(selected_model))
    } else {
        None
    };
    // Suffixed normal models and orchestrators encode effort via model ID or planner;
    // never append a redundant `--effort` flag for them.
    let cli_effort = if is_orch || has_effort_suffix(selected_model) {
        None
    } else {
        spec.effort_override.filter(|e| is_valid_effort(e))
    };
    let root = Root {
        grant: Some(grant),
        enabled: true,
        unique: true,
        owner_only: true,
        inherits_threads: true,
        isolated: true,
        worker_enabled: allowed.contains(&selected_model),
    };
    let plan = NeonRoot::prepare_selected(
        route,
        root,
        selected_model,
        selected_planner,
        cli_effort,
        &allowed,
        &allowed,
    )
    .ok_or("policy")?;
    Ok((plan, route, root))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedAgySelection {
    pub model: String,
    pub planner: Option<String>,
    pub effort: Option<String>,
}

/// Validate `NeonRoot` route/models/credits policy and return the resolved
/// model, optional orchestrator planner, and optional CLI effort for ACP.
pub fn resolve_agy_acp_selection(spec: &AgyTurnSpec<'_>) -> Result<ResolvedAgySelection> {
    let (plan, route, root) = prepare_agy_plan(spec)?;
    // Reuse `start_argv` to enforce `useG1Credits: false` and orchestrator planner invariants.
    plan.start_argv(root, route).ok_or("policy")?;
    let model = plan.expected_model().to_owned();
    let is_orch = is_agy_orchestrator(&model);
    let planner = if is_orch {
        spec.planner_override
            .or_else(|| default_planner_for_agy_model(&model))
            .map(str::to_owned)
    } else {
        None
    };
    let effort = if is_orch || has_effort_suffix(&model) {
        None
    } else {
        spec.effort_override
            .filter(|e| is_valid_effort(e))
            .map(str::to_owned)
    };
    Ok(ResolvedAgySelection {
        model,
        planner,
        effort,
    })
}

/// Validate `NeonRoot` route/models and assemble the full headless AGY CLI argv.
pub fn build_agy_resume_args<'a>(
    spec: &AgyTurnSpec<'a>,
) -> Result<(Vec<String>, RootRoute<'a>, Root)> {
    build_agy_args_with_mode(spec, false)
}

/// Same as `build_agy_resume_args`, omitting `--conversation` when `fresh == true`.
pub fn build_agy_args_with_mode<'a>(
    spec: &AgyTurnSpec<'a>,
    fresh: bool,
) -> Result<(Vec<String>, RootRoute<'a>, Root)> {
    let (plan, route, root) = prepare_agy_plan(spec)?;
    let mut args = if fresh {
        plan.start_argv(root, route)
    } else {
        plan.resume_argv(root, route)
    }
    .ok_or("policy")?;
    for dir in spec.add_dirs {
        args.push("--add-dir".to_owned());
        args.push(dir.to_string_lossy().into_owned());
    }
    let sandbox_flag = if spec.sandbox {
        "--sandbox"
    } else {
        "--sandbox=false"
    };
    for flag in [
        "--input-format",
        "stream-json",
        "--no-server",
        "--mode",
        "auto",
        "--disable-slash-commands",
        sandbox_flag,
        "--dangerously-skip-permissions",
    ] {
        args.push(flag.to_owned());
    }
    Ok((args, route, root))
}

/// Execute one headless AGY turn with optional `system_prompt_file`, `add_dirs`,
/// `LiveTraceCard` event forwarding, and `ProcessTreeLiveness` renewal.
pub fn run_agy_turn(
    spec: &AgyTurnSpec<'_>,
    msg_id: Id,
    prompt: &str,
    progress_tx: Option<mpsc::SyncSender<LiveEvent>>,
    running: &dyn Fn() -> bool,
    on_first_step: impl FnMut(),
) -> Result<String> {
    run_agy_turn_with_session(
        spec,
        msg_id,
        prompt,
        false,
        progress_tx,
        running,
        on_first_step,
    )
    .map(|(text, _)| text)
}

/// Execute one headless AGY turn, optionally starting a fresh isolated
/// conversation (`fresh == true`) and returning `(reply_text, conversation_id)`.
#[allow(clippy::too_many_arguments)]
pub fn run_agy_turn_with_session(
    spec: &AgyTurnSpec<'_>,
    msg_id: Id,
    prompt: &str,
    fresh: bool,
    progress_tx: Option<mpsc::SyncSender<LiveEvent>>,
    running: &dyn Fn() -> bool,
    on_first_step: impl FnMut(),
) -> Result<(String, String)> {
    run_agy_turn_with_session_ext(
        spec,
        msg_id,
        prompt,
        fresh,
        progress_tx,
        running,
        on_first_step,
        false,
    )
}

/// Same as `run_agy_turn_with_session`, allowing opt-in empty responses
/// (used exclusively for native `/compact` commands whose server reply is empty).
#[allow(clippy::too_many_arguments)]
pub fn run_agy_turn_with_session_ext(
    spec: &AgyTurnSpec<'_>,
    msg_id: Id,
    prompt: &str,
    fresh: bool,
    progress_tx: Option<mpsc::SyncSender<LiveEvent>>,
    running: &dyn Fn() -> bool,
    mut on_first_step: impl FnMut(),
    allow_empty_response: bool,
) -> Result<(String, String)> {
    let (args, route, root) = build_agy_args_with_mode(spec, fresh)?;
    let full_prompt = match load_system_prompt_prefix(spec.system_prompt_file)? {
        Some(prefix) => format!("{prefix}\n\n{prompt}"),
        None => prompt.to_owned(),
    };
    let mut cmd = build_sandboxed_command(spec.executable, true)?;
    cmd.current_dir(spec.cwd);
    crate::platform::process::apply_clean_subprocess_env(&mut cmd, Some(spec.state_dir), &[], &[]);
    cmd.args(args);
    if !running() {
        return Err("inactive");
    }
    let mut payload = json!({"event":"user","message":{"content":full_prompt}}).to_string();
    payload.push('\n');
    let on_alive = |cmd_name: &str, renewed: bool| {
        if let Some(tx) = &progress_tx {
            let _ = tx.try_send(LiveEvent::SubprocessAlive {
                cmd: cmd_name.to_owned(),
                renewed,
            });
        }
    };
    let clock = watch::Watch::with_liveness(
        watch::LIVE,
        LivenessPolicy::default(),
        Some(&on_alive),
        running,
    );
    let mut first_step = true;
    let (plan, _, _) = prepare_agy_plan(spec).map_err(|_| "profile")?;
    let target = if fresh {
        Target::Start(&plan, root, route)
    } else {
        Target::Resume(&plan, root, route)
    };
    let mut captured_conv = spec.conversation.to_owned();
    if let Some(tx) = &progress_tx {
        let _ = tx.try_send(LiveEvent::ModelInfo {
            model: plan.expected_model().to_owned(),
        });
    }
    let answer = watch::execute(&mut cmd, payload.as_bytes(), &clock, |output| {
        let completed = stream::normalize_observed_with_empty(
            BufReader::new(output),
            msg_id.get(),
            target,
            |_| Ok(()),
            |event| {
                let observed = clock.observe(event.clone());
                match event {
                    stream::Observation::Focus(focus) => {
                        if let Some(tx) = &progress_tx {
                            let _ = tx.try_send(LiveEvent::FocusUpdate { focus });
                        }
                    }
                    stream::Observation::Steps(steps) => {
                        if let Some(tx) = &progress_tx {
                            let _ = tx.try_send(LiveEvent::StepsUpdate { steps });
                        }
                    }
                    stream::Observation::Step {
                        kind,
                        index,
                        detail,
                        status,
                        ..
                    } => {
                        if observed && first_step {
                            first_step = false;
                            on_first_step();
                        }
                        if let Some(tx) = &progress_tx
                            && !matches!(
                                kind,
                                "user_input"
                                    | "system_message"
                                    | "ping"
                                    | "heartbeat"
                                    | "keepalive"
                            )
                        {
                            if let Some(st) = status {
                                let lower = st.to_ascii_lowercase();
                                if lower.contains("done")
                                    || lower.contains("complete")
                                    || lower.contains("success")
                                {
                                    let _ = tx.try_send(LiveEvent::StepDone {
                                        step_index: index,
                                        ok: true,
                                    });
                                    return;
                                } else if lower.contains("fail") || lower.contains("error") {
                                    let _ = tx.try_send(LiveEvent::StepDone {
                                        step_index: index,
                                        ok: false,
                                    });
                                    return;
                                }
                            }
                            let _ = tx.try_send(LiveEvent::StepStart {
                                step_index: index,
                                kind: kind.to_owned(),
                                detail,
                            });
                        }
                    }
                    stream::Observation::Finished => {}
                }
            },
            allow_empty_response,
        )
        .map_err(|_| "stream")?;
        let text = completed["result"]["text"]
            .as_str()
            .map(str::to_owned)
            .ok_or("empty")?;
        if let Some(cid) = completed["result"]["conversation_id"].as_str()
            && !cid.is_empty()
        {
            captured_conv = cid.to_owned();
        }
        Ok(text)
    });
    if let Err(reason) = &answer {
        let _ = writeln!(
            io::stderr().lock(),
            "{}",
            json!({"worker_failure":reason,"id":msg_id,"diagnostic":clock.diagnostic()})
        );
    }
    answer.map(|text| (text, captured_conv))
}

#[allow(clippy::too_many_arguments)]
fn reposition_trace_card_on_steer(
    api: &DiscordPreview,
    channel: Id,
    original: Id,
    old_card: Id,
    v2: &Value,
    actor_key: &str,
    runtime_kind: crate::daemon::trace_observer::TraceRuntimeKind,
    header_note: Option<&str>,
) -> Option<Id> {
    let deleted = api.delete_message(channel, old_card);
    match api.trace_repost_v2_silent(channel, original, v2) {
        Some(new_id) => {
            crate::daemon::trace_observer::unregister_global_trace(old_card.get());
            crate::daemon::trace_observer::register_global_trace(
                crate::daemon::trace_observer::ActiveTraceEntry {
                    channel_id: channel.get(),
                    card_msg_id: new_id.get(),
                    actor_key: actor_key.to_owned(),
                    runtime_kind,
                    started_epoch: now_epoch_secs(),
                    is_v2: true,
                    header_note: header_note.map(str::to_owned),
                },
            );
            Some(new_id)
        }
        None if deleted => {
            crate::daemon::trace_observer::unregister_global_trace(old_card.get());
            None
        }
        None => Some(old_card),
    }
}

pub type ProgressFinishOutcome = (Id, String, Option<String>);
pub type ProgressFinishV2Outcome = (Id, String, Option<String>, Option<Value>);

pub struct ProgressHandle {
    done: Arc<AtomicBool>,
    succeeded: Arc<AtomicBool>,
    failure_reason: Arc<std::sync::Mutex<Option<String>>>,
    tx: Option<mpsc::SyncSender<LiveEvent>>,
    thread: Option<thread::JoinHandle<Option<ProgressFinishV2Outcome>>>,
}

impl ProgressHandle {
    pub fn start(
        api: Arc<DiscordPreview>,
        channel: Id,
        original: Id,
        workspace_root: Option<PathBuf>,
    ) -> Self {
        Self::start_inner(api, channel, original, workspace_root, None, false, None)
    }

    pub fn start_with_stop(
        api: Arc<DiscordPreview>,
        channel: Id,
        original: Id,
        workspace_root: Option<PathBuf>,
        stop_lane_key: Option<String>,
    ) -> Self {
        Self::start_inner(
            api,
            channel,
            original,
            workspace_root,
            None,
            false,
            stop_lane_key,
        )
    }

    /// Start a live trace card as a standalone silent message in the home
    /// channel for a bridge-originated turn, prefixed with `header_note`.
    pub fn start_standalone(
        api: Arc<DiscordPreview>,
        channel: Id,
        original: Id,
        workspace_root: Option<PathBuf>,
        header_note: Option<String>,
    ) -> Self {
        Self::start_inner(
            api,
            channel,
            original,
            workspace_root,
            header_note,
            true,
            None,
        )
    }

    pub fn start_standalone_with_stop(
        api: Arc<DiscordPreview>,
        channel: Id,
        original: Id,
        workspace_root: Option<PathBuf>,
        header_note: Option<String>,
        stop_lane_key: Option<String>,
    ) -> Self {
        Self::start_inner(
            api,
            channel,
            original,
            workspace_root,
            header_note,
            true,
            stop_lane_key,
        )
    }

    fn start_inner(
        api: Arc<DiscordPreview>,
        channel: Id,
        original: Id,
        workspace_root: Option<PathBuf>,
        header_note: Option<String>,
        standalone: bool,
        stop_lane_key: Option<String>,
    ) -> Self {
        let done = Arc::new(AtomicBool::new(false));
        let done_bg = Arc::clone(&done);
        let succeeded = Arc::new(AtomicBool::new(false));
        let succeeded_bg = Arc::clone(&succeeded);
        let failure_reason = Arc::new(std::sync::Mutex::new(None));
        let failure_reason_bg = Arc::clone(&failure_reason);
        let trace_actor_key = stop_lane_key.clone().unwrap_or_else(|| channel.to_string());
        let stop_rows: Vec<Value> = stop_lane_key
            .and_then(|lk| {
                build_stop_button_components(&lk, original.get())
                    .as_array()
                    .cloned()
            })
            .unwrap_or_default();
        let (tx, rx) = mpsc::sync_channel::<LiveEvent>(32);
        let handle = thread::spawn(move || {
            let started = Instant::now();
            let mut last_typing = Instant::now();
            let _ = api.trigger_typing(channel);
            let mut trace = LiveTraceCard::new(workspace_root)
                .with_locale(crate::i18n::process_locale())
                .with_header_note(header_note);
            let mut card: Option<Id> = None;
            let mut last_rendered: Option<Value> = None;
            let mut last_patch = Instant::now();
            let runtime_kind = if trace_actor_key.starts_with("clone-") {
                crate::daemon::trace_observer::TraceRuntimeKind::Clone
            } else {
                crate::daemon::trace_observer::TraceRuntimeKind::Headless
            };
            while !done_bg.load(Ordering::Acquire) {
                let mut steer_repost_needed = false;
                match rx.recv_timeout(Duration::from_millis(250)) {
                    Ok(ev) => {
                        let now = Instant::now();
                        if matches!(ev, LiveEvent::SteerInjected { .. }) {
                            steer_repost_needed = true;
                        }
                        trace.apply(ev, now);
                        while let Ok(more) = rx.try_recv() {
                            if matches!(more, LiveEvent::SteerInjected { .. }) {
                                steer_repost_needed = true;
                            }
                            trace.apply(more, now);
                        }
                    }
                    Err(mpsc::RecvTimeoutError::Timeout) => {}
                    Err(mpsc::RecvTimeoutError::Disconnected) => break,
                }
                if done_bg.load(Ordering::Acquire) {
                    break;
                }
                let now = Instant::now();
                if now.duration_since(last_typing) >= TYPING_INTERVAL {
                    let _ = api.trigger_typing(channel);
                    last_typing = now;
                }
                if steer_repost_needed && let Some(old_id) = card {
                    let v2 = trace.render_running_v2(now, &stop_rows);
                    let next_card = reposition_trace_card_on_steer(
                        &api,
                        channel,
                        original,
                        old_id,
                        &v2,
                        &trace_actor_key,
                        runtime_kind,
                        trace.header_note(),
                    );
                    if next_card != Some(old_id) {
                        card = next_card;
                        last_rendered = card.is_some().then_some(v2);
                        trace.mark_clean();
                        last_patch = now;
                    }
                } else if card.is_none()
                    && (steer_repost_needed || now.duration_since(started) >= PROGRESS_CARD_DELAY)
                {
                    let v2 = trace.render_running_v2(now, &stop_rows);
                    let posted = if standalone {
                        api.trace_post_standalone_v2_with_components(channel, original, &v2)
                    } else {
                        api.trace_post_v2_with_components(channel, original, &v2)
                    };
                    if let Some(id) = posted {
                        crate::daemon::trace_observer::register_global_trace(
                            crate::daemon::trace_observer::ActiveTraceEntry {
                                channel_id: channel.get(),
                                card_msg_id: id.get(),
                                actor_key: trace_actor_key.clone(),
                                runtime_kind,
                                started_epoch: now_epoch_secs(),
                                is_v2: true,
                                header_note: trace.header_note().map(str::to_owned),
                            },
                        );
                        card = Some(id);
                        last_rendered = Some(v2);
                        trace.mark_clean();
                        last_patch = now;
                    }
                } else if let Some(id) = card
                    && now.duration_since(last_patch) >= PROGRESS_PATCH_INTERVAL
                {
                    let v2 = trace.render_running_v2(now, &stop_rows);
                    let changed = last_rendered.as_ref().is_none_or(|prev| prev != &v2);
                    if (trace.is_dirty() || changed)
                        && api.trace_patch_v2(channel, original, id, &v2)
                    {
                        last_rendered = Some(v2);
                        trace.mark_clean();
                        last_patch = now;
                    }
                }
            }
            while let Ok(more) = rx.try_recv() {
                trace.apply(more, Instant::now());
            }
            let now = Instant::now();
            let ok = succeeded_bg.load(Ordering::Acquire);
            let ended_epoch = now_epoch_secs();
            let reason = failure_reason_bg.lock().ok().and_then(|g| g.clone());
            let summary = if ok {
                trace.render_final_summary(ended_epoch, now, true)
            } else {
                trace.render_failure_summary(ended_epoch, now, reason.as_deref())
            };
            let silent_receipt = ok
                .then(|| trace.render_silent_completed_summary(now))
                .flatten();
            let failure_v2 =
                (!ok).then(|| trace.render_failure_v2_card(ended_epoch, now, reason.as_deref()));
            card.map(|id| (id, summary, silent_receipt, failure_v2))
        });
        Self {
            done,
            succeeded,
            failure_reason,
            tx: Some(tx),
            thread: Some(handle),
        }
    }

    pub fn sender(&self) -> Option<mpsc::SyncSender<LiveEvent>> {
        self.tx.clone()
    }

    pub fn finish(self, succeeded: bool) -> Option<(Id, String)> {
        self.finish_with_receipt(succeeded)
            .map(|(id, summary, _)| (id, summary))
    }

    pub fn finish_err(self, failure_reason: Option<&str>) -> Option<(Id, String)> {
        self.finish_with_outcome(failure_reason)
            .map(|(id, summary, _)| (id, summary))
    }

    pub fn finish_with_outcome(
        self,
        failure_reason: Option<&str>,
    ) -> Option<ProgressFinishOutcome> {
        self.finish_with_v2_outcome(failure_reason)
            .map(|(id, summary, receipt, _)| (id, summary, receipt))
    }

    pub fn finish_with_v2_outcome(
        mut self,
        failure_reason: Option<&str>,
    ) -> Option<ProgressFinishV2Outcome> {
        if let Some(reason) = failure_reason
            && let Ok(mut guard) = self.failure_reason.lock()
        {
            *guard = Some(reason.to_owned());
        }
        self.succeeded
            .store(failure_reason.is_none(), Ordering::Release);
        self.done.store(true, Ordering::Release);
        drop(self.tx.take());
        self.thread.take().and_then(|h| h.join().ok().flatten())
    }

    pub fn finish_with_receipt(mut self, succeeded: bool) -> Option<(Id, String, Option<String>)> {
        self.succeeded.store(succeeded, Ordering::Release);
        self.done.store(true, Ordering::Release);
        drop(self.tx.take());
        self.thread
            .take()
            .and_then(|h| h.join().ok().flatten())
            .map(|(id, summary, receipt, _)| (id, summary, receipt))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extract_deterministic_summary_skips_fences_and_picks_conclusion() {
        let body = "\
@lead-main
# 结果汇报
```rust
let ignored = 1;
```
---
已完成提交 `fb275ad` 并通过 317/317 单测。
更多细节见下文。
";
        let summary = extract_deterministic_summary(body, 120);
        assert!(summary.contains("结果汇报"));
        assert!(summary.contains("fb275ad"));
        assert!(!summary.contains("ignored"));
        assert!(!summary.contains("@lead-main"));
        assert_eq!(leading_terminal_prefix("[完结] 全部收口"), Some("[完结]"));
        assert_eq!(leading_terminal_prefix("[通知] 同步状态"), Some("[通知]"));
        assert_eq!(leading_terminal_prefix("@lead-main 继续"), None);
    }

    #[test]
    fn format_bridge_receipt_respects_380_char_cap_and_strips_mentions_on_cap_terminal_failure() {
        let home = Id::new(12).unwrap();
        let url = "https://discord.com/channels/8/12/34";
        let peer = ActorRef {
            kind: ActorKind::Root,
            actor_key: "lead-main".to_owned(),
            transport_bot_id: 77,
            parent_actor: None,
            trust_domain: "personal".to_owned(),
        };
        let long_summary = "摘".repeat(500);

        // Handoff within budget.
        let dir_ok = OutboundDirective {
            mention_bot: Some(77),
            silent: true,
            cap_reached: false,
            append_notice: None,
        };
        let r_ok = format_bridge_receipt(
            home,
            Some(url),
            Some(&peer),
            &dir_ok,
            Some((1, 3)),
            None,
            &long_summary,
            None,
            Some(77),
        );
        assert!(r_ok.starts_with("<@77> [回执 1/3] 已完成并输出至 <#12>：[直达详情]("));
        assert!(r_ok.chars().count() <= MAX_BRIDGE_RECEIPT_CHARS);

        // Cap reached strips <@77> and preserves full CAP_REACHED_NOTICE within 380 chars.
        let dir_cap = OutboundDirective {
            mention_bot: None,
            silent: false,
            cap_reached: true,
            append_notice: Some(CAP_REACHED_NOTICE),
        };
        let r_cap = format_bridge_receipt(
            home,
            Some(url),
            Some(&peer),
            &dir_cap,
            Some((3, 3)),
            None,
            &long_summary,
            None,
            Some(77),
        );
        assert!(!r_cap.contains("<@77>"));
        assert!(r_cap.ends_with(CAP_REACHED_NOTICE));
        assert!(r_cap.chars().count() <= MAX_BRIDGE_RECEIPT_CHARS);

        // Terminal [完结] preserves <@77> for one-way initiator wakeup.
        let dir_term = OutboundDirective {
            mention_bot: None,
            silent: false,
            cap_reached: false,
            append_notice: None,
        };
        let r_term = format_bridge_receipt(
            home,
            Some(url),
            None,
            &dir_term,
            Some((2, 3)),
            Some("[完结]"),
            "已验收通过",
            None,
            Some(77),
        );
        assert!(r_term.starts_with("<@77> [完结] 已完成并输出至 <#12>"));

        // Informational [通知] has no <@77>.
        let r_notify = format_bridge_receipt(
            home,
            Some(url),
            None,
            &dir_term,
            Some((2, 3)),
            Some("[通知]"),
            "仅同步",
            None,
            Some(77),
        );
        assert!(r_notify.starts_with("[通知] 已完成并输出至 <#12>"));
        assert!(!r_notify.contains("<@77>"));

        // Failure receipt has no <@77> and includes reason + link.
        let r_fail = format_bridge_receipt(
            home,
            Some(url),
            Some(&peer),
            &dir_ok,
            Some((1, 3)),
            None,
            "",
            Some("idle_timeout"),
            Some(77),
        );
        assert!(r_fail.starts_with("[失败回执]"));
        assert!(r_fail.contains("idle_timeout"));
        assert!(!r_fail.contains("<@77>"));
        assert!(r_fail.chars().count() <= MAX_BRIDGE_RECEIPT_CHARS);
    }

    #[test]
    fn format_escalation_and_failure_wakeup_notices_stay_compact_and_mention_initiator() {
        let home = Id::new(12).unwrap();
        let url = "https://discord.com/channels/8/12/34";
        let esc = format_escalation_notice(
            Some(77),
            &EscalationReason::HighFrequencyLoop {
                count: 7,
                window_secs: 60,
            },
            home,
            Some(url),
            &"进展".repeat(300),
        );
        assert!(esc.starts_with("<@77> [升级人工]"));
        assert!(esc.contains("60s 内高频往返 7 次"));
        assert!(esc.contains(url));
        assert!(esc.contains("继续"));
        assert!(esc.contains("🟥"));
        assert!(esc.chars().count() <= MAX_BRIDGE_RECEIPT_CHARS);

        let fail_wake =
            format_failure_wakeup_notice(Some(77), "idle_timeout", home, Some(url), false);
        assert!(fail_wake.starts_with("<@77> [失败通知]"));
        assert!(fail_wake.contains("idle_timeout"));
        assert!(fail_wake.contains(url));
        assert!(fail_wake.chars().count() <= MAX_BRIDGE_RECEIPT_CHARS);

        let fail_esc =
            format_failure_wakeup_notice(Some(77), "idle_timeout", home, Some(url), true);
        assert!(fail_esc.starts_with("<@77> [失败升级]"));
        assert!(fail_esc.contains("已冻结链路"));
        assert!(fail_esc.chars().count() <= MAX_BRIDGE_RECEIPT_CHARS);
    }

    #[test]
    fn ensure_mention_prefix_and_turn_marker_pruning_and_button_parser() {
        assert_eq!(ensure_mention_prefix("收到", Some(77)), "<@77> 收到");
        assert_eq!(ensure_mention_prefix("<@77> 收到", Some(77)), "<@77> 收到");
        assert_eq!(ensure_mention_prefix("收到", None), "收到");

        // Rolling turn-* marker pruning removes turns beyond max_keep.
        let dir = std::env::temp_dir().join(format!("batonbird-prune-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        for i in 1..=6u64 {
            fs::write(dir.join(format!("turn-{i}-entered")), b"").unwrap();
            fs::write(dir.join(format!("turn-{i}-sent")), b"").unwrap();
            std::thread::sleep(Duration::from_millis(5));
        }
        fs::write(dir.join("watermark.json"), b"{}").unwrap();
        let deleted = prune_turn_phase_markers(
            &dir,
            std::time::SystemTime::now(),
            Duration::from_secs(TURN_MARKER_RETENTION_SECS),
            3,
        );
        assert_eq!(deleted, 6);
        assert!(dir.join("turn-6-sent").exists());
        assert!(dir.join("turn-4-entered").exists());
        assert!(!dir.join("turn-1-entered").exists());
        assert!(dir.join("watermark.json").exists());
        let _ = fs::remove_dir_all(&dir);

        let stop_comp = build_stop_button_components("vic-solo", 123);
        assert_eq!(
            stop_comp[0]["components"][0]["custom_id"],
            "bb:stop:vic-solo:123"
        );
        let esc_comp = build_collab_escalation_components(456, true);
        assert_eq!(esc_comp[0]["components"][0]["disabled"], true);
        assert_eq!(
            esc_comp[0]["components"][1]["custom_id"],
            "bb:collab_close:456"
        );

        let guild = Id::new(3).unwrap();
        let owner = Id::new(1).unwrap();
        let mk_frame = |user_id: &str, is_bot: bool, custom_id: &str| {
            json!({
                "t": "INTERACTION_CREATE",
                "d": {
                    "id": "9001",
                    "type": 3,
                    "token": "tok_xyz",
                    "guild_id": "3",
                    "channel_id": "20",
                    "message": {"id": "500", "content": "running"},
                    "member": {"user": {"id": user_id, "bot": is_bot}},
                    "data": {"component_type": 2, "custom_id": custom_id}
                }
            })
        };
        let p_stop =
            parse_button_interaction(&mk_frame("1", false, "bb:stop:vic-solo:123"), guild, owner)
                .unwrap();
        assert!(p_stop.is_owner);
        assert_eq!(
            p_stop.action,
            ButtonAction::StopTurn {
                lane_key: "vic-solo".to_owned(),
                msg_id: 123
            }
        );
        let p_non_owner =
            parse_button_interaction(&mk_frame("9", false, "bb:collab_resume:456"), guild, owner)
                .unwrap();
        assert!(!p_non_owner.is_owner);
        assert_eq!(
            p_non_owner.action,
            ButtonAction::CollabResume { chain_root: 456 }
        );
        assert!(
            parse_button_interaction(&mk_frame("1", true, "bb:collab_close:456"), guild, owner,)
                .is_none()
        );
        let p_refresh =
            parse_button_interaction(&mk_frame("1", false, "bb:quota_refresh"), guild, owner)
                .unwrap();
        assert!(p_refresh.is_owner);
        assert_eq!(
            p_refresh.action,
            ButtonAction::QuotaRefresh {
                view: "overview".to_owned()
            }
        );
        let p_refresh_other =
            parse_button_interaction(&mk_frame("9", false, "bb:quota_refresh:agy"), guild, owner)
                .unwrap();
        assert!(!p_refresh_other.is_owner);
        assert_eq!(
            p_refresh_other.action,
            ButtonAction::QuotaRefresh {
                view: "agy".to_owned()
            }
        );
        let p_qview =
            parse_button_interaction(&mk_frame("1", false, "bb:quota_view:codex"), guild, owner)
                .unwrap();
        assert_eq!(
            p_qview.action,
            ButtonAction::QuotaView {
                view: "codex".to_owned()
            }
        );
        let p_eng = parse_button_interaction(
            &mk_frame("1", false, "bb:model_eng:batonbird-solo:codex"),
            guild,
            owner,
        )
        .unwrap();
        assert_eq!(
            p_eng.action,
            ButtonAction::ModelEngine {
                lane_key: "batonbird-solo".to_owned(),
                engine: "codex".to_owned()
            }
        );
        assert!(
            parse_button_interaction(
                &mk_frame("1", false, "bb:model_eng:batonbird-solo:unknown"),
                guild,
                owner,
            )
            .is_none()
        );
        let p_eff = parse_button_interaction(
            &mk_frame("1", false, "bb:model_eff:batonbird-solo:xhigh"),
            guild,
            owner,
        )
        .unwrap();
        assert_eq!(
            p_eff.action,
            ButtonAction::ModelEffort {
                lane_key: "batonbird-solo".to_owned(),
                effort: "xhigh".to_owned()
            }
        );
        let p_reset = parse_button_interaction(
            &mk_frame("1", false, "bb:model_reset:batonbird-solo"),
            guild,
            owner,
        )
        .unwrap();
        assert_eq!(
            p_reset.action,
            ButtonAction::ModelReset {
                lane_key: "batonbird-solo".to_owned()
            }
        );
        let p_fast = parse_button_interaction(
            &mk_frame("1", false, "bb:model_fast:vic-codex"),
            guild,
            owner,
        )
        .unwrap();
        assert_eq!(
            p_fast.action,
            ButtonAction::ModelFastToggle {
                lane_key: "vic-codex".to_owned()
            }
        );
        let select_frame = json!({
            "t": "INTERACTION_CREATE",
            "d": {
                "type": 3,
                "id": "999",
                "application_id": "20",
                "token": "tok_sel",
                "guild_id": guild.to_string(),
                "channel_id": "500",
                "message": {"id": "777", "content": ""},
                "member": {"user": {"id": "1", "bot": false}},
                "data": {
                    "component_type": 3,
                    "custom_id": "bb:model_sel:batonbird-solo",
                    "values": ["claude-opus-5-5"]
                }
            }
        });
        let p_sel = parse_button_interaction(&select_frame, guild, owner).unwrap();
        assert!(p_sel.is_owner);
        assert_eq!(
            p_sel.action,
            ButtonAction::ModelSelect {
                lane_key: "batonbird-solo".to_owned(),
                value: "claude-opus-5-5".to_owned()
            }
        );

        let jobs_dispatch_frame = json!({
            "t": "INTERACTION_CREATE",
            "d": {
                "type": 3,
                "id": "1000",
                "application_id": "20",
                "token": "tok_disp",
                "guild_id": guild.to_string(),
                "channel_id": "500",
                "message": {"id": "778", "content": ""},
                "member": {"user": {"id": "1", "bot": false}},
                "data": {
                    "component_type": 3,
                    "custom_id": "bb:jobs_dispatch:overview:all",
                    "values": ["ops-bug-watch"]
                }
            }
        });
        let p_disp = parse_button_interaction(&jobs_dispatch_frame, guild, owner).unwrap();
        assert!(p_disp.is_owner);
        assert_eq!(
            p_disp.action,
            ButtonAction::JobsDispatch {
                view: "overview".to_owned(),
                subfilter: "all".to_owned(),
                node: "all".to_owned(),
                owner: "all".to_owned(),
                target_node: None,
                job_id: "ops-bug-watch".to_owned(),
            }
        );
        let mut bad_disp = jobs_dispatch_frame.clone();
        bad_disp["d"]["data"]["values"] = json!(["../bad id"]);
        assert!(parse_button_interaction(&bad_disp, guild, owner).is_none());
        bad_disp["d"]["data"]["values"] = json!(["bad space"]);
        assert!(parse_button_interaction(&bad_disp, guild, owner).is_none());
    }

    #[test]
    fn select_shared_inbound_enforces_human_allowlist_and_require_mention() {
        let guild = Id::new(3).unwrap();
        let channel = Id::new(500).unwrap();
        let self_bot = Id::new(20).unwrap();
        let owner = Id::new(1).unwrap();
        let family = Id::new(99).unwrap();
        let allowed = [owner, family];

        let mk_msg = |id: &str,
                      author_id: &str,
                      is_bot: bool,
                      msg_type: u64,
                      content: &str,
                      mentions: Value,
                      msg_ref: Option<Value>,
                      ref_msg: Option<Value>| {
            let mut d = json!({
                "id": id,
                "guild_id": "3",
                "channel_id": "500",
                "type": msg_type,
                "content": content,
                "author": { "id": author_id, "bot": is_bot },
                "mentions": mentions,
                "attachments": [],
                "edited_timestamp": null,
            });
            if let Some(r) = msg_ref {
                d["message_reference"] = r;
            }
            if let Some(rm) = ref_msg {
                d["referenced_message"] = rm;
            }
            json!({ "t": "MESSAGE_CREATE", "d": d })
        };

        // Non-allowlisted human rejected.
        assert!(
            select_shared_inbound(
                &mk_msg(
                    "601",
                    "777",
                    false,
                    0,
                    "<@20> hi",
                    json!([{"id":"20"}]),
                    None,
                    None
                ),
                guild,
                channel,
                self_bot,
                &allowed,
                true,
                500,
            )
            .is_none()
        );

        // Bot permanently rejected even if ID is in allowed_senders and bot mentions self_bot.
        assert!(
            select_shared_inbound(
                &mk_msg(
                    "602",
                    "99",
                    true,
                    0,
                    "<@20> ping",
                    json!([{"id":"20"}]),
                    None,
                    None
                ),
                guild,
                channel,
                self_bot,
                &allowed,
                false,
                500,
            )
            .is_none()
        );

        // require_mention=true drops unmentioned chat.
        assert!(
            select_shared_inbound(
                &mk_msg("603", "99", false, 0, "今晚吃什么", json!([]), None, None),
                guild,
                channel,
                self_bot,
                &allowed,
                true,
                500,
            )
            .is_none()
        );

        // require_mention=true drops reply to another human.
        assert!(
            select_shared_inbound(
                &mk_msg(
                    "604",
                    "99",
                    false,
                    19,
                    "好呀",
                    json!([]),
                    Some(json!({"channel_id":"500","guild_id":"3","message_id":"550"})),
                    Some(json!({"id":"550","author":{"id":"1"}})),
                ),
                guild,
                channel,
                self_bot,
                &allowed,
                true,
                500,
            )
            .is_none()
        );

        // require_mention=true accepts explicit @self_bot mention.
        let m_mention = select_shared_inbound(
            &mk_msg(
                "605",
                "99",
                false,
                0,
                "<@20> 帮我记一笔",
                json!([{"id":"20"}]),
                None,
                None,
            ),
            guild,
            channel,
            self_bot,
            &allowed,
            true,
            500,
        )
        .unwrap();
        assert_eq!(
            m_mention.origin,
            InboundOrigin::SharedHuman {
                sender_id: family,
                require_mention: true,
            }
        );

        // require_mention=true accepts reply to self_bot.
        let m_reply_bot = select_shared_inbound(
            &mk_msg(
                "606",
                "1",
                false,
                19,
                "再细分一下",
                json!([]),
                Some(json!({"channel_id":"500","guild_id":"3","message_id":"605"})),
                Some(json!({"id":"605","author":{"id":"20"}})),
            ),
            guild,
            channel,
            self_bot,
            &allowed,
            true,
            500,
        )
        .unwrap();
        assert_eq!(
            m_reply_bot.origin,
            InboundOrigin::SharedHuman {
                sender_id: owner,
                require_mention: true,
            }
        );

        // require_mention=true allows reply without inline referenced_message for REST verification.
        let m_reply_deferred = select_shared_inbound(
            &mk_msg(
                "607",
                "99",
                false,
                19,
                "继续",
                json!([]),
                Some(json!({"channel_id":"500","guild_id":"3","message_id":"606"})),
                None,
            ),
            guild,
            channel,
            self_bot,
            &allowed,
            true,
            500,
        )
        .unwrap();
        assert_eq!(m_reply_deferred.reference_id, Some(Id::new(606).unwrap()));

        // require_mention=false accepts unmentioned human message.
        let m_open = select_shared_inbound(
            &mk_msg("608", "99", false, 0, "今天天气真好", json!([]), None, None),
            guild,
            channel,
            self_bot,
            &allowed,
            false,
            500,
        )
        .unwrap();
        assert_eq!(
            m_open.origin,
            InboundOrigin::SharedHuman {
                sender_id: family,
                require_mention: false,
            }
        );
    }

    #[test]
    fn build_agy_resume_args_toggles_sandbox_flag() {
        let dir =
            std::env::temp_dir().join(format!("batonbird-sandbox-arg-{}", std::process::id()));
        let models = vec![
            "gemini-pro-orchestrator-neon".to_owned(),
            "gemini-4-neon-high".to_owned(),
        ];
        let spec_on = AgyTurnSpec {
            guild: Id::new(3).unwrap(),
            owner: Id::new(1).unwrap(),
            bot: Id::new(20).unwrap(),
            channel: Id::new(200).unwrap(),
            profile: Id::new(8).unwrap(),
            worker: Id::new(9).unwrap(),
            conversation: "22222222-3333-4444-5555-666666666666",
            models: &models,
            executable: &crate::platform::paths::test_dummy_executable(),
            cwd: &dir,
            state_dir: &dir,
            add_dirs: &[],
            system_prompt_file: None,
            sandbox: true,
            model_override: None,
            planner_override: None,
            effort_override: None,
            dynamic_models: &[],
        };
        let (args_on, _, _) = build_agy_resume_args(&spec_on).unwrap();
        assert!(args_on.iter().any(|a| a == "--sandbox"));
        assert!(!args_on.iter().any(|a| a == "--sandbox=false"));

        let mut spec_off = spec_on.clone();
        spec_off.sandbox = false;
        let (args_off, _, _) = build_agy_resume_args(&spec_off).unwrap();
        assert!(args_off.iter().any(|a| a == "--sandbox=false"));
        assert!(!args_off.iter().any(|a| a == "--sandbox"));

        // Normal suffixed model passes `--model <real_id>` with NO `--effort`.
        let mut spec_claude = spec_on.clone();
        spec_claude.model_override = Some("claude-opus-5-5-medium");
        spec_claude.effort_override = Some("medium");
        let (args_claude, _, _) = build_agy_resume_args(&spec_claude).unwrap();
        assert_eq!(args_claude[..2], ["--model", "claude-opus-5-5-medium"]);
        assert_eq!(args_claude[3], r#"{"useG1Credits":false}"#);
        assert!(!args_claude.iter().any(|a| a == "--effort"));

        // Orchestrator passes planner strength via settings with NO `--effort`.
        let mut spec_orch = spec_on.clone();
        spec_orch.model_override = Some("gemini-pro-orchestrator-neon");
        spec_orch.planner_override = Some("gemini-4-neon-xhigh");
        let (args_orch, _, _) = build_agy_resume_args(&spec_orch).unwrap();
        assert_eq!(args_orch[..2], ["--model", "gemini-pro-orchestrator-neon"]);
        assert_eq!(
            serde_json::from_str::<Value>(&args_orch[3]).unwrap(),
            json!({"useG1Credits":false,"orchestrator":{"planner":"gemini-4-neon-xhigh"}})
        );
        assert!(!args_orch.iter().any(|a| a == "--effort"));

        // Dynamically discovered future model passes through `dynamic_models`.
        let dyn_models = vec!["gemini-5-nova-high".to_owned()];
        let mut spec_dyn = spec_on;
        spec_dyn.model_override = Some("gemini-5-nova-high");
        spec_dyn.dynamic_models = &dyn_models;
        let (args_dyn, _, _) = build_agy_resume_args(&spec_dyn).unwrap();
        assert_eq!(args_dyn[..2], ["--model", "gemini-5-nova-high"]);
        assert_eq!(args_dyn[3], r#"{"useG1Credits":false}"#);
        assert!(!args_dyn.iter().any(|a| a == "--effort"));
    }

    #[test]
    fn format_quote_block_uses_real_bot_name_instead_of_hardcoded_center() {
        let owner = Id::new(1).unwrap();
        let bot = Id::new(20).unwrap();
        let self_quote = json!({"id":"99","author":{"id":"20","bot":true},"content":"hello"});
        let q_named = format_quote_block_named(&self_quote, owner, bot, Some("运维助理"));
        assert!(q_named.contains("来自=运维助理(助手)"));
        assert!(!q_named.contains("接力鸟"));

        let q_author = json!({"id":"100","author":{"id":"40","bot":true,"username":"lead-main","global_name":"主控助理"},"content":"yo"});
        let q_peer = format_quote_block_named(&q_author, owner, bot, Some("运维助理"));
        assert!(q_peer.contains("来自=主控助理(助手)"));

        let q_fallback = format_quote_block(&self_quote, owner, bot);
        assert!(q_fallback.contains("来自=助手"));
        assert!(!q_fallback.contains("接力鸟"));
    }

    #[test]
    fn steer_reposition_deletes_old_card_and_reposts_silent_v2_bottom_card() {
        use crate::preview::PreviewHttp;
        use std::io::Read;
        use std::sync::Mutex;
        use ureq::{
            Body, SendBody,
            http::{Request, Response},
            middleware::{Middleware, MiddlewareNext},
        };

        type ReqLog = Arc<Mutex<Vec<(String, String, Option<Value>)>>>;
        struct SteerRepostMw(ReqLog);
        impl Middleware for SteerRepostMw {
            fn handle(
                &self,
                req: Request<SendBody>,
                _: MiddlewareNext,
            ) -> std::result::Result<Response<Body>, ureq::Error> {
                let method = req.method().as_str().to_owned();
                let path = req.uri().path().to_owned();
                let mut bytes = Vec::new();
                let _ = req.into_body().into_reader().read_to_end(&mut bytes);
                let payload = (!bytes.is_empty())
                    .then(|| serde_json::from_slice::<Value>(&bytes).ok())
                    .flatten();
                self.0
                    .lock()
                    .unwrap()
                    .push((method.clone(), path.clone(), payload));
                if method == "GET" && path == "/api/v10/users/@me" {
                    return Ok(Response::builder()
                        .status(200)
                        .body(Body::builder().data(r#"{"id":"11","bot":true}"#))
                        .unwrap());
                }
                if method == "DELETE" && path == "/api/v10/channels/22/messages/100" {
                    return Ok(Response::builder()
                        .status(204)
                        .body(Body::builder().data(""))
                        .unwrap());
                }
                if method == "POST" && path == "/api/v10/channels/22/messages" {
                    return Ok(Response::builder()
                        .status(200)
                        .body(Body::builder().data(r#"{"id":"250"}"#))
                        .unwrap());
                }
                if method == "PATCH" && path == "/api/v10/channels/22/messages/250" {
                    return Ok(Response::builder()
                        .status(200)
                        .body(Body::builder().data(r#"{"id":"250"}"#))
                        .unwrap());
                }
                Ok(Response::builder()
                    .status(400)
                    .body(Body::builder().data(""))
                    .unwrap())
            }
        }

        let log = Arc::new(Mutex::new(Vec::new()));
        let api = DiscordPreview::connect(
            PreviewHttp::fixture(SteerRepostMw(Arc::clone(&log))),
            Id::new(11).unwrap(),
            |_| false,
        )
        .unwrap();
        let ch = Id::new(22).unwrap();
        let orig = Id::new(50).unwrap();
        let old_card = Id::new(100).unwrap();
        let v2 = crate::components_v2::card_container(
            0x3498DB,
            None,
            "⚙️ 执行中",
            "↪️ 已融入新指令",
            None,
            &[],
        );
        let new_card = reposition_trace_card_on_steer(
            &api,
            ch,
            orig,
            old_card,
            &v2,
            "test-actor",
            crate::daemon::trace_observer::TraceRuntimeKind::Headless,
            None,
        )
        .unwrap();
        assert_eq!(new_card.get(), 250);
        assert!(api.trace_collapse_v2(ch, orig, new_card, "-# ✅ 已完成"));

        let calls = log.lock().unwrap();
        assert_eq!(calls.len(), 4); // @me, DELETE 100, POST new, PATCH 250
        assert_eq!(calls[1].0, "DELETE");
        assert_eq!(calls[1].1, "/api/v10/channels/22/messages/100");
        assert_eq!(calls[2].0, "POST");
        assert_eq!(calls[2].1, "/api/v10/channels/22/messages");
        let post_body = calls[2].2.as_ref().unwrap();
        assert_eq!(post_body["flags"], crate::components_v2::FLAGS_V2_SILENT);
        assert_eq!(post_body["flags"], 36864);
        assert!(post_body.get("content").is_none());
        assert!(post_body.get("embeds").is_none());
        assert!(post_body.get("nonce").is_none());
        assert!(post_body.get("enforce_nonce").is_none());
        assert_eq!(calls[3].0, "PATCH");
        assert_eq!(calls[3].1, "/api/v10/channels/22/messages/250");
    }

    #[test]
    fn failure_notice_in_supports_bilingual_timeout_messages() {
        let first_zh = failure_notice_in("first_timeout", crate::i18n::Locale::ZhCn);
        assert!(first_zh.contains("首步等待超时"));
        assert!(first_zh.contains("未自动重试"));
        let first_en = failure_notice_in("first_timeout", crate::i18n::Locale::En);
        assert!(first_en.contains("first step"));
        assert!(first_en.contains("without auto-retry"));

        let idle_zh = failure_notice_in("idle_timeout", crate::i18n::Locale::ZhCn);
        assert!(idle_zh.contains("子进程树无 CPU 活性增长"));
        assert!(idle_zh.contains("交互输入"));
        assert!(idle_zh.contains("未自动重试"));
        let idle_en = failure_notice_in("idle_timeout", crate::i18n::Locale::En);
        assert!(idle_en.contains("subprocess-tree CPU activity"));
        assert!(idle_en.contains("interactive input"));
        assert!(idle_en.contains("without auto-retry"));

        let retry_zh = failure_notice_in("api_retry_loop", crate::i18n::Locale::ZhCn);
        assert!(retry_zh.contains("连续多次超时"));
        assert!(retry_zh.contains("/compact"));
        assert!(retry_zh.contains("/model"));
        let retry_en = failure_notice_in("api_retry_loop", crate::i18n::Locale::En);
        assert!(retry_en.contains("consecutive retries"));
        assert!(retry_en.contains("/compact"));
        assert!(retry_en.contains("/model"));

        let compact_zh = failure_notice_in("compact_timeout", crate::i18n::Locale::ZhCn);
        assert!(compact_zh.contains("上下文压缩超时"));
        assert!(compact_zh.contains("/model"));
        let compact_en = failure_notice_in("compact_timeout", crate::i18n::Locale::En);
        assert!(compact_en.contains("Context compaction timed out"));
        assert!(compact_en.contains("15-minute"));

        let wall_zh = failure_notice_in("active_wall_limit", crate::i18n::Locale::ZhCn);
        assert!(wall_zh.contains("固定最大运行总时长"));
        assert!(wall_zh.contains("不会被自动重放"));
        let wall_en = failure_notice_in("active_wall_limit", crate::i18n::Locale::En);
        assert!(wall_en.contains("fixed maximum runtime limit"));
        assert!(wall_en.contains("not replayed"));

        let spin_zh = failure_notice_in("stalled_spin_limit", crate::i18n::Locale::ZhCn);
        assert!(spin_zh.contains("无实质模型/工具进展"));
        assert!(spin_zh.contains("不会被自动重放"));
        let spin_en = failure_notice_in("stalled_spin_limit", crate::i18n::Locale::En);
        assert!(spin_en.contains("no substantive model/tool progress"));
        assert!(spin_en.contains("not replayed"));
    }

    #[test]
    fn inbound_selectors_accept_large_and_many_attachments_without_silent_drop() {
        let guild = Id::new(3).unwrap();
        let ch = Id::new(100).unwrap();
        let owner = Id::new(1).unwrap();
        let bot = Id::new(2).unwrap();
        let mut atts = Vec::new();
        for i in 0..12u64 {
            atts.push(json!({
                "id": format!("{}", 500 + i),
                "filename": format!("img-{i}.heic"),
                "content_type": "image/heic",
                "size": if i == 0 { 30 * 1024 * 1024 } else { 1024 },
                "url": format!("https://cdn.discordapp.com/attachments/3/100/img-{i}.heic")
            }));
        }
        let frame = json!({
            "t": "MESSAGE_CREATE",
            "d": {
                "id": "900",
                "guild_id": "3",
                "channel_id": "100",
                "type": 0,
                "content": "please check",
                "author": {"id": "1", "bot": false},
                "edited_timestamp": null,
                "mentions": [{"id": "2"}],
                "attachments": atts
            }
        });
        let solo = select_solo_inbound(&frame, guild, ch, owner, 0).unwrap();
        assert_eq!(solo.attachments.len(), 12);
        assert_eq!(solo.attachments[0].size, 30 * 1024 * 1024);
        assert!(verify_authoritative_matches(&frame["d"], &solo));

        let shared = select_shared_inbound(&frame, guild, ch, bot, &[owner], true, 0).unwrap();
        assert_eq!(shared.attachments.len(), 12);

        let mut allowed_bots = BTreeSet::new();
        allowed_bots.insert(bot.get());
        allowed_bots.insert(40);
        let collab_route = CollabRoute {
            channel: ch,
            surface: crate::collab::CollabSurface::PrivateCollab {
                guild: guild.get(),
                channel: ch.get(),
                owner: owner.get(),
                allowed_bots: allowed_bots.clone(),
                trust_domain: "personal".to_owned(),
            },
            self_actor: crate::collab::ActorRef {
                kind: crate::collab::ActorKind::Root,
                actor_key: "worker".to_owned(),
                transport_bot_id: bot.get(),
                parent_actor: None,
                trust_domain: "personal".to_owned(),
            },
            peers: BTreeMap::new(),
            peer_names: BTreeMap::new(),
            allowed_bots,
            limits: crate::collab::CollabLimits::default(),
            policy: crate::collab::CollabPolicy::default(),
            deliver_to_home: false,
            escalation_channel_id: None,
        };
        let collab = select_collab_inbound(&frame, &collab_route, 0).unwrap();
        assert_eq!(collab.attachments.len(), 12);
    }

    #[test]
    fn stream_reader_enforces_single_and_budget_limits_and_unlinks_partials() {
        struct FailReader {
            data: Vec<u8>,
            sent: bool,
        }
        impl io::Read for FailReader {
            fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
                if !self.sent {
                    self.sent = true;
                    let n = self.data.len().min(out.len());
                    out[..n].copy_from_slice(&self.data[..n]);
                    return Ok(n);
                }
                Err(io::Error::new(io::ErrorKind::UnexpectedEof, "drop"))
            }
        }

        let dir = std::env::temp_dir().join(format!(
            "batonbird-stream-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&dir).unwrap();

        let ok_path = dir.join("ok.bin");
        let payload = vec![7u8; 70_000];
        let mut cur = io::Cursor::new(payload.as_slice());
        assert_eq!(
            stream_reader_to_private_file(&mut cur, &ok_path, 70_000, 70_000).unwrap(),
            70_000
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(&ok_path).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }

        let single_path = dir.join("single.bin");
        let mut cur_big = io::Cursor::new(vec![1u8; 80_000]);
        assert_eq!(
            stream_reader_to_private_file(&mut cur_big, &single_path, 70_000, 100_000),
            Err(AttachmentError::FileTooLarge)
        );
        assert!(!single_path.exists());

        let budget_path = dir.join("budget.bin");
        let mut cur_bud = io::Cursor::new(vec![1u8; 80_000]);
        assert_eq!(
            stream_reader_to_private_file(&mut cur_bud, &budget_path, 100_000, 70_000),
            Err(AttachmentError::TotalBudgetExceeded)
        );
        assert!(!budget_path.exists());

        let empty_path = dir.join("empty.bin");
        let mut cur_empty = io::Cursor::new(Vec::<u8>::new());
        assert_eq!(
            stream_reader_to_private_file(&mut cur_empty, &empty_path, 100, 100),
            Err(AttachmentError::EmptyFile)
        );
        assert!(!empty_path.exists());

        let fail_path = dir.join("fail.bin");
        let mut failing = FailReader {
            data: vec![3u8; 4096],
            sent: false,
        };
        assert_eq!(
            stream_reader_to_private_file(&mut failing, &fail_path, 100_000, 100_000),
            Err(AttachmentError::DownloadFailed)
        );
        assert!(!fail_path.exists());

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn download_attachments_enforces_per_file_limits_and_cleans_empty_turn_dir() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-dl-lim-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&dir).unwrap();
        let make = |id: u64, name: &str, size: u64, url: &str| AttachmentMeta {
            id: Id::new(id).unwrap(),
            filename: name.to_owned(),
            content_type: Some("image/jpeg".to_owned()),
            size,
            url: url.to_owned(),
            duration_secs: None,
            is_voice_message: false,
        };
        let mut list = vec![
            make(1, "zero.jpg", 0, "https://cdn.discordapp.com/a/1/z.jpg"),
            make(
                2,
                "huge.jpg",
                MAX_ATTACHMENT_BYTES + 1,
                "https://cdn.discordapp.com/a/1/h.jpg",
            ),
            make(3, "evil.jpg", 100, "https://example.invalid/evil.jpg"),
        ];
        for i in 0..MAX_ATTACHMENTS {
            list.push(make(
                10 + i as u64,
                &format!("extra-{i}.jpg"),
                100,
                "https://example.invalid/e.jpg",
            ));
        }
        let res = download_attachments(&dir, Id::new(777).unwrap(), &list);
        assert_eq!(res[0].1, Err(AttachmentError::EmptyFile));
        assert_eq!(res[1].1, Err(AttachmentError::FileTooLarge));
        assert_eq!(res[2].1, Err(AttachmentError::DisallowedUrl));
        assert_eq!(
            res[MAX_ATTACHMENTS].1,
            Err(AttachmentError::CountLimitExceeded)
        );
        assert!(!dir.join("attachments/turn-777").exists());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn prune_old_attachments_with_budget_enforces_count_and_bytes_and_protects_current_turn() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-prune-budget-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let root = dir.join("attachments");
        for (id, sz) in [(10u64, 40usize), (20, 40), (30, 40), (40, 40)] {
            let td = root.join(format!("turn-{id}"));
            fs::create_dir_all(&td).unwrap();
            fs::write(td.join("f.bin"), vec![0u8; sz]).unwrap();
        }
        prune_old_attachments_with_budget(&root, 10, 80, Some(10));
        // Protected turn 10 stays; oldest unprotected turns 20 and 30 are evicted so total <= 80.
        assert!(root.join("turn-10").exists());
        assert!(!root.join("turn-20").exists());
        assert!(!root.join("turn-30").exists());
        assert!(root.join("turn-40").exists());

        prune_old_attachments_with_budget(&root, 1, 10_000, None);
        assert!(!root.join("turn-10").exists());
        assert!(root.join("turn-40").exists());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn build_prompt_in_and_attachment_only_failure_notice_are_bilingual_and_tool_neutral() {
        use crate::i18n::Locale;
        let mk = |id: u64, name: &str| AttachmentMeta {
            id: Id::new(id).unwrap(),
            filename: name.to_owned(),
            content_type: Some("image/heic".to_owned()),
            size: 1024,
            url: "https://cdn.discordapp.com/attachments/1/2/a.heic".to_owned(),
            duration_secs: None,
            is_voice_message: false,
        };
        let mixed = vec![
            (mk(1, "ok.heic"), Ok(PathBuf::from("/tmp/ok.heic"))),
            (mk(2, "bad.heic"), Err(AttachmentError::FileTooLarge)),
        ];
        let zh = build_prompt_in("", None, &mixed, Locale::ZhCn);
        assert!(zh.contains("[用户附件]"));
        assert!(zh.contains("本地路径: /tmp/ok.heic"));
        assert!(zh.contains("未下载: 超过单文件 25 MiB 上限"));
        assert!(!zh.contains("read_file"));

        let en = build_prompt_in("", None, &mixed, Locale::En);
        assert!(en.contains("[User Attachments]"));
        assert!(en.contains("local path: /tmp/ok.heic"));
        assert!(en.contains("skipped: exceeds 25 MiB single-file limit"));
        assert!(!en.contains("read_file"));

        assert!(attachment_only_failure_notice("", &mixed, Locale::En).is_none());
        let failed: Vec<_> = (1..=6u64)
            .map(|i| {
                (
                    mk(i, &format!("f{i}.heic")),
                    Err(AttachmentError::FileTooLarge),
                )
            })
            .collect();
        assert!(attachment_only_failure_notice("has text", &failed, Locale::ZhCn).is_none());
        let notice_zh = attachment_only_failure_notice("", &failed, Locale::ZhCn).unwrap();
        assert!(notice_zh.contains("20 个"));
        assert!(notice_zh.contains("25 MiB"));
        assert!(notice_zh.contains("100 MiB"));
        assert!(notice_zh.contains("其余 1 个"));
        let notice_en = attachment_only_failure_notice("", &failed, Locale::En).unwrap();
        assert!(notice_en.contains("20 files"));
        assert!(notice_en.contains("and 1 more"));

        let net_failed = vec![(
            mk(9, "voice-message.ogg"),
            Err(AttachmentError::DownloadFailed),
        )];
        let net_zh = attachment_only_failure_notice("", &net_failed, Locale::ZhCn).unwrap();
        assert!(net_zh.contains("网络抖动导致附件下载失败"));
        assert!(!net_zh.contains("25 MiB"));
        let net_en = attachment_only_failure_notice("", &net_failed, Locale::En).unwrap();
        assert!(net_en.contains("temporary network hiccup"));
        assert!(!net_en.contains("25 MiB"));
        let sum = summarize_attachment_failures(&net_failed);
        assert_eq!(sum["failed_count"], 1);
        assert_eq!(sum["reasons"], json!(["download_failed"]));
    }

    #[test]
    fn download_attachments_retries_transient_503_and_429_and_fails_fast_on_403() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        struct SeqMw {
            calls: Arc<AtomicUsize>,
            script: Vec<u16>,
        }
        impl ureq::middleware::Middleware for SeqMw {
            fn handle(
                &self,
                _req: ureq::http::Request<ureq::SendBody>,
                _: ureq::middleware::MiddlewareNext,
            ) -> std::result::Result<ureq::http::Response<ureq::Body>, ureq::Error> {
                let idx = self.calls.fetch_add(1, Ordering::SeqCst);
                let code = self.script.get(idx).copied().unwrap_or(200);
                if code == 200 {
                    Ok(ureq::http::Response::builder()
                        .status(200)
                        .body(ureq::Body::builder().data(b"ogg-bytes".to_vec()))
                        .unwrap())
                } else if code == 429 {
                    Ok(ureq::http::Response::builder()
                        .status(429)
                        .header("retry-after", "0")
                        .body(ureq::Body::builder().data(Vec::<u8>::new()))
                        .unwrap())
                } else {
                    Ok(ureq::http::Response::builder()
                        .status(code)
                        .body(ureq::Body::builder().data(Vec::<u8>::new()))
                        .unwrap())
                }
            }
        }

        let dir = std::env::temp_dir().join(format!(
            "batonbird-dl-retry-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&dir).unwrap();
        let meta = AttachmentMeta {
            id: Id::new(1).unwrap(),
            filename: "voice-message.ogg".to_owned(),
            content_type: Some("audio/ogg".to_owned()),
            size: 9,
            url: "https://cdn.discordapp.com/attachments/1/2/voice-message.ogg".to_owned(),
            duration_secs: Some(3),
            is_voice_message: true,
        };

        let calls_ok = Arc::new(AtomicUsize::new(0));
        let res_ok = download_attachments_with_agent_factory(
            &dir,
            Id::new(801).unwrap(),
            std::slice::from_ref(&meta),
            || {
                Agent::config_builder()
                    .http_status_as_error(false)
                    .middleware(SeqMw {
                        calls: Arc::clone(&calls_ok),
                        script: vec![503, 429, 200],
                    })
                    .build()
                    .into()
            },
            &[0, 0, 0],
        );
        assert!(res_ok[0].1.is_ok(), "{res_ok:?}");
        assert_eq!(calls_ok.load(Ordering::SeqCst), 3);

        let calls_403 = Arc::new(AtomicUsize::new(0));
        let res_403 = download_attachments_with_agent_factory(
            &dir,
            Id::new(802).unwrap(),
            &[meta],
            || {
                Agent::config_builder()
                    .http_status_as_error(false)
                    .middleware(SeqMw {
                        calls: Arc::clone(&calls_403),
                        script: vec![403, 200],
                    })
                    .build()
                    .into()
            },
            &[0, 0, 0],
        );
        assert_eq!(res_403[0].1, Err(AttachmentError::HttpStatus(403)));
        assert_eq!(calls_403.load(Ordering::SeqCst), 1);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn failure_notice_explains_idle_timeout_schedule() {
        let en = failure_notice_in("idle_timeout_schedule", crate::i18n::Locale::En);
        assert!(en.contains("schedule"));
        assert!(en.contains("batonbird wake add"));
        let zh = failure_notice_in("idle_timeout_schedule", crate::i18n::Locale::ZhCn);
        assert!(zh.contains("schedule"));
        assert!(zh.contains("batonbird wake add"));
        assert!(failure_notice_in("rpc_error", crate::i18n::Locale::En).contains("RPC error"));
        assert!(failure_notice_in("rpc_error", crate::i18n::Locale::ZhCn).contains("RPC 错误"));
        assert!(
            failure_notice_in("model_mismatch", crate::i18n::Locale::En)
                .contains("different model")
        );
        assert!(
            failure_notice_in("model_mismatch", crate::i18n::Locale::ZhCn).contains("安全熔断")
        );
    }

    #[test]
    fn quote_block_extracts_v2_embed_and_snapshot_cards_without_changing_plain_text() {
        let owner = Id::new(1).unwrap();
        let bot = Id::new(2).unwrap();

        let v2_card = json!({
            "id": "901",
            "author": {"id": "2", "bot": true, "username": "Helper"},
            "content": "",
            "flags": 32768,
            "components": [{
                "type": 17,
                "components": [
                    {"type": 10, "content": "### Engine Failure\nrpc_error during handshake"},
                    {"type": 1, "components": [{"type": 2, "label": "IGNORE_BTN"}]}
                ]
            }]
        });
        let q_v2 = format_quote_block_named(&v2_card, owner, bot, Some("Helper"));
        assert!(q_v2.contains("Engine Failure"));
        assert!(q_v2.contains("rpc_error during handshake"));
        assert!(!q_v2.contains("IGNORE_BTN"));

        let embed_card = json!({
            "id": "902",
            "author": {"id": "2", "bot": true},
            "content": "-# <@1>",
            "embeds": [{"title": "Alert Card", "description": "Check pipeline"}]
        });
        let q_emb = format_quote_block_named(&embed_card, owner, bot, Some("Helper"));
        assert!(q_emb.contains("Alert Card"));
        assert!(q_emb.contains("Check pipeline"));
        assert!(!q_emb.contains("-# <@1>"));

        let snap = json!({
            "id": "903",
            "author": {"id": "1", "bot": false},
            "content": "",
            "message_snapshots": [{
                "message": {"content": "Forwarded body"}
            }]
        });
        let q_snap = format_quote_block_named(&snap, owner, bot, None);
        assert!(q_snap.contains("Forwarded body"));

        let plain = json!({
            "id": "904",
            "author": {"id": "1", "bot": false},
            "content": "Plain text quote"
        });
        let q_plain = format_quote_block_named(&plain, owner, bot, None);
        assert!(q_plain.ends_with("Plain text quote"));
    }

    #[test]
    fn select_solo_or_delegate_inbound_enforces_explicit_mention_and_formats_identity() {
        let guild = Id::new(3).unwrap();
        let ch = Id::new(100).unwrap();
        let owner = Id::new(1).unwrap();
        let bot = Id::new(20).unwrap();
        let delegate = Id::new(77).unwrap();
        let delegates = std::collections::BTreeSet::from([delegate.get()]);

        let mk_msg = |id: &str,
                      author: &str,
                      msg_type: u64,
                      is_bot: bool,
                      mentions: Value,
                      ref_msg: Option<Value>| {
            let mut d = json!({
                "id": id,
                "guild_id": "3",
                "channel_id": "100",
                "author": {"id": author, "bot": is_bot, "global_name": "Helper"},
                "type": msg_type,
                "content": "please check",
                "attachments": [],
                "mentions": mentions,
                "edited_timestamp": null
            });
            if msg_type == 19 {
                d["message_reference"] =
                    json!({"guild_id": "3", "channel_id": "100", "message_id": "50"});
            }
            if let Some(rm) = ref_msg {
                d["referenced_message"] = rm;
            }
            json!({"t": "MESSAGE_CREATE", "d": d})
        };

        // Owner posts without mention -> accepted as SoloOwner.
        let owner_ev = select_solo_or_delegate_inbound(
            &mk_msg("200", "1", 0, false, json!([]), None),
            guild,
            ch,
            owner,
            bot,
            &delegates,
            100,
        )
        .unwrap();
        assert!(matches!(owner_ev.origin, InboundOrigin::SoloOwner));

        // Delegate plain chat, reply to owner, or reply to bot with Ping OFF -> rejected.
        assert!(
            select_solo_or_delegate_inbound(
                &mk_msg("201", "77", 0, false, json!([]), None),
                guild,
                ch,
                owner,
                bot,
                &delegates,
                100,
            )
            .is_none()
        );
        assert!(
            select_solo_or_delegate_inbound(
                &mk_msg(
                    "202",
                    "77",
                    19,
                    false,
                    json!([]),
                    Some(json!({"id": "50", "author": {"id": "1"}})),
                ),
                guild,
                ch,
                owner,
                bot,
                &delegates,
                100,
            )
            .is_none()
        );
        assert!(
            select_solo_or_delegate_inbound(
                &mk_msg(
                    "203",
                    "77",
                    19,
                    false,
                    json!([]),
                    Some(json!({"id": "50", "author": {"id": "20"}})),
                ),
                guild,
                ch,
                owner,
                bot,
                &delegates,
                100,
            )
            .is_none()
        );

        // Delegate explicit @Bot and Reply-to-bot (Ping ON -> mentions contains bot) -> accepted.
        let del_ev = select_solo_or_delegate_inbound(
            &mk_msg("204", "77", 0, false, json!([{"id": "20"}]), None),
            guild,
            ch,
            owner,
            bot,
            &delegates,
            100,
        )
        .unwrap();
        assert_eq!(
            del_ev.origin,
            InboundOrigin::SoloDelegate {
                sender_id: delegate
            }
        );
        let del_reply_ev = select_solo_or_delegate_inbound(
            &mk_msg(
                "205",
                "77",
                19,
                false,
                json!([{"id": "20"}]),
                Some(json!({"id": "50", "author": {"id": "20"}})),
            ),
            guild,
            ch,
            owner,
            bot,
            &delegates,
            100,
        )
        .unwrap();
        assert_eq!(
            del_reply_ev.origin,
            InboundOrigin::SoloDelegate {
                sender_id: delegate
            }
        );

        // Stranger or bot with @Bot -> rejected.
        assert!(
            select_solo_or_delegate_inbound(
                &mk_msg("206", "99", 0, false, json!([{"id": "20"}]), None),
                guild,
                ch,
                owner,
                bot,
                &delegates,
                100,
            )
            .is_none()
        );
        assert!(
            select_solo_or_delegate_inbound(
                &mk_msg("207", "77", 0, true, json!([{"id": "20"}]), None),
                guild,
                ch,
                owner,
                bot,
                &delegates,
                100,
            )
            .is_none()
        );

        // Prompt prefix & quote block identify delegate explicitly.
        let zh =
            format_delegate_prompt_prefix(delegate, "Helper", owner, crate::i18n::Locale::ZhCn);
        assert!(
            zh.contains("受托协管人介入")
                && zh.contains("Helper(uid=77)")
                && zh.contains("Owner(uid=1)")
        );
        let en = format_delegate_prompt_prefix(delegate, "Helper", owner, crate::i18n::Locale::En);
        assert!(
            en.contains("TRUSTED_DELEGATE")
                && en.contains("Helper(uid=77)")
                && en.contains("Owner(uid=1)")
        );

        let del_labels = std::collections::BTreeMap::from([(77u64, Some("CoOwner".to_owned()))]);
        let quote = json!({"id": "50", "author": {"id": "77", "bot": false, "username": "helper"}, "content": "hi"});
        let qtext = format_quote_block_with_delegates(&quote, owner, bot, Some("Bot"), &del_labels);
        assert!(qtext.contains("来自=CoOwner(协管人)"));
    }

    #[test]
    fn voice_attachment_metadata_and_media_prompt_format_bilingually() {
        use crate::daemon::media::{
            AudioPreprocessOutcome, AudioTranscriptResult, ImageAttachmentInfo, ImageDimensions,
            PreprocessedAttachment,
        };
        use crate::i18n::Locale;

        let meta = parse_attachment_meta_with_msg_flags(
            &json!({
                "id": "99",
                "filename": "voice-message.ogg",
                "content_type": "audio/ogg; codecs=opus",
                "size": 12345,
                "url": "https://cdn.discordapp.com/attachments/1/2/voice-message.ogg",
                "duration_secs": 18.4,
                "waveform": "AAAA",
            }),
            1 << 13,
        )
        .unwrap();
        assert!(meta.is_voice_message);
        assert!(meta.is_audio());
        assert!(!meta.is_image());
        assert_eq!(meta.duration_secs, Some(18));

        let img_meta = parse_attachment_meta(&json!({
            "id": "100",
            "filename": "exam.jpg",
            "content_type": "image/jpeg",
            "size": 2_000_000,
            "url": "https://cdn.discordapp.com/attachments/1/2/exam.jpg",
        }))
        .unwrap();
        assert!(img_meta.is_image());
        assert!(!img_meta.is_audio());

        let items = vec![
            PreprocessedAttachment {
                meta: meta.clone(),
                download: Ok(PathBuf::from("/tmp/voice-message.ogg")),
                audio: Some(AudioPreprocessOutcome::Transcribed(AudioTranscriptResult {
                    text: "Check BatonBird status".to_owned(),
                    provider_kind: "gemini_interactions".to_owned(),
                    model: "gemini-3.5-transcribe".to_owned(),
                    duration_secs: Some(18),
                    elapsed_ms: 420,
                    cached: false,
                    truncated: false,
                })),
                image: None,
            },
            PreprocessedAttachment {
                meta: img_meta,
                download: Ok(PathBuf::from("/tmp/exam.jpg")),
                audio: None,
                image: Some(ImageAttachmentInfo {
                    dimensions: Some(ImageDimensions {
                        width: 4032,
                        height: 3024,
                    }),
                    heavy: true,
                }),
            },
        ];
        let zh = build_prompt_with_media_in("", None, &items, Locale::ZhCn);
        assert!(zh.contains("[语音转写 | voice-message.ogg · 18s · gemini-3.5-transcribe]"));
        assert!(zh.contains("Check BatonBird status"));
        assert!(zh.contains("无需重读原始音频文件"));
        assert!(zh.contains("4032x3024, [heavy_image]"));
        assert!(zh.contains("(见上方语音转写内容)"));

        let en_fail = build_prompt_with_media_in(
            "",
            None,
            &[PreprocessedAttachment {
                meta,
                download: Ok(PathBuf::from("/tmp/voice-message.ogg")),
                audio: Some(AudioPreprocessOutcome::Failed {
                    reason: "http_429".to_owned(),
                }),
                image: None,
            }],
            Locale::En,
        );
        assert!(
            en_fail.contains("voice transcription failed: http_429; raw audio kept as fallback")
        );
        assert!(en_fail.contains("(No accompanying text; see the attachments above.)"));
    }

    #[test]
    fn user_subtext_mentions_dedup_inline_and_cap_at_ten() {
        let mut ids: Vec<u64> = (1..=12).collect();
        ids.push(2);
        ids.push(0);
        let deduped = dedup_mention_users(&ids);
        assert_eq!(deduped, (1..=10).collect::<Vec<u64>>());

        assert_eq!(
            append_user_subtext_mentions("Hello <@22>!", &[22, 33, 22, 44]),
            "Hello <@22>!\n-# <@33> <@44>"
        );
        assert_eq!(
            append_user_subtext_mentions("Hi <@22> and <@33>", &[22, 33]),
            "Hi <@22> and <@33>"
        );
        let parts = vec!["part0 <@22>".to_owned(), "part1 <@33>".to_owned()];
        let out = append_user_subtext_to_first_segment(parts, &[22, 33]);
        assert_eq!(out[0], "part0 <@22>\n-# <@33>");
        assert_eq!(out[1], "part1 <@33>");
    }
}

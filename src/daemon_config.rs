//! Declarative multi-bot configuration, fail-closed domain/audience validation,
//! permanent `family_restricted`/`shared_room` hard lock, per-route legacy
//! conflict interlock, and per-lane serial actor scheduling for
//! `batonbird-daemon` (Phase 2.0).
use crate::{
    collab::{ActorKind, ActorRef, is_restricted_shared_domain},
    lane_runtime::{
        CollabChannelConfig, CollabPeerConfig, CollabRoute, Result, bot_token_ref_matches_self,
        build_collab_route, default_deliver_to_home, default_max_auto_turns, default_max_hops,
        default_trust_domain,
    },
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    num::NonZeroU64 as Id,
    path::{Component, Path, PathBuf},
    sync::{Arc, RwLock, mpsc},
    thread,
};

fn default_true() -> bool {
    true
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SlashCommandKind {
    Status,
    Model,
    Quota,
    Stop,
    Jobs,
    Compact,
    Cmd,
}

pub fn default_slash_commands() -> Vec<SlashCommandKind> {
    vec![
        SlashCommandKind::Status,
        SlashCommandKind::Model,
        SlashCommandKind::Quota,
        SlashCommandKind::Stop,
        SlashCommandKind::Jobs,
        SlashCommandKind::Compact,
        SlashCommandKind::Cmd,
    ]
}

fn default_quota_cache_ttl_secs() -> u64 {
    60
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QuotaConfig {
    #[serde(default)]
    pub agy_executable: Option<PathBuf>,
    #[serde(default)]
    pub grok_executable: Option<PathBuf>,
    #[serde(default)]
    pub grok_cache_path: Option<PathBuf>,
    #[serde(default)]
    pub codex_cache_path: Option<PathBuf>,
    #[serde(default)]
    pub jobs_dir: Option<PathBuf>,
    #[serde(default)]
    pub disabled_pools: Vec<String>,
    #[serde(default = "default_true")]
    pub grok_pty_probe: bool,
    #[serde(default = "default_quota_cache_ttl_secs")]
    pub cache_ttl_secs: u64,
}

impl Default for QuotaConfig {
    fn default() -> Self {
        Self {
            agy_executable: None,
            grok_executable: None,
            grok_cache_path: None,
            codex_cache_path: None,
            jobs_dir: None,
            disabled_pools: Vec::new(),
            grok_pty_probe: true,
            cache_ttl_secs: default_quota_cache_ttl_secs(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BotSpec {
    pub actor_key: String,
    pub bot: Id,
    pub keychain_service: String,
    pub keychain_account: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub display_name: Option<String>,
    #[serde(default = "default_slash_commands")]
    pub slash_commands: Vec<SlashCommandKind>,
    #[serde(default)]
    pub slash_description_prefix: Option<String>,
    #[serde(default)]
    pub readonly_slash_viewers: Vec<Id>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LaneMode {
    #[default]
    Active,
    Shadow,
    Disabled,
}

impl LaneMode {
    pub fn is_live(self) -> bool {
        !matches!(self, Self::Disabled)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum RouteSurfaceSpec {
    PrivateSolo,
    PrivateCollab {
        #[serde(default)]
        peers: Vec<String>,
        #[serde(default)]
        external_peers: Vec<CollabPeerConfig>,
        #[serde(default = "default_max_hops")]
        max_hops: u32,
        #[serde(default = "default_max_auto_turns")]
        max_auto_turns: u32,
        #[serde(default = "default_deliver_to_home")]
        deliver_to_home: bool,
        #[serde(default)]
        escalation_channel_id: Option<Id>,
    },
    SharedLocked {
        allowed_senders: Vec<Id>,
        #[serde(default)]
        require_mention: bool,
    },
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TransportMode {
    #[default]
    OneShot,
    Persistent,
}

impl TransportMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::OneShot => "one_shot",
            Self::Persistent => "persistent",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "one_shot" | "oneshot" => Some(Self::OneShot),
            "persistent" | "app_server" | "steer" => Some(Self::Persistent),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum DaemonRuntimeSpec {
    Agy {
        cwd: PathBuf,
        executable: PathBuf,
        #[serde(default)]
        conversation: String,
        profile: Id,
        worker: Id,
        models: Vec<String>,
        #[serde(default)]
        add_dirs: Vec<PathBuf>,
        #[serde(default)]
        system_prompt_file: Option<PathBuf>,
        #[serde(default)]
        sandbox: bool,
        #[serde(default)]
        transport: TransportMode,
    },
    /// Reserved P2.1 slot (e.g. `lead-ops` headless Codex App Server).
    Codex {
        cwd: PathBuf,
        executable: PathBuf,
        codex_home: PathBuf,
        #[serde(default)]
        session_id: Option<String>,
        model: String,
        effort: String,
        #[serde(default)]
        fast: bool,
        #[serde(default)]
        transport: TransportMode,
    },
    /// Phase 2.2 desktop-pinned pull listener (e.g. `lead-main`).
    DesktopPull {
        queue_dir: PathBuf,
        conversation: String,
        #[serde(default)]
        transcript_path: Option<PathBuf>,
        #[serde(default)]
        workspace_root: Option<PathBuf>,
        #[serde(default)]
        offline_notice_delay_secs: Option<u64>,
        #[serde(default)]
        mirror_desktop_turns: bool,
        #[serde(default)]
        mirror_scope: MirrorScope,
        #[serde(default)]
        delivery: DesktopDeliveryMode,
        #[serde(default)]
        desktop_reply_mode: DesktopReplyMode,
        #[serde(default)]
        desktop_model: Option<String>,
    },
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DesktopReplyMode {
    #[default]
    Manual,
    Auto,
}

impl DesktopReplyMode {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "manual" => Some(Self::Manual),
            "auto" => Some(Self::Auto),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Manual => "manual",
            Self::Auto => "auto",
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DesktopDeliveryMode {
    #[default]
    Pull,
    Push,
}

impl DesktopDeliveryMode {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "pull" | "desktop_pull" => Some(Self::Pull),
            "push" | "desktop_push" => Some(Self::Push),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pull => "pull",
            Self::Push => "push",
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MirrorScope {
    UserOnly,
    #[default]
    All,
}

impl MirrorScope {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "user_only" | "user-only" | "user" => Some(Self::UserOnly),
            "all" => Some(Self::All),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::UserOnly => "user_only",
            Self::All => "all",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteSpec {
    pub lane_key: String,
    pub channel: Id,
    pub bot_actor: String,
    #[serde(default = "default_trust_domain")]
    pub trust_domain: String,
    #[serde(default)]
    pub mode: LaneMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_badge: Option<ModelBadgeMode>,
    pub surface: RouteSurfaceSpec,
    pub runtime: DaemonRuntimeSpec,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct LocalPeerSpec {
    pub actor_key: String,
    #[serde(default)]
    pub display_name: Option<String>,
    #[serde(default = "default_trust_domain")]
    pub trust_domain: String,
    pub queue_dir: PathBuf,
    #[serde(default)]
    pub conversation: Option<String>,
    #[serde(default)]
    pub transcript_path: Option<PathBuf>,
    #[serde(default)]
    pub workspace_root: Option<PathBuf>,
    #[serde(default)]
    pub delivery: DesktopDeliveryMode,
    #[serde(default)]
    pub desktop_reply_mode: DesktopReplyMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub desktop_model: Option<String>,
    #[serde(default = "default_true")]
    pub enabled: bool,
}

pub(crate) fn extract_conversation_id_from_transcript_path(path: &Path) -> Option<String> {
    let segments: Vec<&str> = path
        .components()
        .filter_map(|c| match c {
            std::path::Component::Normal(s) => s.to_str(),
            _ => None,
        })
        .collect();
    for pair in segments.windows(2) {
        if pair[0] == "brain" {
            let cand = pair[1].trim().to_ascii_lowercase();
            if crate::neon::NeonRoot::valid_id(&cand) {
                return Some(cand);
            }
        }
    }
    for seg in segments.iter().rev() {
        let cand = seg.trim().to_ascii_lowercase();
        if crate::neon::NeonRoot::valid_id(&cand) {
            return Some(cand);
        }
    }
    None
}

impl LocalPeerSpec {
    pub(crate) fn effective_conversation(&self) -> Option<String> {
        if let Some(conv) = self
            .conversation
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Some(conv.to_owned());
        }
        self.transcript_path
            .as_deref()
            .and_then(extract_conversation_id_from_transcript_path)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CloneToRootPolicy {
    #[default]
    OwnerOnly,
    Allowlist,
    SameDomain,
}

impl CloneToRootPolicy {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::OwnerOnly => "owner_only",
            Self::Allowlist => "allowlist",
            Self::SameDomain => "same_domain",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PeerBusConfig {
    #[serde(default)]
    pub allow_cross_domain: Vec<[String; 2]>,
    #[serde(default)]
    pub clone_to_root_policy: CloneToRootPolicy,
    #[serde(default)]
    pub allow_clone_to_roots: Vec<String>,
    #[serde(default = "default_max_hops")]
    pub max_hops: u32,
    #[serde(default = "default_max_auto_turns")]
    pub max_auto_turns: u32,
}

impl Default for PeerBusConfig {
    fn default() -> Self {
        Self {
            allow_cross_domain: Vec::new(),
            clone_to_root_policy: CloneToRootPolicy::OwnerOnly,
            allow_clone_to_roots: Vec::new(),
            max_hops: default_max_hops(),
            max_auto_turns: default_max_auto_turns(),
        }
    }
}

fn default_max_inline_chars() -> usize {
    crate::presentation::OVERFLOW_TOTAL_CHARS
}

fn default_render_diagrams() -> bool {
    true
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelBadgeMode {
    #[default]
    Always,
    OnChange,
    Off,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeliveryConfig {
    #[serde(default = "default_max_inline_chars")]
    pub max_inline_chars: usize,
    #[serde(default = "default_render_diagrams")]
    pub render_diagrams: bool,
    #[serde(default)]
    pub model_badge: ModelBadgeMode,
}

impl Default for DeliveryConfig {
    fn default() -> Self {
        Self {
            max_inline_chars: default_max_inline_chars(),
            render_diagrams: default_render_diagrams(),
            model_badge: ModelBadgeMode::default(),
        }
    }
}

fn default_locale() -> String {
    "auto".to_owned()
}

fn default_reaction_hook_timeout_secs() -> u64 {
    15
}

fn default_federation_reply_ttl_secs() -> u64 {
    1800
}

fn default_federation_clock_skew_secs() -> u64 {
    60
}

fn default_federation_max_body_bytes() -> usize {
    131_072
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct FederationActorRule {
    pub from_actor: String,
    pub to_actor: String,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeTrustTier {
    #[default]
    CrossOwnerPeer,
    SameOwner,
}

impl NodeTrustTier {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::CrossOwnerPeer => "cross_owner_peer",
            Self::SameOwner => "same_owner",
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct FederationNodeConfig {
    pub node_id: String,
    #[serde(default)]
    pub display_name: Option<String>,
    #[serde(default)]
    pub base_url: String,
    #[serde(default)]
    pub trust_tier: NodeTrustTier,
    #[serde(default)]
    pub allowed_trust_domains: Vec<String>,
    #[serde(default)]
    pub tunnel_url: Option<String>,
    #[serde(default)]
    pub keychain_account: Option<String>,
    #[serde(default)]
    pub secret_env: Option<String>,
    #[serde(default)]
    pub cf_access_client_id_account: Option<String>,
    #[serde(default)]
    pub cf_access_client_secret_account: Option<String>,
    #[serde(default)]
    pub cf_access_client_id_env: Option<String>,
    #[serde(default)]
    pub cf_access_client_secret_env: Option<String>,
    #[serde(default)]
    pub allow_outbound_to: Vec<FederationActorRule>,
    #[serde(default)]
    pub allow_inbound_from: Vec<FederationActorRule>,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct FederationConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub node_id: String,
    #[serde(default)]
    pub display_name: Option<String>,
    #[serde(default)]
    pub listen_addr: String,
    #[serde(default)]
    pub keychain_service: Option<String>,
    #[serde(default = "default_federation_reply_ttl_secs")]
    pub default_reply_ttl_secs: u64,
    #[serde(default = "default_federation_clock_skew_secs")]
    pub max_clock_skew_secs: u64,
    #[serde(default = "default_federation_max_body_bytes")]
    pub max_body_bytes: usize,
    #[serde(default)]
    pub nodes: Vec<FederationNodeConfig>,
}

impl Default for FederationConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            node_id: String::new(),
            display_name: None,
            listen_addr: String::new(),
            keychain_service: None,
            default_reply_ttl_secs: default_federation_reply_ttl_secs(),
            max_clock_skew_secs: default_federation_clock_skew_secs(),
            max_body_bytes: default_federation_max_body_bytes(),
            nodes: Vec::new(),
        }
    }
}

pub const MAX_NODE_DISPLAY_NAME_CHARS: usize = 40;

/// Sanitize a human-friendly node display name: strips control characters and
/// Discord markdown control tokens, collapses whitespace, and truncates to
/// `MAX_NODE_DISPLAY_NAME_CHARS` Unicode scalar values.
pub fn sanitize_node_display_name(raw: &str) -> Option<String> {
    let cleaned: String = raw
        .chars()
        .filter_map(|c| {
            if c.is_control() {
                Some(' ')
            } else if matches!(c, '*' | '`' | '_' | '~' | '|' | '[' | ']' | '<' | '>') {
                None
            } else {
                Some(c)
            }
        })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    let clipped: String = cleaned
        .chars()
        .take(MAX_NODE_DISPLAY_NAME_CHARS)
        .collect::<String>()
        .trim()
        .to_owned();
    (!clipped.is_empty()).then_some(clipped)
}

/// Returns `true` when `s` starts with a leading emoji/pictograph/symbol scalar.
pub fn starts_with_display_emoji(s: &str) -> bool {
    s.trim().chars().next().is_some_and(|c| {
        matches!(
            c,
            '\u{1F300}'..='\u{1FAFF}'
                | '\u{1F1E6}'..='\u{1F1FF}'
                | '\u{2600}'..='\u{27BF}'
                | '\u{2300}'..='\u{23FF}'
                | '\u{2B00}'..='\u{2BFF}'
        )
    })
}

/// Format a node label for Discord UI without duplicating the default `🖥️ ` icon
/// when the friendly name already begins with a custom emoji.
pub fn format_node_display_label(display_name: Option<&str>, fallback: &str) -> String {
    if let Some(clean) = display_name.and_then(sanitize_node_display_name) {
        if starts_with_display_emoji(&clean) {
            return clean;
        }
        return format!("🖥️ {clean}");
    }
    let fb = sanitize_node_display_name(fallback).unwrap_or_else(|| fallback.trim().to_owned());
    if starts_with_display_emoji(&fb) {
        fb
    } else {
        format!("🖥️ {fb}")
    }
}

/// Strip a leading default `🖥️ ` prefix when swapping in a status dot (e.g. `🔴`).
pub fn strip_default_node_icon(label: &str) -> &str {
    label
        .strip_prefix("🖥️ ")
        .or_else(|| label.strip_prefix("🖥 "))
        .unwrap_or(label)
        .trim()
}

/// Render a node heading with the icon outside bold markers (e.g. `🖥️ **Local**`
/// or `🏠 **Home Mac**`) so Discord bold typography stays crisp.
pub fn format_bold_node_heading(label: &str) -> String {
    let trimmed = label.trim();
    if let Some(rest) = trimmed.strip_prefix("🖥️ ") {
        return format!("🖥️ **{}**", rest.trim());
    }
    if let Some(rest) = trimmed.strip_prefix("🖥 ") {
        return format!("🖥 **{}**", rest.trim());
    }
    if starts_with_display_emoji(trimmed)
        && let Some((icon, rest)) = trimmed.split_once(char::is_whitespace)
    {
        let tail = rest.trim();
        if !tail.is_empty() {
            return format!("{icon} **{tail}**");
        }
    }
    format!("**{trimmed}**")
}

pub fn is_valid_federation_node_id(raw: &str) -> bool {
    let bytes = raw.as_bytes();
    if bytes.is_empty() || bytes.len() > 32 {
        return false;
    }
    if !(bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit()) {
        return false;
    }
    bytes[1..]
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'-'))
}

pub fn is_valid_federation_actor_name(raw: &str) -> bool {
    !raw.is_empty()
        && raw.len() <= 64
        && !raw.contains(':')
        && !raw.chars().any(|c| c.is_control() || c.is_whitespace())
}

pub fn is_allowed_private_listen_ip(ip: std::net::IpAddr) -> bool {
    match ip {
        std::net::IpAddr::V4(v4) => {
            if v4.is_unspecified() || v4.is_broadcast() || v4.is_multicast() {
                return false;
            }
            let octets = v4.octets();
            let is_tailscale_cgnat = octets[0] == 100 && (octets[1] & 0xC0) == 64;
            v4.is_loopback() || v4.is_private() || is_tailscale_cgnat
        }
        std::net::IpAddr::V6(v6) => v6.is_loopback(),
    }
}

pub fn validate_federation_listen_addr(raw: &str) -> Result<std::net::SocketAddr> {
    let trimmed = raw.trim();
    let addr: std::net::SocketAddr = trimmed
        .parse()
        .map_err(|_| "federation_listen_addr_invalid")?;
    if !is_allowed_private_listen_ip(addr.ip()) {
        return Err("federation_listen_addr_forbidden");
    }
    Ok(addr)
}

fn is_valid_secret_env_name(raw: &str) -> bool {
    let bytes = raw.as_bytes();
    if bytes.is_empty() || bytes.len() > 128 {
        return false;
    }
    if !(bytes[0].is_ascii_alphabetic() || bytes[0] == b'_') {
        return false;
    }
    bytes[1..]
        .iter()
        .all(|b| b.is_ascii_alphanumeric() || *b == b'_')
}

fn is_valid_federation_base_url(raw: &str) -> bool {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.chars().any(|c| c.is_control() || c.is_whitespace())
        || trimmed.contains('?')
        || trimmed.contains('#')
    {
        return false;
    }
    let Some(rest) = trimmed
        .strip_prefix("http://")
        .or_else(|| trimmed.strip_prefix("https://"))
    else {
        return false;
    };
    let host_port = rest.split('/').next().unwrap_or("");
    !host_port.is_empty() && !host_port.contains('@')
}

pub fn is_valid_federation_tunnel_url(raw: &str) -> bool {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.chars().any(|c| c.is_control() || c.is_whitespace())
        || trimmed.contains('?')
        || trimmed.contains('#')
    {
        return false;
    }
    let (is_tls, rest) = if let Some(r) = trimmed.strip_prefix("wss://") {
        (true, r)
    } else if let Some(r) = trimmed.strip_prefix("ws://") {
        (false, r)
    } else {
        return false;
    };
    let (authority, path) = match rest.split_once('/') {
        Some((auth, tail)) => (auth, format!("/{tail}")),
        None => (rest, String::new()),
    };
    if authority.is_empty() || authority.contains('@') {
        return false;
    }
    if !path.is_empty() && path != "/v1/federation/tunnel" {
        return false;
    }
    let host = if let Some(after_bracket) = authority.strip_prefix('[') {
        let Some((ipv6, port_part)) = after_bracket.split_once(']') else {
            return false;
        };
        if !port_part.is_empty() {
            let Some(p) = port_part.strip_prefix(':') else {
                return false;
            };
            if p.parse::<u16>().is_err() {
                return false;
            }
        }
        ipv6
    } else if let Some((h, p)) = authority.rsplit_once(':') {
        if p.parse::<u16>().is_err() {
            return false;
        }
        h
    } else {
        authority
    };
    if host.is_empty() {
        return false;
    }
    if is_tls {
        return true;
    }
    if host.eq_ignore_ascii_case("localhost") {
        return true;
    }
    host.parse::<std::net::IpAddr>()
        .is_ok_and(is_allowed_private_listen_ip)
}

fn is_valid_optional_cred_ref(
    keychain_service: Option<&str>,
    account: Option<&str>,
    env_name: Option<&str>,
) -> bool {
    let has_account = account
        .is_some_and(|a| !a.trim().is_empty() && !a.chars().any(char::is_control))
        && keychain_service.is_some_and(|s| !s.trim().is_empty());
    let has_env = env_name.is_some_and(is_valid_secret_env_name);
    if account.is_some() && !has_account {
        return false;
    }
    if env_name.is_some() && !has_env {
        return false;
    }
    has_account || has_env
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ReactionHookSpec {
    pub emoji: String,
    pub command: Vec<String>,
    #[serde(default)]
    pub ack_emoji: Option<String>,
    #[serde(default)]
    pub fail_emoji: Option<String>,
    #[serde(default = "default_reaction_hook_timeout_secs")]
    pub timeout_sec: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum LifecycleHookEvent {
    CloneArchive,
    CloneRevive,
}

impl LifecycleHookEvent {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::CloneArchive => "clone_archive",
            Self::CloneRevive => "clone_revive",
        }
    }
}

fn default_lifecycle_hook_timeout_secs() -> u64 {
    15
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct LifecycleHookSpec {
    pub event: LifecycleHookEvent,
    pub command: Vec<String>,
    #[serde(default = "default_lifecycle_hook_timeout_secs")]
    pub timeout_sec: u64,
}

fn default_cockpit_debounce_secs() -> u64 {
    5
}

fn default_cockpit_refresh_secs() -> u64 {
    60
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CockpitConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    pub bot: String,
    pub channel: Id,
    #[serde(default = "default_true")]
    pub include_federation: bool,
    #[serde(default = "default_cockpit_debounce_secs")]
    pub debounce_secs: u64,
    #[serde(default = "default_cockpit_refresh_secs")]
    pub refresh_interval_secs: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct WatchdogConfig {
    #[serde(default = "default_true")]
    pub notify_discord: bool,
    #[serde(default)]
    pub infra_actor: Option<String>,
    #[serde(default)]
    pub strategy_actor: Option<String>,
}

impl Default for WatchdogConfig {
    fn default() -> Self {
        Self {
            notify_discord: true,
            infra_actor: None,
            strategy_actor: None,
        }
    }
}

pub const MAX_TRUSTED_ADMIN_BOTS: usize = 2;
pub const MAX_TRUSTED_DELEGATES: usize = 4;

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TrustedDelegateSpec {
    pub user: Id,
    #[serde(default)]
    pub label: Option<String>,
    #[serde(default)]
    pub all_private_solo: bool,
    #[serde(default)]
    pub lanes: Vec<String>,
    #[serde(default = "default_true")]
    pub allow_clone_threads: bool,
    #[serde(default = "default_true")]
    pub allow_readonly_slash: bool,
    #[serde(default)]
    pub allow_ops_slash: bool,
}

pub const DEFAULT_MEDIA_CONCURRENCY: usize = 2;
pub const MAX_MEDIA_CONCURRENCY: usize = 8;
pub const DEFAULT_MEDIA_AUDIO_MAX_BYTES: u64 = 15 * 1024 * 1024;
pub const MAX_MEDIA_AUDIO_MAX_BYTES: u64 = 25 * 1024 * 1024;
pub const DEFAULT_MEDIA_AUDIO_MAX_DURATION_SECS: u32 = 1800;
pub const MAX_MEDIA_AUDIO_MAX_DURATION_SECS: u32 = 7200;
pub const DEFAULT_MEDIA_AUDIO_TIMEOUT_SECS: u64 = 30;
pub const MAX_MEDIA_AUDIO_TIMEOUT_SECS: u64 = 120;
pub const DEFAULT_MEDIA_AUDIO_MAX_TRANSCRIPT_CHARS: usize = 12_000;
pub const MAX_MEDIA_PROVIDERS: usize = 6;
pub const MAX_CUSTOM_VOCABULARY_TERMS: usize = 1_000;

fn default_media_concurrency() -> usize {
    DEFAULT_MEDIA_CONCURRENCY
}

fn default_media_audio_max_bytes() -> u64 {
    DEFAULT_MEDIA_AUDIO_MAX_BYTES
}

fn default_media_audio_max_duration_secs() -> u32 {
    DEFAULT_MEDIA_AUDIO_MAX_DURATION_SECS
}

fn default_media_audio_timeout_secs() -> u64 {
    DEFAULT_MEDIA_AUDIO_TIMEOUT_SECS
}

fn default_media_audio_max_transcript_chars() -> usize {
    DEFAULT_MEDIA_AUDIO_MAX_TRANSCRIPT_CHARS
}

fn default_gemini_base_url() -> String {
    "https://generativelanguage.googleapis.com".to_owned()
}

fn default_gemini_transcribe_model() -> String {
    "gemini-3.5-transcribe".to_owned()
}

fn default_openai_base_url() -> String {
    "https://api.openai.com/v1".to_owned()
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum EchoTranscriptMode {
    Trace,
    #[default]
    #[serde(alias = "reply", alias = "smart")]
    ReplySubtext,
    Off,
}

impl EchoTranscriptMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Trace => "trace",
            Self::ReplySubtext => "reply_subtext",
            Self::Off => "off",
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum GeminiTranscribeMode {
    #[default]
    Smart,
    Verbatim,
}

impl GeminiTranscribeMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Smart => "smart",
            Self::Verbatim => "verbatim",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SecretRefConfig {
    pub service: String,
    pub account: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum MediaAudioProviderSpec {
    GeminiInteractions {
        #[serde(default = "default_gemini_base_url")]
        base_url: String,
        #[serde(default = "default_gemini_transcribe_model")]
        model: String,
        #[serde(default)]
        api_key_secret: Option<SecretRefConfig>,
        #[serde(default)]
        api_key_env: Option<String>,
        #[serde(default)]
        mode: GeminiTranscribeMode,
        #[serde(default)]
        language_codes: Vec<String>,
        #[serde(default)]
        custom_vocabulary: Vec<String>,
        #[serde(default)]
        diarization: bool,
        #[serde(default)]
        word_timestamps: bool,
        #[serde(default)]
        timeout_secs: Option<u64>,
    },
    OpenaiCompatible {
        #[serde(default = "default_openai_base_url")]
        base_url: String,
        model: String,
        #[serde(default)]
        api_key_secret: Option<SecretRefConfig>,
        #[serde(default)]
        api_key_env: Option<String>,
        #[serde(default)]
        language: Option<String>,
        #[serde(default)]
        prompt: Option<String>,
        #[serde(default)]
        timeout_secs: Option<u64>,
    },
    Cli {
        command: PathBuf,
        #[serde(default)]
        args: Vec<String>,
        #[serde(default)]
        timeout_secs: Option<u64>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct MediaAudioConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub echo_transcript: EchoTranscriptMode,
    #[serde(default = "default_media_audio_max_bytes")]
    pub max_bytes: u64,
    #[serde(default = "default_media_audio_max_duration_secs")]
    pub max_duration_secs: u32,
    #[serde(default = "default_media_audio_timeout_secs")]
    pub timeout_secs: u64,
    #[serde(default = "default_media_audio_max_transcript_chars")]
    pub max_transcript_chars: usize,
    #[serde(default)]
    pub providers: Vec<MediaAudioProviderSpec>,
}

impl Default for MediaAudioConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            echo_transcript: EchoTranscriptMode::ReplySubtext,
            max_bytes: DEFAULT_MEDIA_AUDIO_MAX_BYTES,
            max_duration_secs: DEFAULT_MEDIA_AUDIO_MAX_DURATION_SECS,
            timeout_secs: DEFAULT_MEDIA_AUDIO_TIMEOUT_SECS,
            max_transcript_chars: DEFAULT_MEDIA_AUDIO_MAX_TRANSCRIPT_CHARS,
            providers: Vec::new(),
        }
    }
}

fn default_image_guard_warn() -> usize {
    100
}
fn default_image_guard_high() -> usize {
    200
}
fn default_image_guard_urgent() -> usize {
    260
}
fn default_image_guard_idle_debounce_secs() -> u64 {
    900
}
fn default_image_guard_urgent_idle_secs() -> u64 {
    120
}
fn default_image_guard_failure_cooldown_secs() -> u64 {
    3600
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct MediaImageGuardConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_image_guard_warn")]
    pub warn_images: usize,
    #[serde(default = "default_image_guard_high")]
    pub high_images: usize,
    #[serde(default = "default_image_guard_urgent")]
    pub urgent_images: usize,
    #[serde(default = "default_image_guard_idle_debounce_secs")]
    pub idle_debounce_secs: u64,
    #[serde(default = "default_image_guard_urgent_idle_secs")]
    pub urgent_idle_secs: u64,
    #[serde(default = "default_true")]
    pub auto_compact_headless: bool,
    #[serde(default = "default_image_guard_failure_cooldown_secs")]
    pub failure_cooldown_secs: u64,
}

impl Default for MediaImageGuardConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            warn_images: default_image_guard_warn(),
            high_images: default_image_guard_high(),
            urgent_images: default_image_guard_urgent(),
            idle_debounce_secs: default_image_guard_idle_debounce_secs(),
            urgent_idle_secs: default_image_guard_urgent_idle_secs(),
            auto_compact_headless: true,
            failure_cooldown_secs: default_image_guard_failure_cooldown_secs(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct MediaConfig {
    #[serde(default = "default_media_concurrency")]
    pub concurrency: usize,
    #[serde(default)]
    pub retain_media: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retain_dir: Option<PathBuf>,
    #[serde(default)]
    pub audio: MediaAudioConfig,
    #[serde(default)]
    pub image_guard: MediaImageGuardConfig,
}

impl Default for MediaConfig {
    fn default() -> Self {
        Self {
            concurrency: DEFAULT_MEDIA_CONCURRENCY,
            retain_media: false,
            retain_dir: None,
            audio: MediaAudioConfig::default(),
            image_guard: MediaImageGuardConfig::default(),
        }
    }
}

impl MediaConfig {
    /// Resolve the optional side-channel media retention root directory.
    /// Returns `None` when retention is disabled (preserving rolling 20-turn cleanup).
    pub fn effective_retain_dir(&self, state_dir: &Path) -> Option<PathBuf> {
        if let Some(ref custom) = self.retain_dir {
            return Some(custom.clone());
        }
        if self.retain_media {
            return Some(state_dir.join("retained-media"));
        }
        None
    }
}

pub const DEFAULT_INGRESS_MAX_AUDIO_BYTES: u64 = 15 * 1024 * 1024;
pub const MAX_INGRESS_AUDIO_BYTES: u64 = 15 * 1024 * 1024;
pub const DEFAULT_INGRESS_DISCORD_ATTACH_MAX_BYTES: u64 = 9_961_472; // 9.5 MiB
pub const MAX_INGRESS_DISCORD_ATTACH_MAX_BYTES: u64 = 9_961_472;
pub const DEFAULT_INGRESS_WAIT_ROUTE_MS: u64 = 4_000;
pub const MAX_INGRESS_WAIT_ROUTE_MS: u64 = 25_000;
pub const MAX_INGRESS_TOKENS: usize = 16;
pub const MAX_INGRESS_ALIASES_PER_ACTOR: usize = 16;
pub const DEFAULT_INGRESS_REQ_PER_MIN: u32 = 20;
pub const DEFAULT_INGRESS_REQ_PER_HOUR: u32 = 150;
pub const DEFAULT_INGRESS_TURNS_PER_DAY: u32 = 600;
pub const DEFAULT_INGRESS_AUDIO_BYTES_PER_DAY: u64 = 300 * 1024 * 1024;
pub const DEFAULT_INGRESS_SOFT_WARN_PERCENT: u8 = 50;

fn default_ingress_max_audio_bytes() -> u64 {
    DEFAULT_INGRESS_MAX_AUDIO_BYTES
}

fn default_ingress_discord_attach_max_bytes() -> u64 {
    DEFAULT_INGRESS_DISCORD_ATTACH_MAX_BYTES
}

fn default_ingress_wait_route_ms() -> u64 {
    DEFAULT_INGRESS_WAIT_ROUTE_MS
}

fn default_ingress_req_per_min() -> u32 {
    DEFAULT_INGRESS_REQ_PER_MIN
}

fn default_ingress_req_per_hour() -> u32 {
    DEFAULT_INGRESS_REQ_PER_HOUR
}

fn default_ingress_turns_per_day() -> u32 {
    DEFAULT_INGRESS_TURNS_PER_DAY
}

fn default_ingress_audio_bytes_per_day() -> u64 {
    DEFAULT_INGRESS_AUDIO_BYTES_PER_DAY
}

fn default_ingress_soft_warn_percent() -> u8 {
    DEFAULT_INGRESS_SOFT_WARN_PERCENT
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct IngressRateLimitConfig {
    #[serde(default = "default_ingress_req_per_min")]
    pub max_requests_per_minute: u32,
    #[serde(default = "default_ingress_req_per_hour")]
    pub max_requests_per_hour: u32,
    #[serde(default = "default_ingress_turns_per_day")]
    pub max_turns_per_day: u32,
    #[serde(default = "default_ingress_audio_bytes_per_day")]
    pub max_audio_bytes_per_day: u64,
    #[serde(default = "default_ingress_soft_warn_percent")]
    pub soft_warn_percent: u8,
}

impl Default for IngressRateLimitConfig {
    fn default() -> Self {
        Self {
            max_requests_per_minute: DEFAULT_INGRESS_REQ_PER_MIN,
            max_requests_per_hour: DEFAULT_INGRESS_REQ_PER_HOUR,
            max_turns_per_day: DEFAULT_INGRESS_TURNS_PER_DAY,
            max_audio_bytes_per_day: DEFAULT_INGRESS_AUDIO_BYTES_PER_DAY,
            soft_warn_percent: DEFAULT_INGRESS_SOFT_WARN_PERCENT,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct IngressTokenConfig {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_secret: Option<SecretRefConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_env: Option<String>,
    pub default_target: String,
    #[serde(default)]
    pub allowed_trust_domains: Vec<String>,
    #[serde(default)]
    pub allowed_targets: Vec<String>,
    #[serde(default = "default_true")]
    pub allow_clones: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limits: Option<IngressRateLimitConfig>,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct IngressConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub listen_addr: String,
    #[serde(default = "default_ingress_max_audio_bytes")]
    pub max_audio_bytes: u64,
    #[serde(default = "default_ingress_discord_attach_max_bytes")]
    pub discord_attach_max_bytes: u64,
    #[serde(default = "default_ingress_wait_route_ms")]
    pub default_wait_route_ms: u64,
    #[serde(default = "default_true")]
    pub echo_audio_attachment: bool,
    #[serde(default)]
    pub limits: IngressRateLimitConfig,
    #[serde(default)]
    pub aliases: BTreeMap<String, Vec<String>>,
    #[serde(default)]
    pub tokens: Vec<IngressTokenConfig>,
}

impl Default for IngressConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            listen_addr: String::new(),
            max_audio_bytes: DEFAULT_INGRESS_MAX_AUDIO_BYTES,
            discord_attach_max_bytes: DEFAULT_INGRESS_DISCORD_ATTACH_MAX_BYTES,
            default_wait_route_ms: DEFAULT_INGRESS_WAIT_ROUTE_MS,
            echo_audio_attachment: true,
            limits: IngressRateLimitConfig::default(),
            aliases: BTreeMap::new(),
            tokens: Vec::new(),
        }
    }
}

fn is_valid_ingress_token_id(raw: &str) -> bool {
    !raw.is_empty()
        && raw.len() <= 48
        && raw
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
}

fn validate_ingress_limits(limits: &IngressRateLimitConfig) -> Result<()> {
    if limits.max_requests_per_minute == 0
        || limits.max_requests_per_hour == 0
        || limits.max_turns_per_day == 0
        || limits.max_audio_bytes_per_day < 1024
        || limits.soft_warn_percent > 100
    {
        return Err("daemon_ingress_config");
    }
    Ok(())
}

fn validate_ingress_config(cfg: &IngressConfig, routes: &[CompiledRoute]) -> Result<()> {
    if !(1024..=MAX_INGRESS_AUDIO_BYTES).contains(&cfg.max_audio_bytes)
        || cfg.discord_attach_max_bytes > MAX_INGRESS_DISCORD_ATTACH_MAX_BYTES
        || cfg.default_wait_route_ms > MAX_INGRESS_WAIT_ROUTE_MS
        || cfg.tokens.len() > MAX_INGRESS_TOKENS
    {
        return Err("daemon_ingress_config");
    }
    validate_ingress_limits(&cfg.limits)?;
    for (actor, list) in &cfg.aliases {
        if actor.trim().is_empty() || actor.len() > 64 || list.len() > MAX_INGRESS_ALIASES_PER_ACTOR
        {
            return Err("daemon_ingress_config");
        }
        for alias in list {
            let trimmed = alias.trim();
            if trimmed.is_empty()
                || trimmed.chars().count() > 64
                || alias.chars().any(char::is_control)
            {
                return Err("daemon_ingress_config");
            }
        }
    }
    if !cfg.enabled {
        return Ok(());
    }
    let addr: std::net::SocketAddr = cfg
        .listen_addr
        .trim()
        .parse()
        .map_err(|_| "ingress_listen_addr_not_loopback")?;
    if !addr.ip().is_loopback() || addr.port() == 0 {
        return Err("ingress_listen_addr_not_loopback");
    }
    if cfg.tokens.is_empty() {
        return Err("daemon_ingress_config");
    }
    let mut seen_ids = BTreeSet::new();
    for tok in &cfg.tokens {
        if !is_valid_ingress_token_id(&tok.id) || !seen_ids.insert(tok.id.as_str()) {
            return Err("daemon_ingress_config");
        }
        if tok.token_secret.is_some() && tok.token_env.is_some() {
            return Err("daemon_ingress_config");
        }
        let has_secret = tok.token_secret.as_ref().is_some_and(is_valid_secret_ref);
        let has_env = tok
            .token_env
            .as_deref()
            .is_some_and(is_valid_secret_env_name);
        if (tok.token_secret.is_some() && !has_secret)
            || (tok.token_env.is_some() && !has_env)
            || (!has_secret && !has_env)
        {
            return Err("daemon_ingress_config");
        }
        if let Some(ref lim) = tok.limits {
            validate_ingress_limits(lim)?;
        }
        if tok.allowed_trust_domains.is_empty() {
            return Err("daemon_ingress_config");
        }
        let mut allowed_domains = BTreeSet::new();
        for dom in &tok.allowed_trust_domains {
            let trimmed = dom.trim();
            if trimmed.is_empty() || is_restricted_shared_domain(trimmed) {
                return Err("daemon_ingress_config");
            }
            allowed_domains.insert(trimmed.to_owned());
        }
        let allowed_targets: BTreeSet<&str> = tok
            .allowed_targets
            .iter()
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .collect();
        let default_actor = tok.default_target.trim();
        let Some(default_route) = routes.iter().find(|r| {
            r.spec.mode == LaneMode::Active
                && matches!(r.spec.surface, RouteSurfaceSpec::PrivateSolo)
                && r.bot.actor_key == default_actor
        }) else {
            return Err("ingress_default_target_invalid");
        };
        if is_restricted_shared_domain(&default_route.spec.trust_domain)
            || !allowed_domains.contains(&default_route.spec.trust_domain)
        {
            return Err("ingress_default_target_forbidden");
        }
        if !allowed_targets.is_empty() && !allowed_targets.contains(default_actor) {
            return Err("ingress_default_target_forbidden");
        }
    }
    Ok(())
}

fn is_valid_secret_ref(secret: &SecretRefConfig) -> bool {
    let valid_part = |s: &str| {
        !s.is_empty() && s.len() <= 128 && !s.chars().any(|c| c.is_control() || c.is_whitespace())
    };
    valid_part(&secret.service) && valid_part(&secret.account)
}

fn is_valid_media_http_base_url(raw: &str) -> bool {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.len() > 512
        || trimmed.chars().any(|c| c.is_control() || c.is_whitespace())
    {
        return false;
    }
    let lower = trimmed.to_ascii_lowercase();
    if let Some(rest) = lower.strip_prefix("https://") {
        let host = rest.split('/').next().unwrap_or("");
        return !host.is_empty();
    }
    crate::daemon::media::is_loopback_http_url(trimmed)
}

fn is_valid_lang_code(raw: &str) -> bool {
    !raw.is_empty()
        && raw.len() <= 24
        && raw.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
}

fn is_valid_cli_arg_templates(arg: &str) -> bool {
    let mut rest = arg;
    while let Some(open) = rest.find("{{") {
        let after = &rest[open + 2..];
        let Some(close) = after.find("}}") else {
            return false;
        };
        let key = &after[..close];
        if !matches!(
            key,
            "attachment_path" | "mime_type" | "language" | "max_chars"
        ) {
            return false;
        }
        rest = &after[close + 2..];
    }
    !rest.contains("}}")
}

fn validate_media_config(cfg: &MediaConfig) -> Result<()> {
    if !(1..=MAX_MEDIA_CONCURRENCY).contains(&cfg.concurrency) {
        return Err("daemon_media_config");
    }
    let ig = &cfg.image_guard;
    if !(1..=10_000).contains(&ig.warn_images)
        || !(ig.warn_images.saturating_add(1)..=10_000).contains(&ig.high_images)
        || !(ig.high_images..=10_000).contains(&ig.urgent_images)
        || !(30..=86_400).contains(&ig.idle_debounce_secs)
        || !(10..=ig.idle_debounce_secs).contains(&ig.urgent_idle_secs)
        || !(60..=86_400).contains(&ig.failure_cooldown_secs)
    {
        return Err("daemon_media_config");
    }
    if let Some(ref retain_dir) = cfg.retain_dir
        && !valid_abs_no_parent(retain_dir)
    {
        return Err("daemon_media_config");
    }
    let audio = &cfg.audio;
    if !(1024..=MAX_MEDIA_AUDIO_MAX_BYTES).contains(&audio.max_bytes)
        || !(1..=MAX_MEDIA_AUDIO_MAX_DURATION_SECS).contains(&audio.max_duration_secs)
        || !(1..=MAX_MEDIA_AUDIO_TIMEOUT_SECS).contains(&audio.timeout_secs)
        || !(256..=64_000).contains(&audio.max_transcript_chars)
        || audio.providers.len() > MAX_MEDIA_PROVIDERS
    {
        return Err("daemon_media_config");
    }
    if audio.enabled && audio.providers.is_empty() {
        return Err("daemon_media_config");
    }
    for provider in &audio.providers {
        match provider {
            MediaAudioProviderSpec::GeminiInteractions {
                base_url,
                model,
                api_key_secret,
                api_key_env,
                mode,
                language_codes,
                custom_vocabulary,
                diarization,
                word_timestamps,
                timeout_secs,
            } => {
                if timeout_secs.is_some_and(|t| !(1..=MAX_MEDIA_AUDIO_TIMEOUT_SECS).contains(&t)) {
                    return Err("daemon_media_config");
                }
                if !is_valid_media_http_base_url(base_url) {
                    return Err("daemon_media_config");
                }
                let m = model.trim();
                if m.is_empty()
                    || m.len() > 128
                    || !m
                        .bytes()
                        .all(|b| b.is_ascii_graphic() && !matches!(b, b'/' | b'\\' | b'?'))
                {
                    return Err("daemon_media_config");
                }
                if api_key_secret.is_some() && api_key_env.is_some() {
                    return Err("daemon_media_config");
                }
                let has_secret = api_key_secret.as_ref().is_some_and(is_valid_secret_ref);
                let has_env = api_key_env.as_deref().is_some_and(is_valid_secret_env_name);
                if (api_key_secret.is_some() && !has_secret)
                    || (api_key_env.is_some() && !has_env)
                    || (!has_secret && !has_env)
                {
                    return Err("daemon_media_config");
                }
                if language_codes.len() > 16
                    || language_codes.iter().any(|l| !is_valid_lang_code(l))
                {
                    return Err("daemon_media_config");
                }
                if custom_vocabulary.len() > MAX_CUSTOM_VOCABULARY_TERMS
                    || custom_vocabulary.iter().any(|w| {
                        let tw = w.trim();
                        tw.is_empty() || tw.chars().count() > 128 || w.chars().any(char::is_control)
                    })
                {
                    return Err("daemon_media_config");
                }
                // Official Gemini 3.5 Transcribe constraints: custom_vocabulary and Smart mode
                // cannot be combined with diarization or word-level timestamps.
                if (!custom_vocabulary.is_empty() || *mode == GeminiTranscribeMode::Smart)
                    && (*diarization || *word_timestamps)
                {
                    return Err("daemon_media_config");
                }
            }
            MediaAudioProviderSpec::OpenaiCompatible {
                base_url,
                model,
                api_key_secret,
                api_key_env,
                language,
                prompt,
                timeout_secs,
            } => {
                if timeout_secs.is_some_and(|t| !(1..=MAX_MEDIA_AUDIO_TIMEOUT_SECS).contains(&t)) {
                    return Err("daemon_media_config");
                }
                if !is_valid_media_http_base_url(base_url) {
                    return Err("daemon_media_config");
                }
                let m = model.trim();
                if m.is_empty() || m.len() > 128 || model.chars().any(char::is_control) {
                    return Err("daemon_media_config");
                }
                if api_key_secret.is_some() && api_key_env.is_some() {
                    return Err("daemon_media_config");
                }
                if let Some(s) = api_key_secret.as_ref()
                    && !is_valid_secret_ref(s)
                {
                    return Err("daemon_media_config");
                }
                if let Some(e) = api_key_env.as_deref()
                    && !is_valid_secret_env_name(e)
                {
                    return Err("daemon_media_config");
                }
                if base_url.trim().to_ascii_lowercase().starts_with("https://")
                    && api_key_secret.is_none()
                    && api_key_env.is_none()
                {
                    return Err("daemon_media_config");
                }
                if let Some(l) = language.as_deref()
                    && !is_valid_lang_code(l)
                {
                    return Err("daemon_media_config");
                }
                if let Some(p) = prompt.as_deref()
                    && (p.chars().count() > 2000 || p.contains('\0'))
                {
                    return Err("daemon_media_config");
                }
            }
            MediaAudioProviderSpec::Cli {
                command,
                args,
                timeout_secs,
            } => {
                if timeout_secs.is_some_and(|t| !(1..=MAX_MEDIA_AUDIO_TIMEOUT_SECS).contains(&t)) {
                    return Err("daemon_media_config");
                }
                if !valid_abs_no_parent(command) || args.len() > 32 {
                    return Err("daemon_media_config");
                }
                if args
                    .iter()
                    .any(|a| a.contains('\0') || !is_valid_cli_arg_templates(a))
                {
                    return Err("daemon_media_config");
                }
            }
        }
    }
    Ok(())
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DaemonConfig {
    pub version: u32,
    #[serde(default = "default_locale")]
    pub locale: String,
    pub guild: Id,
    pub owner: Id,
    #[serde(default)]
    pub guild_owner: Option<Id>,
    #[serde(default)]
    pub trusted_admin_bots: Vec<Id>,
    #[serde(default)]
    pub trusted_delegates: Vec<TrustedDelegateSpec>,
    #[serde(default = "default_true")]
    pub notify_replied_user: bool,
    pub state_dir: PathBuf,
    pub legacy_config: Option<PathBuf>,
    #[serde(default)]
    pub probe_external_volumes: Vec<PathBuf>,
    #[serde(default)]
    pub desktop_socket: Option<PathBuf>,
    #[serde(default)]
    pub quota: QuotaConfig,
    #[serde(default)]
    pub watchdog: WatchdogConfig,
    #[serde(default)]
    pub cockpit: Option<CockpitConfig>,
    #[serde(default)]
    pub peer_bus: PeerBusConfig,
    #[serde(default)]
    pub delivery: DeliveryConfig,
    #[serde(default)]
    pub media: MediaConfig,
    #[serde(default)]
    pub ingress: Option<IngressConfig>,
    #[serde(default)]
    pub local_peers: Vec<LocalPeerSpec>,
    #[serde(default)]
    pub reaction_hooks: Vec<ReactionHookSpec>,
    #[serde(default)]
    pub lifecycle_hooks: Vec<LifecycleHookSpec>,
    #[serde(default)]
    pub federation: Option<FederationConfig>,
    pub bots: Vec<BotSpec>,
    pub routes: Vec<RouteSpec>,
}

impl DaemonConfig {
    /// Expected Discord server `owner_id` for fail-closed guild-scope checks.
    /// Defaults to `self.owner` when `guild_owner` is omitted.
    pub fn effective_guild_owner(&self) -> Id {
        self.guild_owner.unwrap_or(self.owner)
    }

    /// Canonical sorted set of explicitly pinned managed-bot administrator IDs.
    /// Empty by default (zero relaxation).
    pub fn trusted_admin_bot_set(&self) -> BTreeSet<u64> {
        self.trusted_admin_bots.iter().map(|id| id.get()).collect()
    }

    /// Canonical sorted decimal string list for audit surfacing.
    pub fn trusted_admin_bot_strings(&self) -> Vec<String> {
        self.trusted_admin_bot_set()
            .into_iter()
            .map(|id| id.to_string())
            .collect()
    }

    /// Canonical sorted decimal string list of configured delegate human IDs.
    pub fn trusted_delegate_user_strings(&self) -> Vec<String> {
        self.trusted_delegates
            .iter()
            .map(|d| d.user.get())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .map(|id| id.to_string())
            .collect()
    }

    /// Sanitized audit representation of configured `trusted_delegates`.
    pub fn trusted_delegate_audit_json(&self) -> Vec<Value> {
        self.trusted_delegates
            .iter()
            .map(|d| {
                let mut obj = serde_json::json!({
                    "user": d.user.get().to_string(),
                    "scope": if d.all_private_solo { "all_private_solo" } else { "lanes" },
                    "lanes": d.lanes,
                    "allow_clone_threads": d.allow_clone_threads,
                    "allow_readonly_slash": d.allow_readonly_slash,
                    "allow_ops_slash": d.allow_ops_slash,
                });
                if let Some(label) = d.label.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                    obj["label"] = serde_json::json!(label);
                }
                obj
            })
            .collect()
    }

    /// Parse a native multi-bot `DaemonConfig` (`version: 1`).
    pub fn from_json_bytes(raw: &[u8]) -> Result<Self> {
        serde_json::from_slice(raw).map_err(|_| "config_schema")
    }
}

#[derive(Clone, Debug)]
pub struct CompiledRoute {
    pub spec: RouteSpec,
    pub bot: BotSpec,
    pub collab: Option<CollabRoute>,
}

#[derive(Clone, Debug)]
pub(crate) struct HotDaemonState {
    pub(crate) route_deliveries: BTreeMap<String, DesktopDeliveryMode>,
    pub(crate) route_reply_modes: BTreeMap<String, DesktopReplyMode>,
    pub(crate) route_desktop_models: BTreeMap<String, Option<String>>,
    pub(crate) ephemeral_deliveries: BTreeMap<String, DesktopDeliveryMode>,
    pub(crate) local_peers: BTreeMap<String, LocalPeerSpec>,
    pub(crate) lifecycle_hooks: Vec<LifecycleHookSpec>,
    pub(crate) reaction_hooks: Vec<ReactionHookSpec>,
    pub(crate) peer_bus: PeerBusConfig,
    pub(crate) jobs_dir: Option<PathBuf>,
    pub(crate) disabled_quota_pools: BTreeSet<String>,
    pub(crate) media: MediaConfig,
    pub(crate) delivery_model_badge: ModelBadgeMode,
    pub(crate) route_model_badges: BTreeMap<String, Option<ModelBadgeMode>>,
    pub(crate) federation_display_name: Option<String>,
    pub(crate) federation_node_display_names: BTreeMap<String, Option<String>>,
    pub(crate) ingress_aliases: BTreeMap<String, Vec<String>>,
    pub(crate) ingress_limits: IngressRateLimitConfig,
    pub(crate) ingress_token_limits: BTreeMap<String, Option<IngressRateLimitConfig>>,
    pub(crate) ingress_echo_audio: bool,
    pub(crate) ingress_wait_route_ms: u64,
    pub(crate) ingress_channel_names: BTreeMap<u64, String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct HotReloadReport {
    pub(crate) reloaded_fields: Vec<String>,
    pub(crate) restart_required: Vec<String>,
    pub(crate) cleared_ephemeral_count: usize,
    pub(crate) touched_actors: Vec<String>,
}

#[derive(Clone, Debug)]
pub struct ValidatedDaemon {
    pub config: DaemonConfig,
    pub(crate) config_path: Option<PathBuf>,
    pub locale_setting: crate::i18n::LocaleSetting,
    pub default_locale: crate::i18n::Locale,
    pub bots: BTreeMap<String, BotSpec>,
    pub local_peers: BTreeMap<String, LocalPeerSpec>,
    pub routes: Vec<CompiledRoute>,
    pub(crate) hot: Arc<RwLock<HotDaemonState>>,
}

impl ValidatedDaemon {
    pub fn compile(cfg: DaemonConfig) -> Result<Self> {
        if cfg.version != 1 || cfg.bots.is_empty() || cfg.routes.is_empty() {
            return Err("daemon_config");
        }
        if cfg.guild_owner == Some(cfg.guild) {
            return Err("daemon_guild_owner_config");
        }
        if cfg.trusted_admin_bots.len() > MAX_TRUSTED_ADMIN_BOTS {
            return Err("daemon_trusted_admin_bots_config");
        }
        let effective_guild_owner = cfg.effective_guild_owner();
        let mut trusted_admin_set = BTreeSet::new();
        for admin_bot in &cfg.trusted_admin_bots {
            if *admin_bot == cfg.guild
                || *admin_bot == cfg.owner
                || *admin_bot == effective_guild_owner
                || !trusted_admin_set.insert(admin_bot.get())
            {
                return Err("daemon_trusted_admin_bots_config");
            }
        }
        let locale_setting = crate::i18n::LocaleSetting::parse_config(&cfg.locale)?;
        let default_locale = locale_setting.resolve_background();
        let mut bots = BTreeMap::new();
        let mut bot_ids = BTreeSet::new();
        for bot in &cfg.bots {
            let probe = ActorRef {
                kind: ActorKind::Root,
                actor_key: bot.actor_key.clone(),
                transport_bot_id: bot.bot.get(),
                parent_actor: None,
                trust_domain: default_trust_domain(),
            };
            if !probe.valid()
                || bot.bot == cfg.owner
                || bot.bot == cfg.guild
                || cfg.guild_owner == Some(bot.bot)
                || bot.keychain_service.trim().is_empty()
                || bot.keychain_account.trim().is_empty()
                || !bot_ids.insert(bot.bot.get())
                || bots.insert(bot.actor_key.clone(), bot.clone()).is_some()
            {
                return Err("daemon_bot_config");
            }
            let mut seen_cmds = BTreeSet::new();
            for cmd in &bot.slash_commands {
                if !seen_cmds.insert(*cmd) {
                    return Err("daemon_bot_config");
                }
            }
            if let Some(prefix) = &bot.slash_description_prefix
                && (prefix.chars().any(char::is_control) || prefix.chars().count() > 16)
            {
                return Err("daemon_bot_config");
            }
        }

        for bot in &cfg.bots {
            let mut seen_viewers = BTreeSet::new();
            for viewer in &bot.readonly_slash_viewers {
                if !seen_viewers.insert(viewer.get())
                    || *viewer == cfg.guild
                    || bot_ids.contains(&viewer.get())
                {
                    return Err("daemon_bot_config");
                }
            }
        }

        if cfg.quota.cache_ttl_secs == 0 {
            return Err("daemon_quota_config");
        }
        if !(2_000..=50_000).contains(&cfg.delivery.max_inline_chars) {
            return Err("daemon_delivery_config");
        }
        if !(1..=20).contains(&cfg.peer_bus.max_hops)
            || !(1..=24).contains(&cfg.peer_bus.max_auto_turns)
        {
            return Err("daemon_peer_bus_config");
        }
        for pair in &cfg.peer_bus.allow_cross_domain {
            if pair[0].trim().is_empty()
                || pair[1].trim().is_empty()
                || is_restricted_shared_domain(&pair[0])
                || is_restricted_shared_domain(&pair[1])
            {
                return Err("daemon_peer_bus_config");
            }
        }
        let mut local_peers = BTreeMap::new();
        for lp in &cfg.local_peers {
            let probe = ActorRef {
                kind: ActorKind::Clone,
                actor_key: lp.actor_key.clone(),
                transport_bot_id: 1,
                parent_actor: Some("owner".to_owned()),
                trust_domain: lp.trust_domain.clone(),
            };
            if !probe.valid()
                || lp.trust_domain.trim().is_empty()
                || bots.contains_key(&lp.actor_key)
                || !valid_abs_no_parent(&lp.queue_dir)
                || lp
                    .conversation
                    .as_deref()
                    .is_some_and(|c| !crate::neon::NeonRoot::valid_id(c.trim()))
                || lp
                    .transcript_path
                    .as_deref()
                    .is_some_and(|p| !valid_abs_no_parent(p))
                || lp
                    .workspace_root
                    .as_deref()
                    .is_some_and(|p| !valid_abs_no_parent(p))
            {
                return Err("daemon_local_peer_config");
            }
            if lp.enabled
                && lp.delivery == DesktopDeliveryMode::Push
                && lp.effective_conversation().is_none()
            {
                return Err("daemon_local_peer_push_missing_conversation");
            }
            if is_restricted_shared_domain(&lp.trust_domain) {
                return Err("restricted_local_peer_forbidden");
            }
            if lp.desktop_reply_mode == DesktopReplyMode::Auto
                && is_restricted_shared_domain(&lp.trust_domain)
            {
                return Err("daemon_desktop_reply_mode_forbidden");
            }
            if lp
                .desktop_model
                .as_deref()
                .is_some_and(|m| !crate::neon::is_valid_desktop_model(m))
            {
                return Err("daemon_desktop_model_invalid");
            }
            if local_peers
                .insert(lp.actor_key.clone(), lp.clone())
                .is_some()
            {
                return Err("daemon_local_peer_config");
            }
        }
        for opt_path in [
            cfg.quota.agy_executable.as_deref(),
            cfg.quota.grok_executable.as_deref(),
            cfg.quota.grok_cache_path.as_deref(),
            cfg.quota.codex_cache_path.as_deref(),
            cfg.quota.jobs_dir.as_deref(),
        ]
        .into_iter()
        .flatten()
        {
            if !valid_abs_no_parent(opt_path) {
                return Err("daemon_quota_config");
            }
        }

        if let Some(sock) = &cfg.desktop_socket
            && !valid_abs_no_parent(sock)
        {
            return Err("daemon_socket_invalid");
        }
        let mut disabled_quota_pools = BTreeSet::new();
        for raw in &cfg.quota.disabled_pools {
            let norm = raw.trim().to_ascii_lowercase();
            if !matches!(norm.as_str(), "agy" | "codex" | "grok") {
                return Err("daemon_quota_config");
            }
            disabled_quota_pools.insert(norm);
        }
        let mut seen_hook_emojis = BTreeSet::new();
        for hook in &cfg.reaction_hooks {
            let emoji = hook.emoji.trim();
            if emoji.is_empty()
                || emoji.len() > 64
                || emoji.chars().any(|c| c.is_control() || c.is_whitespace())
                || !seen_hook_emojis.insert(emoji.to_owned())
            {
                return Err("daemon_reaction_hook_config");
            }
            let Some(exe) = hook.command.first() else {
                return Err("daemon_reaction_hook_config");
            };
            if !valid_abs_no_parent(Path::new(exe))
                || hook
                    .command
                    .iter()
                    .any(|a| a.contains('\0') || a.chars().any(char::is_control))
            {
                return Err("daemon_reaction_hook_config");
            }
            if let Some(ref ack) = hook.ack_emoji {
                let a = ack.trim();
                if a.is_empty()
                    || a.len() > 64
                    || a.chars().any(|c| {
                        c.is_control() || c.is_whitespace() || matches!(c, '/' | '?' | '#')
                    })
                {
                    return Err("daemon_reaction_hook_config");
                }
            }
            if let Some(ref fail) = hook.fail_emoji {
                let f = fail.trim();
                if f.is_empty()
                    || f.len() > 64
                    || f.chars().any(|c| {
                        c.is_control() || c.is_whitespace() || matches!(c, '/' | '?' | '#')
                    })
                {
                    return Err("daemon_reaction_hook_config");
                }
            }
            if !(1..=120).contains(&hook.timeout_sec) {
                return Err("daemon_reaction_hook_config");
            }
        }
        let mut seen_lifecycle_hooks = BTreeSet::new();
        for hook in &cfg.lifecycle_hooks {
            let Some(exe) = hook.command.first() else {
                return Err("daemon_lifecycle_hook_config");
            };
            if !valid_abs_no_parent(Path::new(exe))
                || hook
                    .command
                    .iter()
                    .any(|a| a.contains('\0') || a.chars().any(char::is_control))
                || !(1..=60).contains(&hook.timeout_sec)
                || !seen_lifecycle_hooks.insert((hook.event, hook.command.clone()))
            {
                return Err("daemon_lifecycle_hook_config");
            }
        }
        let mut seen_lanes = BTreeSet::new();
        let mut seen_bot_channel = BTreeSet::new();
        let mut solo_or_shared_channels = BTreeSet::new();
        let mut collab_channels = BTreeSet::new();
        let mut routes = Vec::with_capacity(cfg.routes.len());

        for spec in &cfg.routes {
            if spec.lane_key.trim().is_empty()
                || spec.lane_key.chars().any(char::is_control)
                || !seen_lanes.insert(spec.lane_key.clone())
                || spec.trust_domain.trim().is_empty()
                || cfg.guild_owner == Some(spec.channel)
            {
                return Err("daemon_route_config");
            }
            if trusted_admin_set.contains(&spec.channel.get()) {
                return Err("daemon_trusted_admin_bots_config");
            }
            let Some(bot) = bots.get(&spec.bot_actor) else {
                return Err("daemon_route_unknown_bot");
            };
            if spec.mode.is_live() && !bot.enabled {
                return Err("daemon_route_bot_disabled");
            }
            if let DaemonRuntimeSpec::Agy {
                add_dirs,
                system_prompt_file,
                ..
            } = &spec.runtime
            {
                for dir in add_dirs {
                    if !valid_abs_no_parent(dir) {
                        return Err("daemon_add_dir_invalid");
                    }
                }
                if let Some(prompt_path) = system_prompt_file
                    && !valid_abs_no_parent(prompt_path)
                {
                    return Err("daemon_system_prompt_invalid");
                }
            }
            if let DaemonRuntimeSpec::DesktopPull {
                queue_dir,
                conversation,
                transcript_path,
                workspace_root,
                desktop_model,
                ..
            } = &spec.runtime
            {
                if !valid_abs_no_parent(queue_dir) || conversation.trim().is_empty() {
                    return Err("daemon_desktop_config_invalid");
                }
                if let Some(tp) = transcript_path
                    && !valid_abs_no_parent(tp)
                {
                    return Err("daemon_transcript_path_invalid");
                }
                if let Some(ws) = workspace_root
                    && !valid_abs_no_parent(ws)
                {
                    return Err("daemon_workspace_root_invalid");
                }
                if desktop_model
                    .as_deref()
                    .is_some_and(|m| !crate::neon::is_valid_desktop_model(m))
                {
                    return Err("daemon_desktop_model_invalid");
                }
            }

            let restricted = is_restricted_shared_domain(&spec.trust_domain);
            let is_shared_locked = matches!(spec.surface, RouteSurfaceSpec::SharedLocked { .. });
            if restricted && !is_shared_locked {
                return Err("restricted_surface_forbidden");
            }
            if matches!(
                spec.runtime,
                DaemonRuntimeSpec::DesktopPull {
                    mirror_desktop_turns: true,
                    ..
                }
            ) && (restricted
                || is_shared_locked
                || !matches!(spec.surface, RouteSurfaceSpec::PrivateSolo))
            {
                return Err("desktop_mirror_surface_forbidden");
            }
            if matches!(
                spec.runtime,
                DaemonRuntimeSpec::DesktopPull {
                    desktop_reply_mode: DesktopReplyMode::Auto,
                    ..
                }
            ) && (restricted
                || is_shared_locked
                || !matches!(spec.surface, RouteSurfaceSpec::PrivateSolo))
            {
                return Err("daemon_desktop_reply_mode_forbidden");
            }
            if let RouteSurfaceSpec::SharedLocked {
                allowed_senders, ..
            } = &spec.surface
            {
                if allowed_senders.is_empty()
                    || allowed_senders.iter().any(|id| bot_ids.contains(&id.get()))
                {
                    return Err("shared_senders_invalid");
                }
                if matches!(spec.runtime, DaemonRuntimeSpec::Codex { fast: true, .. }) {
                    return Err("shared_fast_forbidden");
                }
            }

            let collab = match &spec.surface {
                RouteSurfaceSpec::PrivateSolo => {
                    if spec.mode.is_live() {
                        if collab_channels.contains(&spec.channel.get())
                            || !solo_or_shared_channels.insert(spec.channel.get())
                        {
                            return Err("daemon_channel_collision");
                        }
                        if !seen_bot_channel.insert((bot.actor_key.clone(), spec.channel.get())) {
                            return Err("daemon_duplicate_binding");
                        }
                    }
                    None
                }
                RouteSurfaceSpec::SharedLocked { .. } => {
                    if spec.mode.is_live() {
                        if collab_channels.contains(&spec.channel.get())
                            || !solo_or_shared_channels.insert(spec.channel.get())
                        {
                            return Err("daemon_channel_collision");
                        }
                        if !seen_bot_channel.insert((bot.actor_key.clone(), spec.channel.get())) {
                            return Err("daemon_duplicate_binding");
                        }
                    }
                    None
                }
                RouteSurfaceSpec::PrivateCollab {
                    peers,
                    external_peers,
                    max_hops,
                    max_auto_turns,
                    deliver_to_home,
                    escalation_channel_id,
                } => {
                    if restricted {
                        return Err("restricted_surface_forbidden");
                    }
                    if spec.mode.is_live() {
                        if solo_or_shared_channels.contains(&spec.channel.get())
                            || !seen_bot_channel.insert((bot.actor_key.clone(), spec.channel.get()))
                        {
                            return Err("daemon_channel_collision");
                        }
                        collab_channels.insert(spec.channel.get());
                    }
                    let mut all_peers = Vec::with_capacity(peers.len() + external_peers.len());
                    for key in peers {
                        let Some(peer_bot) = bots.get(key) else {
                            return Err("collab_peer_unknown");
                        };
                        all_peers.push(CollabPeerConfig {
                            actor_key: peer_bot.actor_key.clone(),
                            bot: peer_bot.bot,
                            display_name: None,
                        });
                    }
                    all_peers.extend(external_peers.iter().cloned());
                    let cc = CollabChannelConfig {
                        channel: spec.channel,
                        trust_domain: spec.trust_domain.clone(),
                        peers: all_peers,
                        max_hops: *max_hops,
                        max_auto_turns: *max_auto_turns,
                        deliver_to_home: *deliver_to_home,
                        escalation_channel_id: *escalation_channel_id,
                    };
                    Some(build_collab_route(
                        cfg.guild,
                        cfg.owner,
                        bot.bot,
                        &bot.actor_key,
                        None,
                        &cc,
                    )?)
                }
            };
            routes.push(CompiledRoute {
                spec: spec.clone(),
                bot: bot.clone(),
                collab,
            });
        }

        // Validate optional watchdog routing overrides against configured bot actor keys.
        for raw in [
            cfg.watchdog.infra_actor.as_deref(),
            cfg.watchdog.strategy_actor.as_deref(),
        ]
        .into_iter()
        .flatten()
        {
            let key = raw.trim();
            if key.is_empty() || !bots.contains_key(key) {
                return Err("daemon_watchdog_config");
            }
        }

        // Validate optional single-message Live Cockpit config (strictly dedicated PrivateSolo channel).
        if let Some(ref ck) = cfg.cockpit {
            if trusted_admin_set.contains(&ck.channel.get()) {
                return Err("daemon_trusted_admin_bots_config");
            }
            if ck.enabled {
                let bot_key = ck.bot.trim();
                let Some(bot_spec) = bots.get(bot_key) else {
                    return Err("daemon_cockpit_config");
                };
                if !bot_spec.enabled
                    || !(1..=60).contains(&ck.debounce_secs)
                    || !(15..=600).contains(&ck.refresh_interval_secs)
                    || ck.channel == cfg.guild
                    || ck.channel == cfg.owner
                    || bots.values().any(|b| b.bot == ck.channel)
                {
                    return Err("daemon_cockpit_config");
                }
                for r in &routes {
                    if r.spec.channel == ck.channel {
                        if matches!(
                            r.spec.surface,
                            RouteSurfaceSpec::SharedLocked { .. }
                                | RouteSurfaceSpec::PrivateCollab { .. }
                        ) || is_restricted_shared_domain(&r.spec.trust_domain)
                        {
                            return Err("cockpit_channel_forbidden");
                        }
                        return Err("cockpit_channel_conflict");
                    }
                }
            }
        }

        if cfg.trusted_delegates.len() > MAX_TRUSTED_DELEGATES {
            return Err("daemon_trusted_delegates_config");
        }
        if !cfg.trusted_delegates.is_empty() {
            let mut forbidden_ids: BTreeSet<u64> = BTreeSet::new();
            forbidden_ids.insert(cfg.owner.get());
            forbidden_ids.insert(cfg.guild.get());
            forbidden_ids.extend(bot_ids.iter().copied());
            forbidden_ids.extend(trusted_admin_set.iter().copied());
            for r in &routes {
                forbidden_ids.insert(r.spec.channel.get());
                if let RouteSurfaceSpec::PrivateCollab { external_peers, .. } = &r.spec.surface {
                    for peer in external_peers {
                        forbidden_ids.insert(peer.bot.get());
                    }
                }
            }
            if let Some(ref ck) = cfg.cockpit {
                forbidden_ids.insert(ck.channel.get());
            }
            let route_by_key: BTreeMap<&str, &CompiledRoute> = routes
                .iter()
                .map(|r| (r.spec.lane_key.as_str(), r))
                .collect();
            let mut seen_delegates = BTreeSet::new();
            for d in &cfg.trusted_delegates {
                if !seen_delegates.insert(d.user.get()) || forbidden_ids.contains(&d.user.get()) {
                    return Err("daemon_trusted_delegates_config");
                }
                if let Some(raw_label) = d.label.as_deref() {
                    let trimmed = raw_label.trim();
                    if trimmed.is_empty()
                        || trimmed.chars().count() > 32
                        || raw_label
                            .chars()
                            .any(|c| c.is_control() || matches!(c, '[' | ']' | '|'))
                    {
                        return Err("daemon_trusted_delegates_config");
                    }
                }
                let valid_scope = (d.all_private_solo && d.lanes.is_empty())
                    || (!d.all_private_solo && !d.lanes.is_empty());
                if !valid_scope {
                    return Err("daemon_trusted_delegates_config");
                }
                let mut seen_lanes = BTreeSet::new();
                for lane_key in &d.lanes {
                    if !seen_lanes.insert(lane_key.as_str()) {
                        return Err("daemon_trusted_delegates_config");
                    }
                    let Some(target_route) = route_by_key.get(lane_key.as_str()) else {
                        return Err("daemon_trusted_delegates_config");
                    };
                    if !matches!(target_route.spec.surface, RouteSurfaceSpec::PrivateSolo)
                        || is_restricted_shared_domain(&target_route.spec.trust_domain)
                    {
                        return Err("daemon_trusted_delegates_config");
                    }
                }
            }
        }

        // Validate optional zero-trust federation config only when enabled.
        if let Some(ref fed) = cfg.federation
            && fed.enabled
        {
            if !is_valid_federation_node_id(&fed.node_id) {
                return Err("federation_node_id_invalid");
            }
            let any_outbound_tunnel = fed.nodes.iter().any(|n| n.tunnel_url.is_some());
            if fed.listen_addr.trim().is_empty() {
                if !any_outbound_tunnel {
                    return Err("federation_listen_addr_invalid");
                }
            } else {
                let _ = validate_federation_listen_addr(&fed.listen_addr)?;
            }
            if !(1..=86_400).contains(&fed.default_reply_ttl_secs)
                || !(5..=600).contains(&fed.max_clock_skew_secs)
                || !(1024..=1_048_576).contains(&fed.max_body_bytes)
            {
                return Err("daemon_federation_config");
            }
            if let Some(ref svc) = fed.keychain_service
                && (svc.trim().is_empty() || svc.chars().any(char::is_control))
            {
                return Err("daemon_federation_config");
            }
            let mut seen_nodes = BTreeSet::new();
            for node in &fed.nodes {
                let base_non_empty = !node.base_url.trim().is_empty();
                let tunnel_valid = node
                    .tunnel_url
                    .as_deref()
                    .is_none_or(is_valid_federation_tunnel_url);
                let has_endpoint = base_non_empty
                    || node.tunnel_url.is_some()
                    || node.trust_tier == NodeTrustTier::SameOwner;
                if !is_valid_federation_node_id(&node.node_id)
                    || node.node_id == fed.node_id
                    || !seen_nodes.insert(node.node_id.clone())
                    || (base_non_empty && !is_valid_federation_base_url(&node.base_url))
                    || !tunnel_valid
                    || !has_endpoint
                {
                    return Err("daemon_federation_config");
                }
                let has_keychain = node
                    .keychain_account
                    .as_deref()
                    .is_some_and(|a| !a.trim().is_empty() && !a.chars().any(char::is_control))
                    && fed
                        .keychain_service
                        .as_deref()
                        .is_some_and(|s| !s.trim().is_empty());
                let has_env = node
                    .secret_env
                    .as_deref()
                    .is_some_and(is_valid_secret_env_name);
                if !has_keychain && !has_env {
                    return Err("daemon_federation_config");
                }
                let any_cf_id = node.cf_access_client_id_account.is_some()
                    || node.cf_access_client_id_env.is_some();
                let any_cf_secret = node.cf_access_client_secret_account.is_some()
                    || node.cf_access_client_secret_env.is_some();
                if any_cf_id || any_cf_secret {
                    if !any_cf_id || !any_cf_secret {
                        return Err("daemon_federation_config");
                    }
                    if !is_valid_optional_cred_ref(
                        fed.keychain_service.as_deref(),
                        node.cf_access_client_id_account.as_deref(),
                        node.cf_access_client_id_env.as_deref(),
                    ) || !is_valid_optional_cred_ref(
                        fed.keychain_service.as_deref(),
                        node.cf_access_client_secret_account.as_deref(),
                        node.cf_access_client_secret_env.as_deref(),
                    ) {
                        return Err("daemon_federation_config");
                    }
                }
                for dom in &node.allowed_trust_domains {
                    let trimmed = dom.trim();
                    if trimmed.is_empty()
                        || trimmed.len() > 64
                        || trimmed.chars().any(|c| c.is_control() || c.is_whitespace())
                    {
                        return Err("daemon_federation_config");
                    }
                    if is_restricted_shared_domain(trimmed) {
                        return Err("restricted_federation_forbidden");
                    }
                }
                for rule in node
                    .allow_outbound_to
                    .iter()
                    .chain(node.allow_inbound_from.iter())
                {
                    if !is_valid_federation_actor_name(&rule.from_actor)
                        || !is_valid_federation_actor_name(&rule.to_actor)
                    {
                        return Err("daemon_federation_config");
                    }
                }
                for rule in &node.allow_outbound_to {
                    if let Some(dom) = local_peers
                        .get(&rule.from_actor)
                        .map(|lp| lp.trust_domain.as_str())
                        .or_else(|| {
                            routes
                                .iter()
                                .find(|r| {
                                    r.spec.mode.is_live() && r.bot.actor_key == rule.from_actor
                                })
                                .map(|r| r.spec.trust_domain.as_str())
                        })
                        && is_restricted_shared_domain(dom)
                    {
                        return Err("restricted_federation_forbidden");
                    }
                }
                for rule in &node.allow_inbound_from {
                    if let Some(dom) = local_peers
                        .get(&rule.to_actor)
                        .map(|lp| lp.trust_domain.as_str())
                        .or_else(|| {
                            routes
                                .iter()
                                .find(|r| r.spec.mode.is_live() && r.bot.actor_key == rule.to_actor)
                                .map(|r| r.spec.trust_domain.as_str())
                        })
                        && is_restricted_shared_domain(dom)
                    {
                        return Err("restricted_federation_forbidden");
                    }
                }
            }
        }

        validate_media_config(&cfg.media)?;
        if let Some(ref ingress_cfg) = cfg.ingress {
            validate_ingress_config(ingress_cfg, &routes)?;
        }
        let ingress_aliases = cfg
            .ingress
            .as_ref()
            .map(|c| c.aliases.clone())
            .unwrap_or_default();
        let ingress_limits = cfg
            .ingress
            .as_ref()
            .map(|c| c.limits.clone())
            .unwrap_or_default();
        let ingress_token_limits: BTreeMap<String, Option<IngressRateLimitConfig>> = cfg
            .ingress
            .as_ref()
            .map(|c| {
                c.tokens
                    .iter()
                    .map(|t| (t.id.clone(), t.limits.clone()))
                    .collect()
            })
            .unwrap_or_default();
        let ingress_echo_audio = cfg
            .ingress
            .as_ref()
            .map(|c| c.echo_audio_attachment)
            .unwrap_or(true);
        let ingress_wait_route_ms = cfg
            .ingress
            .as_ref()
            .map(|c| c.default_wait_route_ms)
            .unwrap_or(DEFAULT_INGRESS_WAIT_ROUTE_MS);

        let mut route_deliveries = BTreeMap::new();
        let mut route_reply_modes = BTreeMap::new();
        let mut route_desktop_models = BTreeMap::new();
        let mut route_model_badges = BTreeMap::new();
        for route in &routes {
            route_model_badges.insert(route.spec.lane_key.clone(), route.spec.model_badge);
            if let DaemonRuntimeSpec::DesktopPull {
                delivery,
                desktop_reply_mode,
                desktop_model,
                ..
            } = &route.spec.runtime
            {
                route_deliveries.insert(route.spec.lane_key.clone(), *delivery);
                route_reply_modes.insert(route.spec.lane_key.clone(), *desktop_reply_mode);
                let norm_model = desktop_model
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned);
                route_desktop_models.insert(route.spec.lane_key.clone(), norm_model);
            }
        }
        let federation_display_name = cfg
            .federation
            .as_ref()
            .and_then(|f| f.display_name.as_deref())
            .and_then(sanitize_node_display_name);
        let federation_node_display_names: BTreeMap<String, Option<String>> = cfg
            .federation
            .as_ref()
            .map(|f| {
                f.nodes
                    .iter()
                    .map(|n| {
                        (
                            n.node_id.clone(),
                            n.display_name
                                .as_deref()
                                .and_then(sanitize_node_display_name),
                        )
                    })
                    .collect()
            })
            .unwrap_or_default();
        let hot = Arc::new(RwLock::new(HotDaemonState {
            route_deliveries,
            route_reply_modes,
            route_desktop_models,
            ephemeral_deliveries: BTreeMap::new(),
            local_peers: local_peers.clone(),
            lifecycle_hooks: cfg.lifecycle_hooks.clone(),
            reaction_hooks: cfg.reaction_hooks.clone(),
            peer_bus: cfg.peer_bus.clone(),
            jobs_dir: cfg.quota.jobs_dir.clone(),
            disabled_quota_pools,
            media: cfg.media.clone(),
            delivery_model_badge: cfg.delivery.model_badge,
            route_model_badges,
            federation_display_name,
            federation_node_display_names,
            ingress_aliases,
            ingress_limits,
            ingress_token_limits,
            ingress_echo_audio,
            ingress_wait_route_ms,
            ingress_channel_names: BTreeMap::new(),
        }));
        let compiled = Self {
            config: cfg,
            config_path: None,
            locale_setting,
            default_locale,
            bots,
            local_peers,
            routes,
            hot,
        };
        let pb = &compiled.config.peer_bus;
        let mut seen_allow_roots = BTreeSet::new();
        for actor in &pb.allow_clone_to_roots {
            if actor.is_empty()
                || actor.chars().any(|c| c.is_control() || c.is_whitespace())
                || !seen_allow_roots.insert(actor.as_str())
                || !compiled.bots.contains_key(actor)
            {
                return Err("daemon_peer_bus_config");
            }
            let Some(dom) = compiled.actor_trust_domain(actor) else {
                return Err("daemon_peer_bus_config");
            };
            if is_restricted_shared_domain(dom) || compiled.actor_solo_channel(actor).is_none() {
                return Err("daemon_peer_bus_config");
            }
        }
        match pb.clone_to_root_policy {
            CloneToRootPolicy::Allowlist if pb.allow_clone_to_roots.is_empty() => {
                return Err("daemon_peer_bus_config");
            }
            CloneToRootPolicy::OwnerOnly | CloneToRootPolicy::SameDomain
                if !pb.allow_clone_to_roots.is_empty() =>
            {
                return Err("daemon_peer_bus_config");
            }
            _ => {}
        }
        Ok(compiled)
    }

    pub fn with_config_path(mut self, path: PathBuf) -> Self {
        self.config_path = Some(path);
        self
    }

    pub fn config_path(&self) -> Option<&Path> {
        self.config_path.as_deref()
    }

    pub(crate) fn ephemeral_delivery(&self, actor_key: &str) -> Option<DesktopDeliveryMode> {
        self.hot
            .read()
            .ok()?
            .ephemeral_deliveries
            .get(actor_key)
            .copied()
    }

    pub(crate) fn set_ephemeral_delivery(&self, actor_key: &str, mode: DesktopDeliveryMode) {
        if let Ok(mut hot) = self.hot.write() {
            hot.ephemeral_deliveries.insert(actor_key.to_owned(), mode);
        }
    }

    pub(crate) fn effective_route_delivery(
        &self,
        lane_key: &str,
        actor_key: &str,
        fallback: DesktopDeliveryMode,
    ) -> DesktopDeliveryMode {
        if let Ok(hot) = self.hot.read() {
            if let Some(m) = hot.ephemeral_deliveries.get(actor_key) {
                return *m;
            }
            if let Some(m) = hot.route_deliveries.get(lane_key) {
                return *m;
            }
        }
        fallback
    }

    pub(crate) fn effective_local_peer_delivery(
        &self,
        actor_key: &str,
        fallback: DesktopDeliveryMode,
    ) -> DesktopDeliveryMode {
        if let Ok(hot) = self.hot.read() {
            if let Some(m) = hot.ephemeral_deliveries.get(actor_key) {
                return *m;
            }
            if let Some(lp) = hot.local_peers.get(actor_key) {
                return lp.delivery;
            }
        }
        fallback
    }

    pub fn hot_default_model_badge(&self) -> ModelBadgeMode {
        self.hot
            .read()
            .map(|h| h.delivery_model_badge)
            .unwrap_or(self.config.delivery.model_badge)
    }

    pub fn effective_route_model_badge(&self, lane_key: &str) -> ModelBadgeMode {
        if let Ok(hot) = self.hot.read() {
            if let Some(Some(mode)) = hot.route_model_badges.get(lane_key) {
                return *mode;
            }
            return hot.delivery_model_badge;
        }
        self.config.delivery.model_badge
    }

    pub fn effective_clone_model_badge(&self, owner_bot: &str) -> ModelBadgeMode {
        if let Some(route) = self.routes.iter().find(|r| {
            r.spec.mode.is_live()
                && r.bot.actor_key == owner_bot
                && matches!(r.spec.surface, RouteSurfaceSpec::PrivateSolo)
        }) {
            return self.effective_route_model_badge(&route.spec.lane_key);
        }
        self.hot_default_model_badge()
    }

    pub(crate) fn effective_route_reply_mode(
        &self,
        lane_key: &str,
        fallback: DesktopReplyMode,
    ) -> DesktopReplyMode {
        if let Ok(hot) = self.hot.read()
            && let Some(m) = hot.route_reply_modes.get(lane_key)
        {
            return *m;
        }
        fallback
    }

    pub(crate) fn effective_local_peer_reply_mode(
        &self,
        actor_key: &str,
        fallback: DesktopReplyMode,
    ) -> DesktopReplyMode {
        if let Ok(hot) = self.hot.read()
            && let Some(lp) = hot.local_peers.get(actor_key)
        {
            return lp.desktop_reply_mode;
        }
        fallback
    }

    pub(crate) fn effective_route_desktop_model(
        &self,
        lane_key: &str,
        fallback: Option<&str>,
    ) -> Option<String> {
        if let Ok(hot) = self.hot.read()
            && let Some(m) = hot.route_desktop_models.get(lane_key)
        {
            return m.clone();
        }
        fallback
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    }

    pub(crate) fn effective_local_peer_desktop_model(
        &self,
        actor_key: &str,
        fallback: Option<&str>,
    ) -> Option<String> {
        if let Ok(hot) = self.hot.read()
            && let Some(lp) = hot.local_peers.get(actor_key)
        {
            return lp
                .desktop_model
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
        }
        fallback
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    }

    pub(crate) fn hot_local_peer(&self, actor_key: &str) -> Option<LocalPeerSpec> {
        self.hot.read().ok()?.local_peers.get(actor_key).cloned()
    }

    pub(crate) fn hot_enabled_local_peers(&self) -> Vec<LocalPeerSpec> {
        self.hot
            .read()
            .map(|h| {
                h.local_peers
                    .values()
                    .filter(|p| p.enabled)
                    .cloned()
                    .collect()
            })
            .unwrap_or_default()
    }

    pub(crate) fn hot_lifecycle_hooks(&self) -> Vec<LifecycleHookSpec> {
        self.hot
            .read()
            .map(|h| h.lifecycle_hooks.clone())
            .unwrap_or_else(|_| self.config.lifecycle_hooks.clone())
    }

    pub(crate) fn hot_reaction_hooks(&self) -> Vec<ReactionHookSpec> {
        self.hot
            .read()
            .map(|h| h.reaction_hooks.clone())
            .unwrap_or_else(|_| self.config.reaction_hooks.clone())
    }

    pub(crate) fn hot_peer_bus(&self) -> PeerBusConfig {
        self.hot
            .read()
            .map(|h| h.peer_bus.clone())
            .unwrap_or_else(|_| self.config.peer_bus.clone())
    }

    pub(crate) fn effective_jobs_dir(&self) -> Option<PathBuf> {
        self.hot
            .read()
            .map(|h| h.jobs_dir.clone())
            .unwrap_or_else(|_| self.config.quota.jobs_dir.clone())
    }

    pub(crate) fn effective_disabled_quota_pools(&self) -> BTreeSet<String> {
        self.hot
            .read()
            .map(|h| h.disabled_quota_pools.clone())
            .unwrap_or_else(|_| {
                self.config
                    .quota
                    .disabled_pools
                    .iter()
                    .map(|s| s.trim().to_ascii_lowercase())
                    .collect()
            })
    }

    pub(crate) fn hot_media(&self) -> MediaConfig {
        self.hot
            .read()
            .map(|h| h.media.clone())
            .unwrap_or_else(|_| self.config.media.clone())
    }

    pub(crate) fn hot_ingress_aliases(&self) -> BTreeMap<String, Vec<String>> {
        self.hot
            .read()
            .map(|h| h.ingress_aliases.clone())
            .unwrap_or_else(|_| {
                self.config
                    .ingress
                    .as_ref()
                    .map(|c| c.aliases.clone())
                    .unwrap_or_default()
            })
    }

    pub(crate) fn hot_ingress_limits_for_token(&self, token_id: &str) -> IngressRateLimitConfig {
        if let Ok(hot) = self.hot.read() {
            if let Some(Some(lim)) = hot.ingress_token_limits.get(token_id) {
                return lim.clone();
            }
            return hot.ingress_limits.clone();
        }
        self.config
            .ingress
            .as_ref()
            .and_then(|c| {
                c.tokens
                    .iter()
                    .find(|t| t.id == token_id)
                    .and_then(|t| t.limits.clone())
                    .or_else(|| Some(c.limits.clone()))
            })
            .unwrap_or_default()
    }

    pub(crate) fn hot_ingress_echo_audio(&self) -> bool {
        self.hot
            .read()
            .map(|h| h.ingress_echo_audio)
            .unwrap_or_else(|_| {
                self.config
                    .ingress
                    .as_ref()
                    .map(|c| c.echo_audio_attachment)
                    .unwrap_or(true)
            })
    }

    pub(crate) fn hot_ingress_wait_route_ms(&self) -> u64 {
        self.hot
            .read()
            .map(|h| h.ingress_wait_route_ms)
            .unwrap_or_else(|_| {
                self.config
                    .ingress
                    .as_ref()
                    .map(|c| c.default_wait_route_ms)
                    .unwrap_or(DEFAULT_INGRESS_WAIT_ROUTE_MS)
            })
    }

    pub(crate) fn update_ingress_channel_names(&self, names: BTreeMap<u64, String>) {
        if names.is_empty() {
            return;
        }
        if let Ok(mut h) = self.hot.write() {
            h.ingress_channel_names.extend(names);
        }
    }

    pub(crate) fn set_ingress_channel_name(&self, channel_id: u64, name: String) -> bool {
        let Ok(mut h) = self.hot.write() else {
            return false;
        };
        if h.ingress_channel_names.get(&channel_id).map(String::as_str) == Some(name.as_str()) {
            return false;
        }
        h.ingress_channel_names.insert(channel_id, name);
        true
    }

    pub(crate) fn ingress_channel_names_snapshot(&self) -> BTreeMap<u64, String> {
        self.hot
            .read()
            .map(|h| h.ingress_channel_names.clone())
            .unwrap_or_default()
    }

    /// Sanitized audit summary of optional `ingress` configuration (zero secrets or tokens).
    pub fn ingress_audit_json(&self) -> Value {
        let Some(ref cfg) = self.config.ingress else {
            return serde_json::json!({
                "enabled": false,
                "token_count": 0,
            });
        };
        let limits = self
            .hot
            .read()
            .map(|h| h.ingress_limits.clone())
            .unwrap_or_else(|_| cfg.limits.clone());
        let alias_count: usize = self.hot_ingress_aliases().values().map(Vec::len).sum();
        let tokens: Vec<Value> = cfg
            .tokens
            .iter()
            .map(|t| {
                serde_json::json!({
                    "id": t.id,
                    "default_target": t.default_target,
                    "allowed_trust_domains": t.allowed_trust_domains,
                    "allow_clones": t.allow_clones,
                    "auth_source": if t.token_secret.is_some() { "secret" } else { "env" },
                })
            })
            .collect();
        serde_json::json!({
            "enabled": cfg.enabled,
            "listen_addr": if cfg.enabled { Some(cfg.listen_addr.as_str()) } else { None },
            "max_audio_bytes": cfg.max_audio_bytes,
            "discord_attach_max_bytes": cfg.discord_attach_max_bytes,
            "default_wait_route_ms": self.hot_ingress_wait_route_ms(),
            "echo_audio_attachment": self.hot_ingress_echo_audio(),
            "alias_count": alias_count,
            "limits": limits,
            "token_count": cfg.tokens.len(),
            "tokens": tokens,
        })
    }

    /// Sanitized audit summary of the effective `media` configuration (zero secrets or full paths).
    pub fn media_audit_json(&self) -> Value {
        let m = self.hot_media();
        let providers: Vec<Value> = m
            .audio
            .providers
            .iter()
            .map(|p| match p {
                MediaAudioProviderSpec::GeminiInteractions {
                    model,
                    api_key_secret,
                    api_key_env,
                    mode,
                    custom_vocabulary,
                    ..
                } => {
                    let auth_source = if api_key_secret.is_some() {
                        "secret"
                    } else if api_key_env.is_some() {
                        "env"
                    } else {
                        "none"
                    };
                    serde_json::json!({
                        "kind": "gemini_interactions",
                        "model": model,
                        "mode": mode.as_str(),
                        "custom_vocabulary_count": custom_vocabulary.len(),
                        "auth_source": auth_source,
                    })
                }
                MediaAudioProviderSpec::OpenaiCompatible {
                    model,
                    api_key_secret,
                    api_key_env,
                    ..
                } => {
                    let auth_source = if api_key_secret.is_some() {
                        "secret"
                    } else if api_key_env.is_some() {
                        "env"
                    } else {
                        "none"
                    };
                    serde_json::json!({
                        "kind": "openai_compatible",
                        "model": model,
                        "auth_source": auth_source,
                    })
                }
                MediaAudioProviderSpec::Cli { command, .. } => {
                    let cmd_name = command
                        .file_name()
                        .and_then(|n| n.to_str())
                        .unwrap_or("cli");
                    serde_json::json!({
                        "kind": "cli",
                        "command_name": cmd_name,
                        "auth_source": "none",
                    })
                }
            })
            .collect();
        serde_json::json!({
            "concurrency": m.concurrency,
            "retain_enabled": m.retain_media || m.retain_dir.is_some(),
            "retain_custom_dir": m.retain_dir.is_some(),
            "audio": {
                "enabled": m.audio.enabled,
                "echo_transcript": m.audio.echo_transcript.as_str(),
                "max_bytes": m.audio.max_bytes,
                "max_duration_secs": m.audio.max_duration_secs,
                "timeout_secs": m.audio.timeout_secs,
                "max_transcript_chars": m.audio.max_transcript_chars,
                "providers": providers,
            },
            "image_guard": {
                "enabled": m.image_guard.enabled,
                "warn_images": m.image_guard.warn_images,
                "high_images": m.image_guard.high_images,
                "urgent_images": m.image_guard.urgent_images,
                "idle_debounce_secs": m.image_guard.idle_debounce_secs,
                "urgent_idle_secs": m.image_guard.urgent_idle_secs,
                "auto_compact_headless": m.image_guard.auto_compact_headless,
                "failure_cooldown_secs": m.image_guard.failure_cooldown_secs,
            }
        })
    }

    pub(crate) fn apply_hot_reload(&self, fresh: &ValidatedDaemon) -> HotReloadReport {
        let mut restart_required = Vec::new();
        if self.config.guild != fresh.config.guild {
            restart_required.push("guild".to_owned());
        }
        if self.config.owner != fresh.config.owner {
            restart_required.push("owner".to_owned());
        }
        if self.config.guild_owner != fresh.config.guild_owner {
            restart_required.push("guild_owner".to_owned());
        }
        if self.config.state_dir != fresh.config.state_dir {
            restart_required.push("state_dir".to_owned());
        }
        if self.config.desktop_socket != fresh.config.desktop_socket {
            restart_required.push("desktop_socket".to_owned());
        }
        if self.config.locale != fresh.config.locale {
            restart_required.push("locale".to_owned());
        }
        if self.config.trusted_admin_bots != fresh.config.trusted_admin_bots {
            restart_required.push("trusted_admin_bots".to_owned());
        }
        if self.config.trusted_delegates != fresh.config.trusted_delegates {
            restart_required.push("trusted_delegates".to_owned());
        }
        if self.config.bots != fresh.config.bots {
            restart_required.push("bots".to_owned());
        }
        let norm_routes = |routes: &[RouteSpec]| -> Vec<RouteSpec> {
            routes
                .iter()
                .map(|r| {
                    let mut copy = r.clone();
                    copy.model_badge = None;
                    if let DaemonRuntimeSpec::DesktopPull {
                        delivery,
                        desktop_reply_mode,
                        desktop_model,
                        ..
                    } = &mut copy.runtime
                    {
                        *delivery = DesktopDeliveryMode::Pull;
                        *desktop_reply_mode = DesktopReplyMode::Manual;
                        *desktop_model = None;
                    }
                    copy
                })
                .collect()
        };
        if norm_routes(&self.config.routes) != norm_routes(&fresh.config.routes) {
            restart_required.push("routes".to_owned());
        }
        let norm_fed = |fed: &Option<FederationConfig>| -> Option<FederationConfig> {
            fed.as_ref().map(|f| {
                let mut copy = f.clone();
                copy.display_name = None;
                for n in &mut copy.nodes {
                    n.display_name = None;
                }
                copy
            })
        };
        if norm_fed(&self.config.federation) != norm_fed(&fresh.config.federation) {
            restart_required.push("federation".to_owned());
        }
        if self.config.cockpit != fresh.config.cockpit {
            restart_required.push("cockpit".to_owned());
        }
        let mut old_quota = self.config.quota.clone();
        old_quota.jobs_dir = None;
        old_quota.disabled_pools.clear();
        let mut new_quota = fresh.config.quota.clone();
        new_quota.jobs_dir = None;
        new_quota.disabled_pools.clear();
        if old_quota != new_quota {
            restart_required.push("quota".to_owned());
        }
        if self.config.watchdog != fresh.config.watchdog {
            restart_required.push("watchdog".to_owned());
        }
        let mut old_delivery = self.config.delivery.clone();
        old_delivery.model_badge = ModelBadgeMode::default();
        let mut new_delivery = fresh.config.delivery.clone();
        new_delivery.model_badge = ModelBadgeMode::default();
        if old_delivery != new_delivery {
            restart_required.push("delivery".to_owned());
        }
        let norm_ingress = |opt: &Option<IngressConfig>| {
            opt.as_ref().map(|c| {
                let mut copy = c.clone();
                copy.aliases.clear();
                copy.limits = IngressRateLimitConfig::default();
                copy.echo_audio_attachment = true;
                copy.default_wait_route_ms = DEFAULT_INGRESS_WAIT_ROUTE_MS;
                for tok in &mut copy.tokens {
                    tok.limits = None;
                }
                copy
            })
        };
        if norm_ingress(&self.config.ingress) != norm_ingress(&fresh.config.ingress) {
            restart_required.push("ingress".to_owned());
        }

        let mut fresh_route_deliveries = BTreeMap::new();
        let mut fresh_route_reply_modes = BTreeMap::new();
        let mut fresh_route_desktop_models = BTreeMap::new();
        let mut fresh_route_model_badges = BTreeMap::new();
        for route in &fresh.routes {
            fresh_route_model_badges.insert(route.spec.lane_key.clone(), route.spec.model_badge);
            if let DaemonRuntimeSpec::DesktopPull {
                delivery,
                desktop_reply_mode,
                desktop_model,
                ..
            } = &route.spec.runtime
            {
                fresh_route_deliveries.insert(route.spec.lane_key.clone(), *delivery);
                fresh_route_reply_modes.insert(route.spec.lane_key.clone(), *desktop_reply_mode);
                let norm_model = desktop_model
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned);
                fresh_route_desktop_models.insert(route.spec.lane_key.clone(), norm_model);
            }
        }
        let mut touched: BTreeSet<String> = BTreeSet::new();
        for r in &self.routes {
            if matches!(r.spec.runtime, DaemonRuntimeSpec::DesktopPull { .. }) {
                touched.insert(r.bot.actor_key.clone());
            }
        }
        for r in &fresh.routes {
            if matches!(r.spec.runtime, DaemonRuntimeSpec::DesktopPull { .. }) {
                touched.insert(r.bot.actor_key.clone());
            }
        }

        let mut reloaded_fields = Vec::new();
        let mut cleared_ephemeral_count = 0usize;
        if let Ok(mut hot) = self.hot.write() {
            for k in hot.local_peers.keys() {
                touched.insert(k.clone());
            }
            for k in fresh.local_peers.keys() {
                touched.insert(k.clone());
            }
            for k in hot.ephemeral_deliveries.keys() {
                touched.insert(k.clone());
            }
            cleared_ephemeral_count = hot.ephemeral_deliveries.len();
            if hot.route_deliveries != fresh_route_deliveries || cleared_ephemeral_count > 0 {
                reloaded_fields.push("routes.delivery".to_owned());
            }
            if hot.route_reply_modes != fresh_route_reply_modes {
                reloaded_fields.push("routes.desktop_reply_mode".to_owned());
            }
            if hot.route_desktop_models != fresh_route_desktop_models {
                reloaded_fields.push("routes.desktop_model".to_owned());
            }
            if hot.local_peers != fresh.local_peers {
                reloaded_fields.push("local_peers".to_owned());
            }
            if hot.lifecycle_hooks != fresh.config.lifecycle_hooks {
                reloaded_fields.push("lifecycle_hooks".to_owned());
            }
            if hot.reaction_hooks != fresh.config.reaction_hooks {
                reloaded_fields.push("reaction_hooks".to_owned());
            }
            if hot.peer_bus != fresh.config.peer_bus {
                reloaded_fields.push("peer_bus".to_owned());
            }
            if hot.jobs_dir != fresh.config.quota.jobs_dir {
                reloaded_fields.push("quota.jobs_dir".to_owned());
            }
            let fresh_disabled_pools: BTreeSet<String> = fresh
                .config
                .quota
                .disabled_pools
                .iter()
                .map(|s| s.trim().to_ascii_lowercase())
                .collect();
            if hot.disabled_quota_pools != fresh_disabled_pools {
                reloaded_fields.push("quota.disabled_pools".to_owned());
            }
            if hot.media != fresh.config.media {
                reloaded_fields.push("media".to_owned());
            }
            if hot.delivery_model_badge != fresh.config.delivery.model_badge {
                reloaded_fields.push("delivery.model_badge".to_owned());
            }
            if hot.route_model_badges != fresh_route_model_badges {
                reloaded_fields.push("routes.model_badge".to_owned());
            }
            let fresh_fed_display_name = fresh
                .config
                .federation
                .as_ref()
                .and_then(|f| f.display_name.as_deref())
                .and_then(sanitize_node_display_name);
            let fresh_fed_node_display_names: BTreeMap<String, Option<String>> = fresh
                .config
                .federation
                .as_ref()
                .map(|f| {
                    f.nodes
                        .iter()
                        .map(|n| {
                            (
                                n.node_id.clone(),
                                n.display_name
                                    .as_deref()
                                    .and_then(sanitize_node_display_name),
                            )
                        })
                        .collect()
                })
                .unwrap_or_default();
            if hot.federation_display_name != fresh_fed_display_name
                || hot.federation_node_display_names != fresh_fed_node_display_names
            {
                reloaded_fields.push("federation.display_name".to_owned());
            }
            let fresh_ingress_aliases = fresh
                .config
                .ingress
                .as_ref()
                .map(|c| c.aliases.clone())
                .unwrap_or_default();
            let fresh_ingress_limits = fresh
                .config
                .ingress
                .as_ref()
                .map(|c| c.limits.clone())
                .unwrap_or_default();
            let fresh_ingress_token_limits: BTreeMap<String, Option<IngressRateLimitConfig>> =
                fresh
                    .config
                    .ingress
                    .as_ref()
                    .map(|c| {
                        c.tokens
                            .iter()
                            .map(|t| (t.id.clone(), t.limits.clone()))
                            .collect()
                    })
                    .unwrap_or_default();
            let fresh_ingress_echo_audio = fresh
                .config
                .ingress
                .as_ref()
                .map(|c| c.echo_audio_attachment)
                .unwrap_or(true);
            let fresh_ingress_wait_route_ms = fresh
                .config
                .ingress
                .as_ref()
                .map(|c| c.default_wait_route_ms)
                .unwrap_or(DEFAULT_INGRESS_WAIT_ROUTE_MS);
            if hot.ingress_aliases != fresh_ingress_aliases {
                reloaded_fields.push("ingress.aliases".to_owned());
            }
            if hot.ingress_limits != fresh_ingress_limits
                || hot.ingress_token_limits != fresh_ingress_token_limits
            {
                reloaded_fields.push("ingress.limits".to_owned());
            }
            if hot.ingress_echo_audio != fresh_ingress_echo_audio {
                reloaded_fields.push("ingress.echo_audio_attachment".to_owned());
            }
            if hot.ingress_wait_route_ms != fresh_ingress_wait_route_ms {
                reloaded_fields.push("ingress.default_wait_route_ms".to_owned());
            }
            hot.route_deliveries = fresh_route_deliveries;
            hot.route_reply_modes = fresh_route_reply_modes;
            hot.route_desktop_models = fresh_route_desktop_models;
            hot.ephemeral_deliveries.clear();
            hot.local_peers = fresh.local_peers.clone();
            hot.lifecycle_hooks = fresh.config.lifecycle_hooks.clone();
            hot.reaction_hooks = fresh.config.reaction_hooks.clone();
            hot.peer_bus = fresh.config.peer_bus.clone();
            hot.jobs_dir = fresh.config.quota.jobs_dir.clone();
            hot.disabled_quota_pools = fresh_disabled_pools;
            hot.media = fresh.config.media.clone();
            hot.delivery_model_badge = fresh.config.delivery.model_badge;
            hot.route_model_badges = fresh_route_model_badges;
            hot.federation_display_name = fresh_fed_display_name;
            hot.federation_node_display_names = fresh_fed_node_display_names;
            hot.ingress_aliases = fresh_ingress_aliases;
            hot.ingress_limits = fresh_ingress_limits;
            hot.ingress_token_limits = fresh_ingress_token_limits;
            hot.ingress_echo_audio = fresh_ingress_echo_audio;
            hot.ingress_wait_route_ms = fresh_ingress_wait_route_ms;
        }
        HotReloadReport {
            reloaded_fields,
            restart_required,
            cleared_ephemeral_count,
            touched_actors: touched.into_iter().collect(),
        }
    }

    pub fn enabled_local_peers(&self) -> Vec<&LocalPeerSpec> {
        self.local_peers.values().filter(|p| p.enabled).collect()
    }

    pub fn actor_trust_domain_owned(&self, actor_key: &str) -> Option<String> {
        if let Some(lp) = self.hot_local_peer(actor_key) {
            return lp.enabled.then_some(lp.trust_domain);
        }
        let bot = self.bots.get(actor_key)?;
        if !bot.enabled {
            return None;
        }
        self.routes
            .iter()
            .find(|r| {
                r.spec.mode.is_live()
                    && r.bot.actor_key == actor_key
                    && matches!(r.spec.surface, RouteSurfaceSpec::PrivateSolo)
            })
            .or_else(|| {
                self.routes
                    .iter()
                    .find(|r| r.spec.mode.is_live() && r.bot.actor_key == actor_key)
            })
            .map(|r| r.spec.trust_domain.clone())
    }

    pub fn actor_trust_domain(&self, actor_key: &str) -> Option<&str> {
        if let Some(lp) = self.local_peers.get(actor_key) {
            return lp.enabled.then_some(lp.trust_domain.as_str());
        }
        let bot = self.bots.get(actor_key)?;
        if !bot.enabled {
            return None;
        }
        // Prefer PrivateSolo trust domain, otherwise fall back to first live route.
        self.routes
            .iter()
            .find(|r| {
                r.spec.mode.is_live()
                    && r.bot.actor_key == actor_key
                    && matches!(r.spec.surface, RouteSurfaceSpec::PrivateSolo)
            })
            .or_else(|| {
                self.routes
                    .iter()
                    .find(|r| r.spec.mode.is_live() && r.bot.actor_key == actor_key)
            })
            .map(|r| r.spec.trust_domain.as_str())
    }

    pub fn hot_local_node_display_name(&self) -> Option<String> {
        self.hot
            .read()
            .ok()
            .and_then(|h| h.federation_display_name.clone())
            .or_else(|| {
                self.config
                    .federation
                    .as_ref()
                    .and_then(|f| f.display_name.as_deref())
                    .and_then(sanitize_node_display_name)
            })
    }

    pub fn hot_peer_node_display_name(&self, node_id: &str) -> Option<String> {
        self.hot
            .read()
            .ok()
            .and_then(|h| {
                h.federation_node_display_names
                    .get(node_id)
                    .cloned()
                    .flatten()
            })
            .or_else(|| {
                self.config
                    .federation
                    .as_ref()
                    .and_then(|f| f.nodes.iter().find(|n| n.node_id == node_id))
                    .and_then(|n| n.display_name.as_deref())
                    .and_then(sanitize_node_display_name)
            })
    }

    pub fn local_node_display_label(&self, locale: crate::i18n::Locale) -> String {
        let local_name = self.hot_local_node_display_name();
        format_node_display_label(local_name.as_deref(), locale.pick("Local", "本机节点"))
    }

    /// Resolve a node's display label with 3-tier precedence:
    /// Hub `federation.nodes[].display_name` -> Spoke self-reported `display_name` -> `node_id`.
    pub fn node_display_label_with_remote(
        &self,
        node_id: &str,
        remote_display_name: Option<&str>,
    ) -> String {
        let is_local = self
            .config
            .federation
            .as_ref()
            .is_some_and(|f| !f.node_id.is_empty() && f.node_id == node_id);
        if is_local {
            return format_node_display_label(
                self.hot_local_node_display_name().as_deref(),
                node_id,
            );
        }
        let chosen = self
            .hot_peer_node_display_name(node_id)
            .or_else(|| remote_display_name.and_then(sanitize_node_display_name));
        format_node_display_label(chosen.as_deref(), node_id)
    }

    pub fn node_display_label(&self, node_id: &str) -> String {
        self.node_display_label_with_remote(node_id, None)
    }

    pub fn actor_display_name(&self, actor_key: &str) -> String {
        if let Some(lp) = self.hot_local_peer(actor_key) {
            return lp
                .display_name
                .as_deref()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or(actor_key)
                .to_owned();
        }
        self.bots
            .get(actor_key)
            .and_then(|b| b.display_name.as_deref())
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(actor_key)
            .to_owned()
    }

    pub fn actor_solo_channel(&self, actor_key: &str) -> Option<Id> {
        self.routes.iter().find_map(|r| {
            (r.spec.mode.is_live()
                && r.bot.actor_key == actor_key
                && matches!(r.spec.surface, RouteSurfaceSpec::PrivateSolo))
            .then_some(r.spec.channel)
        })
    }

    pub fn peer_bus_allowed(&self, src: &str, dst: &str) -> bool {
        if src == dst || src.trim().is_empty() || dst.trim().is_empty() {
            return false;
        }
        let (Some(src_dom), Some(dst_dom)) = (
            self.actor_trust_domain_owned(src),
            self.actor_trust_domain_owned(dst),
        ) else {
            return false;
        };
        if is_restricted_shared_domain(&src_dom) || is_restricted_shared_domain(&dst_dom) {
            return false;
        }
        if src_dom == dst_dom {
            return true;
        }
        self.hot_peer_bus().allow_cross_domain.iter().any(|pair| {
            (pair[0] == src && pair[1] == dst) || (pair[0] == src_dom && pair[1] == dst_dom)
        })
    }

    pub fn resolved_desktop_socket(&self) -> PathBuf {
        self.config
            .desktop_socket
            .clone()
            .unwrap_or_else(|| self.config.state_dir.join("desktop.sock"))
    }

    pub fn enabled_bots(&self) -> Vec<&BotSpec> {
        self.bots.values().filter(|b| b.enabled).collect()
    }

    pub fn delegate_spec(&self, user_id: u64) -> Option<&TrustedDelegateSpec> {
        self.config
            .trusted_delegates
            .iter()
            .find(|d| d.user.get() == user_id)
    }

    pub fn delegate_label(&self, user_id: u64) -> Option<&str> {
        self.delegate_spec(user_id)?
            .label
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
    }

    pub fn delegate_label_map(&self) -> BTreeMap<u64, Option<String>> {
        self.config
            .trusted_delegates
            .iter()
            .map(|d| {
                (
                    d.user.get(),
                    d.label
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned),
                )
            })
            .collect()
    }

    fn delegate_matches_route(d: &TrustedDelegateSpec, route: &CompiledRoute) -> bool {
        matches!(route.spec.surface, RouteSurfaceSpec::PrivateSolo)
            && !is_restricted_shared_domain(&route.spec.trust_domain)
            && (d.all_private_solo || d.lanes.iter().any(|l| l == &route.spec.lane_key))
    }

    pub fn delegates_for_route(&self, route: &CompiledRoute) -> BTreeSet<u64> {
        if !matches!(route.spec.surface, RouteSurfaceSpec::PrivateSolo)
            || is_restricted_shared_domain(&route.spec.trust_domain)
        {
            return BTreeSet::new();
        }
        self.config
            .trusted_delegates
            .iter()
            .filter(|d| Self::delegate_matches_route(d, route))
            .map(|d| d.user.get())
            .collect()
    }

    pub fn delegates_for_solo_channel(&self, channel_id: u64) -> BTreeSet<u64> {
        self.routes
            .iter()
            .find(|r| {
                r.spec.mode.is_live()
                    && r.spec.channel.get() == channel_id
                    && matches!(r.spec.surface, RouteSurfaceSpec::PrivateSolo)
            })
            .map(|r| self.delegates_for_route(r))
            .unwrap_or_default()
    }

    pub fn is_delegate_for_route(&self, user_id: u64, route: &CompiledRoute) -> bool {
        self.delegate_spec(user_id)
            .is_some_and(|d| Self::delegate_matches_route(d, route))
    }

    pub fn is_delegate_for_clone(&self, user_id: u64, owner_bot: &str, trust_domain: &str) -> bool {
        if is_restricted_shared_domain(trust_domain) {
            return false;
        }
        let Some(d) = self.delegate_spec(user_id) else {
            return false;
        };
        if !d.allow_clone_threads {
            return false;
        }
        self.routes.iter().any(|r| {
            r.spec.mode.is_live()
                && r.bot.actor_key == owner_bot
                && Self::delegate_matches_route(d, r)
        })
    }

    pub fn is_delegate_readonly_slash_allowed(&self, user_id: u64) -> bool {
        self.delegate_spec(user_id)
            .is_some_and(|d| d.allow_readonly_slash)
    }

    pub fn is_delegate_ops_slash_allowed_for_route(
        &self,
        user_id: u64,
        route: &CompiledRoute,
    ) -> bool {
        self.delegate_spec(user_id)
            .is_some_and(|d| d.allow_ops_slash && Self::delegate_matches_route(d, route))
    }

    pub fn is_delegate_ops_slash_allowed_for_clone(
        &self,
        user_id: u64,
        owner_bot: &str,
        trust_domain: &str,
    ) -> bool {
        self.delegate_spec(user_id)
            .is_some_and(|d| d.allow_ops_slash)
            && self.is_delegate_for_clone(user_id, owner_bot, trust_domain)
    }

    pub fn collect_external_volume_probes(&self) -> Vec<PathBuf> {
        let mut out = Vec::new();
        let mut push_unique = |p: PathBuf| {
            if p.starts_with("/Volumes") && !out.contains(&p) {
                out.push(p);
            }
        };
        for p in &self.config.probe_external_volumes {
            push_unique(p.clone());
        }
        for route in &self.routes {
            if !route.spec.mode.is_live() {
                continue;
            }
            match &route.spec.runtime {
                DaemonRuntimeSpec::Agy {
                    cwd,
                    add_dirs,
                    system_prompt_file,
                    ..
                } => {
                    push_unique(cwd.clone());
                    for dir in add_dirs {
                        push_unique(dir.clone());
                    }
                    if let Some(p) = system_prompt_file {
                        push_unique(p.clone());
                    }
                }
                DaemonRuntimeSpec::Codex { cwd, .. } => {
                    push_unique(cwd.clone());
                }
                DaemonRuntimeSpec::DesktopPull {
                    queue_dir,
                    transcript_path,
                    workspace_root,
                    ..
                } => {
                    push_unique(queue_dir.clone());
                    if let Some(p) = transcript_path {
                        push_unique(p.clone());
                    }
                    if let Some(p) = workspace_root {
                        push_unique(p.clone());
                    }
                }
            }
        }
        if let Some(tmpdir) = std::env::var_os("TMPDIR") {
            push_unique(PathBuf::from(tmpdir));
        }
        out
    }

    /// Exact per-route legacy conflict interlock:
    /// - `Disabled` routes are ignored (enables 10s per-lane rollback).
    /// - Non-disabled `PrivateSolo` and `SharedLocked` routes forbid ANY enabled
    ///   legacy binding on that channel.
    /// - Non-disabled `PrivateCollab` routes allow an enabled legacy binding only
    ///   for a peer that is NOT also live inside `batonbird` on that same channel
    ///   and whose `bot_token_ref` (if present) does not collide with ANY enabled
    ///   `batonbird` bot keychain reference.
    pub fn check_daemon_legacy_guard(&self) -> Result<()> {
        let Some(path) = self.config.legacy_config.as_deref() else {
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

        let enabled_keychains: Vec<(&str, &str)> = self
            .enabled_bots()
            .into_iter()
            .map(|b| (b.keychain_service.as_str(), b.keychain_account.as_str()))
            .collect();

        for binding in bindings {
            if binding["enabled"] == false {
                continue;
            }
            let Some(channel_id) = binding["channel_id"].as_str() else {
                continue;
            };
            let live_on_channel: Vec<&CompiledRoute> = self
                .routes
                .iter()
                .filter(|r| r.spec.mode.is_live() && r.spec.channel.to_string() == channel_id)
                .collect();
            if live_on_channel.is_empty() {
                continue;
            }
            if live_on_channel.iter().any(|r| {
                matches!(
                    r.spec.surface,
                    RouteSurfaceSpec::PrivateSolo | RouteSurfaceSpec::SharedLocked { .. }
                )
            }) {
                return Err("legacy_conflict");
            }
            let Some(agent) = binding["agent"].as_str() else {
                return Err("legacy_conflict");
            };
            // Block split-brain: reject if this agent is already live on this channel here.
            if live_on_channel.iter().any(|r| r.bot.actor_key == agent) {
                return Err("legacy_conflict");
            }
            let is_known_peer = live_on_channel.iter().any(|r| {
                r.collab
                    .as_ref()
                    .is_some_and(|c| c.peers.contains_key(agent))
            });
            if !is_known_peer {
                return Err("legacy_conflict");
            }
            if let Some(tok) = binding.get("bot_token_ref")
                && enabled_keychains
                    .iter()
                    .any(|kc| bot_token_ref_matches_self(tok, Some(*kc)))
            {
                return Err("legacy_conflict");
            }
        }
        Ok(())
    }
}

fn valid_abs_no_parent(path: &Path) -> bool {
    let Some(raw) = path.to_str() else {
        return false;
    };
    !raw.is_empty()
        && !raw.chars().any(char::is_control)
        && path.is_absolute()
        && !path.components().any(|c| matches!(c, Component::ParentDir))
}

/// Isolated per-lane serial actor pool. Each lane owns one dedicated worker
/// thread and bounded FIFO queue so a slow or failing lane never stalls or
/// terminates sibling lanes.
pub struct LanePool<T: Send + 'static> {
    senders: BTreeMap<String, mpsc::SyncSender<T>>,
    workers: Vec<thread::JoinHandle<()>>,
}

impl<T: Send + 'static> LanePool<T> {
    pub fn spawn<F>(
        lane_keys: impl IntoIterator<Item = String>,
        capacity: usize,
        make_handler: F,
    ) -> Self
    where
        F: Fn(&str) -> Box<dyn FnMut(T) + Send>,
    {
        let mut senders = BTreeMap::new();
        let mut workers = Vec::new();
        let cap = capacity.max(1);
        for key in lane_keys {
            if senders.contains_key(&key) {
                continue;
            }
            let (tx, rx) = mpsc::sync_channel::<T>(cap);
            let mut handler = make_handler(&key);
            let handle = thread::Builder::new()
                .name(format!("lane-{key}"))
                .spawn(move || {
                    while let Ok(item) = rx.recv() {
                        handler(item);
                    }
                })
                .expect("spawn lane actor thread");
            senders.insert(key, tx);
            workers.push(handle);
        }
        Self { senders, workers }
    }

    pub fn dispatch(&self, lane_key: &str, item: T) -> Result<()> {
        let tx = self.senders.get(lane_key).ok_or("lane_unknown")?;
        tx.try_send(item).map_err(|_| "lane_busy")
    }

    pub fn shutdown(mut self) {
        self.senders.clear();
        for handle in self.workers.drain(..) {
            let _ = handle.join();
        }
    }
}

impl<T: Send + 'static> Drop for LanePool<T> {
    fn drop(&mut self) {
        self.senders.clear();
        for handle in self.workers.drain(..) {
            let _ = handle.join();
        }
    }
}

#[cfg(test)]
mod tests {
    fn tp(raw: &str) -> String {
        crate::platform::paths::test_abs_path(raw)
            .to_string_lossy()
            .into_owned()
    }
    fn te() -> String {
        crate::platform::paths::test_dummy_executable()
            .to_string_lossy()
            .into_owned()
    }
    use super::*;
    use serde_json::json;
    use std::{
        sync::{Arc, Mutex},
        time::{Duration, Instant},
    };

    fn synthetic_multi_bot_json() -> Value {
        json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": tp("/private/tmp/bb-daemon-state"),
            "legacy_config": tp("/private/tmp/bb-legacy.json"),
            "bots": [
                {
                    "actor_key": "batonbird",
                    "bot": 2,
                    "keychain_service": "svc",
                    "keychain_account": "batonbird"
                },
                {
                    "actor_key": "lead-ops",
                    "bot": 20,
                    "keychain_service": "svc",
                    "keychain_account": "lead-ops"
                },
                {
                    "actor_key": "lead-main",
                    "bot": 30,
                    "keychain_service": "svc",
                    "keychain_account": "lead-main"
                }
            ],
            "routes": [
                {
                    "lane_key": "batonbird-solo",
                    "channel": 100,
                    "bot_actor": "batonbird",
                    "surface": { "kind": "private_solo" },
                    "runtime": {
                        "kind": "agy",
                        "cwd": tp("/private/tmp/cwd-bb"),
                        "executable": te(),
                        "conversation": "11111111-2222-3333-4444-555555555555",
                        "profile": 7,
                        "worker": 6,
                        "models": ["neon"]
                    }
                },
                {
                    "lane_key": "lead-ops-solo",
                    "channel": 200,
                    "bot_actor": "lead-ops",
                    "surface": { "kind": "private_solo" },
                    "runtime": {
                        "kind": "codex",
                        "cwd": tp("/private/tmp/cwd-lead-ops"),
                        "executable": te(),
                        "codex_home": tp("/private/tmp/codex-lead-ops"),
                        "model": "codex-model",
                        "effort": "high",
                        "fast": true
                    }
                },
                {
                    "lane_key": "lead-main-solo",
                    "channel": 300,
                    "bot_actor": "lead-main",
                    "mode": "shadow",
                    "surface": { "kind": "private_solo" },
                    "runtime": {
                        "kind": "desktop_pull",
                        "queue_dir": tp("/private/tmp/lead-main-q"),
                        "conversation": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
                    }
                },
                {
                    "lane_key": "batonbird-collab",
                    "channel": 500,
                    "bot_actor": "batonbird",
                    "surface": {
                        "kind": "private_collab",
                        "peers": ["lead-ops", "lead-main"]
                    },
                    "runtime": {
                        "kind": "agy",
                        "cwd": tp("/private/tmp/cwd-bb"),
                        "executable": te(),
                        "conversation": "11111111-2222-3333-4444-555555555555",
                        "profile": 7,
                        "worker": 6,
                        "models": ["neon"]
                    }
                }
            ]
        })
    }

    #[test]
    fn multi_bot_config_with_lead_ops_codex_slot_and_lead_main_desktop_slot_compiles_cleanly() {
        let raw = serde_json::to_vec(&synthetic_multi_bot_json()).unwrap();
        let cfg = DaemonConfig::from_json_bytes(&raw).unwrap();
        let compiled = ValidatedDaemon::compile(cfg).unwrap();
        assert_eq!(compiled.enabled_bots().len(), 3);
        assert_eq!(compiled.routes.len(), 4);
        let collab = compiled.routes[3].collab.as_ref().unwrap();
        assert!(collab.peers.contains_key("lead-ops"));
        assert!(collab.peers.contains_key("lead-main"));
        assert_eq!(collab.allowed_bots, BTreeSet::from([2, 20, 30]));
        assert!(collab.deliver_to_home);

        // Explicit opt-out deliver_to_home = false is honored.
        let mut opt_out = synthetic_multi_bot_json();
        opt_out["routes"][3]["surface"]["deliver_to_home"] = json!(false);
        let opt_compiled = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&opt_out).unwrap()).unwrap(),
        )
        .unwrap();
        assert!(
            !opt_compiled.routes[3]
                .collab
                .as_ref()
                .unwrap()
                .deliver_to_home
        );
    }

    #[test]
    fn family_restricted_and_shared_room_permanently_forbid_collab_and_codex_fast() {
        for domain in ["family_restricted", "shared_room"] {
            let mut doc = synthetic_multi_bot_json();
            doc["routes"].as_array_mut().unwrap().push(json!({
                "lane_key": "family-bad-collab",
                "channel": 900,
                "bot_actor": "lead-ops",
                "trust_domain": domain,
                "surface": { "kind": "private_collab", "peers": ["batonbird"] },
                "runtime": {
                    "kind": "codex",
                    "cwd": tp("/private/tmp/cwd-f"),
                    "executable": te(),
                    "codex_home": tp("/private/tmp/codex-f"),
                    "model": "m",
                    "effort": "medium",
                    "fast": false
                }
            }));
            let cfg = DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap();
            assert_eq!(
                ValidatedDaemon::compile(cfg).unwrap_err(),
                "restricted_surface_forbidden"
            );

            let mut doc_fast = synthetic_multi_bot_json();
            doc_fast["routes"].as_array_mut().unwrap().push(json!({
                "lane_key": "family-bad-fast",
                "channel": 901,
                "bot_actor": "lead-ops",
                "trust_domain": domain,
                "surface": { "kind": "shared_locked", "allowed_senders": [1, 99] },
                "runtime": {
                    "kind": "codex",
                    "cwd": tp("/private/tmp/cwd-f"),
                    "executable": te(),
                    "codex_home": tp("/private/tmp/codex-f"),
                    "model": "m",
                    "effort": "medium",
                    "fast": true
                }
            }));
            let cfg_fast =
                DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc_fast).unwrap()).unwrap();
            assert_eq!(
                ValidatedDaemon::compile(cfg_fast).unwrap_err(),
                "shared_fast_forbidden"
            );

            // Bot ID in allowed_senders rejected.
            let mut doc_bot_sender = synthetic_multi_bot_json();
            doc_bot_sender["routes"]
                .as_array_mut()
                .unwrap()
                .push(json!({
                    "lane_key": "family-bad-sender",
                    "channel": 902,
                    "bot_actor": "lead-ops",
                    "trust_domain": domain,
                    "surface": { "kind": "shared_locked", "allowed_senders": [1, 20] },
                    "runtime": {
                        "kind": "codex",
                        "cwd": tp("/private/tmp/cwd-f"),
                        "executable": te(),
                        "codex_home": tp("/private/tmp/codex-f"),
                        "model": "m",
                        "effort": "medium",
                        "fast": false
                    }
                }));
            let cfg_bot =
                DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc_bot_sender).unwrap())
                    .unwrap();
            assert_eq!(
                ValidatedDaemon::compile(cfg_bot).unwrap_err(),
                "shared_senders_invalid"
            );

            // Valid SharedLocked standard route compiles cleanly.
            let mut doc_ok = synthetic_multi_bot_json();
            doc_ok["routes"].as_array_mut().unwrap().push(json!({
                "lane_key": "family-ok",
                "channel": 903,
                "bot_actor": "lead-ops",
                "trust_domain": domain,
                "surface": { "kind": "shared_locked", "allowed_senders": [1, 99] },
                "runtime": {
                    "kind": "codex",
                    "cwd": tp("/private/tmp/cwd-f"),
                    "executable": te(),
                    "codex_home": tp("/private/tmp/codex-f"),
                    "model": "m",
                    "effort": "medium",
                    "fast": false
                }
            }));
            let cfg_ok =
                DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc_ok).unwrap()).unwrap();
            assert!(ValidatedDaemon::compile(cfg_ok).is_ok());
        }
    }

    #[test]
    fn per_route_legacy_interlock_blocks_solo_split_brain_and_allows_transition_peers_or_disabled_rollback()
     {
        let dir = std::env::temp_dir().join(format!("bb-daemon-legacy-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let legacy = dir.join("legacy.json");

        let mut doc = synthetic_multi_bot_json();
        doc["legacy_config"] = json!(legacy);
        // Disable lead-ops-solo for rollback test; add lead-main active on collab channel later.
        doc["routes"][1]["mode"] = json!("disabled");
        let compiled = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap();

        // Transition peer lead-main (not live on channel 500) + disabled lead-ops-solo (200) -> Ok.
        fs::write(
            &legacy,
            json!({"channels":{"discord":{"bindings":[
                {"channel_id":"200","enabled":true,"agent":"lead-ops"},
                {"channel_id":"500","enabled":true,"agent":"lead-main","bot_token_ref":"keychain:other:lead_main_legacy"}
            ]}}})
            .to_string(),
        )
        .unwrap();
        assert!(compiled.check_daemon_legacy_guard().is_ok());

        // Solo channel (100) enabled -> legacy_conflict.
        fs::write(
            &legacy,
            json!({"channels":{"discord":{"bindings":[
                {"channel_id":"100","enabled":true,"agent":"lead-main"}
            ]}}})
            .to_string(),
        )
        .unwrap();
        assert_eq!(compiled.check_daemon_legacy_guard(), Err("legacy_conflict"));

        // Peer token colliding with ANY enabled batonbird bot keychain -> legacy_conflict.
        fs::write(
            &legacy,
            json!({"channels":{"discord":{"bindings":[
                {"channel_id":"500","enabled":true,"agent":"lead-main","bot_token_ref":"keychain:svc:lead-ops"}
            ]}}})
            .to_string(),
        )
        .unwrap();
        assert_eq!(compiled.check_daemon_legacy_guard(), Err("legacy_conflict"));

        // Split-brain: lead-main also live on channel 500 inside batonbird AND enabled in legacy -> conflict.
        doc["routes"].as_array_mut().unwrap().push(json!({
            "lane_key": "lead-main-collab",
            "channel": 500,
            "bot_actor": "lead-main",
            "surface": { "kind": "private_collab", "peers": ["batonbird"] },
            "runtime": {
                "kind": "desktop_pull",
                "queue_dir": tp("/private/tmp/lead-main-q"),
                "conversation": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
            }
        }));
        let split_compiled = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap();
        fs::write(
            &legacy,
            json!({"channels":{"discord":{"bindings":[
                {"channel_id":"500","enabled":true,"agent":"lead-main","bot_token_ref":"keychain:other:lead_main_legacy"}
            ]}}})
            .to_string(),
        )
        .unwrap();
        assert_eq!(
            split_compiled.check_daemon_legacy_guard(),
            Err("legacy_conflict")
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn per_lane_serial_actors_isolate_slow_and_failed_lanes_across_bots() {
        let log: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let log_ref = Arc::clone(&log);
        let pool = LanePool::spawn(vec!["slow".to_owned(), "fast".to_owned()], 8, move |lane| {
            let lane_name = lane.to_owned();
            let out = Arc::clone(&log_ref);
            Box::new(move |item: (u32, u64)| {
                if item.1 > 0 {
                    thread::sleep(Duration::from_millis(item.1));
                }
                out.lock().unwrap().push(format!("{lane_name}:{}", item.0));
            })
        });
        let start = Instant::now();
        pool.dispatch("slow", (1, 350)).unwrap();
        pool.dispatch("fast", (1, 0)).unwrap();
        pool.dispatch("fast", (2, 0)).unwrap();
        let deadline = start + Duration::from_secs(2);
        while Instant::now() < deadline {
            let done = log.lock().unwrap().clone();
            if done.iter().filter(|s| s.starts_with("fast:")).count() == 2 {
                break;
            }
            thread::sleep(Duration::from_millis(10));
        }
        let snapshot = log.lock().unwrap().clone();
        assert_eq!(snapshot, vec!["fast:1", "fast:2"]);
        pool.shutdown();
        let final_log = log.lock().unwrap().clone();
        assert_eq!(final_log, vec!["fast:1", "fast:2", "slow:1"]);
    }

    #[test]
    fn agy_add_dirs_and_system_prompt_validation_and_volume_probes() {
        let mut doc = synthetic_multi_bot_json();
        doc["routes"][0]["runtime"]["add_dirs"] = json!([
            tp("/private/tmp/obsidian"),
            tp("/Volumes/external-disk/shared")
        ]);
        doc["routes"][0]["runtime"]["system_prompt_file"] =
            json!(tp("/private/tmp/lead-ops/SYSTEM_RULES.md"));
        let compiled = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap();
        #[cfg(unix)]
        {
            let probes = compiled.collect_external_volume_probes();
            assert!(probes.contains(&PathBuf::from("/Volumes/external-disk/shared")));
        }
        #[cfg(not(unix))]
        {
            let _ = compiled;
        }

        // Relative or parent-dir paths fail closed.
        let mut bad_rel = doc.clone();
        bad_rel["routes"][0]["runtime"]["add_dirs"] = json!(["relative/dir"]);
        assert_eq!(
            ValidatedDaemon::compile(
                DaemonConfig::from_json_bytes(&serde_json::to_vec(&bad_rel).unwrap()).unwrap()
            )
            .unwrap_err(),
            "daemon_add_dir_invalid"
        );
        let mut bad_parent = doc;
        bad_parent["routes"][0]["runtime"]["system_prompt_file"] =
            json!(tp("/private/tmp/../etc/passwd"));
        assert_eq!(
            ValidatedDaemon::compile(
                DaemonConfig::from_json_bytes(&serde_json::to_vec(&bad_parent).unwrap()).unwrap()
            )
            .unwrap_err(),
            "daemon_system_prompt_invalid"
        );
    }

    #[test]
    fn shared_locked_require_mention_and_agy_sandbox_defaults_and_opt_in() {
        let mut doc = synthetic_multi_bot_json();
        doc["routes"].as_array_mut().unwrap().push(json!({
            "lane_key": "family-sandbox",
            "channel": 904,
            "bot_actor": "lead-ops",
            "trust_domain": "family_restricted",
            "surface": {
                "kind": "shared_locked",
                "allowed_senders": [1, 99],
                "require_mention": true
            },
            "runtime": {
                "kind": "agy",
                "cwd": tp("/private/tmp/family-cwd"),
                "executable": te(),
                "conversation": "33333333-4444-5555-6666-777777777777",
                "profile": 10,
                "worker": 11,
                "models": ["gemini-pro-orchestrator-neon", "gemini-4-neon-high"],
                "sandbox": true
            }
        }));
        doc["routes"].as_array_mut().unwrap().push(json!({
            "lane_key": "family-defaults",
            "channel": 905,
            "bot_actor": "lead-ops",
            "trust_domain": "shared_room",
            "surface": {
                "kind": "shared_locked",
                "allowed_senders": [1]
            },
            "runtime": {
                "kind": "agy",
                "cwd": tp("/private/tmp/family-cwd"),
                "executable": te(),
                "conversation": "44444444-5555-6666-7777-888888888888",
                "profile": 12,
                "worker": 13,
                "models": ["gemini-pro-orchestrator-neon", "gemini-4-neon-high"]
            }
        }));
        let compiled = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap();
        let opt_in = compiled
            .routes
            .iter()
            .find(|r| r.spec.lane_key == "family-sandbox")
            .unwrap();
        assert!(matches!(
            opt_in.spec.surface,
            RouteSurfaceSpec::SharedLocked {
                require_mention: true,
                ..
            }
        ));
        assert!(matches!(
            opt_in.spec.runtime,
            DaemonRuntimeSpec::Agy { sandbox: true, .. }
        ));

        let defaults = compiled
            .routes
            .iter()
            .find(|r| r.spec.lane_key == "family-defaults")
            .unwrap();
        assert!(matches!(
            defaults.spec.surface,
            RouteSurfaceSpec::SharedLocked {
                require_mention: false,
                ..
            }
        ));
        assert!(matches!(
            defaults.spec.runtime,
            DaemonRuntimeSpec::Agy { sandbox: false, .. }
        ));

        // Empty allowed_senders rejected.
        let mut bad_empty = synthetic_multi_bot_json();
        bad_empty["routes"].as_array_mut().unwrap().push(json!({
            "lane_key": "family-empty",
            "channel": 906,
            "bot_actor": "lead-ops",
            "trust_domain": "family_restricted",
            "surface": { "kind": "shared_locked", "allowed_senders": [], "require_mention": true },
            "runtime": {
                "kind": "agy",
                "cwd": tp("/private/tmp/family-cwd"),
                "executable": te(),
                "conversation": "55555555-6666-7777-8888-999999999999",
                "profile": 14,
                "worker": 15,
                "models": ["gemini-pro-orchestrator-neon", "gemini-4-neon-high"],
                "sandbox": true
            }
        }));
        assert_eq!(
            ValidatedDaemon::compile(
                DaemonConfig::from_json_bytes(&serde_json::to_vec(&bad_empty).unwrap()).unwrap()
            )
            .unwrap_err(),
            "shared_senders_invalid"
        );
    }

    #[test]
    fn bot_slash_prefix_and_readonly_viewers_validate_cleanly() {
        let base = synthetic_multi_bot_json();
        let compiled_default = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&base).unwrap()).unwrap(),
        )
        .unwrap();
        assert!(
            compiled_default.bots["batonbird"]
                .slash_description_prefix
                .is_none()
        );
        assert!(
            compiled_default.bots["batonbird"]
                .readonly_slash_viewers
                .is_empty()
        );

        // Valid multi-byte Unicode prefix (<= 16 chars) and valid viewers (including guild_owner).
        let mut valid = synthetic_multi_bot_json();
        valid["guild_owner"] = json!(99);
        valid["bots"][0]["slash_description_prefix"] = json!("◆ [B] ");
        valid["bots"][0]["readonly_slash_viewers"] = json!([99, 100]);
        let compiled_valid = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&valid).unwrap()).unwrap(),
        )
        .unwrap();
        assert_eq!(
            compiled_valid.bots["batonbird"]
                .slash_description_prefix
                .as_deref(),
            Some("◆ [B] ")
        );
        assert_eq!(
            compiled_valid.bots["batonbird"]
                .readonly_slash_viewers
                .iter()
                .map(|id| id.get())
                .collect::<Vec<_>>(),
            vec![99, 100]
        );

        // Prefix > 16 chars rejected.
        let mut too_long = synthetic_multi_bot_json();
        too_long["bots"][0]["slash_description_prefix"] = json!("12345678901234567");
        assert_eq!(
            ValidatedDaemon::compile(
                DaemonConfig::from_json_bytes(&serde_json::to_vec(&too_long).unwrap()).unwrap()
            )
            .unwrap_err(),
            "daemon_bot_config"
        );

        // Prefix with control characters rejected.
        for bad_prefix in ["a\nb", "a\u{0000}b"] {
            let mut bad = synthetic_multi_bot_json();
            bad["bots"][0]["slash_description_prefix"] = json!(bad_prefix);
            assert_eq!(
                ValidatedDaemon::compile(
                    DaemonConfig::from_json_bytes(&serde_json::to_vec(&bad).unwrap()).unwrap()
                )
                .unwrap_err(),
                "daemon_bot_config"
            );
        }

        // Duplicate viewer, guild ID, and configured bot ID rejected.
        let guild_id = base["guild"].as_u64().unwrap();
        let sibling_bot_id = base["bots"][1]["bot"].as_u64().unwrap();
        for bad_viewers in [json!([99, 99]), json!([guild_id]), json!([sibling_bot_id])] {
            let mut bad = synthetic_multi_bot_json();
            bad["bots"][0]["readonly_slash_viewers"] = bad_viewers;
            assert_eq!(
                ValidatedDaemon::compile(
                    DaemonConfig::from_json_bytes(&serde_json::to_vec(&bad).unwrap()).unwrap()
                )
                .unwrap_err(),
                "daemon_bot_config"
            );
        }
    }

    #[test]
    fn bot_slash_commands_and_quota_config_validate_cleanly() {
        let doc = synthetic_multi_bot_json();
        let compiled = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap();
        assert_eq!(
            compiled.bots["batonbird"].slash_commands,
            default_slash_commands()
        );
        assert_eq!(compiled.config.quota.cache_ttl_secs, 60);

        // Subset and empty slash_commands arrays are permitted.
        let mut custom = synthetic_multi_bot_json();
        custom["bots"][0]["display_name"] = json!("接力鸟");
        custom["bots"][0]["slash_commands"] = json!(["status", "stop"]);
        custom["bots"][1]["slash_commands"] = json!([]);
        custom["quota"] = json!({
            "agy_executable": tp("/Users/demo/.local/bin/agy"),
            "grok_cache_path": tp("/Users/demo/.local/state/batonbird/quota/grok.json"),
            "codex_cache_path": tp("/Users/demo/.local/state/batonbird/quota/codex.json"),
            "cache_ttl_secs": 45
        });
        let compiled_custom = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&custom).unwrap()).unwrap(),
        )
        .unwrap();
        assert_eq!(
            compiled_custom.bots["batonbird"].display_name.as_deref(),
            Some("接力鸟")
        );
        assert_eq!(
            compiled_custom.bots["batonbird"].slash_commands,
            vec![SlashCommandKind::Status, SlashCommandKind::Stop]
        );
        assert!(compiled_custom.bots["lead-ops"].slash_commands.is_empty());
        assert_eq!(compiled_custom.config.quota.cache_ttl_secs, 45);

        // Duplicate command rejected.
        let mut dup = synthetic_multi_bot_json();
        dup["bots"][0]["slash_commands"] = json!(["status", "status"]);
        assert_eq!(
            ValidatedDaemon::compile(
                DaemonConfig::from_json_bytes(&serde_json::to_vec(&dup).unwrap()).unwrap()
            )
            .unwrap_err(),
            "daemon_bot_config"
        );

        // Relative or parent-traversal quota path rejected.
        let mut bad_quota = synthetic_multi_bot_json();
        bad_quota["quota"] = json!({ "grok_cache_path": "../grok.json" });
        assert_eq!(
            ValidatedDaemon::compile(
                DaemonConfig::from_json_bytes(&serde_json::to_vec(&bad_quota).unwrap()).unwrap()
            )
            .unwrap_err(),
            "daemon_quota_config"
        );

        // Zero cache TTL rejected.
        let mut zero_ttl = synthetic_multi_bot_json();
        zero_ttl["quota"] = json!({ "cache_ttl_secs": 0 });
        assert_eq!(
            ValidatedDaemon::compile(
                DaemonConfig::from_json_bytes(&serde_json::to_vec(&zero_ttl).unwrap()).unwrap()
            )
            .unwrap_err(),
            "daemon_quota_config"
        );

        // Relative or parent-traversal quota.jobs_dir rejected.
        for bad_jobs in ["jobs/sub".to_owned(), tp("/tmp/../etc")] {
            let mut bad = synthetic_multi_bot_json();
            bad["quota"] = json!({ "jobs_dir": bad_jobs });
            assert_eq!(
                ValidatedDaemon::compile(
                    DaemonConfig::from_json_bytes(&serde_json::to_vec(&bad).unwrap()).unwrap()
                )
                .unwrap_err(),
                "daemon_quota_config"
            );
        }
    }

    #[test]
    fn quota_jobs_dir_hot_reloads_while_other_quota_fields_require_restart() {
        let base_doc = synthetic_multi_bot_json();
        let compiled = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&base_doc).unwrap()).unwrap(),
        )
        .unwrap();
        assert_eq!(compiled.effective_jobs_dir(), None);

        // None -> Some
        let mut with_jobs = base_doc.clone();
        with_jobs["quota"] = json!({ "jobs_dir": tp("/tmp/bb-jobs") });
        let fresh_with = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&with_jobs).unwrap()).unwrap(),
        )
        .unwrap();
        let r1 = compiled.apply_hot_reload(&fresh_with);
        assert_eq!(r1.reloaded_fields, vec!["quota.jobs_dir"]);
        assert!(r1.restart_required.is_empty());
        assert_eq!(
            compiled.effective_jobs_dir(),
            Some(PathBuf::from(tp("/tmp/bb-jobs")))
        );

        // Some -> None
        let fresh_none = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&base_doc).unwrap()).unwrap(),
        )
        .unwrap();
        let r2 = compiled.apply_hot_reload(&fresh_none);
        assert_eq!(r2.reloaded_fields, vec!["quota.jobs_dir"]);
        assert!(r2.restart_required.is_empty());
        assert_eq!(compiled.effective_jobs_dir(), None);

        // Changing cache_ttl_secs still flags restart_required: ["quota"].
        let mut ttl_doc = base_doc.clone();
        ttl_doc["quota"] = json!({ "cache_ttl_secs": 120 });
        let fresh_ttl = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&ttl_doc).unwrap()).unwrap(),
        )
        .unwrap();
        let r3 = compiled.apply_hot_reload(&fresh_ttl);
        assert!(r3.reloaded_fields.is_empty());
        assert_eq!(r3.restart_required, vec!["quota"]);

        // quota.disabled_pools validates allowed names and hot-reloads cleanly.
        let mut bad_pool = base_doc.clone();
        bad_pool["quota"] = json!({ "disabled_pools": ["unknown"] });
        assert_eq!(
            ValidatedDaemon::compile(
                DaemonConfig::from_json_bytes(&serde_json::to_vec(&bad_pool).unwrap()).unwrap()
            )
            .unwrap_err(),
            "daemon_quota_config"
        );
        let mut dis_doc = base_doc;
        dis_doc["quota"] = json!({ "disabled_pools": ["Codex", "codex", "grok"] });
        let fresh_dis = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&dis_doc).unwrap()).unwrap(),
        )
        .unwrap();
        let r4 = compiled.apply_hot_reload(&fresh_dis);
        assert_eq!(r4.reloaded_fields, vec!["quota.disabled_pools"]);
        assert!(r4.restart_required.is_empty());
        assert_eq!(
            compiled.effective_disabled_quota_pools(),
            BTreeSet::from(["codex".to_owned(), "grok".to_owned()])
        );
    }

    #[test]
    fn local_peers_and_peer_bus_trust_domain_isolation() {
        let mut doc = synthetic_multi_bot_json();
        doc["routes"][2]["mode"] = json!("active");
        doc["routes"][1]["trust_domain"] = json!("company");
        doc["peer_bus"] = json!({
            "allow_cross_domain": [["personal", "company"]],
            "max_hops": 10,
            "max_auto_turns": 12
        });
        doc["local_peers"] = json!([
            {
                "actor_key": "sub-agcs",
                "display_name": "AGCS 专项",
                "trust_domain": "company",
                "queue_dir": tp("/private/tmp/q-agcs")
            },
            {
                "actor_key": "sub-home",
                "display_name": "家庭助手",
                "trust_domain": "personal",
                "queue_dir": tp("/private/tmp/q-home")
            },
            {
                "actor_key": "sub-off",
                "trust_domain": "personal",
                "queue_dir": tp("/private/tmp/q-off"),
                "enabled": false
            }
        ]);
        let d = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap();
        assert_eq!(d.local_peers.len(), 3);
        assert_eq!(d.enabled_local_peers().len(), 2);
        assert_eq!(d.actor_display_name("sub-agcs"), "AGCS 专项");
        assert!(d.peer_bus_allowed("batonbird", "lead-main"));
        assert!(d.peer_bus_allowed("batonbird", "sub-home"));
        assert!(d.peer_bus_allowed("batonbird", "sub-agcs")); // private -> company allowed
        assert!(!d.peer_bus_allowed("sub-agcs", "batonbird")); // company -> private denied
        assert!(d.peer_bus_allowed("sub-agcs", "lead-ops")); // same domain company
        assert!(!d.peer_bus_allowed("batonbird", "sub-off")); // disabled
        assert!(!d.peer_bus_allowed("batonbird", "batonbird")); // self

        // Restricted local peer permanently rejected.
        let mut restricted = doc.clone();
        restricted["local_peers"]
            .as_array_mut()
            .unwrap()
            .push(json!({
                "actor_key": "bad-fam",
                "trust_domain": "family_restricted",
                "queue_dir": tp("/private/tmp/q-bad")
            }));
        assert_eq!(
            ValidatedDaemon::compile(
                DaemonConfig::from_json_bytes(&serde_json::to_vec(&restricted).unwrap()).unwrap()
            )
            .unwrap_err(),
            "restricted_local_peer_forbidden"
        );

        // Collision with existing bot actor_key rejected.
        let mut collide = doc.clone();
        collide["local_peers"].as_array_mut().unwrap().push(json!({
            "actor_key": "lead-main",
            "trust_domain": "personal",
            "queue_dir": tp("/private/tmp/q-col")
        }));
        assert_eq!(
            ValidatedDaemon::compile(
                DaemonConfig::from_json_bytes(&serde_json::to_vec(&collide).unwrap()).unwrap()
            )
            .unwrap_err(),
            "daemon_local_peer_config"
        );
    }

    #[test]
    fn local_peer_conversation_extraction_and_push_validation() {
        let mut doc = synthetic_multi_bot_json();
        let explicit_id = "11111111-2222-3333-4444-555555555555";
        let path_id = "aaaaaaaa-bbbb-cccc-dddd-000000000042";
        doc["local_peers"] = json!([
            {
                "actor_key": "lp-explicit",
                "trust_domain": "personal",
                "queue_dir": tp("/private/tmp/q-exp"),
                "conversation": explicit_id,
                "transcript_path": tp(&format!("/private/tmp/.gemini/antigravity/brain/{path_id}/.system_generated/logs/transcript.jsonl")),
                "delivery": "push"
            },
            {
                "actor_key": "lp-from-path",
                "trust_domain": "personal",
                "queue_dir": tp("/private/tmp/q-path"),
                "transcript_path": tp(&format!("/private/tmp/.gemini/antigravity/brain/{}/.system_generated/logs/transcript.jsonl", path_id.to_ascii_uppercase())),
                "delivery": "push"
            },
            {
                "actor_key": "lp-disabled-push",
                "trust_domain": "personal",
                "queue_dir": tp("/private/tmp/q-dis"),
                "delivery": "push",
                "enabled": false
            }
        ]);
        let d = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap();
        assert_eq!(
            d.local_peers["lp-explicit"]
                .effective_conversation()
                .as_deref(),
            Some(explicit_id)
        );
        assert_eq!(
            d.local_peers["lp-from-path"]
                .effective_conversation()
                .as_deref(),
            Some(path_id)
        );
        assert_eq!(
            d.local_peers["lp-disabled-push"].effective_conversation(),
            None
        );

        let mut missing_conv = doc.clone();
        missing_conv["local_peers"]
            .as_array_mut()
            .unwrap()
            .push(json!({
                "actor_key": "lp-no-conv",
                "trust_domain": "personal",
                "queue_dir": tp("/private/tmp/q-missing"),
                "delivery": "push"
            }));
        assert_eq!(
            ValidatedDaemon::compile(
                DaemonConfig::from_json_bytes(&serde_json::to_vec(&missing_conv).unwrap()).unwrap()
            )
            .unwrap_err(),
            "daemon_local_peer_push_missing_conversation"
        );

        let mut bad_conv = doc;
        bad_conv["local_peers"].as_array_mut().unwrap().push(json!({
            "actor_key": "lp-bad-conv",
            "trust_domain": "personal",
            "queue_dir": tp("/private/tmp/q-badconv"),
            "conversation": "not-a-uuid"
        }));
        assert_eq!(
            ValidatedDaemon::compile(
                DaemonConfig::from_json_bytes(&serde_json::to_vec(&bad_conv).unwrap()).unwrap()
            )
            .unwrap_err(),
            "daemon_local_peer_config"
        );
    }

    #[test]
    fn peer_bus_allow_cross_domain_supports_exact_actor_pairs() {
        let mut doc = synthetic_multi_bot_json();
        doc["routes"][2]["mode"] = json!("active");
        doc["routes"][1]["trust_domain"] = json!("company");
        doc["peer_bus"] = json!({
            "allow_cross_domain": [["lead-main", "lead-ops"]],
            "max_hops": 10,
            "max_auto_turns": 12
        });
        let d = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap();
        assert!(d.peer_bus_allowed("lead-main", "lead-ops"));
        assert!(!d.peer_bus_allowed("lead-ops", "lead-main"));
        assert!(!d.peer_bus_allowed("batonbird", "lead-ops"));
    }

    #[test]
    fn daemon_config_validates_locale_setting_fail_closed() {
        let doc = synthetic_multi_bot_json();
        let d_auto = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap();
        assert_eq!(d_auto.config.locale, "auto");
        assert_eq!(d_auto.locale_setting, crate::i18n::LocaleSetting::Auto);

        let mut en_doc = doc.clone();
        en_doc["locale"] = json!("en");
        let d_en = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&en_doc).unwrap()).unwrap(),
        )
        .unwrap();
        assert_eq!(
            d_en.locale_setting,
            crate::i18n::LocaleSetting::Fixed(crate::i18n::Locale::En)
        );
        assert_eq!(d_en.default_locale, crate::i18n::Locale::En);

        let mut zh_doc = doc.clone();
        zh_doc["locale"] = json!("zh-CN");
        let d_zh = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&zh_doc).unwrap()).unwrap(),
        )
        .unwrap();
        assert_eq!(
            d_zh.locale_setting,
            crate::i18n::LocaleSetting::Fixed(crate::i18n::Locale::ZhCn)
        );
        assert_eq!(d_zh.default_locale, crate::i18n::Locale::ZhCn);

        let mut bad_doc = doc;
        bad_doc["locale"] = json!("invalid-xx");
        assert_eq!(
            ValidatedDaemon::compile(
                DaemonConfig::from_json_bytes(&serde_json::to_vec(&bad_doc).unwrap()).unwrap()
            )
            .unwrap_err(),
            "config_locale_invalid"
        );
    }

    #[test]
    fn daemon_config_validates_reaction_hooks_fail_closed() {
        let base = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": tp("/tmp/bb-rh-state"),
            "bots": [{"actor_key": "assistant", "bot": 20, "keychain_service": "s", "keychain_account": "a"}],
            "routes": [{
                "lane_key": "assistant-solo",
                "channel": 200,
                "bot_actor": "assistant",
                "surface": {"kind": "private_solo"},
                "runtime": {"kind": "desktop_pull", "queue_dir": tp("/tmp/bb-rh-q"), "conversation": "11111111-2222-3333-4444-555555555555"}
            }]
        });

        let mut ok_doc = base.clone();
        ok_doc["reaction_hooks"] = json!([{
            "emoji": "📌",
            "command": [te()],
            "ack_emoji": "✅",
            "fail_emoji": "❌",
            "timeout_sec": 15
        }]);
        let compiled = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&ok_doc).unwrap()).unwrap(),
        )
        .unwrap();
        assert_eq!(compiled.config.reaction_hooks.len(), 1);
        assert_eq!(
            compiled.config.reaction_hooks[0].fail_emoji.as_deref(),
            Some("❌")
        );

        for bad_fail in ["", "bad/emoji", "a b"] {
            let mut bad_fail_doc = base.clone();
            bad_fail_doc["reaction_hooks"] = json!([{
                "emoji": "📌",
                "command": [te()],
                "fail_emoji": bad_fail
            }]);
            assert_eq!(
                ValidatedDaemon::compile(
                    DaemonConfig::from_json_bytes(&serde_json::to_vec(&bad_fail_doc).unwrap())
                        .unwrap()
                )
                .unwrap_err(),
                "daemon_reaction_hook_config"
            );
        }

        // Hot reload detects `fail_emoji` updates cleanly.
        let mut updated_doc = ok_doc.clone();
        updated_doc["reaction_hooks"][0]["fail_emoji"] = json!("⚠️");
        let fresh = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&updated_doc).unwrap()).unwrap(),
        )
        .unwrap();
        let report = compiled.apply_hot_reload(&fresh);
        assert!(report.reloaded_fields.iter().any(|f| f == "reaction_hooks"));
        assert_eq!(
            compiled.hot_reaction_hooks()[0].fail_emoji.as_deref(),
            Some("⚠️")
        );

        let mut rel_doc = base.clone();
        rel_doc["reaction_hooks"] = json!([{"emoji": "📌", "command": ["scripts/hook.sh"]}]);
        assert_eq!(
            ValidatedDaemon::compile(
                DaemonConfig::from_json_bytes(&serde_json::to_vec(&rel_doc).unwrap()).unwrap()
            )
            .unwrap_err(),
            "daemon_reaction_hook_config"
        );

        let mut dup_doc = base.clone();
        dup_doc["reaction_hooks"] = json!([
            {"emoji": "📌", "command": [te()]},
            {"emoji": "📌", "command": [te()]}
        ]);
        assert_eq!(
            ValidatedDaemon::compile(
                DaemonConfig::from_json_bytes(&serde_json::to_vec(&dup_doc).unwrap()).unwrap()
            )
            .unwrap_err(),
            "daemon_reaction_hook_config"
        );

        let mut bad_to = base;
        bad_to["reaction_hooks"] = json!([{"emoji": "📌", "command": [te()], "timeout_sec": 999}]);
        assert_eq!(
            ValidatedDaemon::compile(
                DaemonConfig::from_json_bytes(&serde_json::to_vec(&bad_to).unwrap()).unwrap()
            )
            .unwrap_err(),
            "daemon_reaction_hook_config"
        );
    }

    #[test]
    fn daemon_config_validates_lifecycle_hooks_fail_closed() {
        let base = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": tp("/private/tmp/bb-state"),
            "bots": [{"actor_key": "bot-a", "bot": 2, "keychain_service": "s", "keychain_account": "a"}],
            "routes": [{
                "lane_key": "bot-a-solo",
                "channel": 100,
                "bot_actor": "bot-a",
                "surface": {"kind": "private_solo"},
                "runtime": {
                    "kind": "desktop_pull",
                    "queue_dir": tp("/private/tmp/bb-q"),
                    "conversation": "11111111-2222-3333-4444-555555555555"
                }
            }]
        });

        let mut ok_doc = base.clone();
        ok_doc["lifecycle_hooks"] = json!([
            {"event": "clone_archive", "command": [te()]},
            {"event": "clone_revive", "command": [te(), "--revive"], "timeout_sec": 30}
        ]);
        let compiled = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&ok_doc).unwrap()).unwrap(),
        )
        .unwrap();
        assert_eq!(compiled.config.lifecycle_hooks.len(), 2);
        assert_eq!(compiled.config.lifecycle_hooks[0].timeout_sec, 15);
        assert_eq!(compiled.config.lifecycle_hooks[1].timeout_sec, 30);

        for bad in [
            json!([{"event": "clone_archive", "command": ["scripts/hook.sh"]}]),
            json!([{"event": "clone_archive", "command": [tp("/tmp/../bin/hook.sh")]}]),
            json!([{"event": "clone_archive", "command": [te(), "bad\narg"]}]),
            json!([{"event": "clone_archive", "command": []}]),
            json!([{"event": "clone_archive", "command": [te()], "timeout_sec": 0}]),
            json!([{"event": "clone_archive", "command": [te()], "timeout_sec": 61}]),
            json!([
                {"event": "clone_archive", "command": [te()]},
                {"event": "clone_archive", "command": [te()]}
            ]),
        ] {
            let mut bad_doc = base.clone();
            bad_doc["lifecycle_hooks"] = bad;
            assert_eq!(
                ValidatedDaemon::compile(
                    DaemonConfig::from_json_bytes(&serde_json::to_vec(&bad_doc).unwrap()).unwrap()
                )
                .unwrap_err(),
                "daemon_lifecycle_hook_config"
            );
        }
    }

    #[test]
    fn agy_route_allows_empty_or_omitted_conversation() {
        let mut doc_empty = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": tp("/private/tmp/bb-state"),
            "bots": [{"actor_key": "bot-a", "bot": 2, "keychain_service": "s", "keychain_account": "a"}],
            "routes": [{
                "lane_key": "bot-a-solo",
                "channel": 100,
                "bot_actor": "bot-a",
                "surface": {"kind": "private_solo"},
                "runtime": {
                    "kind": "agy",
                    "cwd": tp("/private/tmp/bb-cwd"),
                    "executable": te(),
                    "conversation": "",
                    "profile": 7,
                    "worker": 6,
                    "models": ["neon"]
                }
            }]
        });
        let compiled_empty = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc_empty).unwrap()).unwrap(),
        )
        .unwrap();
        assert_eq!(compiled_empty.routes.len(), 1);

        doc_empty["routes"][0]["runtime"]
            .as_object_mut()
            .unwrap()
            .remove("conversation");
        let compiled_omitted = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc_empty).unwrap()).unwrap(),
        )
        .unwrap();
        assert_eq!(compiled_omitted.routes.len(), 1);
    }

    #[test]
    fn guild_owner_defaults_to_owner_and_rejects_collisions_and_zero() {
        let base = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": tp("/private/tmp/bb-state"),
            "bots": [{"actor_key": "bot-a", "bot": 2, "keychain_service": "s", "keychain_account": "a"}],
            "routes": [{
                "lane_key": "bot-a-solo",
                "channel": 100,
                "bot_actor": "bot-a",
                "surface": {"kind": "private_solo"},
                "runtime": {
                    "kind": "agy",
                    "cwd": tp("/private/tmp/bb-cwd"),
                    "executable": te(),
                    "profile": 7,
                    "worker": 6,
                    "models": ["neon"]
                }
            }]
        });

        // Omitted -> defaults to owner.
        let compiled_default = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&base).unwrap()).unwrap(),
        )
        .unwrap();
        assert_eq!(compiled_default.config.guild_owner, None);
        assert_eq!(compiled_default.config.effective_guild_owner().get(), 1);

        // Explicit guild_owner distinct from owner/guild/bot/channel.
        let mut with_other = base.clone();
        with_other["guild_owner"] = json!(9);
        let compiled_other = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&with_other).unwrap()).unwrap(),
        )
        .unwrap();
        assert_eq!(compiled_other.config.effective_guild_owner().get(), 9);
        assert_eq!(compiled_other.config.owner.get(), 1);

        // Explicit guild_owner == owner is permitted.
        let mut with_same = base.clone();
        with_same["guild_owner"] = json!(1);
        let compiled_same = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&with_same).unwrap()).unwrap(),
        )
        .unwrap();
        assert_eq!(compiled_same.config.effective_guild_owner().get(), 1);

        // Collisions with guild, bot, and route channel fail closed.
        let mut col_guild = base.clone();
        col_guild["guild_owner"] = json!(3);
        assert_eq!(
            ValidatedDaemon::compile(
                DaemonConfig::from_json_bytes(&serde_json::to_vec(&col_guild).unwrap()).unwrap()
            )
            .unwrap_err(),
            "daemon_guild_owner_config"
        );

        let mut col_bot = base.clone();
        col_bot["guild_owner"] = json!(2);
        assert_eq!(
            ValidatedDaemon::compile(
                DaemonConfig::from_json_bytes(&serde_json::to_vec(&col_bot).unwrap()).unwrap()
            )
            .unwrap_err(),
            "daemon_bot_config"
        );

        let mut col_channel = base.clone();
        col_channel["guild_owner"] = json!(100);
        assert_eq!(
            ValidatedDaemon::compile(
                DaemonConfig::from_json_bytes(&serde_json::to_vec(&col_channel).unwrap()).unwrap()
            )
            .unwrap_err(),
            "daemon_route_config"
        );

        // Zero ID rejected during schema parse.
        let mut zero_go = base.clone();
        zero_go["guild_owner"] = json!(0);
        assert_eq!(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&zero_go).unwrap()).unwrap_err(),
            "config_schema"
        );

        // notify_replied_user defaults to true and honors explicit false.
        assert!(compiled_default.config.notify_replied_user);
        let mut no_ping = base;
        no_ping["notify_replied_user"] = json!(false);
        let compiled_no_ping = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&no_ping).unwrap()).unwrap(),
        )
        .unwrap();
        assert!(!compiled_no_ping.config.notify_replied_user);
    }

    #[test]
    fn watchdog_config_defaults_and_validates_actor_keys() {
        let dir =
            std::env::temp_dir().join(format!("batonbird-watchdog-cfg-{}", std::process::id()));
        let base = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": dir.join("state"),
            "bots": [
                {"actor_key": "ops", "bot": 20, "keychain_service": "s", "keychain_account": "a"},
                {"actor_key": "lead", "bot": 21, "keychain_service": "s", "keychain_account": "b"}
            ],
            "routes": [{
                "lane_key": "lead-solo",
                "channel": 200,
                "bot_actor": "lead",
                "surface": {"kind": "private_solo"},
                "runtime": {
                    "kind": "desktop_pull",
                    "queue_dir": dir.join("q"),
                    "conversation": "11111111-2222-3333-4444-555555555555"
                }
            }]
        });

        // Omitted -> default notify_discord=true, no overrides.
        let def = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&base).unwrap()).unwrap(),
        )
        .unwrap();
        assert_eq!(def.config.watchdog, WatchdogConfig::default());

        // Valid explicit config (edge host silence + central routing).
        let mut custom = base.clone();
        custom["watchdog"] = json!({
            "notify_discord": false,
            "infra_actor": "ops",
            "strategy_actor": "lead"
        });
        let comp = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&custom).unwrap()).unwrap(),
        )
        .unwrap();
        assert!(!comp.config.watchdog.notify_discord);
        assert_eq!(comp.config.watchdog.infra_actor.as_deref(), Some("ops"));
        assert_eq!(comp.config.watchdog.strategy_actor.as_deref(), Some("lead"));

        // Unknown actor key fails closed.
        let mut bad = base;
        bad["watchdog"] = json!({"infra_actor": "missing"});
        assert_eq!(
            ValidatedDaemon::compile(
                DaemonConfig::from_json_bytes(&serde_json::to_vec(&bad).unwrap()).unwrap()
            )
            .unwrap_err(),
            "daemon_watchdog_config"
        );
    }

    #[test]
    fn desktop_mirror_allows_private_solo_and_fails_closed_on_shared_or_restricted() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-mirror-cfg-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let make = |surface: Value, domain: &str, mirror: Option<bool>| {
            let mut runtime = json!({
                "kind": "desktop_pull",
                "queue_dir": dir.join("q"),
                "conversation": "11111111-2222-3333-4444-555555555555"
            });
            if let Some(m) = mirror {
                runtime["mirror_desktop_turns"] = json!(m);
            }
            json!({
                "version": 1,
                "guild": 3,
                "owner": 1,
                "state_dir": dir.join("state"),
                "bots": [
                    {"actor_key": "lead", "bot": 40, "keychain_service": "s", "keychain_account": "a"}
                ],
                "routes": [{
                    "lane_key": "lead-solo",
                    "channel": 100,
                    "bot_actor": "lead",
                    "trust_domain": domain,
                    "surface": surface,
                    "runtime": runtime
                }]
            })
        };

        // Omitted defaults to false.
        let def = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(
                &serde_json::to_vec(&make(json!({"kind": "private_solo"}), "personal", None))
                    .unwrap(),
            )
            .unwrap(),
        )
        .unwrap();
        assert!(matches!(
            def.routes[0].spec.runtime,
            DaemonRuntimeSpec::DesktopPull {
                mirror_desktop_turns: false,
                ..
            }
        ));

        // Explicit true on private_solo succeeds.
        let ok = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(
                &serde_json::to_vec(&make(
                    json!({"kind": "private_solo"}),
                    "personal",
                    Some(true),
                ))
                .unwrap(),
            )
            .unwrap(),
        )
        .unwrap();
        assert!(matches!(
            ok.routes[0].spec.runtime,
            DaemonRuntimeSpec::DesktopPull {
                mirror_desktop_turns: true,
                mirror_scope: MirrorScope::All,
                ..
            }
        ));

        // Explicit mirror_scope: "user_only" deserializes cleanly on private_solo.
        let mut user_only_doc = make(json!({"kind": "private_solo"}), "personal", Some(true));
        user_only_doc["routes"][0]["runtime"]["mirror_scope"] = json!("user_only");
        let user_only_cfg = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&user_only_doc).unwrap()).unwrap(),
        )
        .unwrap();
        assert!(matches!(
            user_only_cfg.routes[0].spec.runtime,
            DaemonRuntimeSpec::DesktopPull {
                mirror_desktop_turns: true,
                mirror_scope: MirrorScope::UserOnly,
                delivery: DesktopDeliveryMode::Pull,
                ..
            }
        ));

        // Explicit delivery: "push" deserializes cleanly while omitted delivery defaults to Pull.
        let mut push_doc = make(json!({"kind": "private_solo"}), "personal", Some(true));
        push_doc["routes"][0]["runtime"]["delivery"] = json!("push");
        let compiled_push = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&push_doc).unwrap()).unwrap(),
        )
        .unwrap();
        assert!(matches!(
            compiled_push.routes[0].spec.runtime,
            DaemonRuntimeSpec::DesktopPull {
                delivery: DesktopDeliveryMode::Push,
                ..
            }
        ));

        // SharedLocked, family_restricted, shared_room, and private_collab fail closed.
        for (surf, dom) in [
            (
                json!({"kind": "shared_locked", "allowed_senders": [1], "require_mention": true}),
                "personal",
            ),
            (
                json!({"kind": "shared_locked", "allowed_senders": [1], "require_mention": true}),
                "family_restricted",
            ),
            (
                json!({"kind": "shared_locked", "allowed_senders": [1], "require_mention": true}),
                "shared_room",
            ),
            (
                json!({"kind": "private_collab", "peers": ["lead"], "deliver_to_home": false}),
                "personal",
            ),
        ] {
            let err = ValidatedDaemon::compile(
                DaemonConfig::from_json_bytes(
                    &serde_json::to_vec(&make(surf, dom, Some(true))).unwrap(),
                )
                .unwrap(),
            )
            .unwrap_err();
            assert_eq!(err, "desktop_mirror_surface_forbidden");
        }
    }

    #[test]
    fn trusted_admin_bots_defaults_empty_allows_local_or_external_and_enforces_limits() {
        let base = |admins: Option<Value>, cockpit: Option<Value>| {
            let mut doc = json!({
                "version": 1,
                "guild": 3,
                "owner": 1,
                "guild_owner": 9,
                "state_dir": tp("/tmp/batonbird-admin-cfg"),
                "bots": [
                    {"actor_key": "lead", "bot": 2, "keychain_service": "s", "keychain_account": "a"}
                ],
                "routes": [{
                    "lane_key": "lead-solo",
                    "channel": 100,
                    "bot_actor": "lead",
                    "surface": {"kind": "private_solo"},
                    "runtime": {
                        "kind": "desktop_pull",
                        "queue_dir": tp("/tmp/batonbird-admin-q"),
                        "conversation": "11111111-2222-3333-4444-555555555555"
                    }
                }]
            });
            if let Some(a) = admins {
                doc["trusted_admin_bots"] = a;
            }
            if let Some(c) = cockpit {
                doc["cockpit"] = c;
            }
            doc
        };
        let compile = |doc: Value| {
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap())
                .and_then(ValidatedDaemon::compile)
        };

        let def = compile(base(None, None)).unwrap();
        assert!(def.config.trusted_admin_bots.is_empty());
        assert!(def.config.trusted_admin_bot_set().is_empty());
        assert!(def.config.trusted_admin_bot_strings().is_empty());

        // Single local bot ID and pair with external shared-guild bot ID both succeed.
        let one_local = compile(base(Some(json!([2])), None)).unwrap();
        assert_eq!(one_local.config.trusted_admin_bot_strings(), vec!["2"]);

        let two_mixed = compile(base(Some(json!([77, 2])), None)).unwrap();
        assert_eq!(
            two_mixed.config.trusted_admin_bot_strings(),
            vec!["2", "77"]
        );

        let one_external = compile(base(Some(json!([77])), None)).unwrap();
        assert_eq!(one_external.config.trusted_admin_bot_strings(), vec!["77"]);

        // > 2 entries, duplicates, and collisions with guild/owner/guild_owner/route/cockpit fail closed.
        for bad in [
            base(Some(json!([2, 77, 88])), None),
            base(Some(json!([77, 77])), None),
            base(Some(json!([3])), None),
            base(Some(json!([1])), None),
            base(Some(json!([9])), None),
            base(Some(json!([100])), None),
            base(
                Some(json!([500])),
                Some(json!({"enabled": true, "bot": "lead", "channel": 500})),
            ),
            base(
                Some(json!([500])),
                Some(json!({"enabled": false, "bot": "lead", "channel": 500})),
            ),
        ] {
            assert_eq!(
                compile(bad).unwrap_err(),
                "daemon_trusted_admin_bots_config"
            );
        }

        // Zero ID is rejected during schema parse.
        assert_eq!(
            compile(base(Some(json!([0])), None)).unwrap_err(),
            "config_schema"
        );
    }

    #[test]
    fn delivery_and_clone_to_root_policy_validate_strictly() {
        let base = |extra: Value| {
            let mut doc = json!({
                "version": 1,
                "guild": 3,
                "owner": 1,
                "state_dir": tp("/tmp/batonbird-p2r-cfg"),
                "bots": [
                    {"actor_key": "lead", "bot": 2, "keychain_service": "s", "keychain_account": "a"},
                    {"actor_key": "helper", "bot": 4, "keychain_service": "s", "keychain_account": "b"},
                    {"actor_key": "family", "bot": 5, "keychain_service": "s", "keychain_account": "c"}
                ],
                "routes": [
                    {
                        "lane_key": "lead-solo",
                        "channel": 100,
                        "bot_actor": "lead",
                        "surface": {"kind": "private_solo"},
                        "runtime": {
                            "kind": "desktop_pull",
                            "queue_dir": tp("/tmp/batonbird-p2r-q1"),
                            "conversation": "11111111-2222-3333-4444-555555555555"
                        }
                    },
                    {
                        "lane_key": "helper-solo",
                        "channel": 101,
                        "bot_actor": "helper",
                        "surface": {"kind": "private_solo"},
                        "runtime": {
                            "kind": "desktop_pull",
                            "queue_dir": tp("/tmp/batonbird-p2r-q2"),
                            "conversation": "22222222-2222-3333-4444-555555555555"
                        }
                    },
                    {
                        "lane_key": "family-shared",
                        "channel": 102,
                        "bot_actor": "family",
                        "trust_domain": "family_restricted",
                        "surface": {"kind": "shared_locked", "allowed_senders": [1], "require_mention": true},
                        "runtime": {
                            "kind": "desktop_pull",
                            "queue_dir": tp("/tmp/batonbird-p2r-q3"),
                            "conversation": "33333333-2222-3333-4444-555555555555"
                        }
                    }
                ]
            });
            if let Some(obj) = extra.as_object() {
                for (k, v) in obj {
                    doc[k] = v.clone();
                }
            }
            doc
        };
        let compile = |doc: Value| {
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap())
                .and_then(ValidatedDaemon::compile)
        };

        let def = compile(base(json!({}))).unwrap();
        assert_eq!(def.config.delivery.max_inline_chars, 12_000);
        assert!(def.config.delivery.render_diagrams);
        assert_eq!(
            def.config.peer_bus.clone_to_root_policy,
            CloneToRootPolicy::OwnerOnly
        );

        assert!(compile(base(json!({"delivery": {"max_inline_chars": 2_000}}))).is_ok());
        assert!(compile(base(json!({"delivery": {"max_inline_chars": 50_000}}))).is_ok());
        let no_diag = compile(base(json!({"delivery": {"render_diagrams": false}}))).unwrap();
        assert!(!no_diag.config.delivery.render_diagrams);
        let yes_diag = compile(base(json!({"delivery": {"render_diagrams": true}}))).unwrap();
        assert!(yes_diag.config.delivery.render_diagrams);
        assert_eq!(
            compile(base(json!({"delivery": {"max_inline_chars": 1_999}}))).unwrap_err(),
            "daemon_delivery_config"
        );
        assert_eq!(
            compile(base(json!({"delivery": {"max_inline_chars": 50_001}}))).unwrap_err(),
            "daemon_delivery_config"
        );

        let al = compile(base(json!({
            "peer_bus": {"clone_to_root_policy": "allowlist", "allow_clone_to_roots": ["helper"]}
        })))
        .unwrap();
        assert_eq!(
            al.config.peer_bus.clone_to_root_policy,
            CloneToRootPolicy::Allowlist
        );
        assert!(
            compile(base(
                json!({"peer_bus": {"clone_to_root_policy": "same_domain"}})
            ))
            .is_ok()
        );

        for bad in [
            json!({"peer_bus": {"clone_to_root_policy": "allowlist"}}),
            json!({"peer_bus": {"clone_to_root_policy": "allowlist", "allow_clone_to_roots": ["missing"]}}),
            json!({"peer_bus": {"clone_to_root_policy": "allowlist", "allow_clone_to_roots": ["family"]}}),
            json!({"peer_bus": {"clone_to_root_policy": "allowlist", "allow_clone_to_roots": ["helper", "helper"]}}),
            json!({"peer_bus": {"clone_to_root_policy": "same_domain", "allow_clone_to_roots": ["helper"]}}),
            json!({"peer_bus": {"clone_to_root_policy": "owner_only", "allow_clone_to_roots": ["helper"]}}),
        ] {
            assert_eq!(compile(base(bad)).unwrap_err(), "daemon_peer_bus_config");
        }
    }

    #[test]
    fn hot_reload_diffs_safe_fields_clears_ephemeral_and_flags_restart_required() {
        let mut doc = synthetic_multi_bot_json();
        doc["routes"][2]["mode"] = json!("active");
        doc["routes"][1]["trust_domain"] = json!("company");
        doc["local_peers"] = json!([
            {
                "actor_key": "sub-home",
                "trust_domain": "personal",
                "queue_dir": tp("/private/tmp/q-home")
            }
        ]);
        let d = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap();
        assert!(!d.peer_bus_allowed("sub-home", "lead-ops"));

        d.set_ephemeral_delivery("lead-main", DesktopDeliveryMode::Push);
        assert_eq!(
            d.ephemeral_delivery("lead-main"),
            Some(DesktopDeliveryMode::Push)
        );

        let mut next = doc.clone();
        next["peer_bus"] = json!({
            "allow_cross_domain": [["personal", "company"]],
            "max_hops": 12,
            "max_auto_turns": 12
        });
        next["local_peers"] = json!([
            {
                "actor_key": "sub-home",
                "trust_domain": "personal",
                "queue_dir": tp("/private/tmp/q-home")
            },
            {
                "actor_key": "sub-new",
                "trust_domain": "company",
                "queue_dir": tp("/private/tmp/q-new"),
                "transcript_path": tp("/private/tmp/brain/11111111-2222-3333-4444-555555555555/.system_generated/logs/transcript.jsonl"),
                "delivery": "push"
            }
        ]);
        next["locale"] = json!("zh-CN");
        next["routes"][0]["mode"] = json!("shadow");
        let fresh = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&next).unwrap()).unwrap(),
        )
        .unwrap();
        let report = d.apply_hot_reload(&fresh);
        assert_eq!(report.cleared_ephemeral_count, 1);
        assert_eq!(d.ephemeral_delivery("lead-main"), None);
        assert!(
            report
                .reloaded_fields
                .iter()
                .any(|f| f == "routes.delivery")
        );
        assert!(report.reloaded_fields.iter().any(|f| f == "local_peers"));
        assert!(report.reloaded_fields.iter().any(|f| f == "peer_bus"));
        assert!(report.restart_required.iter().any(|f| f == "locale"));
        assert!(report.restart_required.iter().any(|f| f == "routes"));
        assert!(d.peer_bus_allowed("sub-home", "lead-ops"));
        assert!(d.peer_bus_allowed("batonbird", "sub-new"));
        assert_eq!(
            d.effective_local_peer_delivery("sub-new", DesktopDeliveryMode::Pull),
            DesktopDeliveryMode::Push
        );
    }

    #[test]
    fn desktop_reply_mode_defaults_manual_hot_reloads_and_fails_closed_on_restricted() {
        let mut doc = synthetic_multi_bot_json();
        doc["routes"][2]["mode"] = json!("active");
        doc["routes"][2]["runtime"]["delivery"] = json!("push");
        doc["routes"][2]["runtime"]["desktop_reply_mode"] = json!("auto");
        doc["local_peers"] = json!([
            {
                "actor_key": "sub-auto",
                "trust_domain": "personal",
                "queue_dir": tp("/private/tmp/q-auto"),
                "transcript_path": tp("/private/tmp/brain/11111111-2222-3333-4444-555555555555/.system_generated/logs/transcript.jsonl"),
                "delivery": "push",
                "desktop_reply_mode": "auto"
            }
        ]);
        let compiled = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap();
        assert_eq!(
            compiled.effective_route_reply_mode("lead-main-solo", DesktopReplyMode::Manual),
            DesktopReplyMode::Auto
        );
        assert_eq!(
            compiled.effective_local_peer_reply_mode("sub-auto", DesktopReplyMode::Manual),
            DesktopReplyMode::Auto
        );

        // Hot-reload toggling routes[].runtime.desktop_reply_mode must NOT require restart.
        let mut next = doc.clone();
        next["routes"][2]["runtime"]["desktop_reply_mode"] = json!("manual");
        let fresh = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&next).unwrap()).unwrap(),
        )
        .unwrap();
        let report = compiled.apply_hot_reload(&fresh);
        assert!(
            report
                .reloaded_fields
                .iter()
                .any(|f| f == "routes.desktop_reply_mode")
        );
        assert!(!report.restart_required.iter().any(|f| f == "routes"));
        assert_eq!(
            compiled.effective_route_reply_mode("lead-main-solo", DesktopReplyMode::Auto),
            DesktopReplyMode::Manual
        );

        // Restricted surfaces / domains fail closed with daemon_desktop_reply_mode_forbidden.
        for bad_surface in [
            json!({"kind": "private_collab", "deliver_to_home": true, "peers": []}),
            json!({"kind": "shared_locked", "allowed_senders": [1], "require_mention": true}),
        ] {
            let mut bad = doc.clone();
            bad["routes"][2]["surface"] = bad_surface;
            assert_eq!(
                ValidatedDaemon::compile(
                    DaemonConfig::from_json_bytes(&serde_json::to_vec(&bad).unwrap()).unwrap()
                )
                .unwrap_err(),
                "daemon_desktop_reply_mode_forbidden"
            );
        }
        let mut bad_dom = doc.clone();
        bad_dom["routes"][2]["trust_domain"] = json!("family_restricted");
        bad_dom["routes"][2]["surface"] =
            json!({"kind": "shared_locked", "allowed_senders": [1], "require_mention": true});
        assert_eq!(
            ValidatedDaemon::compile(
                DaemonConfig::from_json_bytes(&serde_json::to_vec(&bad_dom).unwrap()).unwrap()
            )
            .unwrap_err(),
            "daemon_desktop_reply_mode_forbidden"
        );
    }

    #[test]
    fn desktop_model_validates_strict_allowlist_and_hot_reloads() {
        let mut doc = synthetic_multi_bot_json();
        doc["routes"][2]["mode"] = json!("active");
        doc["routes"][2]["runtime"]["delivery"] = json!("push");
        doc["routes"][2]["runtime"]["desktop_reply_mode"] = json!("auto");
        doc["routes"][2]["runtime"]["desktop_model"] = json!("gemini-4-neon-high");
        doc["local_peers"] = json!([
            {
                "actor_key": "sub-model",
                "trust_domain": "personal",
                "queue_dir": tp("/private/tmp/q-model"),
                "transcript_path": tp("/private/tmp/brain/11111111-2222-3333-4444-555555555555/.system_generated/logs/transcript.jsonl"),
                "delivery": "push",
                "desktop_reply_mode": "auto",
                "desktop_model": "gemini-pro-orchestrator-neon"
            }
        ]);
        let compiled = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap();
        assert_eq!(
            compiled
                .effective_route_desktop_model("lead-main-solo", None)
                .as_deref(),
            Some("gemini-4-neon-high")
        );
        assert_eq!(
            compiled
                .effective_local_peer_desktop_model("sub-model", None)
                .as_deref(),
            Some("gemini-pro-orchestrator-neon")
        );

        let mut next = doc.clone();
        next["routes"][2]["runtime"]["desktop_model"] = json!("gemini-4-carbon-high");
        next["local_peers"][0]["desktop_model"] = json!("gemini-helium-high");
        let fresh = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&next).unwrap()).unwrap(),
        )
        .unwrap();
        let report = compiled.apply_hot_reload(&fresh);
        assert!(
            report
                .reloaded_fields
                .iter()
                .any(|f| f == "routes.desktop_model")
        );
        assert!(report.reloaded_fields.iter().any(|f| f == "local_peers"));
        assert!(!report.restart_required.iter().any(|f| f == "routes"));
        assert_eq!(
            compiled
                .effective_route_desktop_model("lead-main-solo", None)
                .as_deref(),
            Some("gemini-4-carbon-high")
        );
        assert_eq!(
            compiled
                .effective_local_peer_desktop_model("sub-model", None)
                .as_deref(),
            Some("gemini-helium-high")
        );

        for bad_model in [
            "pro",
            "flash",
            "gemini-4-hydrogen-tiered-xhigh",
            "bad-model",
        ] {
            let mut bad_route = doc.clone();
            bad_route["routes"][2]["runtime"]["desktop_model"] = json!(bad_model);
            assert_eq!(
                ValidatedDaemon::compile(
                    DaemonConfig::from_json_bytes(&serde_json::to_vec(&bad_route).unwrap())
                        .unwrap()
                )
                .unwrap_err(),
                "daemon_desktop_model_invalid",
                "route model={bad_model}"
            );
            let mut bad_lp = doc.clone();
            bad_lp["local_peers"][0]["desktop_model"] = json!(bad_model);
            assert_eq!(
                ValidatedDaemon::compile(
                    DaemonConfig::from_json_bytes(&serde_json::to_vec(&bad_lp).unwrap()).unwrap()
                )
                .unwrap_err(),
                "daemon_desktop_model_invalid",
                "lp model={bad_model}"
            );
        }
    }

    #[test]
    fn trusted_delegates_validation_enforces_bounds_scope_and_forbids_bots_or_shared() {
        let base = || {
            json!({
                "version": 1,
                "guild": 3,
                "owner": 1,
                "guild_owner": 77,
                "trusted_admin_bots": [88],
                "state_dir": crate::platform::paths::test_abs_path("/tmp/bb-del-state"),
                "cockpit": {"enabled": true, "bot": "a", "channel": 900},
                "bots": [
                    {"actor_key": "a", "bot": 10, "keychain_service": "s", "keychain_account": "a"},
                    {"actor_key": "b", "bot": 11, "keychain_service": "s", "keychain_account": "b"}
                ],
                "routes": [
                    {
                        "lane_key": "a-solo",
                        "channel": 100,
                        "bot_actor": "a",
                        "surface": {"kind": "private_solo"},
                        "runtime": {
                            "kind": "desktop_pull",
                            "queue_dir": crate::platform::paths::test_abs_path("/tmp/bb-del-qa"),
                            "conversation": "11111111-1111-1111-1111-111111111111"
                        }
                    },
                    {
                        "lane_key": "b-solo",
                        "channel": 101,
                        "bot_actor": "b",
                        "surface": {"kind": "private_solo"},
                        "runtime": {
                            "kind": "desktop_pull",
                            "queue_dir": crate::platform::paths::test_abs_path("/tmp/bb-del-qb"),
                            "conversation": "22222222-2222-2222-2222-222222222222"
                        }
                    },
                    {
                        "lane_key": "shared",
                        "channel": 102,
                        "bot_actor": "a",
                        "trust_domain": "family_restricted",
                        "surface": {"kind": "shared_locked", "allowed_senders": [1, 77], "require_mention": true},
                        "runtime": {
                            "kind": "desktop_pull",
                            "queue_dir": crate::platform::paths::test_abs_path("/tmp/bb-del-qs"),
                            "conversation": "33333333-3333-3333-3333-333333333333"
                        }
                    },
                    {
                        "lane_key": "collab",
                        "channel": 103,
                        "bot_actor": "a",
                        "surface": {
                            "kind": "private_collab",
                            "peers": ["b"],
                            "external_peers": [{"actor_key": "ext", "bot": 99}]
                        },
                        "runtime": {
                            "kind": "desktop_pull",
                            "queue_dir": crate::platform::paths::test_abs_path("/tmp/bb-del-qc"),
                            "conversation": "44444444-4444-4444-4444-444444444444"
                        }
                    }
                ]
            })
        };

        // Guild owner (distinct from owner) is explicitly allowed as delegate.
        let mut ok_doc = base();
        ok_doc["trusted_delegates"] = json!([{
            "user": 77,
            "label": "Co-Owner",
            "lanes": ["a-solo"],
            "allow_ops_slash": false
        }]);
        let d = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&ok_doc).unwrap()).unwrap(),
        )
        .unwrap();
        assert_eq!(d.delegate_label(77), Some("Co-Owner"));
        assert!(d.is_delegate_for_route(77, &d.routes[0]));
        assert!(!d.is_delegate_for_route(77, &d.routes[1]));
        assert!(d.is_delegate_for_clone(77, "a", "personal"));
        assert!(!d.is_delegate_for_clone(77, "b", "personal"));
        assert!(!d.is_delegate_for_clone(77, "a", "family_restricted"));
        assert!(d.is_delegate_readonly_slash_allowed(77));
        assert!(!d.is_delegate_ops_slash_allowed_for_route(77, &d.routes[0]));
        assert_eq!(d.delegates_for_solo_channel(100), BTreeSet::from([77]));
        assert!(d.delegates_for_solo_channel(101).is_empty());

        // Reload reports restart_required when trusted_delegates changes.
        let mut changed = base();
        changed["trusted_delegates"] = json!([{
            "user": 77,
            "all_private_solo": true,
            "allow_ops_slash": true
        }]);
        let d2 = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&changed).unwrap()).unwrap(),
        )
        .unwrap();
        assert!(d2.is_delegate_for_route(77, &d2.routes[1]));
        assert!(d2.is_delegate_ops_slash_allowed_for_route(77, &d2.routes[1]));
        assert!(
            d.apply_hot_reload(&d2)
                .restart_required
                .contains(&"trusted_delegates".to_owned())
        );

        let bad_cases = vec![
            // Too many delegates (> 4).
            json!([
                {"user": 201, "all_private_solo": true},
                {"user": 202, "all_private_solo": true},
                {"user": 203, "all_private_solo": true},
                {"user": 204, "all_private_solo": true},
                {"user": 205, "all_private_solo": true}
            ]),
            // Duplicate delegate ID.
            json!([
                {"user": 77, "all_private_solo": true},
                {"user": 77, "lanes": ["a-solo"]}
            ]),
            // Owner, guild, local bot, admin bot, external peer bot, channel, cockpit channel forbidden.
            json!([{"user": 1, "all_private_solo": true}]),
            json!([{"user": 3, "all_private_solo": true}]),
            json!([{"user": 10, "all_private_solo": true}]),
            json!([{"user": 88, "all_private_solo": true}]),
            json!([{"user": 99, "all_private_solo": true}]),
            json!([{"user": 100, "all_private_solo": true}]),
            json!([{"user": 900, "all_private_solo": true}]),
            // Bad label chars / length.
            json!([{"user": 77, "label": "bad[label]", "all_private_solo": true}]),
            json!([{"user": 77, "label": "bad|label", "all_private_solo": true}]),
            json!([{"user": 77, "label": "bad\nlabel", "all_private_solo": true}]),
            json!([{"user": 77, "label": "   ", "all_private_solo": true}]),
            json!([{"user": 77, "label": "x".repeat(33), "all_private_solo": true}]),
            // Scope mutual exclusion & lane target restrictions.
            json!([{"user": 77}]),
            json!([{"user": 77, "all_private_solo": true, "lanes": ["a-solo"]}]),
            json!([{"user": 77, "lanes": ["a-solo", "a-solo"]}]),
            json!([{"user": 77, "lanes": ["missing"]}]),
            json!([{"user": 77, "lanes": ["shared"]}]),
            json!([{"user": 77, "lanes": ["collab"]}]),
        ];
        for bad in bad_cases {
            let mut doc = base();
            doc["trusted_delegates"] = bad.clone();
            assert_eq!(
                ValidatedDaemon::compile(
                    DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap()
                )
                .unwrap_err(),
                "daemon_trusted_delegates_config",
                "bad={bad}"
            );
        }
    }

    #[test]
    fn media_config_validation_hot_reload_and_audit_redaction() {
        let base_doc = synthetic_multi_bot_json();
        let default_compiled = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&base_doc).unwrap()).unwrap(),
        )
        .unwrap();
        assert!(!default_compiled.hot_media().audio.enabled);
        assert_eq!(default_compiled.hot_media().concurrency, 2);
        assert_eq!(
            default_compiled.hot_media().audio.echo_transcript,
            EchoTranscriptMode::ReplySubtext
        );

        // Plaintext `api_key` rejected by deny_unknown_fields.
        let mut plaintext = base_doc.clone();
        plaintext["media"] = json!({
            "audio": {
                "enabled": true,
                "providers": [{
                    "kind": "gemini_interactions",
                    "api_key": "must-fail"
                }]
            }
        });
        assert!(DaemonConfig::from_json_bytes(&serde_json::to_vec(&plaintext).unwrap()).is_err());

        // Enabled with empty providers, vocab+diarization conflict, smart+timestamps conflict,
        // and relative cli command all fail closed.
        let bad_cases = [
            json!({"audio": {"enabled": true, "providers": []}}),
            json!({
                "audio": {
                    "enabled": true,
                    "providers": [{
                        "kind": "gemini_interactions",
                        "api_key_env": "GEMINI_API_KEY",
                        "mode": "verbatim",
                        "custom_vocabulary": ["BatonBird"],
                        "diarization": true
                    }]
                }
            }),
            json!({
                "audio": {
                    "enabled": true,
                    "providers": [{
                        "kind": "gemini_interactions",
                        "api_key_env": "GEMINI_API_KEY",
                        "mode": "smart",
                        "word_timestamps": true
                    }]
                }
            }),
            json!({
                "audio": {
                    "enabled": true,
                    "providers": [{
                        "kind": "cli",
                        "command": "bin/whisper-cli"
                    }]
                }
            }),
            json!({
                "audio": {
                    "enabled": true,
                    "providers": [{
                        "kind": "cli",
                        "command": tp("/tmp/whisper-cli"),
                        "args": ["{{bad_placeholder}}"]
                    }]
                }
            }),
        ];
        for bad in bad_cases {
            let mut d = base_doc.clone();
            d["media"] = bad.clone();
            assert_eq!(
                ValidatedDaemon::compile(
                    DaemonConfig::from_json_bytes(&serde_json::to_vec(&d).unwrap()).unwrap()
                )
                .unwrap_err(),
                "daemon_media_config",
                "expected failure for {bad}"
            );
        }

        // Valid multi-provider config compiles, hot-reloads cleanly, and redacts audit JSON.
        let mut ok_doc = base_doc;
        ok_doc["media"] = json!({
            "concurrency": 3,
            "audio": {
                "enabled": true,
                "echo_transcript": "reply_subtext",
                "providers": [
                    {
                        "kind": "gemini_interactions",
                        "model": "gemini-3.5-transcribe",
                        "api_key_secret": {"service": "svc-gem", "account": "acct-gem"},
                        "mode": "smart",
                        "custom_vocabulary": ["BatonBird", "AGY"]
                    },
                    {
                        "kind": "openai_compatible",
                        "base_url": "http://127.0.0.1:8080/v1",
                        "model": "whisper-large-v3"
                    },
                    {
                        "kind": "cli",
                        "command": tp("/tmp/local/bin/whisper-cli"),
                        "args": ["--file", "{{attachment_path}}"]
                    }
                ]
            }
        });
        let fresh = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&ok_doc).unwrap()).unwrap(),
        )
        .unwrap();
        let report = default_compiled.apply_hot_reload(&fresh);
        assert_eq!(report.reloaded_fields, vec!["media"]);
        assert!(report.restart_required.is_empty());
        let audit = default_compiled.media_audit_json();
        let audit_str = audit.to_string();
        assert_eq!(audit["concurrency"], 3);
        assert_eq!(audit["audio"]["enabled"], true);
        assert_eq!(audit["audio"]["echo_transcript"], "reply_subtext");
        assert_eq!(audit["audio"]["providers"][0]["custom_vocabulary_count"], 2);
        assert_eq!(audit["audio"]["providers"][0]["auth_source"], "secret");
        assert_eq!(
            audit["audio"]["providers"][2]["command_name"],
            "whisper-cli"
        );
        assert!(!audit_str.contains("svc-gem"));
        assert!(!audit_str.contains("acct-gem"));
        assert!(!audit_str.contains("/local/bin/"));
    }

    #[test]
    fn media_image_guard_defaults_validation_hot_reload_and_audit() {
        let base_doc = synthetic_multi_bot_json();
        let d = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&base_doc).unwrap()).unwrap(),
        )
        .unwrap();
        let ig = d.hot_media().image_guard;
        assert!(ig.enabled);
        assert_eq!(ig.warn_images, 100);
        assert_eq!(ig.high_images, 200);
        assert_eq!(ig.urgent_images, 260);
        assert_eq!(ig.idle_debounce_secs, 900);
        assert_eq!(ig.urgent_idle_secs, 120);
        assert!(ig.auto_compact_headless);
        assert_eq!(ig.failure_cooldown_secs, 3600);

        let bad_cases = [
            json!({"image_guard": {"warn_images": 0}}),
            json!({"image_guard": {"warn_images": 200, "high_images": 200}}),
            json!({"image_guard": {"high_images": 200, "urgent_images": 150}}),
            json!({"image_guard": {"idle_debounce_secs": 10}}),
            json!({"image_guard": {"idle_debounce_secs": 120, "urgent_idle_secs": 180}}),
            json!({"image_guard": {"failure_cooldown_secs": 10}}),
            json!({"image_guard": {"unknown_field": true}}),
        ];
        for bad in bad_cases {
            let mut doc = base_doc.clone();
            doc["media"] = bad.clone();
            let parsed = DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap());
            if let Ok(cfg) = parsed {
                assert_eq!(
                    ValidatedDaemon::compile(cfg).unwrap_err(),
                    "daemon_media_config",
                    "expected validation error for {bad}"
                );
            }
        }

        let mut custom = base_doc;
        custom["media"] = json!({
            "image_guard": {
                "enabled": true,
                "warn_images": 80,
                "high_images": 160,
                "urgent_images": 220,
                "idle_debounce_secs": 600,
                "urgent_idle_secs": 90,
                "auto_compact_headless": false,
                "failure_cooldown_secs": 1800
            }
        });
        let fresh = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&custom).unwrap()).unwrap(),
        )
        .unwrap();
        let report = d.apply_hot_reload(&fresh);
        assert_eq!(report.reloaded_fields, vec!["media"]);
        assert!(report.restart_required.is_empty());
        let audit = d.media_audit_json();
        assert_eq!(audit["image_guard"]["warn_images"], 80);
        assert_eq!(audit["image_guard"]["high_images"], 160);
        assert_eq!(audit["image_guard"]["auto_compact_headless"], false);
    }

    #[test]
    fn model_badge_defaults_always_supports_route_override_and_hot_reloads() {
        let mut doc = synthetic_multi_bot_json();
        let d_default = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap();
        assert_eq!(d_default.hot_default_model_badge(), ModelBadgeMode::Always);
        let first_lane = d_default.routes[0].spec.lane_key.clone();
        assert_eq!(
            d_default.effective_route_model_badge(&first_lane),
            ModelBadgeMode::Always
        );

        doc["delivery"] = json!({"model_badge": "on_change"});
        doc["routes"][0]["model_badge"] = json!("off");
        let fresh = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap();
        let report = d_default.apply_hot_reload(&fresh);
        assert!(
            report.restart_required.is_empty(),
            "unexpected restart_required: {:?}",
            report.restart_required
        );
        assert!(
            report
                .reloaded_fields
                .contains(&"delivery.model_badge".to_owned())
        );
        assert!(
            report
                .reloaded_fields
                .contains(&"routes.model_badge".to_owned())
        );
        assert_eq!(
            d_default.hot_default_model_badge(),
            ModelBadgeMode::OnChange
        );
        assert_eq!(
            d_default.effective_route_model_badge(&first_lane),
            ModelBadgeMode::Off
        );
    }

    #[test]
    fn node_display_name_sanitizes_dedupes_emoji_and_hot_reloads_without_restart() {
        assert_eq!(
            sanitize_node_display_name("  🏠  *Home* `Mac`\n_mini_  "),
            Some("🏠 Home Mac mini".to_owned())
        );
        assert_eq!(
            sanitize_node_display_name(&"a".repeat(60))
                .unwrap()
                .chars()
                .count(),
            MAX_NODE_DISPLAY_NAME_CHARS
        );
        assert_eq!(sanitize_node_display_name("  \n*`~  "), None);
        assert_eq!(
            format_node_display_label(Some("🏠 Home Mac"), "hub"),
            "🏠 Home Mac"
        );
        assert_eq!(
            format_node_display_label(Some("Office PC"), "win"),
            "🖥️ Office PC"
        );
        assert_eq!(format_node_display_label(None, "win"), "🖥️ win");
        assert_eq!(format_bold_node_heading("🏠 Home Mac"), "🏠 **Home Mac**");
        assert_eq!(format_bold_node_heading("🖥️ Office PC"), "🖥️ **Office PC**");

        let mut doc = synthetic_multi_bot_json();
        doc["federation"] = json!({
            "enabled": true,
            "node_id": "hub-node",
            "listen_addr": "127.0.0.1:18443",
            "display_name": "🏠 Home Hub",
            "nodes": [{
                "node_id": "work-node",
                "trust_tier": "same_owner",
                "secret_env": "TEST_FED_SECRET",
                "allowed_trust_domains": ["personal"]
            }]
        });
        let base = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap();
        assert_eq!(
            base.local_node_display_label(crate::i18n::Locale::En),
            "🏠 Home Hub"
        );
        // Spoke self-reported display_name beats node_id fallback.
        assert_eq!(
            base.node_display_label_with_remote("work-node", Some("🏢 Remote Box")),
            "🏢 Remote Box"
        );
        assert_eq!(base.node_display_label("work-node"), "🖥️ work-node");

        // Hot-reload Hub override beats Spoke self-reported name with zero restart_required.
        doc["federation"]["display_name"] = json!("Primary Mac");
        doc["federation"]["nodes"][0]["display_name"] = json!("🏢 Work PC");
        let fresh = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap(),
        )
        .unwrap();
        let report = base.apply_hot_reload(&fresh);
        assert!(
            report.restart_required.is_empty(),
            "unexpected restart_required: {:?}",
            report.restart_required
        );
        assert!(
            report
                .reloaded_fields
                .contains(&"federation.display_name".to_owned())
        );
        assert_eq!(
            base.local_node_display_label(crate::i18n::Locale::En),
            "🖥️ Primary Mac"
        );
        assert_eq!(
            base.node_display_label_with_remote("work-node", Some("🏢 Remote Box")),
            "🏢 Work PC"
        );
    }

    #[test]
    fn ingress_wait_route_ms_default_and_25s_cap_validation() {
        assert_eq!(DEFAULT_INGRESS_WAIT_ROUTE_MS, 4_000);
        assert_eq!(MAX_INGRESS_WAIT_ROUTE_MS, 25_000);
        let cfg_ok = IngressConfig {
            default_wait_route_ms: 25_000,
            ..IngressConfig::default()
        };
        assert_eq!(validate_ingress_config(&cfg_ok, &[]), Ok(()));
        let cfg_over = IngressConfig {
            default_wait_route_ms: 25_001,
            ..IngressConfig::default()
        };
        assert_eq!(
            validate_ingress_config(&cfg_over, &[]),
            Err("daemon_ingress_config")
        );
    }

    #[test]
    fn ingress_reload_reports_echo_audio_and_wait_route_distinctly() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-ing-reload-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::create_dir_all(&dir);
        let base_doc = json!({
            "version": 1,
            "guild": 3,
            "owner": 1,
            "state_dir": dir.join("state"),
            "bots": [{"actor_key": "lead", "bot": 20, "keychain_service": "s", "keychain_account": "a"}],
            "routes": [{
                "lane_key": "lead-solo",
                "channel": 200,
                "bot_actor": "lead",
                "trust_domain": "personal",
                "surface": {"kind": "private_solo"},
                "runtime": {
                    "kind": "desktop_pull",
                    "queue_dir": dir.join("q"),
                    "conversation": "11111111-2222-3333-4444-555555555555"
                }
            }],
            "ingress": {
                "enabled": true,
                "listen_addr": "127.0.0.1:18799",
                "echo_audio_attachment": true,
                "default_wait_route_ms": 4000,
                "tokens": [{
                    "id": "phone",
                    "token_env": "TEST_ING_TOKEN",
                    "default_target": "lead",
                    "allowed_trust_domains": ["personal"]
                }]
            }
        });
        let daemon = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&base_doc).unwrap()).unwrap(),
        )
        .unwrap();
        let mut next_doc = base_doc.clone();
        next_doc["ingress"]["echo_audio_attachment"] = json!(false);
        next_doc["ingress"]["default_wait_route_ms"] = json!(6500);
        let next = ValidatedDaemon::compile(
            DaemonConfig::from_json_bytes(&serde_json::to_vec(&next_doc).unwrap()).unwrap(),
        )
        .unwrap();
        let report = daemon.apply_hot_reload(&next);
        assert!(
            report
                .reloaded_fields
                .contains(&"ingress.echo_audio_attachment".to_owned())
        );
        assert!(
            report
                .reloaded_fields
                .contains(&"ingress.default_wait_route_ms".to_owned())
        );
        assert!(
            !report
                .reloaded_fields
                .contains(&"ingress.limits".to_owned())
        );
        assert!(report.restart_required.is_empty());
        let _ = fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod win_compat_tests {
    use super::*;

    #[test]
    fn valid_abs_no_parent_rejects_relative_and_parent_traversal() {
        assert!(!valid_abs_no_parent(Path::new("relative/path")));
        assert!(!valid_abs_no_parent(Path::new("foo/../bar")));
        #[cfg(windows)]
        {
            assert!(valid_abs_no_parent(Path::new(r"C:\BatonBird\state")));
            assert!(valid_abs_no_parent(Path::new(
                r"D:\BatonBird\config\daemon.json"
            )));
            assert!(!valid_abs_no_parent(Path::new(r"D:\BatonBird\..\Windows")));
        }
        #[cfg(unix)]
        {
            assert!(valid_abs_no_parent(Path::new("/tmp/batonbird/state")));
            assert!(!valid_abs_no_parent(Path::new("/tmp/../etc/passwd")));
        }
    }
}

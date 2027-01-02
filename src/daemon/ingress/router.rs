//! Deterministic 0-token 4-tier routing for External Voice Ingress (Strategy Y):
//! 1. Explicit `target` (fail-closed `403` when unknown or outside token ACL)
//! 2. `screen_header` (read-only top-bar OCR index, never injected into prompts; legacy alias
//!    `screen_hint`; ambiguity falls through). Inside a matched channel, a bare position-0
//!    vocative redirects across channels (`in_target_channel = false`, or `true` when naming the
//!    same channel), while delegated/verb phrases and ordinary speech stay on `screen_header`.
//! 3. `voice_prefix` (outside a matched channel: position-0 imperative verb or bare vocative
//!    alias, blocking `的` & third-person prose)
//! 4. `default_target` (verified inside token ACL)
use crate::{
    collab::is_restricted_shared_domain,
    daemon::{
        clone::{CloneRecord, CloneRegistry, CloneStatus},
        federation::control::{RemoteCloneSummary, RemoteRouteSummary, SameOwnerNodeProjection},
    },
    daemon_config::{
        CompiledRoute, IngressTokenConfig, LaneMode, RouteSurfaceSpec, ValidatedDaemon,
    },
};
use std::collections::{BTreeMap, BTreeSet};

pub const MAX_SCREEN_HEADER_CHARS: usize = 256;
pub const MIN_TRUNCATED_CLONE_PREFIX_CHARS: usize = 4;

const FILLER_PREFIXES: &[&str] = &["喂", "哎", "诶", "嗯", "啊", "那个", "请", "麻烦"];
// Bare-vocative mode inside a matched `screen_header` deliberately excludes polite delegation
// lead-ins (`请`/`麻烦`) so requests like "请工匠查一下" stay in the current channel.
const VOCATIVE_FILLER_PREFIXES: &[&str] = &["喂", "哎", "诶", "嗯", "啊", "那个"];
const ZH_COMMAND_VERBS: &[&str] = &[
    "问一下",
    "问下",
    "转给",
    "发给",
    "告诉",
    "找",
    "叫",
    "跟",
    "对",
    "让",
];
const EN_COMMAND_VERBS: &[&str] = &["tell ", "ask ", "message ", "ping "];
const NARRATIVE_BLOCKLIST: &[&str] = &[
    "的", "昨天", "刚才", "刚刚", "之前", "上次", "说过", "那边", "那里",
];

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ResolvedIngressTarget {
    SoloRoute {
        lane_key: String,
        actor_key: String,
        display_name: String,
        channel_id: u64,
        trust_domain: String,
        is_desktop: bool,
    },
    ActiveClone {
        clone_id: String,
        owner_bot: String,
        display_name: String,
        parent_channel: u64,
        thread_id: u64,
        trust_domain: String,
        is_desktop_proxy: bool,
    },
    RemoteSoloRoute {
        node_id: String,
        lane_key: String,
        actor_key: String,
        display_name: String,
        channel_id: u64,
        channel_name: Option<String>,
        trust_domain: String,
        is_desktop: bool,
        online: bool,
    },
    RemoteClone {
        node_id: String,
        clone_id: String,
        owner_bot: String,
        display_name: String,
        parent_channel: u64,
        thread_id: u64,
        trust_domain: String,
        is_desktop_proxy: bool,
        online: bool,
    },
}

impl ResolvedIngressTarget {
    pub fn actor_or_clone_id(&self) -> &str {
        match self {
            Self::SoloRoute { actor_key, .. } | Self::RemoteSoloRoute { actor_key, .. } => {
                actor_key
            }
            Self::ActiveClone { clone_id, .. } | Self::RemoteClone { clone_id, .. } => clone_id,
        }
    }

    pub fn remote_node_id(&self) -> Option<&str> {
        match self {
            Self::RemoteSoloRoute { node_id, .. } | Self::RemoteClone { node_id, .. } => {
                Some(node_id.as_str())
            }
            Self::SoloRoute { .. } | Self::ActiveClone { .. } => None,
        }
    }

    pub fn target_id_for_response(&self) -> String {
        match self.remote_node_id() {
            Some(node_id) => format!("{node_id}:{}", self.actor_or_clone_id()),
            None => self.actor_or_clone_id().to_owned(),
        }
    }

    pub fn display_name(&self) -> &str {
        match self {
            Self::SoloRoute { display_name, .. }
            | Self::ActiveClone { display_name, .. }
            | Self::RemoteSoloRoute { display_name, .. }
            | Self::RemoteClone { display_name, .. } => display_name,
        }
    }

    pub fn channel_id(&self) -> u64 {
        match self {
            Self::SoloRoute { channel_id, .. } | Self::RemoteSoloRoute { channel_id, .. } => {
                *channel_id
            }
            Self::ActiveClone { thread_id, .. } | Self::RemoteClone { thread_id, .. } => *thread_id,
        }
    }

    pub fn webhook_parent_channel_id(&self) -> u64 {
        match self {
            Self::SoloRoute { channel_id, .. } | Self::RemoteSoloRoute { channel_id, .. } => {
                *channel_id
            }
            Self::ActiveClone { parent_channel, .. } | Self::RemoteClone { parent_channel, .. } => {
                *parent_channel
            }
        }
    }

    pub fn webhook_thread_id(&self) -> Option<u64> {
        match self {
            Self::SoloRoute { .. } | Self::RemoteSoloRoute { .. } => None,
            Self::ActiveClone { thread_id, .. } | Self::RemoteClone { thread_id, .. } => {
                Some(*thread_id)
            }
        }
    }

    pub fn trust_domain(&self) -> &str {
        match self {
            Self::SoloRoute { trust_domain, .. }
            | Self::ActiveClone { trust_domain, .. }
            | Self::RemoteSoloRoute { trust_domain, .. }
            | Self::RemoteClone { trust_domain, .. } => trust_domain,
        }
    }

    pub fn open_url(&self, guild_id: u64) -> String {
        format!(
            "discord://discord.com/channels/{guild_id}/{}",
            self.channel_id()
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RouteResolution {
    Matched {
        target: ResolvedIngressTarget,
        route_source: &'static str,
        stripped_text: Option<String>,
        in_target_channel: bool,
    },
    /// Caller explicitly passed an unknown or forbidden `target`.
    ExplicitForbidden,
    /// `voice_prefix` explicitly named a real target outside this token's trust domain / ACL.
    DomainDenied {
        target_name: String,
        target_domain: String,
    },
}

fn route_to_target(r: &CompiledRoute) -> ResolvedIngressTarget {
    let display_name = r
        .bot
        .display_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(&r.bot.actor_key)
        .to_owned();
    let is_desktop = matches!(
        r.spec.runtime,
        crate::daemon_config::DaemonRuntimeSpec::DesktopPull { .. }
    );
    ResolvedIngressTarget::SoloRoute {
        lane_key: r.spec.lane_key.clone(),
        actor_key: r.bot.actor_key.clone(),
        display_name,
        channel_id: r.spec.channel.get(),
        trust_domain: r.spec.trust_domain.clone(),
        is_desktop,
    }
}

fn clone_to_target(rec: &CloneRecord) -> ResolvedIngressTarget {
    ResolvedIngressTarget::ActiveClone {
        clone_id: rec.clone_id.clone(),
        owner_bot: rec.owner_bot.clone(),
        display_name: rec.name.clone(),
        parent_channel: rec.parent_channel,
        thread_id: rec.thread_id,
        trust_domain: rec.trust_domain.clone(),
        is_desktop_proxy: rec.desktop_actor.is_some(),
    }
}

fn remote_route_to_target(
    node_id: &str,
    online: bool,
    r: &RemoteRouteSummary,
) -> ResolvedIngressTarget {
    let display_name = if r.display_name.trim().is_empty() {
        r.bot_actor.clone()
    } else {
        r.display_name.trim().to_owned()
    };
    ResolvedIngressTarget::RemoteSoloRoute {
        node_id: node_id.to_owned(),
        lane_key: r.lane_key.clone(),
        actor_key: r.bot_actor.clone(),
        display_name,
        channel_id: r.channel_id,
        channel_name: r.channel_name.clone(),
        trust_domain: r.trust_domain.clone(),
        is_desktop: r.is_desktop,
        online,
    }
}

fn remote_clone_to_target(
    node_id: &str,
    online: bool,
    c: &RemoteCloneSummary,
) -> ResolvedIngressTarget {
    ResolvedIngressTarget::RemoteClone {
        node_id: node_id.to_owned(),
        clone_id: c.clone_id.clone(),
        owner_bot: c.owner_bot.clone(),
        display_name: c.name.clone(),
        parent_channel: c.parent_channel,
        thread_id: c.thread_id,
        trust_domain: c.trust_domain.clone(),
        is_desktop_proxy: c.is_desktop_proxy,
        online,
    }
}

pub fn is_target_allowed_for_token(
    target: &ResolvedIngressTarget,
    token: &IngressTokenConfig,
) -> bool {
    if is_restricted_shared_domain(target.trust_domain()) {
        return false;
    }
    if !token
        .allowed_trust_domains
        .iter()
        .any(|d| d.trim() == target.trust_domain())
    {
        return false;
    }
    if matches!(
        target,
        ResolvedIngressTarget::ActiveClone { .. } | ResolvedIngressTarget::RemoteClone { .. }
    ) && !token.allow_clones
    {
        return false;
    }
    if !token.allowed_targets.is_empty() {
        let allowed = token.allowed_targets.iter().map(|s| s.trim());
        match target {
            ResolvedIngressTarget::SoloRoute { actor_key, .. } => {
                if !allowed.clone().any(|a| a == actor_key) {
                    return false;
                }
            }
            ResolvedIngressTarget::ActiveClone {
                clone_id,
                owner_bot,
                ..
            } => {
                if !allowed.clone().any(|a| a == clone_id || a == owner_bot) {
                    return false;
                }
            }
            ResolvedIngressTarget::RemoteSoloRoute {
                node_id, actor_key, ..
            } => {
                let qualified = format!("{node_id}:{actor_key}");
                if !allowed.clone().any(|a| a == qualified || a == actor_key) {
                    return false;
                }
            }
            ResolvedIngressTarget::RemoteClone {
                node_id,
                clone_id,
                owner_bot,
                ..
            } => {
                let q_clone = format!("{node_id}:{clone_id}");
                let q_owner = format!("{node_id}:{owner_bot}");
                if !allowed
                    .clone()
                    .any(|a| a == q_clone || a == q_owner || a == clone_id || a == owner_bot)
                {
                    return false;
                }
            }
        }
    }
    true
}

/// Normalize display titles and hints by keeping only alphanumeric characters (Unicode letters/digits)
/// lowercased, stripping emojis, spaces, separators, and punctuation.
pub fn normalize_match_key(raw: &str) -> String {
    raw.chars()
        .filter(|c| c.is_alphanumeric())
        .flat_map(char::to_lowercase)
        .collect()
}

/// Trim, replace non-newline ASCII control chars with spaces, and cap to `MAX_SCREEN_HEADER_CHARS`.
pub fn sanitize_screen_header(raw: &str) -> Option<String> {
    let cleaned: String = raw
        .chars()
        .filter_map(|c| {
            if c == '\r' {
                None
            } else if c == '\n' {
                Some('\n')
            } else if c.is_control() {
                Some(' ')
            } else {
                Some(c)
            }
        })
        .collect();
    let trimmed = cleaned.trim();
    if trimmed.is_empty() {
        return None;
    }
    Some(trimmed.chars().take(MAX_SCREEN_HEADER_CHARS).collect())
}

fn is_hash_char(c: char) -> bool {
    matches!(c, '#' | '＃')
}

fn split_once_hash(raw: &str) -> Option<(&str, &str)> {
    raw.split_once(is_hash_char)
}

fn is_icon_sep_char(c: char) -> bool {
    matches!(
        c,
        '-' | '·' | '•' | '・' | '_' | '.' | '，' | '。' | ',' | '｜' | '|'
    )
}

fn is_header_chrome_char(c: char) -> bool {
    c.is_whitespace()
        || matches!(
            c,
            '#' | '＃'
                | '<'
                | '‹'
                | '«'
                | '←'
                | '＜'
                | '〈'
                | '《'
                | '>'
                | '›'
                | '»'
                | '＞'
                | '〉'
                | '》'
                | '|'
                | '｜'
                | '·'
                | '•'
                | '・'
                | '-'
                | '_'
                | ':'
                | '：'
                | '/'
                | '—'
                | '–'
                | ','
                | '，'
                | '.'
                | '。'
                | ')'
                | '）'
        )
}

fn strip_header_chrome(raw: &str) -> &str {
    raw.trim_matches(is_header_chrome_char)
}

fn extract_truncated_prefix_with_context(raw: &str, allow_single_bullet: bool) -> Option<String> {
    let trimmed = raw.trim().trim_end_matches(|c: char| {
        c.is_whitespace()
            || matches!(
                c,
                '>' | '›' | '»' | '＞' | '〉' | '》' | '，' | '。' | ',' | '）' | ')'
            )
    });
    let explicit_ellipsis = trimmed.ends_with("...")
        || trimmed.ends_with('…')
        || trimmed.ends_with('⋯')
        || trimmed.ends_with("..")
        || trimmed.ends_with(".•")
        || trimmed.ends_with("•.")
        || trimmed.ends_with("••")
        || trimmed.ends_with("·.")
        || trimmed.ends_with(".·")
        || trimmed.ends_with("··");
    let single_bullet = allow_single_bullet
        && (trimmed.ends_with('•') || trimmed.ends_with('·'))
        && normalize_match_key(trimmed).chars().count() >= 10;
    if !explicit_ellipsis && !single_bullet {
        return None;
    }
    let without_dots = trimmed.trim_end_matches(['.', '…', '⋯', '•', '·']);
    let core = strip_header_chrome(without_dots);
    let norm = normalize_match_key(core);
    (norm.chars().count() >= MIN_TRUNCATED_CLONE_PREFIX_CHARS).then_some(norm)
}

#[cfg(test)]
pub(super) fn extract_truncated_prefix(raw: &str) -> Option<String> {
    extract_truncated_prefix_with_context(raw, false)
}

fn push_unique(out: &mut Vec<String>, val: String) {
    if !val.is_empty() && !out.contains(&val) {
        out.push(val);
    }
}

fn split_ui_separator_segments(line: &str) -> Vec<&str> {
    let mut parts = vec![line];
    for sep in [" · ", " • ", " | ", " ｜ ", " — ", "  "] {
        let mut next = Vec::new();
        for p in parts {
            for piece in p.split(sep) {
                let t = piece.trim();
                if !t.is_empty() {
                    next.push(t);
                }
            }
        }
        parts = next;
    }
    parts
}

/// Strip a single leading channel-icon prefix (pure emoji/symbol, or `<= 2` chars such as an
/// OCR-misread emoji glyph) immediately followed by one or more tight channel separators
/// (`-`, `·`, `•`, `・`, `_`, `.`, `,`, `，`, `。`, `|`, `｜`), returning the FULL remaining channel
/// name intact so suffixed channel names (e.g. `#emoji·name-suffix`) never fragment.
fn strip_leading_icon_prefix(after_hash: &str) -> Option<&str> {
    let trimmed = strip_header_chrome(after_hash);
    let sep_idx = trimmed.find(is_icon_sep_char)?;
    let prefix = trimmed[..sep_idx].trim();
    let rest = trimmed[sep_idx..]
        .trim_start_matches(is_icon_sep_char)
        .trim();
    if rest.is_empty() {
        return None;
    }
    let is_pure_symbol = !prefix.chars().any(char::is_alphanumeric);
    let is_short_icon_ocr = prefix.chars().count() <= 2;
    (is_pure_symbol || is_short_icon_ocr).then_some(rest)
}

/// Strip an optional `1..=2`-digit leading pipe channel index (e.g. `"00|Ops"` or `"05 ｜Data"`).
fn strip_leading_pipe_index(raw: &str) -> Option<&str> {
    let trimmed = strip_header_chrome(raw);
    let (left, right) = trimmed.split_once(['|', '｜'])?;
    let idx = left.trim();
    let rest = right.trim();
    if !rest.is_empty() && (1..=2).contains(&idx.len()) && idx.bytes().all(|b| b.is_ascii_digit()) {
        Some(rest)
    } else {
        None
    }
}

fn is_status_bar_token(tok: &str) -> bool {
    let trimmed = tok.trim_matches(|c: char| {
        is_header_chrome_char(c) || matches!(c, '%' | '.' | '+' | '(' | ')' | '[' | ']')
    });
    if trimmed.is_empty() || !trimmed.chars().any(char::is_alphabetic) {
        return true;
    }
    matches!(
        trimmed.to_ascii_lowercase().as_str(),
        "am" | "pm"
            | "5g"
            | "4g"
            | "3g"
            | "2g"
            | "lte"
            | "wifi"
            | "wi-fi"
            | "wlan"
            | "vpn"
            | "sos"
            | "hd"
            | "volte"
            | "e"
    )
}

fn looks_like_clock_token(tok: &str) -> bool {
    let trimmed = tok.trim_matches(|c: char| {
        is_header_chrome_char(c) || matches!(c, '%' | '.' | '+' | '(' | ')' | '[' | ']')
    });
    let Some((hh, mm)) = trimmed.split_once(':').or_else(|| trimmed.split_once('：')) else {
        return false;
    };
    if !(1..=2).contains(&hh.len()) || mm.len() != 2 {
        return false;
    }
    if !hh.bytes().all(|b| b.is_ascii_digit()) || !mm.bytes().all(|b| b.is_ascii_digit()) {
        return false;
    }
    matches!(
        (hh.parse::<u8>(), mm.parse::<u8>()),
        (Ok(h), Ok(m)) if h <= 23 && m <= 59
    )
}

fn is_status_bar_or_noise_line(line: &str) -> bool {
    if strip_header_chrome(line).is_empty()
        || normalize_match_key(line).chars().count() < 2
        || !line.chars().any(char::is_alphabetic)
    {
        return true;
    }
    let tokens: Vec<&str> = line.split_whitespace().collect();
    if let Some((first, rest)) = tokens.split_first()
        && looks_like_clock_token(first)
        && rest
            .iter()
            .all(|tok| is_status_bar_token(tok) || strip_header_chrome(tok).chars().count() <= 1)
    {
        return true;
    }
    tokens.into_iter().all(is_status_bar_token)
}

fn looks_like_channel_ref_line(line: &str) -> bool {
    let mut s = line.trim_start();
    for prefix in ["in ", "In ", "IN ", "在 ", "在", "位于 ", "位于"] {
        if let Some(rest) = s.strip_prefix(prefix) {
            s = rest.trim_start();
            break;
        }
    }
    let s = s.trim_start_matches(|c: char| {
        c.is_whitespace() || matches!(c, '<' | '‹' | '«' | '←' | '＜' | '〈' | '《')
    });
    s.starts_with(is_hash_char)
}

/// Zero-plaintext diagnostic metadata describing how `screen_header` was classified.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ScreenHeaderDiag {
    pub(crate) hdr_present: bool,
    pub(crate) hdr_lines: usize,
    pub(crate) hdr_thread: bool,
    pub(crate) hdr_hit: &'static str,
    pub(crate) remote_clones_seen: usize,
    pub(crate) hdr_remote_hint: bool,
}

impl ScreenHeaderDiag {
    pub(crate) fn absent(remote_clones_seen: usize) -> Self {
        Self {
            hdr_present: false,
            hdr_lines: 0,
            hdr_thread: false,
            hdr_hit: "none",
            remote_clones_seen,
            hdr_remote_hint: false,
        }
    }
}

pub(crate) fn count_allowed_remote_clones(
    remote_nodes: &[SameOwnerNodeProjection],
    token: &IngressTokenConfig,
) -> usize {
    let mut count = 0usize;
    for proj in remote_nodes {
        for c in &proj.snapshot.clones {
            let target = remote_clone_to_target(&proj.node_id, proj.connected, c);
            if is_target_allowed_for_token(&target, token) {
                count += 1;
            }
        }
    }
    count
}

pub(super) fn collect_all_routable_solo_targets(
    daemon: &ValidatedDaemon,
    remote_nodes: &[SameOwnerNodeProjection],
) -> (Vec<ResolvedIngressTarget>, BTreeSet<String>) {
    let local_solo = collect_active_solo_targets(daemon);
    let local_actors: BTreeSet<String> = local_solo
        .iter()
        .map(|t| t.actor_or_clone_id().to_owned())
        .collect();
    let mut all_solo = local_solo;
    for proj in remote_nodes {
        for r in proj.snapshot.routes.iter().filter(|r| r.ingress_routable) {
            all_solo.push(remote_route_to_target(&proj.node_id, proj.connected, r));
        }
    }
    (all_solo, local_actors)
}

fn extract_solo_line_norms(line: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut push = |frag: &str| {
        let norm = normalize_match_key(strip_header_chrome(frag));
        if norm.chars().count() >= 2 {
            push_unique(&mut out, norm);
        }
    };
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return out;
    }
    push(trimmed);
    if let Some(rest) = strip_leading_pipe_index(trimmed) {
        push(rest);
    }
    if let Some(rest) = strip_leading_icon_prefix(trimmed) {
        push(rest);
        if let Some(tail) = strip_leading_pipe_index(rest) {
            push(tail);
        }
    }
    if let Some((_, after_hash)) = split_once_hash(trimmed) {
        push(after_hash);
        if let Some(rest) = strip_leading_pipe_index(after_hash) {
            push(rest);
        }
        if let Some(rest) = strip_leading_icon_prefix(after_hash) {
            push(rest);
            if let Some(tail) = strip_leading_pipe_index(rest) {
                push(tail);
            }
        }
        for seg in split_ui_separator_segments(after_hash) {
            push(seg);
        }
    }
    for seg in split_ui_separator_segments(trimmed) {
        push(seg);
    }
    out
}

fn match_solo_targets_for_norms<'a>(
    solo_targets: &'a [ResolvedIngressTarget],
    local_actors: &BTreeSet<String>,
    aliases: &BTreeMap<String, Vec<String>>,
    channel_names: &BTreeMap<u64, String>,
    norms: &[String],
) -> Vec<&'a ResolvedIngressTarget> {
    let mut best_solo_len = 0usize;
    let mut solo_matches: Vec<&'a ResolvedIngressTarget> = Vec::new();
    for t in solo_targets {
        let mut candidates = vec![
            t.display_name().to_owned(),
            t.actor_or_clone_id().to_owned(),
        ];
        match t {
            ResolvedIngressTarget::SoloRoute { lane_key, .. } => {
                candidates.push(lane_key.clone());
                if let Some(ch_name) = channel_names.get(&t.channel_id()) {
                    candidates.push(ch_name.clone());
                }
                if let Some(extra) = aliases.get(t.actor_or_clone_id()) {
                    candidates.extend(extra.iter().cloned());
                }
            }
            ResolvedIngressTarget::RemoteSoloRoute {
                node_id,
                lane_key,
                actor_key,
                channel_name,
                ..
            } => {
                candidates.push(lane_key.clone());
                if let Some(ch_name) = channel_name {
                    candidates.push(ch_name.clone());
                } else if let Some(ch_name) = channel_names.get(&t.channel_id()) {
                    candidates.push(ch_name.clone());
                }
                let q_key = format!("{node_id}:{actor_key}");
                if let Some(extra) = aliases.get(&q_key) {
                    candidates.extend(extra.iter().cloned());
                }
                if !local_actors.contains(actor_key)
                    && let Some(extra) = aliases.get(actor_key)
                {
                    candidates.extend(extra.iter().cloned());
                }
            }
            _ => {}
        }
        for cand in candidates {
            let cn = normalize_match_key(&cand);
            if cn.chars().count() < 2 {
                continue;
            }
            if norms.iter().any(|seg| seg == &cn) {
                push_ranked_match(&mut best_solo_len, &mut solo_matches, t, cn.chars().count());
            }
        }
    }
    solo_matches
}

/// Detect either an explicit `#channel` Thread header or an implicit Discord iOS no-`#`
/// two-line Thread header (`<title>\n<parent channel subtitle>`).
/// Returns `(is_thread_header, candidate_title_lines, optional_parent_channel_hint, parent_is_remote)`.
fn detect_thread_header<'a>(
    all_lines: &[&'a str],
    all_solo: &[ResolvedIngressTarget],
    local_actors: &BTreeSet<String>,
    aliases: &BTreeMap<String, Vec<String>>,
    channel_names: &BTreeMap<u64, String>,
) -> (bool, Vec<&'a str>, Option<u64>, bool) {
    // Layer 1: explicit `#` / `in #` / `在 #` parent channel line.
    if let Some(chan_idx) = all_lines
        .iter()
        .position(|l| looks_like_channel_ref_line(l))
        && chan_idx > 0
    {
        let title_lines: Vec<&str> = all_lines[..chan_idx]
            .iter()
            .copied()
            .filter(|l| !is_status_bar_or_noise_line(l))
            .collect();
        if !title_lines.is_empty() {
            let sub_norms = extract_solo_line_norms(all_lines[chan_idx]);
            let hits = match_solo_targets_for_norms(
                all_solo,
                local_actors,
                aliases,
                channel_names,
                &sub_norms,
            );
            let parent_hint = (hits.len() == 1).then(|| hits[0].channel_id());
            let parent_is_remote = hits.iter().any(|t| t.remote_node_id().is_some());
            return (true, title_lines, parent_hint, parent_is_remote);
        }
    }

    // Layer 2: implicit Discord iOS Thread subtitle without `#` (e.g. `💼·Channel`).
    let meaningful: Vec<&str> = all_lines
        .iter()
        .copied()
        .filter(|l| !is_status_bar_or_noise_line(l))
        .collect();
    if meaningful.len() >= 2 && !looks_like_channel_ref_line(meaningful[0]) {
        let first_norms = extract_solo_line_norms(meaningful[0]);
        let first_hits = match_solo_targets_for_norms(
            all_solo,
            local_actors,
            aliases,
            channel_names,
            &first_norms,
        );
        if first_hits.is_empty() {
            for (sub_idx, sub_line) in meaningful.iter().enumerate().take(3).skip(1) {
                let sub_norms = extract_solo_line_norms(sub_line);
                let hits = match_solo_targets_for_norms(
                    all_solo,
                    local_actors,
                    aliases,
                    channel_names,
                    &sub_norms,
                );
                if !hits.is_empty() {
                    let parent_hint = (hits.len() == 1).then(|| hits[0].channel_id());
                    let parent_is_remote = hits.iter().any(|t| t.remote_node_id().is_some());
                    return (
                        true,
                        meaningful[..sub_idx].to_vec(),
                        parent_hint,
                        parent_is_remote,
                    );
                }
            }
        }
    }

    (false, all_lines.to_vec(), None, false)
}

/// Strip a single leading `1..=2`-char whitespace-delimited icon OCR token while keeping
/// trailing ellipsis/bullet characters intact for truncated prefix detection.
fn split_leading_short_token(line: &str) -> Option<&str> {
    let cleaned = line.trim_start_matches(is_header_chrome_char).trim_end();
    let mut parts = cleaned.split_whitespace();
    let head = parts.next()?;
    let head_clean = strip_header_chrome(head);
    if head_clean.is_empty() || head_clean.chars().count() > 2 {
        return None;
    }
    let rest_idx = cleaned.find(char::is_whitespace)?;
    let rest = cleaned[rest_idx..].trim();
    (!rest.is_empty()).then_some(rest)
}

fn disambiguate_clone_matches(
    matches: &[&ResolvedIngressTarget],
    parent_channel_hint: Option<u64>,
) -> Option<ResolvedIngressTarget> {
    if let Some(parent_ch) = parent_channel_hint {
        let narrowed: Vec<&&ResolvedIngressTarget> = matches
            .iter()
            .filter(|t| t.webhook_parent_channel_id() == parent_ch)
            .collect();
        return (narrowed.len() == 1).then(|| (*narrowed[0]).clone());
    }
    (matches.len() == 1).then(|| matches[0].clone())
}

fn extract_header_segments_from_lines(
    lines: &[&str],
    allow_single_bullet: bool,
) -> (Vec<String>, Vec<String>, Vec<String>) {
    let mut exact_norms = Vec::new();
    let mut truncated_prefixes = Vec::new();
    let mut hash_exact_norms = Vec::new();
    let mut push_candidate = |frag: &str| {
        let norm = normalize_match_key(strip_header_chrome(frag));
        if norm.chars().count() >= 2 {
            push_unique(&mut exact_norms, norm);
        }
        if let Some(pref) = extract_truncated_prefix_with_context(frag, allow_single_bullet) {
            push_unique(&mut truncated_prefixes, pref);
        }
    };
    for raw_line in lines {
        let line = raw_line.trim();
        if line.is_empty() {
            continue;
        }
        push_candidate(line);
        if let Some(rest) = strip_leading_pipe_index(line) {
            push_candidate(rest);
        }
        if let Some((_, after_hash)) = split_once_hash(line) {
            let hnorm = normalize_match_key(strip_header_chrome(after_hash));
            if hnorm.chars().count() >= 2 {
                push_unique(&mut hash_exact_norms, hnorm);
            }
            push_candidate(after_hash);
            if let Some(rest) = strip_leading_pipe_index(after_hash) {
                push_candidate(rest);
            }
            if let Some(rest) = strip_leading_icon_prefix(after_hash) {
                push_candidate(rest);
                if let Some(tail) = strip_leading_pipe_index(rest) {
                    push_candidate(tail);
                }
            }
            for seg in split_ui_separator_segments(after_hash) {
                push_candidate(seg);
            }
        }
        for seg in split_ui_separator_segments(line) {
            push_candidate(seg);
        }
    }
    (exact_norms, truncated_prefixes, hash_exact_norms)
}

pub(super) fn solo_target_candidates(
    t: &ResolvedIngressTarget,
    local_actors: &BTreeSet<String>,
    aliases: &BTreeMap<String, Vec<String>>,
    channel_names: &BTreeMap<u64, String>,
) -> Vec<String> {
    let mut candidates = vec![
        t.display_name().to_owned(),
        t.actor_or_clone_id().to_owned(),
    ];
    match t {
        ResolvedIngressTarget::SoloRoute { lane_key, .. } => {
            candidates.push(lane_key.clone());
            if let Some(ch_name) = channel_names.get(&t.channel_id()) {
                candidates.push(ch_name.clone());
            }
            if let Some(extra) = aliases.get(t.actor_or_clone_id()) {
                candidates.extend(extra.iter().cloned());
            }
        }
        ResolvedIngressTarget::RemoteSoloRoute {
            node_id,
            lane_key,
            actor_key,
            channel_name,
            ..
        } => {
            candidates.push(lane_key.clone());
            if let Some(ch_name) = channel_name {
                candidates.push(ch_name.clone());
            } else if let Some(ch_name) = channel_names.get(&t.channel_id()) {
                candidates.push(ch_name.clone());
            }
            let q_key = format!("{node_id}:{actor_key}");
            if let Some(extra) = aliases.get(&q_key) {
                candidates.extend(extra.iter().cloned());
            }
            if !local_actors.contains(actor_key)
                && let Some(extra) = aliases.get(actor_key)
            {
                candidates.extend(extra.iter().cloned());
            }
        }
        _ => {}
    }
    candidates
}

fn target_dedupe_key(t: &ResolvedIngressTarget) -> String {
    match t {
        ResolvedIngressTarget::SoloRoute { lane_key, .. } => format!("local:{lane_key}"),
        ResolvedIngressTarget::ActiveClone { clone_id, .. } => format!("local:{clone_id}"),
        ResolvedIngressTarget::RemoteSoloRoute {
            node_id, lane_key, ..
        } => format!("{node_id}:{lane_key}"),
        ResolvedIngressTarget::RemoteClone {
            node_id, clone_id, ..
        } => format!("{node_id}:{clone_id}"),
    }
}

fn push_ranked_match<'a>(
    best_len: &mut usize,
    matches: &mut Vec<&'a ResolvedIngressTarget>,
    cand: &'a ResolvedIngressTarget,
    match_len: usize,
) {
    let key = target_dedupe_key(cand);
    if match_len > *best_len {
        *best_len = match_len;
        matches.clear();
        matches.push(cand);
    } else if match_len == *best_len && !matches.iter().any(|m| target_dedupe_key(m) == key) {
        matches.push(cand);
    }
}

/// Resolve a sanitized read-only Discord top-bar OCR `screen_header` while returning
/// zero-plaintext diagnostic metadata (`ScreenHeaderDiag`) for JSONL triage:
/// 1. Detect explicit `#` or implicit no-`#` Discord iOS Thread headers (never falling back to
///    parent solo channels on miss).
/// 2. Step A1 (`clone_exact`): exact normalized active-clone title match.
/// 3. Step A2 (`clone_icon_strip`): active-clone-only leading `1..=2`-char OCR icon strip
///    (space-separated or glued on `>= 4`-char clone names), disambiguated by `parent_channel_hint`.
/// 4. Step B (`clone_prefix`): unique mobile ellipsis-truncated prefix match (`>= 4` chars),
///    including optional `1..=2`-char icon stripping.
/// 5. Step C (`solo`): strict exact normalized `PrivateSolo` match (no fuzzy icon stripping).
pub(crate) fn resolve_screen_header_with_remotes_diag(
    daemon: &ValidatedDaemon,
    clones: &CloneRegistry,
    remote_nodes: &[SameOwnerNodeProjection],
    aliases: &BTreeMap<String, Vec<String>>,
    channel_names: &BTreeMap<u64, String>,
    token: &IngressTokenConfig,
    raw_header: &str,
) -> (Option<ResolvedIngressTarget>, ScreenHeaderDiag) {
    let remote_clones_seen = count_allowed_remote_clones(remote_nodes, token);
    let Some(cleaned) = sanitize_screen_header(raw_header) else {
        return (None, ScreenHeaderDiag::absent(remote_clones_seen));
    };
    let all_lines: Vec<&str> = cleaned
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .collect();
    let hdr_lines = all_lines.len();
    let (all_solo, local_actors) = collect_all_routable_solo_targets(daemon, remote_nodes);
    let (is_thread_header, seg_lines, parent_channel_hint, parent_is_remote) =
        detect_thread_header(&all_lines, &all_solo, &local_actors, aliases, channel_names);
    let make_diag = |hdr_hit: &'static str, remote_hint: bool| ScreenHeaderDiag {
        hdr_present: true,
        hdr_lines,
        hdr_thread: is_thread_header,
        hdr_hit,
        remote_clones_seen,
        hdr_remote_hint: parent_is_remote || remote_hint,
    };

    let (exact_norms, truncated_prefixes, hash_exact_norms) =
        extract_header_segments_from_lines(&seg_lines, is_thread_header);
    if exact_norms.is_empty() && truncated_prefixes.is_empty() {
        return (None, make_diag("miss", false));
    }

    // Active clones (local + remote `same_owner`) scoped to this token.
    let mut active_clones: Vec<ResolvedIngressTarget> = collect_active_clone_targets(clones);
    for proj in remote_nodes {
        for c in &proj.snapshot.clones {
            active_clones.push(remote_clone_to_target(&proj.node_id, proj.connected, c));
        }
    }
    let active_clones: Vec<ResolvedIngressTarget> = active_clones
        .into_iter()
        .filter(|t| is_target_allowed_for_token(t, token))
        .collect();

    // Step A1: Exact normalized title match.
    let mut best_exact_len = 0usize;
    let mut exact_clone_matches: Vec<&ResolvedIngressTarget> = Vec::new();
    for t in &active_clones {
        let tn = normalize_match_key(t.display_name());
        if tn.chars().count() < 2 {
            continue;
        }
        if exact_norms.iter().any(|seg| seg == &tn) {
            push_ranked_match(
                &mut best_exact_len,
                &mut exact_clone_matches,
                t,
                tn.chars().count(),
            );
        }
    }
    if !exact_clone_matches.is_empty() {
        let any_remote = exact_clone_matches
            .iter()
            .any(|t| t.remote_node_id().is_some());
        return match disambiguate_clone_matches(&exact_clone_matches, parent_channel_hint) {
            Some(hit) => {
                let is_remote = hit.remote_node_id().is_some();
                (Some(hit), make_diag("clone_exact", is_remote))
            }
            None => (None, make_diag("miss", any_remote)),
        };
    }

    // Step A2: Active-clone-only leading OCR icon artifact stripping
    // (space-separated glyphs, glued `1..=2`-char prefix on `>= 4`-char clone names,
    // or `1..=3`-char dual-icon prefix on `>= 8`-char Thread headers).
    let allow_triple_glued = is_thread_header || parent_channel_hint.is_some();
    let mut icon_stripped_norms = Vec::new();
    for line in &seg_lines {
        if let Some(rest) = split_leading_short_token(line) {
            let norm = normalize_match_key(strip_header_chrome(rest));
            if norm.chars().count() >= 2 {
                push_unique(&mut icon_stripped_norms, norm);
            }
        }
    }
    let mut best_icon_len = 0usize;
    let mut icon_clone_matches: Vec<&ResolvedIngressTarget> = Vec::new();
    for t in &active_clones {
        let tn = normalize_match_key(t.display_name());
        let tn_len = tn.chars().count();
        if tn_len < 2 {
            continue;
        }
        let max_glued = if allow_triple_glued && tn_len >= 8 {
            3usize
        } else {
            2usize
        };
        let space_hit = icon_stripped_norms.iter().any(|seg| seg == &tn);
        let glued_hit = tn_len >= MIN_TRUNCATED_CLONE_PREFIX_CHARS
            && exact_norms.iter().any(|seg| {
                seg.ends_with(&tn)
                    && (1..=max_glued).contains(&seg.chars().count().saturating_sub(tn_len))
            });
        if space_hit || glued_hit {
            push_ranked_match(&mut best_icon_len, &mut icon_clone_matches, t, tn_len);
        }
    }
    if !icon_clone_matches.is_empty() {
        let any_remote = icon_clone_matches
            .iter()
            .any(|t| t.remote_node_id().is_some());
        return match disambiguate_clone_matches(&icon_clone_matches, parent_channel_hint) {
            Some(hit) => {
                let is_remote = hit.remote_node_id().is_some();
                (Some(hit), make_diag("clone_icon_strip", is_remote))
            }
            None => (None, make_diag("miss", any_remote)),
        };
    }

    // Step B: Active clones — unique mobile ellipsis-truncated prefix match (`>= 4` chars),
    // including optional leading icon stripping (`1..=3` chars for `>= 8`-char Thread prefixes).
    let mut pref_candidates = truncated_prefixes.clone();
    for line in &seg_lines {
        if let Some(rest) = split_leading_short_token(line)
            && let Some(pref) = extract_truncated_prefix_with_context(rest, is_thread_header)
        {
            push_unique(&mut pref_candidates, pref);
        }
    }
    if !truncated_prefixes.is_empty() {
        let mut best_pref_len = 0usize;
        let mut pref_clone_matches: Vec<&ResolvedIngressTarget> = Vec::new();
        for t in &active_clones {
            let tn = normalize_match_key(t.display_name());
            if tn.chars().count() < MIN_TRUNCATED_CLONE_PREFIX_CHARS {
                continue;
            }
            for pref in &pref_candidates {
                if pref.chars().count() >= MIN_TRUNCATED_CLONE_PREFIX_CHARS && tn.starts_with(pref)
                {
                    push_ranked_match(
                        &mut best_pref_len,
                        &mut pref_clone_matches,
                        t,
                        pref.chars().count(),
                    );
                }
            }
        }
        if pref_clone_matches.is_empty() {
            for t in &active_clones {
                let tn = normalize_match_key(t.display_name());
                if tn.chars().count() < MIN_TRUNCATED_CLONE_PREFIX_CHARS {
                    continue;
                }
                for pref in &truncated_prefixes {
                    let plen = pref.chars().count();
                    for skip in 1..=3 {
                        let min_rem = if skip == 3 {
                            if !allow_triple_glued {
                                continue;
                            }
                            8
                        } else {
                            MIN_TRUNCATED_CLONE_PREFIX_CHARS
                        };
                        if plen.saturating_sub(skip) >= min_rem {
                            let stripped: String = pref.chars().skip(skip).collect();
                            if tn.starts_with(&stripped) {
                                push_ranked_match(
                                    &mut best_pref_len,
                                    &mut pref_clone_matches,
                                    t,
                                    stripped.chars().count(),
                                );
                            }
                        }
                    }
                }
            }
        }
        if !pref_clone_matches.is_empty() {
            let any_remote = pref_clone_matches
                .iter()
                .any(|t| t.remote_node_id().is_some());
            return match disambiguate_clone_matches(&pref_clone_matches, parent_channel_hint) {
                Some(hit) => {
                    let is_remote = hit.remote_node_id().is_some();
                    (Some(hit), make_diag("clone_prefix", is_remote))
                }
                None => (None, make_diag("miss", any_remote)),
            };
        }
    }

    // Thread headers must never fall back to the parent solo route when the clone is
    // archived, renamed, or hosted on another node.
    if is_thread_header {
        return (None, make_diag("miss", false));
    }

    // Step C: Active unrestricted `PrivateSolo` routes (local + remote) — exact normalized match,
    // plus a strictly unique `1..=2`-char glued icon fallback ONLY on explicit `#`/`＃` lines.
    let solo_targets: Vec<ResolvedIngressTarget> = all_solo
        .iter()
        .filter(|t| is_target_allowed_for_token(t, token))
        .cloned()
        .collect();
    let solo_matches = match_solo_targets_for_norms(
        &solo_targets,
        &local_actors,
        aliases,
        channel_names,
        &exact_norms,
    );
    if solo_matches.len() == 1 {
        let hit = solo_matches[0].clone();
        let is_remote = hit.remote_node_id().is_some();
        return (Some(hit), make_diag("solo", is_remote));
    }
    if solo_matches.is_empty() && !hash_exact_norms.is_empty() {
        let mut best_hash_len = 0usize;
        let mut hash_icon_matches: Vec<&ResolvedIngressTarget> = Vec::new();
        for t in &solo_targets {
            for cand in solo_target_candidates(t, &local_actors, aliases, channel_names) {
                let cn = normalize_match_key(&cand);
                let cn_len = cn.chars().count();
                if cn_len < 3 {
                    continue;
                }
                if hash_exact_norms.iter().any(|hseg| {
                    hseg.ends_with(&cn)
                        && (1..=2).contains(&hseg.chars().count().saturating_sub(cn_len))
                }) {
                    push_ranked_match(&mut best_hash_len, &mut hash_icon_matches, t, cn_len);
                }
            }
        }
        if hash_icon_matches.len() == 1 {
            let hit = hash_icon_matches[0].clone();
            let is_remote = hit.remote_node_id().is_some();
            return (Some(hit), make_diag("solo_icon_strip", is_remote));
        }
    }
    let any_unfiltered_remote = match_solo_targets_for_norms(
        &all_solo,
        &local_actors,
        aliases,
        channel_names,
        &exact_norms,
    )
    .iter()
    .any(|t| t.remote_node_id().is_some());
    (None, make_diag("miss", any_unfiltered_remote))
}

pub(crate) fn resolve_screen_header_with_remotes(
    daemon: &ValidatedDaemon,
    clones: &CloneRegistry,
    remote_nodes: &[SameOwnerNodeProjection],
    aliases: &BTreeMap<String, Vec<String>>,
    channel_names: &BTreeMap<u64, String>,
    token: &IngressTokenConfig,
    raw_header: &str,
) -> Option<ResolvedIngressTarget> {
    resolve_screen_header_with_remotes_diag(
        daemon,
        clones,
        remote_nodes,
        aliases,
        channel_names,
        token,
        raw_header,
    )
    .0
}

#[cfg(test)]
pub fn resolve_screen_header(
    daemon: &ValidatedDaemon,
    clones: &CloneRegistry,
    aliases: &BTreeMap<String, Vec<String>>,
    channel_names: &BTreeMap<u64, String>,
    token: &IngressTokenConfig,
    raw_header: &str,
) -> Option<ResolvedIngressTarget> {
    resolve_screen_header_with_remotes(
        daemon,
        clones,
        &[],
        aliases,
        channel_names,
        token,
        raw_header,
    )
}

fn collect_active_solo_targets(daemon: &ValidatedDaemon) -> Vec<ResolvedIngressTarget> {
    daemon
        .routes
        .iter()
        .filter(|r| {
            r.spec.mode == LaneMode::Active
                && matches!(r.spec.surface, RouteSurfaceSpec::PrivateSolo)
        })
        .map(route_to_target)
        .collect()
}

fn collect_active_clone_targets(clones: &CloneRegistry) -> Vec<ResolvedIngressTarget> {
    clones
        .list(None, false)
        .into_iter()
        .filter(|c| c.status == CloneStatus::Active)
        .map(|c| clone_to_target(&c))
        .collect()
}

/// Find the default target for a token (guaranteed valid at config compile time).
pub fn resolve_default_target(
    daemon: &ValidatedDaemon,
    token: &IngressTokenConfig,
) -> Option<ResolvedIngressTarget> {
    let key = token.default_target.trim();
    daemon
        .routes
        .iter()
        .find(|r| {
            r.spec.mode == LaneMode::Active
                && matches!(r.spec.surface, RouteSurfaceSpec::PrivateSolo)
                && r.bot.actor_key == key
        })
        .map(route_to_target)
        .filter(|t| is_target_allowed_for_token(t, token))
}

/// Resolve an explicit `target` parameter (local actor/lane/clone, or remote `"node_id:target"`).
/// Fail-closed if unknown or forbidden.
pub(crate) fn resolve_explicit_target_with_remotes(
    daemon: &ValidatedDaemon,
    clones: &CloneRegistry,
    remote_nodes: &[SameOwnerNodeProjection],
    token: &IngressTokenConfig,
    raw_target: &str,
) -> Option<ResolvedIngressTarget> {
    let key = raw_target.trim();
    if key.is_empty() {
        return None;
    }
    if let Some((node_id, sub)) = key.split_once(':') {
        let node_id = node_id.trim();
        let sub = sub.trim();
        if node_id.is_empty() || sub.is_empty() {
            return None;
        }
        let proj = remote_nodes.iter().find(|p| p.node_id == node_id)?;
        let found = proj
            .snapshot
            .routes
            .iter()
            .filter(|r| r.ingress_routable)
            .find(|r| r.bot_actor == sub || r.lane_key == sub)
            .map(|r| remote_route_to_target(&proj.node_id, proj.connected, r))
            .or_else(|| {
                proj.snapshot
                    .clones
                    .iter()
                    .find(|c| c.clone_id == sub)
                    .map(|c| remote_clone_to_target(&proj.node_id, proj.connected, c))
            })?;
        return is_target_allowed_for_token(&found, token).then_some(found);
    }
    let found = daemon
        .routes
        .iter()
        .find(|r| {
            r.spec.mode == LaneMode::Active
                && matches!(r.spec.surface, RouteSurfaceSpec::PrivateSolo)
                && (r.bot.actor_key == key || r.spec.lane_key == key)
        })
        .map(route_to_target)
        .or_else(|| {
            clones
                .get(key)
                .filter(|c| c.status == CloneStatus::Active)
                .map(|c| clone_to_target(&c))
        })
        .or_else(|| {
            let mut hits = Vec::new();
            for proj in remote_nodes {
                for c in &proj.snapshot.clones {
                    if c.clone_id == key {
                        hits.push(remote_clone_to_target(&proj.node_id, proj.connected, c));
                    }
                }
            }
            (hits.len() == 1).then(|| hits.remove(0))
        })?;
    is_target_allowed_for_token(&found, token).then_some(found)
}

#[cfg(test)]
#[allow(dead_code)]
pub fn resolve_explicit_target(
    daemon: &ValidatedDaemon,
    clones: &CloneRegistry,
    token: &IngressTokenConfig,
    raw_target: &str,
) -> Option<ResolvedIngressTarget> {
    resolve_explicit_target_with_remotes(daemon, clones, &[], token, raw_target)
}

fn strip_leading_fillers<'a>(raw: &'a str, fillers: &[&str]) -> &'a str {
    let mut cur = raw.trim_start();
    loop {
        let mut stripped_any = false;
        for filler in fillers {
            if let Some(rest) = cur.strip_prefix(filler) {
                let next = rest.trim_start_matches(|c: char| {
                    c.is_whitespace() || matches!(c, ',' | '，' | '、' | '。' | '！' | '!')
                });
                if !next.is_empty() && next.len() < cur.len() {
                    cur = next;
                    stripped_any = true;
                    break;
                }
            }
        }
        if !stripped_any {
            break;
        }
    }
    cur
}

fn strip_leading_verb(cur: &str) -> (&str, bool) {
    for verb in ZH_COMMAND_VERBS {
        if let Some(rest) = cur.strip_prefix(verb) {
            return (rest.trim_start(), true);
        }
    }
    let lower = cur.to_ascii_lowercase();
    for verb in EN_COMMAND_VERBS {
        if lower.starts_with(verb) {
            return (cur[verb.len()..].trim_start(), true);
        }
    }
    (cur, false)
}

fn match_alias_prefix<'a>(text: &'a str, alias: &str) -> Option<&'a str> {
    if alias.is_ascii() {
        let alen = alias.len();
        if text.len() < alen || !text.is_char_boundary(alen) {
            return None;
        }
        let head = &text[..alen];
        if !head.eq_ignore_ascii_case(alias) {
            return None;
        }
        let rest = &text[alen..];
        // Require word boundary for ASCII aliases so "al" does not match "always".
        if let Some(next_ch) = rest.chars().next()
            && next_ch.is_ascii_alphanumeric()
        {
            return None;
        }
        Some(rest)
    } else {
        text.strip_prefix(alias)
    }
}

fn strip_trailing_alias_particles(rest: &str, had_verb: bool) -> Option<String> {
    // Reject immediately if followed by possessive `的` or third-person narrative words.
    let trimmed_raw = rest.trim_start();
    if trimmed_raw.is_empty() {
        return None;
    }
    for blocked in NARRATIVE_BLOCKLIST {
        if trimmed_raw.starts_with(blocked) {
            return None;
        }
    }
    let mut after = rest;
    if had_verb {
        for suffix in [
            "说一下",
            "说一声",
            "讲一下",
            "讲一声",
            "说",
            "讲",
            "一声",
            "一下",
        ] {
            if let Some(r) = after.trim_start().strip_prefix(suffix) {
                after = r;
                break;
            }
        }
    }
    let cleaned = after
        .trim_start_matches(|c: char| {
            c.is_whitespace() || matches!(c, ',' | '，' | '。' | '：' | ':' | '、' | '！' | '!')
        })
        .trim();
    if cleaned.is_empty() {
        return None;
    }
    // Note: comma vocative (e.g. `工匠，昨天你给我的方案`) IS addressing the bot,
    // whereas bare `工匠昨天...` was already rejected by the pre-separator blocklist check above.
    Some(cleaned.to_owned())
}

fn build_alias_table(
    daemon: &ValidatedDaemon,
    remote_nodes: &[SameOwnerNodeProjection],
    aliases: &BTreeMap<String, Vec<String>>,
) -> Vec<(String, ResolvedIngressTarget)> {
    let mut table = Vec::new();
    let local_solo = collect_active_solo_targets(daemon);
    let local_actors: BTreeSet<String> = local_solo
        .iter()
        .map(|t| t.actor_or_clone_id().to_owned())
        .collect();
    for t in local_solo {
        // Strip leading emojis / punctuation from display name for spoken alias matching.
        let disp_clean: String = t
            .display_name()
            .chars()
            .filter(|c| c.is_alphanumeric() || c.is_whitespace())
            .collect();
        let disp_trimmed = disp_clean.trim();
        if disp_trimmed.chars().count() >= 2 {
            table.push((disp_trimmed.to_owned(), t.clone()));
        }
        let actor = t.actor_or_clone_id();
        if actor.chars().count() >= 2 {
            table.push((actor.to_owned(), t.clone()));
        }
        if let Some(extra) = aliases.get(actor) {
            for a in extra {
                let ta = a.trim();
                if !ta.is_empty() {
                    table.push((ta.to_owned(), t.clone()));
                }
            }
        }
    }
    for proj in remote_nodes {
        for r in proj.snapshot.routes.iter().filter(|r| r.ingress_routable) {
            let t = remote_route_to_target(&proj.node_id, proj.connected, r);
            let disp_clean: String = t
                .display_name()
                .chars()
                .filter(|c| c.is_alphanumeric() || c.is_whitespace())
                .collect();
            let disp_trimmed = disp_clean.trim();
            if disp_trimmed.chars().count() >= 2 {
                table.push((disp_trimmed.to_owned(), t.clone()));
            }
            if !local_actors.contains(&r.bot_actor) && r.bot_actor.chars().count() >= 2 {
                table.push((r.bot_actor.clone(), t.clone()));
            }
            let q_key = format!("{}:{}", proj.node_id, r.bot_actor);
            if let Some(extra) = aliases.get(&q_key) {
                for a in extra {
                    let ta = a.trim();
                    if !ta.is_empty() {
                        table.push((ta.to_owned(), t.clone()));
                    }
                }
            }
            if !local_actors.contains(&r.bot_actor)
                && let Some(extra) = aliases.get(&r.bot_actor)
            {
                for a in extra {
                    let ta = a.trim();
                    if !ta.is_empty() {
                        table.push((ta.to_owned(), t.clone()));
                    }
                }
            }
        }
    }
    // Longest alias first (character count descending) for greedy unambiguous matching.
    table.sort_by_key(|(a, _)| std::cmp::Reverse(a.chars().count()));
    table
}

fn resolve_voice_prefix_with_mode(
    daemon: &ValidatedDaemon,
    remote_nodes: &[SameOwnerNodeProjection],
    aliases: &BTreeMap<String, Vec<String>>,
    token: &IngressTokenConfig,
    transcript: &str,
    allow_verbs: bool,
) -> Option<RouteResolution> {
    let trimmed = transcript.trim();
    if trimmed.is_empty() {
        return None;
    }
    let (candidate_text, had_verb) = if allow_verbs {
        let after_filler = strip_leading_fillers(trimmed, FILLER_PREFIXES);
        strip_leading_verb(after_filler)
    } else {
        let after_filler = strip_leading_fillers(trimmed, VOCATIVE_FILLER_PREFIXES);
        (after_filler, false)
    };
    let table = build_alias_table(daemon, remote_nodes, aliases);

    for (alias, target) in table {
        if let Some(rest) = match_alias_prefix(candidate_text, &alias)
            && let Some(body) = strip_trailing_alias_particles(rest, had_verb)
        {
            if is_target_allowed_for_token(&target, token) {
                return Some(RouteResolution::Matched {
                    target,
                    route_source: "voice_prefix",
                    stripped_text: Some(body),
                    in_target_channel: false,
                });
            }
            return Some(RouteResolution::DomainDenied {
                target_name: target.display_name().to_owned(),
                target_domain: target.trust_domain().to_owned(),
            });
        }
    }
    None
}

/// Evaluate position-0 deterministic `voice_prefix` routing across ALL active solo routes
/// (local and synced `same_owner` remote routes) so cross-domain references trigger `DomainDenied`
/// instead of silently misrouting.
pub(crate) fn resolve_voice_prefix_with_remotes(
    daemon: &ValidatedDaemon,
    remote_nodes: &[SameOwnerNodeProjection],
    aliases: &BTreeMap<String, Vec<String>>,
    token: &IngressTokenConfig,
    transcript: &str,
) -> Option<RouteResolution> {
    resolve_voice_prefix_with_mode(daemon, remote_nodes, aliases, token, transcript, true)
}

#[cfg(test)]
pub fn resolve_voice_prefix(
    daemon: &ValidatedDaemon,
    aliases: &BTreeMap<String, Vec<String>>,
    token: &IngressTokenConfig,
    transcript: &str,
) -> Option<RouteResolution> {
    resolve_voice_prefix_with_remotes(daemon, &[], aliases, token, transcript)
}

/// Unified 4-tier ingress router (Strategy Y) spanning local routes/clones and synced
/// `same_owner` federated nodes.
#[allow(clippy::too_many_arguments)]
pub(crate) fn resolve_ingress_route_with_remotes(
    daemon: &ValidatedDaemon,
    clones: &CloneRegistry,
    remote_nodes: &[SameOwnerNodeProjection],
    aliases: &BTreeMap<String, Vec<String>>,
    channel_names: &BTreeMap<u64, String>,
    token: &IngressTokenConfig,
    explicit_target: Option<&str>,
    screen_header: Option<&str>,
    transcript: Option<&str>,
) -> Option<RouteResolution> {
    if let Some(raw_target) = explicit_target.map(str::trim).filter(|s| !s.is_empty()) {
        return match resolve_explicit_target_with_remotes(
            daemon,
            clones,
            remote_nodes,
            token,
            raw_target,
        ) {
            Some(target) => Some(RouteResolution::Matched {
                target,
                route_source: "explicit",
                stripped_text: None,
                in_target_channel: false,
            }),
            None => Some(RouteResolution::ExplicitForbidden),
        };
    }
    let clean_text = transcript.map(str::trim).filter(|s| !s.is_empty());
    if let Some(header) = screen_header.and_then(sanitize_screen_header)
        && let Some(screen_target) = resolve_screen_header_with_remotes(
            daemon,
            clones,
            remote_nodes,
            aliases,
            channel_names,
            token,
            &header,
        )
    {
        if let Some(text) = clean_text {
            match resolve_voice_prefix_with_mode(daemon, remote_nodes, aliases, token, text, false)
            {
                Some(RouteResolution::Matched {
                    target,
                    route_source,
                    stripped_text,
                    ..
                }) => {
                    let in_target_channel = target.channel_id() == screen_target.channel_id();
                    return Some(RouteResolution::Matched {
                        target,
                        route_source,
                        stripped_text,
                        in_target_channel,
                    });
                }
                Some(RouteResolution::DomainDenied {
                    target_name,
                    target_domain,
                }) => {
                    return Some(RouteResolution::DomainDenied {
                        target_name,
                        target_domain,
                    });
                }
                Some(RouteResolution::ExplicitForbidden) | None => {}
            }
        }
        return Some(RouteResolution::Matched {
            target: screen_target,
            route_source: "screen_header",
            stripped_text: None,
            in_target_channel: true,
        });
    }
    if let Some(text) = clean_text
        && let Some(res) =
            resolve_voice_prefix_with_remotes(daemon, remote_nodes, aliases, token, text)
    {
        return Some(res);
    }
    resolve_default_target(daemon, token).map(|target| RouteResolution::Matched {
        target,
        route_source: "default",
        stripped_text: None,
        in_target_channel: false,
    })
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub fn resolve_ingress_route(
    daemon: &ValidatedDaemon,
    clones: &CloneRegistry,
    aliases: &BTreeMap<String, Vec<String>>,
    channel_names: &BTreeMap<u64, String>,
    token: &IngressTokenConfig,
    explicit_target: Option<&str>,
    screen_header: Option<&str>,
    transcript: Option<&str>,
) -> Option<RouteResolution> {
    resolve_ingress_route_with_remotes(
        daemon,
        clones,
        &[],
        aliases,
        channel_names,
        token,
        explicit_target,
        screen_header,
        transcript,
    )
}

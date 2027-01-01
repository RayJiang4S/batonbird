//! Deterministic 0-token 4-tier routing for External Voice Ingress:
//! 1. Explicit `target` (fail-closed `403` when unknown or outside token ACL)
//! 2. `screen_hint` (read-only top-bar OCR index, never injected into prompts; ambiguity falls through)
//! 3. `voice_prefix` (position-0 imperative verb or bare vocative alias, blocking `的` & third-person prose)
//! 4. `default_target` (verified inside token ACL)
use crate::{
    collab::is_restricted_shared_domain,
    daemon::clone::{CloneRecord, CloneRegistry, CloneStatus},
    daemon_config::{
        CompiledRoute, IngressTokenConfig, LaneMode, RouteSurfaceSpec, ValidatedDaemon,
    },
};
use std::collections::BTreeMap;

const MAX_SCREEN_HINT_CHARS: usize = 128;

const FILLER_PREFIXES: &[&str] = &["喂", "哎", "诶", "嗯", "啊", "那个", "请", "麻烦"];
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
        thread_id: u64,
        trust_domain: String,
        is_desktop_proxy: bool,
    },
}

impl ResolvedIngressTarget {
    pub fn actor_or_clone_id(&self) -> &str {
        match self {
            Self::SoloRoute { actor_key, .. } => actor_key,
            Self::ActiveClone { clone_id, .. } => clone_id,
        }
    }

    pub fn display_name(&self) -> &str {
        match self {
            Self::SoloRoute { display_name, .. } | Self::ActiveClone { display_name, .. } => {
                display_name
            }
        }
    }

    pub fn channel_id(&self) -> u64 {
        match self {
            Self::SoloRoute { channel_id, .. } => *channel_id,
            Self::ActiveClone { thread_id, .. } => *thread_id,
        }
    }

    pub fn trust_domain(&self) -> &str {
        match self {
            Self::SoloRoute { trust_domain, .. } | Self::ActiveClone { trust_domain, .. } => {
                trust_domain
            }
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
        thread_id: rec.thread_id,
        trust_domain: rec.trust_domain.clone(),
        is_desktop_proxy: rec.desktop_actor.is_some(),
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
    if matches!(target, ResolvedIngressTarget::ActiveClone { .. }) && !token.allow_clones {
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

fn is_cjk_char(c: char) -> bool {
    ('\u{4e00}'..='\u{9fff}').contains(&c)
        || ('\u{3400}'..='\u{4dbf}').contains(&c)
        || ('\u{3040}'..='\u{30ff}').contains(&c)
}

fn meets_hint_min_length(norm: &str, is_clone: bool) -> bool {
    let has_cjk = norm.chars().any(is_cjk_char);
    let len = norm.chars().count();
    if is_clone {
        if has_cjk { len >= 3 } else { len >= 4 }
    } else if has_cjk {
        len >= 2
    } else {
        len >= 3
    }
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

/// Resolve an explicit `target` parameter (actor key or clone ID). Fail-closed if unknown or forbidden.
pub fn resolve_explicit_target(
    daemon: &ValidatedDaemon,
    clones: &CloneRegistry,
    token: &IngressTokenConfig,
    raw_target: &str,
) -> Option<ResolvedIngressTarget> {
    let key = raw_target.trim();
    if key.is_empty() {
        return None;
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
        })?;
    is_target_allowed_for_token(&found, token).then_some(found)
}

/// Resolve a sanitized read-only OCR `screen_hint` against active clones (preferred) and solo routes.
/// Returns `None` on zero matches or ambiguity (`>= 2` equally ranked distinct targets).
pub fn resolve_screen_hint(
    daemon: &ValidatedDaemon,
    clones: &CloneRegistry,
    aliases: &BTreeMap<String, Vec<String>>,
    token: &IngressTokenConfig,
    raw_hint: &str,
) -> Option<ResolvedIngressTarget> {
    let clipped: String = raw_hint
        .trim()
        .chars()
        .take(MAX_SCREEN_HINT_CHARS)
        .collect();
    let hint_norm = normalize_match_key(&clipped);
    if hint_norm.chars().count() < 2 {
        return None;
    }

    // 1. Active clones first (exact or longest unambiguous substring).
    let active_clones: Vec<ResolvedIngressTarget> = collect_active_clone_targets(clones)
        .into_iter()
        .filter(|t| is_target_allowed_for_token(t, token))
        .collect();
    let mut best_clone_len = 0usize;
    let mut clone_matches: Vec<&ResolvedIngressTarget> = Vec::new();
    for t in &active_clones {
        let tn = normalize_match_key(t.display_name());
        if !meets_hint_min_length(&tn, true) {
            continue;
        }
        if hint_norm == tn || hint_norm.contains(&tn) {
            let l = tn.chars().count();
            if l > best_clone_len {
                best_clone_len = l;
                clone_matches.clear();
                clone_matches.push(t);
            } else if l == best_clone_len {
                clone_matches.push(t);
            }
        }
    }
    if clone_matches.len() == 1 {
        return Some(clone_matches[0].clone());
    }
    if clone_matches.len() >= 2 {
        return None;
    }

    // 2. Solo routes (display name + actor key + hot-reloaded aliases).
    let solo_targets: Vec<ResolvedIngressTarget> = collect_active_solo_targets(daemon)
        .into_iter()
        .filter(|t| is_target_allowed_for_token(t, token))
        .collect();
    let mut best_solo_len = 0usize;
    let mut solo_matches: Vec<&ResolvedIngressTarget> = Vec::new();
    for t in &solo_targets {
        let mut candidates = vec![
            t.display_name().to_owned(),
            t.actor_or_clone_id().to_owned(),
        ];
        if let Some(extra) = aliases.get(t.actor_or_clone_id()) {
            candidates.extend(extra.iter().cloned());
        }
        let mut longest_for_target = 0usize;
        for cand in candidates {
            let cn = normalize_match_key(&cand);
            if !meets_hint_min_length(&cn, false) {
                continue;
            }
            if hint_norm == cn || hint_norm.contains(&cn) {
                longest_for_target = longest_for_target.max(cn.chars().count());
            }
        }
        if longest_for_target > 0 {
            if longest_for_target > best_solo_len {
                best_solo_len = longest_for_target;
                solo_matches.clear();
                solo_matches.push(t);
            } else if longest_for_target == best_solo_len {
                solo_matches.push(t);
            }
        }
    }
    (solo_matches.len() == 1).then(|| solo_matches[0].clone())
}

fn strip_leading_fillers(raw: &str) -> &str {
    let mut cur = raw.trim_start();
    loop {
        let mut stripped_any = false;
        for filler in FILLER_PREFIXES {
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
        for suffix in ["说", "讲", "一声", "一下"] {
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
    aliases: &BTreeMap<String, Vec<String>>,
) -> Vec<(String, ResolvedIngressTarget)> {
    let mut table = Vec::new();
    for t in collect_active_solo_targets(daemon) {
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
    // Longest alias first (character count descending) for greedy unambiguous matching.
    table.sort_by_key(|(a, _)| std::cmp::Reverse(a.chars().count()));
    table
}

/// Evaluate position-0 deterministic `voice_prefix` routing across ALL active solo routes
/// so cross-domain references trigger `DomainDenied` instead of silently misrouting.
pub fn resolve_voice_prefix(
    daemon: &ValidatedDaemon,
    aliases: &BTreeMap<String, Vec<String>>,
    token: &IngressTokenConfig,
    transcript: &str,
) -> Option<RouteResolution> {
    let trimmed = transcript.trim();
    if trimmed.is_empty() {
        return None;
    }
    let after_filler = strip_leading_fillers(trimmed);
    let (candidate_text, had_verb) = strip_leading_verb(after_filler);
    let table = build_alias_table(daemon, aliases);

    for (alias, target) in table {
        if let Some(rest) = match_alias_prefix(candidate_text, &alias)
            && let Some(body) = strip_trailing_alias_particles(rest, had_verb)
        {
            if is_target_allowed_for_token(&target, token) {
                return Some(RouteResolution::Matched {
                    target,
                    route_source: "voice_prefix",
                    stripped_text: Some(body),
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

/// Unified 4-tier ingress router.
#[allow(clippy::too_many_arguments)]
pub fn resolve_ingress_route(
    daemon: &ValidatedDaemon,
    clones: &CloneRegistry,
    aliases: &BTreeMap<String, Vec<String>>,
    token: &IngressTokenConfig,
    explicit_target: Option<&str>,
    screen_hint: Option<&str>,
    transcript: Option<&str>,
) -> Option<RouteResolution> {
    if let Some(raw_target) = explicit_target.map(str::trim).filter(|s| !s.is_empty()) {
        return match resolve_explicit_target(daemon, clones, token, raw_target) {
            Some(target) => Some(RouteResolution::Matched {
                target,
                route_source: "explicit",
                stripped_text: None,
            }),
            None => Some(RouteResolution::ExplicitForbidden),
        };
    }
    if let Some(hint) = screen_hint.map(str::trim).filter(|s| !s.is_empty())
        && let Some(target) = resolve_screen_hint(daemon, clones, aliases, token, hint)
    {
        return Some(RouteResolution::Matched {
            target,
            route_source: "screen_hint",
            stripped_text: None,
        });
    }
    if let Some(text) = transcript.map(str::trim).filter(|s| !s.is_empty())
        && let Some(res) = resolve_voice_prefix(daemon, aliases, token, text)
    {
        return Some(res);
    }
    resolve_default_target(daemon, token).map(|target| RouteResolution::Matched {
        target,
        route_source: "default",
        stripped_text: None,
    })
}

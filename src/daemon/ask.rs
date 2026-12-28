//! Unified interactive prompt & high-risk approval primitive (`batonbird ask`).
//!
//! Pure 0-token Components V2 workflow with strict security invariants:
//! - Owner-only button/select interaction
//! - One-shot anti-replay resolution (immediately disables controls)
//! - Bounded TTL expiry (default 15 minutes)
//! - Verified owner decision wakes the target actor (clone, desktop_pull,
//!   local_peer, or headless CLI lane)
use super::desktop_ipc::{DesktopIpcContext, resolve_desktop_target_route};
use crate::{
    components_v2,
    daemon_config::{DaemonRuntimeSpec, RouteSurfaceSpec},
    desktop_pull::DesktopQueueItem,
    i18n::Locale,
    lane_runtime::{ParsedButtonInteraction, Result},
    live_trace::now_epoch_secs,
    preview::DiscordPreview,
};
use ring::rand::{SecureRandom, SystemRandom};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs::{self, OpenOptions},
    io::Write,
    num::NonZeroU64 as Id,
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    thread,
    time::{Duration, Instant},
};

pub const DEFAULT_ASK_TIMEOUT_SECS: u64 = 15 * 60;
pub const MIN_ASK_TIMEOUT_SECS: u64 = 10;
pub const MAX_ASK_TIMEOUT_SECS: u64 = 24 * 3600;
const MAX_ASK_SESSIONS: usize = 512;
const ASKS_STATE_FILE: &str = "asks.json";

const COLOR_BLUE: u32 = 0x3498DB;
const COLOR_AMBER: u32 = 0xF39C12;
const COLOR_GREEN: u32 = 0x2ECC71;
const COLOR_RED: u32 = 0xE74C3C;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum AskKind {
    Confirm { danger: bool },
    Choice { options: Vec<String>, danger: bool },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AskResolution {
    pub approved: Option<bool>,
    pub option_index: Option<usize>,
    pub label: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AskResolveError {
    NotFound,
    Expired,
    AlreadyResolved(String),
    InvalidChoice,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PendingAskSummary {
    pub channel_id: u64,
    pub message_id: Option<u64>,
    pub actor: String,
    pub title: String,
    pub danger: bool,
    pub expires_epoch: i64,
}

#[derive(Clone, Debug)]
pub struct AskPrompt {
    pub token: String,
    pub actor: String,
    pub channel_id: u64,
    pub message_id: Option<u64>,
    pub title: String,
    pub body: Option<String>,
    pub kind: AskKind,
    pub locale: Locale,
    pub timeout_secs: u64,
    pub mention_owner: Option<u64>,
    pub expires_epoch: i64,
    expires_at: Instant,
    resolved: Option<AskResolution>,
}

impl AskPrompt {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        token: String,
        actor: String,
        channel_id: u64,
        title: String,
        body: Option<String>,
        kind: AskKind,
        locale: Locale,
        timeout_secs: u64,
        now: Instant,
    ) -> Self {
        Self {
            token,
            actor,
            channel_id,
            message_id: None,
            title,
            body,
            kind,
            locale,
            timeout_secs,
            mention_owner: None,
            expires_epoch: now_epoch_secs().saturating_add(timeout_secs as i64),
            expires_at: now + Duration::from_secs(timeout_secs),
            resolved: None,
        }
    }

    pub fn with_mention_owner(mut self, owner_id: Option<u64>) -> Self {
        self.mention_owner = owner_id.filter(|id| *id != 0);
        self
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct PersistedAskPrompt {
    token: String,
    actor: String,
    channel_id: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    message_id: Option<u64>,
    title: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    body: Option<String>,
    kind: AskKind,
    locale: String,
    timeout_secs: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    mention_owner: Option<u64>,
    expires_epoch: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    resolved: Option<AskResolution>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct PersistedAskState {
    version: u32,
    prompts: BTreeMap<String, PersistedAskPrompt>,
}

pub struct AskStore {
    path: Option<PathBuf>,
    prompts: Mutex<BTreeMap<String, AskPrompt>>,
}

impl Default for AskStore {
    fn default() -> Self {
        Self::new()
    }
}

impl AskStore {
    pub fn new() -> Self {
        Self {
            path: None,
            prompts: Mutex::new(BTreeMap::new()),
        }
    }

    pub fn open(state_dir: &Path) -> Result<Self> {
        Self::open_at(state_dir, Instant::now(), now_epoch_secs())
    }

    fn open_at(state_dir: &Path, now_inst: Instant, now_ep: i64) -> Result<Self> {
        crate::lane_runtime::ensure_private_dir(state_dir)?;
        let path = state_dir.join(ASKS_STATE_FILE);
        let mut prompts = BTreeMap::new();
        let mut pruned = false;
        let mut restored_pending = false;
        if path.exists() {
            match fs::read(&path)
                .ok()
                .and_then(|raw| serde_json::from_slice::<PersistedAskState>(&raw).ok())
            {
                Some(state) => {
                    for (key, p) in state.prompts {
                        if p.token.is_empty()
                            || p.token != key
                            || p.channel_id == 0
                            || p.expires_epoch <= now_ep
                        {
                            pruned = true;
                            continue;
                        }
                        let rem = (p.expires_epoch - now_ep).min((MAX_ASK_TIMEOUT_SECS + 60) as i64)
                            as u64;
                        if p.resolved.is_none() {
                            restored_pending = true;
                        }
                        prompts.insert(
                            key,
                            AskPrompt {
                                token: p.token,
                                actor: p.actor,
                                channel_id: p.channel_id,
                                message_id: p.message_id,
                                title: p.title,
                                body: p.body,
                                kind: p.kind,
                                locale: Locale::parse_tag(&p.locale),
                                timeout_secs: p.timeout_secs,
                                mention_owner: p.mention_owner,
                                expires_epoch: p.expires_epoch,
                                expires_at: now_inst + Duration::from_secs(rem),
                                resolved: p.resolved,
                            },
                        );
                    }
                }
                None => {
                    let _ = super::emit(json!({"asks_state_corrupt": true}));
                }
            }
        }
        let store = Self {
            path: Some(path),
            prompts: Mutex::new(prompts),
        };
        if pruned && let Ok(map) = store.prompts.lock() {
            store.persist_snapshot(&map, now_inst);
        }
        if restored_pending {
            super::cockpit::notify_cockpit_dirty();
        }
        Ok(store)
    }

    fn persist_snapshot(&self, prompts: &BTreeMap<String, AskPrompt>, now: Instant) {
        let Some(ref path) = self.path else {
            return;
        };
        let Some(parent) = path.parent() else {
            return;
        };
        if crate::lane_runtime::ensure_private_dir(parent).is_err() {
            return;
        }
        let now_ep = now_epoch_secs();
        let mut persisted = BTreeMap::new();
        for (k, p) in prompts {
            if p.expires_at <= now {
                continue;
            }
            let rem = p.expires_at.saturating_duration_since(now).as_secs() as i64;
            let expires_epoch = now_ep.saturating_add(rem);
            let locale = match p.locale {
                Locale::En => "en",
                Locale::ZhCn => "zh-CN",
            };
            persisted.insert(
                k.clone(),
                PersistedAskPrompt {
                    token: p.token.clone(),
                    actor: p.actor.clone(),
                    channel_id: p.channel_id,
                    message_id: p.message_id,
                    title: p.title.clone(),
                    body: p.body.clone(),
                    kind: p.kind.clone(),
                    locale: locale.to_owned(),
                    timeout_secs: p.timeout_secs,
                    mention_owner: p.mention_owner,
                    expires_epoch,
                    resolved: p.resolved.clone(),
                },
            );
        }
        let state = PersistedAskState {
            version: 1,
            prompts: persisted,
        };
        let Ok(bytes) = serde_json::to_vec_pretty(&state) else {
            return;
        };
        let tmp = parent.join(format!(".asks-{}.tmp", std::process::id()));
        let write_ok = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(&tmp)
            .and_then(|mut f| {
                f.write_all(&bytes)?;
                f.write_all(b"\n")?;
                f.sync_all()
            })
            .is_ok();
        if !write_ok || fs::rename(&tmp, path).is_err() {
            let _ = fs::remove_file(&tmp);
        }
    }

    fn gen_token() -> String {
        let mut buf = [0u8; 6];
        if SystemRandom::new().fill(&mut buf).is_err() {
            let t = now_epoch_secs() as u64;
            buf.copy_from_slice(&t.to_le_bytes()[..6]);
        }
        format!(
            "{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
            buf[0], buf[1], buf[2], buf[3], buf[4], buf[5]
        )
    }

    pub fn register(&self, mut prompt: AskPrompt, now: Instant) -> String {
        let token = Self::gen_token();
        prompt.token = token.clone();
        if let Ok(mut map) = self.prompts.lock() {
            map.retain(|_, p| p.expires_at > now);
            while map.len() >= MAX_ASK_SESSIONS {
                let oldest = map
                    .iter()
                    .min_by_key(|(_, p)| p.expires_at)
                    .map(|(k, _)| k.clone());
                match oldest {
                    Some(k) => {
                        map.remove(&k);
                    }
                    None => break,
                }
            }
            map.insert(token.clone(), prompt);
            self.persist_snapshot(&map, now);
        }
        super::cockpit::notify_cockpit_dirty();
        token
    }

    pub fn set_message_id(&self, token: &str, msg_id: u64) {
        if let Ok(mut map) = self.prompts.lock()
            && let Some(p) = map.get_mut(token)
        {
            p.message_id = Some(msg_id);
            self.persist_snapshot(&map, Instant::now());
        }
        super::cockpit::notify_cockpit_dirty();
    }

    pub fn list_pending(&self, now: Instant) -> Vec<PendingAskSummary> {
        let Ok(mut map) = self.prompts.lock() else {
            return Vec::new();
        };
        let before = map.len();
        map.retain(|_, p| p.expires_at > now);
        if map.len() != before {
            self.persist_snapshot(&map, now);
        }
        let now_ep = now_epoch_secs();
        let mut out: Vec<PendingAskSummary> = map
            .values()
            .filter(|p| p.resolved.is_none() && p.expires_at > now)
            .map(|p| {
                let danger = match &p.kind {
                    AskKind::Confirm { danger } | AskKind::Choice { danger, .. } => *danger,
                };
                let rem = p.expires_at.saturating_duration_since(now).as_secs() as i64;
                PendingAskSummary {
                    channel_id: p.channel_id,
                    message_id: p.message_id,
                    actor: p.actor.clone(),
                    title: p.title.clone(),
                    danger,
                    expires_epoch: now_ep.saturating_add(rem),
                }
            })
            .collect();
        out.sort_by_key(|a| (!a.danger, a.expires_epoch));
        out
    }

    pub fn resolve(
        &self,
        token: &str,
        value: &str,
        now: Instant,
    ) -> std::result::Result<(AskPrompt, AskResolution), AskResolveError> {
        let mut map = self.prompts.lock().map_err(|_| AskResolveError::NotFound)?;
        let Some(prompt) = map.get_mut(token) else {
            return Err(AskResolveError::NotFound);
        };
        if now >= prompt.expires_at {
            map.remove(token);
            self.persist_snapshot(&map, now);
            return Err(AskResolveError::Expired);
        }
        if let Some(ref prev) = prompt.resolved {
            return Err(AskResolveError::AlreadyResolved(prev.label.clone()));
        }
        let resolution = match &prompt.kind {
            AskKind::Confirm { .. } => match value {
                "approve" => AskResolution {
                    approved: Some(true),
                    option_index: None,
                    label: crate::i18n::approve_button_label(prompt.locale).to_owned(),
                },
                "reject" => AskResolution {
                    approved: Some(false),
                    option_index: None,
                    label: crate::i18n::reject_button_label(prompt.locale).to_owned(),
                },
                _ => return Err(AskResolveError::InvalidChoice),
            },
            AskKind::Choice { options, .. } => {
                let idx = value
                    .parse::<usize>()
                    .map_err(|_| AskResolveError::InvalidChoice)?;
                let label = options
                    .get(idx)
                    .cloned()
                    .ok_or(AskResolveError::InvalidChoice)?;
                AskResolution {
                    approved: None,
                    option_index: Some(idx),
                    label,
                }
            }
        };
        prompt.resolved = Some(resolution.clone());
        let cloned = prompt.clone();
        self.persist_snapshot(&map, now);
        drop(map);
        super::cockpit::mark_channel_seen(cloned.channel_id);
        super::cockpit::notify_cockpit_dirty();
        Ok((cloned, resolution))
    }

    pub fn has_pending_for_channel(&self, channel_id: u64, now: Instant) -> bool {
        let Ok(mut map) = self.prompts.lock() else {
            return false;
        };
        map.retain(|_, p| p.expires_at > now);
        map.values()
            .any(|p| p.channel_id == channel_id && p.resolved.is_none() && p.expires_at > now)
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.prompts.lock().map(|m| m.len()).unwrap_or(0)
    }

    #[cfg(test)]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

fn clip_label(s: &str, max_chars: usize) -> String {
    if s.chars().count() <= max_chars {
        s.to_owned()
    } else {
        let mut out: String = s.chars().take(max_chars.saturating_sub(1)).collect();
        out.push('…');
        out
    }
}

pub fn build_ask_v2_card(prompt: &AskPrompt, resolved: Option<&AskResolution>) -> Value {
    let color = if let Some(res) = resolved {
        if res.approved == Some(false) {
            COLOR_RED
        } else {
            COLOR_GREEN
        }
    } else {
        match prompt.kind {
            AskKind::Confirm { danger: true } | AskKind::Choice { danger: true, .. } => COLOR_RED,
            AskKind::Confirm { danger: false } => COLOR_AMBER,
            AskKind::Choice { danger: false, .. } => COLOR_BLUE,
        }
    };

    let disabled = resolved.is_some();
    let row = match &prompt.kind {
        AskKind::Confirm { .. } => json!({
            "type": 1,
            "components": [
                {
                    "type": 2,
                    "style": 3,
                    "label": crate::i18n::approve_button_label(prompt.locale),
                    "custom_id": format!("bb:ask:{}:approve", prompt.token),
                    "disabled": disabled
                },
                {
                    "type": 2,
                    "style": 4,
                    "label": crate::i18n::reject_button_label(prompt.locale),
                    "custom_id": format!("bb:ask:{}:reject", prompt.token),
                    "disabled": disabled
                }
            ]
        }),
        AskKind::Choice { options, .. } if options.len() <= 5 => {
            let btns: Vec<Value> = options
                .iter()
                .enumerate()
                .map(|(i, opt)| {
                    let chosen = resolved.and_then(|r| r.option_index) == Some(i);
                    json!({
                        "type": 2,
                        "style": if chosen { 1 } else { 2 },
                        "label": clip_label(opt, 80),
                        "custom_id": format!("bb:ask:{}:opt:{i}", prompt.token),
                        "disabled": disabled
                    })
                })
                .collect();
            json!({
                "type": 1,
                "components": btns
            })
        }
        AskKind::Choice { options, .. } => {
            let opts: Vec<Value> = options
                .iter()
                .take(25)
                .enumerate()
                .map(|(i, opt)| {
                    let chosen = resolved.and_then(|r| r.option_index) == Some(i);
                    json!({
                        "label": clip_label(opt, 100),
                        "value": i.to_string(),
                        "default": chosen
                    })
                })
                .collect();
            json!({
                "type": 1,
                "components": [{
                    "type": 3,
                    "custom_id": format!("bb:ask:{}:sel", prompt.token),
                    "placeholder": crate::i18n::ask_select_placeholder(prompt.locale),
                    "disabled": disabled,
                    "options": opts
                }]
            })
        }
    };

    let footer = if let Some(res) = resolved {
        match (prompt.locale, res.approved) {
            (Locale::En, Some(true)) => "✅ Approved by owner".to_owned(),
            (Locale::En, Some(false)) => "❌ Rejected by owner".to_owned(),
            (Locale::En, None) => format!("✅ Selected: {}", res.label),
            (Locale::ZhCn, Some(true)) => "✅ 主人已批准".to_owned(),
            (Locale::ZhCn, Some(false)) => "❌ 主人已拒绝".to_owned(),
            (Locale::ZhCn, None) => format!("✅ 主人已选择：{}", res.label),
        }
    } else {
        let mins = prompt.timeout_secs.div_ceil(60).max(1);
        match prompt.locale {
            Locale::En => format!("Owner only · Expires in {mins}m"),
            Locale::ZhCn => format!("仅主人可操作 · {mins} 分钟内有效"),
        }
    };

    let title = crate::live_trace::shorten_long_paths_in_text(&prompt.title);
    let body = crate::live_trace::shorten_long_paths_in_text(prompt.body.as_deref().unwrap_or(""));
    let body_trimmed = body.trim();
    let line_count = body_trimmed.lines().count();
    let is_long_body = body_trimmed.chars().count() > 280 || line_count > 5;
    let mut card = if is_long_body {
        let preview_src = body_trimmed
            .split_once("\n\n")
            .map(|(first, _)| first)
            .unwrap_or_else(|| body_trimmed);
        let preview_lines: Vec<&str> = preview_src.lines().take(3).collect();
        let preview_joined = preview_lines.join("\n");
        let preview = if preview_joined.chars().count() > 220 {
            let mut s: String = preview_joined.chars().take(219).collect();
            s.push('…');
            s
        } else {
            preview_joined
        };
        let label = match prompt.locale {
            Locale::En => format!("📄 View full details ({line_count} lines)"),
            Locale::ZhCn => format!("📄 查看完整详情（共 {line_count} 行）"),
        };
        let extra = components_v2::collapsible(vec![components_v2::CollapsibleItem {
            label,
            description: Some(
                prompt
                    .locale
                    .pick("Tap to expand · 0-Token", "点击展开 · 0-Token 本地切换")
                    .to_owned(),
            ),
            expanded: false,
            components: vec![components_v2::text_display(body_trimmed.to_owned())],
        }])
        .into_iter()
        .collect();
        components_v2::card_container_v2(
            color,
            None,
            &title,
            &preview,
            None,
            extra,
            Some(&footer),
            &[row],
        )
    } else {
        components_v2::card_container(color, None, &title, &body, Some(&footer), &[row])
    };
    if resolved.is_none()
        && let Some(uid) = prompt.mention_owner
        && let Some(arr) = card.as_array_mut()
    {
        arr.push(components_v2::text_display(
            crate::lane_runtime::owner_subtext_mention(uid),
        ));
    }
    card
}

pub fn format_ask_wakeup_prompt(prompt: &AskPrompt, res: &AskResolution) -> String {
    match res.approved {
        Some(true) => format!(
            "[OWNER_APPROVAL | ask={} | decision=approved]\n（提示：以下为主人在 Discord 亲手点击按钮确认的授权结果。）\n\n标题：{}\n决定：{}",
            prompt.token, prompt.title, res.label
        ),
        Some(false) => format!(
            "[OWNER_APPROVAL | ask={} | decision=rejected]\n（提示：主人已在 Discord 点击拒绝，请停止对应高风险动作。）\n\n标题：{}\n决定：{}",
            prompt.token, prompt.title, res.label
        ),
        None => format!(
            "[OWNER_CHOICE | ask={} | option={}]\n（提示：以下为主人在 Discord 亲手点击选择的方案。）\n\n标题：{}\n选择：{}",
            prompt.token,
            res.option_index.unwrap_or(0),
            prompt.title,
            res.label
        ),
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn handle_ask(
    ctx: &Arc<DesktopIpcContext>,
    actor: &str,
    title: &str,
    body_opt: Option<&str>,
    channel_arg: Option<&str>,
    options: &[String],
    confirm: bool,
    danger: bool,
    timeout_secs_opt: Option<u64>,
) -> Value {
    let res: Result<Value> = (|| {
        let actor = actor.trim();
        let title = title.trim();
        if actor.is_empty() {
            return Err("missing_actor");
        }
        if title.is_empty() || title.chars().count() > 160 {
            return Err("ask_title_invalid");
        }
        if confirm && !options.is_empty() {
            return Err("ask_mode_conflict");
        }
        let kind = if confirm {
            AskKind::Confirm { danger }
        } else if (2..=25).contains(&options.len()) {
            let cleaned: Vec<String> = options
                .iter()
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty())
                .collect();
            if cleaned.len() != options.len() {
                return Err("ask_option_invalid");
            }
            AskKind::Choice {
                options: cleaned,
                danger,
            }
        } else {
            return Err("ask_options_range");
        };
        let timeout_secs = timeout_secs_opt.unwrap_or(DEFAULT_ASK_TIMEOUT_SECS);
        if !(MIN_ASK_TIMEOUT_SECS..=MAX_ASK_TIMEOUT_SECS).contains(&timeout_secs) {
            return Err("ask_timeout_invalid");
        }

        let (api, target_ch, scope_route, mention_owner) =
            if let Some(clone) = ctx.clones.get(actor) {
                let api = ctx
                    .clients
                    .get(&clone.owner_bot)
                    .ok_or("clone_owner_offline")?;
                let owner_solo = ctx
                    .daemon
                    .routes
                    .iter()
                    .find(|r| {
                        r.spec.mode.is_live()
                            && r.bot.actor_key == clone.owner_bot
                            && matches!(r.spec.surface, RouteSurfaceSpec::PrivateSolo)
                    })
                    .ok_or("scope")?;
                let tid = Id::new(clone.thread_id).ok_or("clone_thread_invalid")?;
                (api, tid, owner_solo, Some(ctx.daemon.config.owner.get()))
            } else {
                let api = ctx.clients.get(actor).ok_or("ask_actor_unknown")?;
                let route = resolve_desktop_target_route(
                    &ctx.daemon,
                    actor,
                    channel_arg.or(Some("solo")),
                    None,
                )?;
                (
                    api,
                    route.spec.channel,
                    route,
                    Some(ctx.daemon.config.owner.get()),
                )
            };
        if !super::check::check_route_scope(&ctx.daemon, api, scope_route) {
            return Err("scope");
        }

        let body = body_opt
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let prompt = AskPrompt::new(
            String::new(),
            actor.to_owned(),
            target_ch.get(),
            title.to_owned(),
            body,
            kind,
            ctx.daemon.default_locale,
            timeout_secs,
            Instant::now(),
        )
        .with_mention_owner(mention_owner);
        let token = ctx.ask_store.register(prompt.clone(), Instant::now());
        let mut stored_prompt = prompt;
        stored_prompt.token = token.clone();
        let card = build_ask_v2_card(&stored_prompt, None);
        let msg_id = if let Some(uid) = stored_prompt.mention_owner.and_then(Id::new) {
            api.send_standalone_v2_with_mentions(target_ch, &card, false, &[uid])
        } else {
            api.send_standalone_v2(target_ch, &card, false)
        }
        .ok_or("discord_send_failed")?;
        ctx.ask_store.set_message_id(&token, msg_id.get());
        Ok(json!({
            "ok": true,
            "ask_id": token,
            "actor": actor,
            "channel": target_ch,
            "message_id": msg_id,
            "mode": if confirm { "confirm" } else { "choice" },
            "danger": danger,
            "expires_in_secs": timeout_secs,
        }))
    })();
    res.unwrap_or_else(|e| json!({"ok": false, "error": e}))
}

fn wake_actor_with_ask_decision(
    ctx: &Arc<DesktopIpcContext>,
    prompt: &AskPrompt,
    res: &AskResolution,
) {
    let text = format_ask_wakeup_prompt(prompt, res);
    let actor = prompt.actor.clone();
    let msg_id = super::peer_bus::next_local_msg_id();
    let owner_id = ctx.daemon.config.owner.get();
    let now_epoch = now_epoch_secs();

    if let Some(clone) = ctx.clones.get(&actor) {
        if let Some(ref desktop_actor) = clone.desktop_actor {
            if let Some(hub) = ctx.hub.as_ref()
                && let Some(api) = ctx.clients.get(&clone.owner_bot).cloned()
            {
                let (_, tp, ws) = super::clone::resolve_clone_desktop_meta(&ctx.daemon, &clone)
                    .unwrap_or((std::path::PathBuf::new(), None, Some(clone.cwd.clone())));
                let item = DesktopQueueItem {
                    seq: 0,
                    bot: desktop_actor.clone(),
                    lane_key: clone.clone_id.clone(),
                    guild: ctx.daemon.config.guild.get(),
                    channel: clone.thread_id,
                    channel_alias: Some(clone.clone_id.clone()),
                    msg_id,
                    reference_id: None,
                    sender_id: owner_id,
                    sender_is_bot: false,
                    sender_actor: Some("owner-ask".to_owned()),
                    sender_label: "Owner".to_owned(),
                    content: text.clone(),
                    prompt: text,
                    is_collab: false,
                    deliver_to_home: false,
                    one_way_wakeup: true,
                    hop: 0,
                    effective_max_hops: 0,
                    chain_root: msg_id,
                    trace_channel: clone.thread_id,
                    trace_card_id: None,
                    offline_notified: true,
                    received_epoch: now_epoch,
                };
                let _ = hub.enqueue_local_notify_traced(
                    item,
                    api,
                    tp,
                    ws.or_else(|| Some(clone.cwd.clone())),
                    None,
                );
            }
        } else if let Some(api) = ctx.clients.get(&clone.owner_bot).cloned() {
            let ctx_bg = Arc::clone(ctx);
            let _ = thread::Builder::new()
                .name(format!("ask-wake-clone-{actor}"))
                .spawn(move || {
                    let _ = super::clone::execute_clone_turn(
                        &ctx_bg.daemon,
                        &ctx_bg.clones,
                        &api,
                        &ctx_bg.conv_locks,
                        &ctx_bg.overrides,
                        &ctx_bg.model_catalog,
                        &ctx_bg.session_pool,
                        &ctx_bg.live,
                        &actor,
                        msg_id,
                        &text,
                        None,
                        super::clone::CloneTurnNotifyMode::OwnerInteractive,
                    );
                });
        }
        return;
    }

    if let Some(lp) = ctx.daemon.local_peers.get(&actor)
        && lp.enabled
        && let Some(hub) = ctx.hub.as_ref()
    {
        let item = DesktopQueueItem {
            seq: 0,
            bot: actor,
            lane_key: format!("local-{}", prompt.actor),
            guild: 0,
            channel: 0,
            channel_alias: Some("local_peer".to_owned()),
            msg_id,
            reference_id: None,
            sender_id: owner_id,
            sender_is_bot: false,
            sender_actor: Some("owner-ask".to_owned()),
            sender_label: "Owner".to_owned(),
            content: text.clone(),
            prompt: text,
            is_collab: false,
            deliver_to_home: false,
            one_way_wakeup: true,
            hop: 0,
            effective_max_hops: 0,
            chain_root: msg_id,
            trace_channel: 0,
            trace_card_id: None,
            offline_notified: true,
            received_epoch: now_epoch,
        };
        let _ = hub.enqueue_local_notify(item);
        return;
    }

    let Ok(route) = resolve_desktop_target_route(&ctx.daemon, &actor, Some("solo"), None) else {
        return;
    };
    match &route.spec.runtime {
        DaemonRuntimeSpec::DesktopPull {
            transcript_path,
            workspace_root,
            ..
        } => {
            if let Some(hub) = ctx.hub.as_ref()
                && let Some(api) = ctx.clients.get(&actor).cloned()
            {
                let item = DesktopQueueItem {
                    seq: 0,
                    bot: actor,
                    lane_key: route.spec.lane_key.clone(),
                    guild: ctx.daemon.config.guild.get(),
                    channel: route.spec.channel.get(),
                    channel_alias: Some("solo".to_owned()),
                    msg_id,
                    reference_id: None,
                    sender_id: owner_id,
                    sender_is_bot: false,
                    sender_actor: Some("owner-ask".to_owned()),
                    sender_label: "Owner".to_owned(),
                    content: text.clone(),
                    prompt: text,
                    is_collab: false,
                    deliver_to_home: false,
                    one_way_wakeup: true,
                    hop: 0,
                    effective_max_hops: 0,
                    chain_root: msg_id,
                    trace_channel: route.spec.channel.get(),
                    trace_card_id: None,
                    offline_notified: true,
                    received_epoch: now_epoch,
                };
                let _ = hub.enqueue_local_notify_traced(
                    item,
                    api,
                    transcript_path.clone(),
                    workspace_root.clone(),
                    None,
                );
            }
        }
        DaemonRuntimeSpec::Agy { .. } | DaemonRuntimeSpec::Codex { .. } => {
            if let Some(lane_ctx) = ctx.lane_contexts.get(&route.spec.lane_key).cloned() {
                let tel = Arc::clone(&ctx.telemetry);
                let queued_guard = tel.enter_queued(&route.spec.lane_key);
                let _ = thread::Builder::new()
                    .name(format!("ask-wake-{actor}"))
                    .spawn(move || {
                        let lk = lane_ctx.route.spec.lane_key.clone();
                        let r = super::turn::execute_local_notify_agy(
                            &lane_ctx,
                            &tel,
                            Some(queued_guard),
                            msg_id,
                            "owner-ask",
                            &text,
                            false,
                        );
                        tel.record_turn_result(&lk, r.is_ok());
                    });
            }
        }
    }
}

pub(crate) fn handle_ask_interaction(
    ctx: &Arc<DesktopIpcContext>,
    api: &Arc<DiscordPreview>,
    parsed: &ParsedButtonInteraction,
    token: &str,
    value: &str,
    locale: Locale,
) {
    match ctx.ask_store.resolve(token, value, Instant::now()) {
        Ok((prompt, res)) => {
            let updated_v2 = build_ask_v2_card(&prompt, Some(&res));
            let _ = api.respond_interaction_update_v2(
                &parsed.interaction_id,
                &parsed.token,
                0,
                &updated_v2,
            );
            wake_actor_with_ask_decision(ctx, &prompt, &res);
            let _ = super::emit(json!({
                "ask_resolved": token,
                "actor": prompt.actor,
                "approved": res.approved,
                "option_index": res.option_index,
            }));
        }
        Err(AskResolveError::AlreadyResolved(prev)) => {
            let msg = crate::i18n::ask_already_resolved_notice(locale, &prev);
            let card = components_v2::status_notice_card(
                COLOR_AMBER,
                locale.pick("ℹ️ Already Resolved", "ℹ️ 已处理"),
                &msg,
                locale.pick("0-Token · Only visible to you", "0-Token · 仅自己可见"),
            );
            let _ =
                api.respond_interaction_ephemeral_v2(&parsed.interaction_id, &parsed.token, &card);
        }
        Err(
            AskResolveError::Expired | AskResolveError::NotFound | AskResolveError::InvalidChoice,
        ) => {
            let card = components_v2::status_notice_card(
                COLOR_AMBER,
                locale.pick("⏳ Expired", "⏳ 已失效"),
                crate::i18n::ask_expired_notice(locale),
                locale.pick("0-Token · Only visible to you", "0-Token · 仅自己可见"),
            );
            let _ =
                api.respond_interaction_ephemeral_v2(&parsed.interaction_id, &parsed.token, &card);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ask_store_renders_buttons_select_danger_prevents_replay_and_expires() {
        let store = AskStore::new();
        let t0 = Instant::now();

        // 1. Confirm + danger => red card + Approve/Reject buttons, one-shot anti-replay.
        let tok_c = store.register(
            AskPrompt::new(
                String::new(),
                "lead-main".to_owned(),
                100,
                "Deploy prod?".to_owned(),
                Some("Release v2.3".to_owned()),
                AskKind::Confirm { danger: true },
                Locale::En,
                60,
                t0,
            ),
            t0,
        );
        let p_c = store.prompts.lock().unwrap().get(&tok_c).cloned().unwrap();
        let card_c = build_ask_v2_card(&p_c, None);
        assert_eq!(card_c[0]["accent_color"], COLOR_RED);
        let row_c = card_c[0]["components"][3]["components"].as_array().unwrap();
        assert_eq!(row_c.len(), 2);
        assert_eq!(row_c[0]["label"], "✅ Approve");
        assert_eq!(row_c[1]["label"], "❌ Reject");

        let (_, res) = store
            .resolve(&tok_c, "approve", t0 + Duration::from_secs(5))
            .unwrap();
        assert_eq!(res.approved, Some(true));
        let done_card = build_ask_v2_card(&p_c, Some(&res));
        assert_eq!(done_card[0]["accent_color"], COLOR_GREEN);
        assert_eq!(
            done_card[0]["components"][3]["components"][0]["disabled"],
            true
        );
        // Replay rejected!
        assert!(matches!(
            store.resolve(&tok_c, "reject", t0 + Duration::from_secs(6)),
            Err(AskResolveError::AlreadyResolved(_))
        ));

        // 2. 3 options => buttons; 6 options => StringSelect.
        let tok_3 = store.register(
            AskPrompt::new(
                String::new(),
                "lead-main".to_owned(),
                100,
                "Pick plan".to_owned(),
                None,
                AskKind::Choice {
                    options: vec!["A".to_owned(), "B".to_owned(), "C".to_owned()],
                    danger: false,
                },
                Locale::ZhCn,
                60,
                t0,
            ),
            t0,
        );
        let p_3 = store.prompts.lock().unwrap().get(&tok_3).cloned().unwrap();
        let card_3 = build_ask_v2_card(&p_3, None);
        assert_eq!(card_3[0]["components"][3]["components"][0]["type"], 2);
        assert_eq!(
            card_3[0]["components"][3]["components"]
                .as_array()
                .unwrap()
                .len(),
            3
        );

        let tok_6 = store.register(
            AskPrompt::new(
                String::new(),
                "lead-main".to_owned(),
                100,
                "Pick many".to_owned(),
                None,
                AskKind::Choice {
                    options: (1..=6).map(|i| format!("Opt {i}")).collect(),
                    danger: false,
                },
                Locale::En,
                60,
                t0,
            ),
            t0,
        );
        let p_6 = store.prompts.lock().unwrap().get(&tok_6).cloned().unwrap();
        let card_6 = build_ask_v2_card(&p_6, None);
        assert_eq!(card_6[0]["components"][3]["components"][0]["type"], 3);
        assert_eq!(
            card_6[0]["components"][3]["components"][0]["options"]
                .as_array()
                .unwrap()
                .len(),
            6
        );

        // 3. TTL expiration fails cleanly.
        assert_eq!(
            store
                .resolve(&tok_6, "0", t0 + Duration::from_secs(61))
                .unwrap_err(),
            AskResolveError::Expired
        );
        assert!(store.is_empty() || store.prompts.lock().unwrap().get(&tok_6).is_none());

        // 4. mention_owner renders bottom `-# <@owner>` subtext when unresolved and omits when resolved.
        let tok_m = store.register(
            AskPrompt::new(
                String::new(),
                "clone-audit".to_owned(),
                7777,
                "Approve migration?".to_owned(),
                Some("Runs schema alter".to_owned()),
                AskKind::Confirm { danger: true },
                Locale::ZhCn,
                60,
                t0,
            )
            .with_mention_owner(Some(4242)),
            t0,
        );
        let p_m = store.prompts.lock().unwrap().get(&tok_m).cloned().unwrap();
        let open_m = build_ask_v2_card(&p_m, None);
        assert_eq!(open_m.as_array().unwrap().len(), 2);
        assert_eq!(open_m[0]["type"], 17);
        assert_eq!(open_m[1]["type"], 10);
        assert_eq!(open_m[1]["content"].as_str().unwrap(), "-# <@4242>");

        let (_, res_m) = store
            .resolve(&tok_m, "approve", t0 + Duration::from_secs(2))
            .unwrap();
        let done_m = build_ask_v2_card(&p_m, Some(&res_m));
        assert_eq!(done_m.as_array().unwrap().len(), 1);
        assert_eq!(done_m[0]["type"], 17);

        // 5. Long absolute paths shorten cleanly while preserving https:// URLs.
        let tok_p = store.register(
            AskPrompt::new(
                String::new(),
                "clone-audit".to_owned(),
                7777,
                "Approve /Users/alice/Repositories/org/subproj/src/daemon/slash_exec.rs?".to_owned(),
                Some("Inspect /Users/alice/Repositories/org/subproj/src/daemon/slash_exec.rs and https://example.com/a/b/c/d/very/long/page".to_owned()),
                AskKind::Confirm { danger: false },
                Locale::En,
                60,
                t0,
            ),
            t0,
        );
        let p_p = store.prompts.lock().unwrap().get(&tok_p).cloned().unwrap();
        let card_p = build_ask_v2_card(&p_p, None);
        let rendered = card_p[0]["components"][0]["content"].as_str().unwrap();
        assert!(
            rendered.contains("~/…/daemon/slash_exec.rs"),
            "got: {rendered}"
        );
        assert!(!rendered.contains("/Users/alice/"));
        assert!(rendered.contains("https://example.com/a/b/c/d/very/long/page"));

        // 6. Long body keeps summary preview outside and puts full text in default-collapsed Collapsible (24).
        let long_body = (1..=8)
            .map(|i| {
                format!("Line {i}: checking deployment safety constraint and verification output.")
            })
            .collect::<Vec<_>>()
            .join("\n");
        let tok_l = store.register(
            AskPrompt::new(
                String::new(),
                "demo".to_owned(),
                100,
                "Approve production rollout?".to_owned(),
                Some(long_body.clone()),
                AskKind::Confirm { danger: true },
                Locale::En,
                60,
                t0,
            ),
            t0,
        );
        let p_l = store.prompts.lock().unwrap().get(&tok_l).cloned().unwrap();
        let card_l = build_ask_v2_card(&p_l, None);
        let inner = card_l[0]["components"].as_array().unwrap();
        let coll = inner
            .iter()
            .find(|c| c["type"] == 24)
            .expect("expected collapsible");
        assert_eq!(coll["items"][0]["expanded"], false);
        assert!(
            coll["items"][0]["components"][0]["content"]
                .as_str()
                .unwrap()
                .contains("Line 8:")
        );
        assert!(
            inner.iter().any(|c| c["type"] == 1),
            "approve/reject ActionRow must stay outside collapsible"
        );
        assert!(components_v2::count_v2_components(&card_l) <= components_v2::MAX_V2_COMPONENTS);
    }

    #[test]
    fn ask_store_persists_0600_recovers_unexpired_prunes_expired_and_preserves_antireplay() {
        use std::os::unix::fs::PermissionsExt;

        let dir = std::env::temp_dir().join(format!(
            "batonbird-asks-persist-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        let t0 = Instant::now();
        let store = AskStore::open(&dir).unwrap();
        let tok_pending = store.register(
            AskPrompt::new(
                String::new(),
                "ops".to_owned(),
                100,
                "Deploy?".to_owned(),
                Some("Roll out patch".to_owned()),
                AskKind::Confirm { danger: true },
                Locale::ZhCn,
                300,
                t0,
            ),
            t0,
        );
        store.set_message_id(&tok_pending, 777);

        let tok_resolved = store.register(
            AskPrompt::new(
                String::new(),
                "ops".to_owned(),
                100,
                "Pick option".to_owned(),
                None,
                AskKind::Choice {
                    options: vec!["A".to_owned(), "B".to_owned()],
                    danger: false,
                },
                Locale::En,
                300,
                t0,
            ),
            t0,
        );
        store.resolve(&tok_resolved, "1", t0).unwrap();

        let tok_short = store.register(
            AskPrompt::new(
                String::new(),
                "ops".to_owned(),
                100,
                "Short?".to_owned(),
                None,
                AskKind::Confirm { danger: false },
                Locale::En,
                15,
                t0,
            ),
            t0,
        );

        let asks_path = dir.join(ASKS_STATE_FILE);
        assert!(asks_path.exists());
        let mode = fs::metadata(&asks_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);

        // Simulate restart 60s later: short prompt expired & pruned; pending + resolved survive.
        let now_ep = now_epoch_secs();
        let reopened = AskStore::open_at(&dir, t0 + Duration::from_secs(60), now_ep + 60).unwrap();
        let pending = reopened.list_pending(t0 + Duration::from_secs(60));
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].title, "Deploy?");
        assert_eq!(pending[0].message_id, Some(777));
        assert!(pending[0].danger);

        // Expired prompt is gone.
        assert_eq!(
            reopened
                .resolve(&tok_short, "approve", t0 + Duration::from_secs(60))
                .unwrap_err(),
            AskResolveError::NotFound
        );
        // Previously resolved prompt keeps anti-replay across restart.
        assert_eq!(
            reopened
                .resolve(&tok_resolved, "0", t0 + Duration::from_secs(60))
                .unwrap_err(),
            AskResolveError::AlreadyResolved("B".to_owned())
        );
        // Pending prompt can still be approved once after restart.
        let (p, res) = reopened
            .resolve(&tok_pending, "approve", t0 + Duration::from_secs(61))
            .unwrap();
        assert_eq!(p.locale, Locale::ZhCn);
        assert_eq!(res.approved, Some(true));
        assert_eq!(reopened.len(), 2);

        // Pruned file no longer contains expired short token.
        let raw = fs::read_to_string(&asks_path).unwrap();
        assert!(!raw.contains(&tok_short));

        // Corrupt asks.json fails closed without panicking startup.
        fs::write(&asks_path, b"{broken json").unwrap();
        let corrupt = AskStore::open(&dir).unwrap();
        assert!(corrupt.is_empty());

        let _ = fs::remove_dir_all(&dir);
    }
}

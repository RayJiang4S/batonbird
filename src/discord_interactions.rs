//! Discord component builders and `INTERACTION_CREATE` (`type=3` button/select
//! and `type=5` modal submit) parsers for BatonBird's `bb:*` custom IDs.
use serde_json::{Value, json};
use std::{collections::BTreeMap, num::NonZeroU64 as Id};

/// Discord ActionRow with a single red stop button for headless running trace cards.
pub fn build_stop_button_components(lane_key: &str, msg_id: u64) -> Value {
    build_stop_button_components_in(lane_key, msg_id, crate::i18n::process_locale())
}

pub fn build_stop_button_components_in(
    lane_key: &str,
    msg_id: u64,
    locale: crate::i18n::Locale,
) -> Value {
    json!([{
        "type": 1,
        "components": [{
            "type": 2,
            "style": 4,
            "label": crate::i18n::stop_button_label(locale),
            "custom_id": format!("bb:stop:{lane_key}:{msg_id}")
        }]
    }])
}

/// Discord ActionRow with resume & close buttons for collab escalation cards.
pub fn build_collab_escalation_components(chain_root: u64, disabled: bool) -> Value {
    build_collab_escalation_components_in(chain_root, disabled, crate::i18n::Locale::ZhCn)
}

pub fn build_collab_escalation_components_in(
    chain_root: u64,
    disabled: bool,
    locale: crate::i18n::Locale,
) -> Value {
    json!([{
        "type": 1,
        "components": [
            {
                "type": 2,
                "style": 3,
                "label": crate::i18n::resume_button_label(locale),
                "custom_id": format!("bb:collab_resume:{chain_root}"),
                "disabled": disabled
            },
            {
                "type": 2,
                "style": 4,
                "label": crate::i18n::close_button_label(locale),
                "custom_id": format!("bb:collab_close:{chain_root}"),
                "disabled": disabled
            }
        ]
    }])
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ButtonAction {
    StopTurn {
        lane_key: String,
        msg_id: u64,
    },
    CollabResume {
        chain_root: u64,
    },
    CollabClose {
        chain_root: u64,
    },
    QuotaView {
        view: String,
    },
    QuotaRefresh {
        view: String,
    },
    ModelSelect {
        lane_key: String,
        value: String,
    },
    ModelEngine {
        lane_key: String,
        engine: String,
    },
    ModelEngineConfirm {
        lane_key: String,
        engine: String,
    },
    ModelEngineCancel {
        lane_key: String,
    },
    ModelEffort {
        lane_key: String,
        effort: String,
    },
    ModelReset {
        lane_key: String,
    },
    ModelFastToggle {
        lane_key: String,
    },
    LaneCompact {
        lane_key: String,
    },
    LaneRotate {
        lane_key: String,
    },
    JobsNode {
        view: String,
        subfilter: String,
        node: String,
        owner: String,
    },
    JobsOwner {
        view: String,
        subfilter: String,
        node: String,
        owner: String,
    },
    JobsView {
        view: String,
        node: String,
        owner: String,
    },
    JobsSubfilter {
        view: String,
        subfilter: String,
        node: String,
        owner: String,
    },
    JobsRefresh {
        view: String,
        subfilter: String,
        node: String,
        owner: String,
    },
    JobsDispatch {
        view: String,
        subfilter: String,
        node: String,
        owner: String,
        target_node: Option<String>,
        job_id: String,
    },
    PageTurn {
        namespace: String,
        token: String,
        page: usize,
    },
    CockpitRefresh,
    CockpitClearRecent,
    CockpitBrowseClones {
        owner_bot: String,
    },
    CockpitNodeDetail {
        node_id: String,
    },
    CloneArchive {
        clone_id: String,
    },
    OpenCloneModal {
        owner_bot: String,
    },
    AskAnswer {
        token: String,
        value: String,
    },
    ResumeInterrupted {
        lane_key: String,
        msg_id: u64,
    },
    SttToggle {
        token: String,
        expand: bool,
    },
}

fn valid_page_token(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 32
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

fn valid_lane_key(s: &str) -> bool {
    !s.is_empty() && s.len() <= 80 && !s.chars().any(char::is_control)
}

fn valid_owner_actor_key(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 80
        && !s.contains("..")
        && s.bytes().all(|b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'_' | b'.')
        })
}

fn valid_cockpit_browse_target(s: &str) -> bool {
    if s.len() > 100 {
        return false;
    }
    if let Some((node_id, actor)) = s.split_once(':') {
        valid_owner_actor_key(node_id) && valid_owner_actor_key(actor)
    } else {
        valid_owner_actor_key(s)
    }
}

fn valid_quota_view(s: &str) -> bool {
    matches!(s, "overview" | "agy" | "codex" | "grok")
}

fn valid_jobs_view(s: &str) -> bool {
    matches!(s, "overview" | "cadence" | "recent" | "tier" | "issues")
}

fn valid_jobs_subfilter(s: &str) -> bool {
    matches!(
        s,
        "all"
            | "rt"
            | "day"
            | "wk"
            | "mo"
            | "today"
            | "3d"
            | "7d"
            | "old"
            | "t0"
            | "t1"
            | "t2"
            | "other"
    )
}

fn valid_jobs_node(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 32
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

fn valid_jobs_owner(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 40
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

fn valid_job_id(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 100
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParsedButtonInteraction {
    pub interaction_id: String,
    pub application_id: String,
    pub token: String,
    pub guild_id: u64,
    pub channel_id: u64,
    pub message_id: u64,
    pub user_id: u64,
    pub is_owner: bool,
    pub locale: Option<String>,
    pub guild_locale: Option<String>,
    pub message_flags: u64,
    pub original_content: String,
    pub action: ButtonAction,
}

/// Parse a Discord `INTERACTION_CREATE` (`type=3`, button `component_type=2`,
/// string-select `component_type=3`, or menu action item `component_type=26`)
/// frame matching our `bb:*` custom IDs.
pub fn parse_button_interaction(
    frame: &Value,
    expected_guild: Id,
    expected_owner: Id,
) -> Option<ParsedButtonInteraction> {
    if frame["t"] != "INTERACTION_CREATE" {
        return None;
    }
    let d = &frame["d"];
    let comp_type = d["data"]["component_type"].as_u64()?;
    if d["type"].as_u64() != Some(3) || !matches!(comp_type, 2 | 3 | 26) {
        return None;
    }
    let guild_id = d["guild_id"].as_str()?.parse::<u64>().ok()?;
    if guild_id != expected_guild.get() {
        return None;
    }
    let channel_id = d["channel_id"].as_str()?.parse::<u64>().ok()?;
    let message_id = d["message"]["id"].as_str()?.parse::<u64>().ok()?;
    let interaction_id = d["id"].as_str()?.to_owned();
    let application_id = d["application_id"].as_str().unwrap_or("").to_owned();
    let token = d["token"].as_str()?.to_owned();
    let user = d.pointer("/member/user").or_else(|| d.get("user"))?;
    if user["bot"] == true {
        return None;
    }
    let user_id = user["id"].as_str()?.parse::<u64>().ok()?;
    let custom_id = d["data"]["custom_id"].as_str()?;
    let action = if comp_type == 3 {
        let value = d["data"]["values"]
            .as_array()
            .and_then(|arr| arr.first())
            .and_then(Value::as_str)
            .filter(|v| !v.is_empty() && v.len() <= 100 && !v.chars().any(char::is_control))?;
        if let Some(lane) = custom_id.strip_prefix("bb:model_sel:") {
            if !valid_lane_key(lane) {
                return None;
            }
            ButtonAction::ModelSelect {
                lane_key: lane.to_owned(),
                value: value.to_owned(),
            }
        } else if let Some(rest) = custom_id.strip_prefix("bb:ask:") {
            let tok = rest.strip_suffix(":sel")?;
            if !valid_page_token(tok)
                || value.len() > 4
                || !value.bytes().all(|b| b.is_ascii_digit())
            {
                return None;
            }
            ButtonAction::AskAnswer {
                token: tok.to_owned(),
                value: value.to_owned(),
            }
        } else if let Some(rest) = custom_id.strip_prefix("bb:jobs_node:") {
            let mut parts = rest.splitn(3, ':');
            let view = parts.next()?;
            let sub = parts.next()?;
            let owner = parts.next()?;
            if !valid_jobs_view(view)
                || !valid_jobs_subfilter(sub)
                || !valid_jobs_owner(owner)
                || !valid_jobs_node(value)
            {
                return None;
            }
            ButtonAction::JobsNode {
                view: view.to_owned(),
                subfilter: sub.to_owned(),
                node: value.to_owned(),
                owner: owner.to_owned(),
            }
        } else if let Some(rest) = custom_id.strip_prefix("bb:jobs_dispatch:") {
            let parts: Vec<&str> = rest.split(':').collect();
            let (view, sub, node, owner) = match parts.as_slice() {
                [v, o] => (*v, "all", "all", *o),
                [v, s, n, o] => (*v, *s, *n, *o),
                _ => return None,
            };
            if !valid_jobs_view(view)
                || !valid_jobs_subfilter(sub)
                || !valid_jobs_node(node)
                || !valid_jobs_owner(owner)
            {
                return None;
            }
            let (target_node, job_id) = if let Some((tn, jid)) = value.split_once(':') {
                if !valid_jobs_node(tn) || !valid_job_id(jid) {
                    return None;
                }
                (Some(tn.to_owned()), jid.to_owned())
            } else {
                if !valid_job_id(value) {
                    return None;
                }
                (None, value.to_owned())
            };
            ButtonAction::JobsDispatch {
                view: view.to_owned(),
                subfilter: sub.to_owned(),
                node: node.to_owned(),
                owner: owner.to_owned(),
                target_node,
                job_id,
            }
        } else if custom_id == "bb:cockpit_browse_clones" {
            if !valid_cockpit_browse_target(value) {
                return None;
            }
            ButtonAction::CockpitBrowseClones {
                owner_bot: value.to_owned(),
            }
        } else {
            let rest = custom_id.strip_prefix("bb:jobs_owner:")?;
            let parts: Vec<&str> = rest.split(':').collect();
            let (view, sub, node) = match parts.as_slice() {
                [v] => (*v, "all", "all"),
                [v, s, n] => (*v, *s, *n),
                _ => return None,
            };
            if !valid_jobs_view(view)
                || !valid_jobs_subfilter(sub)
                || !valid_jobs_node(node)
                || !valid_jobs_owner(value)
            {
                return None;
            }
            ButtonAction::JobsOwner {
                view: view.to_owned(),
                subfilter: sub.to_owned(),
                node: node.to_owned(),
                owner: value.to_owned(),
            }
        }
    } else if let Some(rest) = custom_id.strip_prefix("bb:jobs_sub:") {
        let mut parts = rest.splitn(4, ':');
        let view = parts.next()?;
        let sub = parts.next()?;
        let node = parts.next()?;
        let owner = parts.next()?;
        if !valid_jobs_view(view)
            || !valid_jobs_subfilter(sub)
            || !valid_jobs_node(node)
            || !valid_jobs_owner(owner)
        {
            return None;
        }
        ButtonAction::JobsSubfilter {
            view: view.to_owned(),
            subfilter: sub.to_owned(),
            node: node.to_owned(),
            owner: owner.to_owned(),
        }
    } else if let Some(rest) = custom_id.strip_prefix("bb:jobs_view:") {
        let parts: Vec<&str> = rest.split(':').collect();
        let (view, node, owner) = match parts.as_slice() {
            [v, o] => (*v, "all", *o),
            [v, n, o] => (*v, *n, *o),
            _ => return None,
        };
        if !valid_jobs_view(view) || !valid_jobs_node(node) || !valid_jobs_owner(owner) {
            return None;
        }
        ButtonAction::JobsView {
            view: view.to_owned(),
            node: node.to_owned(),
            owner: owner.to_owned(),
        }
    } else if let Some(clone_id) = custom_id.strip_prefix("bb:clone_arch:") {
        if !valid_lane_key(clone_id) {
            return None;
        }
        ButtonAction::CloneArchive {
            clone_id: clone_id.to_owned(),
        }
    } else if let Some(owner_bot) = custom_id.strip_prefix("bb:clone_modal:") {
        if !valid_lane_key(owner_bot) {
            return None;
        }
        ButtonAction::OpenCloneModal {
            owner_bot: owner_bot.to_owned(),
        }
    } else if let Some(rest) = custom_id.strip_prefix("bb:ask:") {
        let (tok, action_part) = rest.split_once(':')?;
        if !valid_page_token(tok) {
            return None;
        }
        let val = if action_part == "approve" || action_part == "reject" {
            action_part.to_owned()
        } else if let Some(idx_str) = action_part.strip_prefix("opt:")
            && !idx_str.is_empty()
            && idx_str.len() <= 4
            && idx_str.bytes().all(|b| b.is_ascii_digit())
        {
            idx_str.to_owned()
        } else {
            return None;
        };
        ButtonAction::AskAnswer {
            token: tok.to_owned(),
            value: val,
        }
    } else if let Some(rest) = custom_id.strip_prefix("bb:page:") {
        let mut parts = rest.splitn(3, ':');
        let ns = parts.next()?;
        let tok = parts.next()?;
        let page_str = parts.next()?;
        if !valid_page_token(ns) || !valid_page_token(tok) {
            return None;
        }
        let page = page_str.parse::<usize>().ok()?;
        if page == 0 {
            return None;
        }
        ButtonAction::PageTurn {
            namespace: ns.to_owned(),
            token: tok.to_owned(),
            page,
        }
    } else if let Some(rest) = custom_id.strip_prefix("bb:jobs_refresh:") {
        let parts: Vec<&str> = rest.split(':').collect();
        let (view, sub, node, owner) = match parts.as_slice() {
            [v, o] => (*v, "all", "all", *o),
            [v, s, n, o] => (*v, *s, *n, *o),
            _ => return None,
        };
        if !valid_jobs_view(view)
            || !valid_jobs_subfilter(sub)
            || !valid_jobs_node(node)
            || !valid_jobs_owner(owner)
        {
            return None;
        }
        ButtonAction::JobsRefresh {
            view: view.to_owned(),
            subfilter: sub.to_owned(),
            node: node.to_owned(),
            owner: owner.to_owned(),
        }
    } else if custom_id == "bb:cockpit_refresh" {
        ButtonAction::CockpitRefresh
    } else if custom_id == "bb:cockpit_clear_recent" {
        ButtonAction::CockpitClearRecent
    } else if let Some(target) = custom_id.strip_prefix("bb:cockpit_node:") {
        if comp_type != 2
            || target == "all"
            || (target != "local" && !crate::daemon_config::is_valid_federation_node_id(target))
        {
            return None;
        }
        ButtonAction::CockpitNodeDetail {
            node_id: target.to_owned(),
        }
    } else if custom_id == "bb:quota_refresh" {
        ButtonAction::QuotaRefresh {
            view: "overview".to_owned(),
        }
    } else if let Some(view) = custom_id.strip_prefix("bb:quota_refresh:") {
        if !valid_quota_view(view) {
            return None;
        }
        ButtonAction::QuotaRefresh {
            view: view.to_owned(),
        }
    } else if let Some(view) = custom_id.strip_prefix("bb:quota_view:") {
        if !valid_quota_view(view) {
            return None;
        }
        ButtonAction::QuotaView {
            view: view.to_owned(),
        }
    } else if let Some(rest) = custom_id.strip_prefix("bb:model_eng:") {
        let (lane, engine) = rest.split_once(':')?;
        if !valid_lane_key(lane) || !matches!(engine, "agy" | "codex" | "grok") {
            return None;
        }
        ButtonAction::ModelEngine {
            lane_key: lane.to_owned(),
            engine: engine.to_owned(),
        }
    } else if let Some(rest) = custom_id.strip_prefix("bb:model_eng_ok:") {
        let (lane, engine) = rest.split_once(':')?;
        if !valid_lane_key(lane)
            || lane.contains("..")
            || lane.contains('/')
            || !matches!(engine, "agy" | "codex" | "grok")
        {
            return None;
        }
        ButtonAction::ModelEngineConfirm {
            lane_key: lane.to_owned(),
            engine: engine.to_owned(),
        }
    } else if let Some(lane) = custom_id.strip_prefix("bb:model_eng_no:") {
        if !valid_lane_key(lane) || lane.contains("..") || lane.contains('/') {
            return None;
        }
        ButtonAction::ModelEngineCancel {
            lane_key: lane.to_owned(),
        }
    } else if let Some(rest) = custom_id.strip_prefix("bb:model_eff:") {
        let (lane, effort) = rest.rsplit_once(':')?;
        if !valid_lane_key(lane) || effort.is_empty() || effort.len() > 16 {
            return None;
        }
        ButtonAction::ModelEffort {
            lane_key: lane.to_owned(),
            effort: effort.to_owned(),
        }
    } else if let Some(lane) = custom_id.strip_prefix("bb:model_reset:") {
        if !valid_lane_key(lane) {
            return None;
        }
        ButtonAction::ModelReset {
            lane_key: lane.to_owned(),
        }
    } else if let Some(lane) = custom_id.strip_prefix("bb:lane_compact:") {
        if !valid_lane_key(lane) {
            return None;
        }
        ButtonAction::LaneCompact {
            lane_key: lane.to_owned(),
        }
    } else if let Some(lane) = custom_id.strip_prefix("bb:lane_rotate:") {
        if !valid_lane_key(lane) {
            return None;
        }
        ButtonAction::LaneRotate {
            lane_key: lane.to_owned(),
        }
    } else if let Some(lane) = custom_id.strip_prefix("bb:model_fast:") {
        if !valid_lane_key(lane) {
            return None;
        }
        ButtonAction::ModelFastToggle {
            lane_key: lane.to_owned(),
        }
    } else if let Some(rest) = custom_id.strip_prefix("bb:resume:") {
        let (lane, msg_str) = rest.rsplit_once(':')?;
        if !valid_lane_key(lane) {
            return None;
        }
        let msg_id = msg_str.parse::<u64>().ok()?;
        if msg_id == 0 {
            return None;
        }
        ButtonAction::ResumeInterrupted {
            lane_key: lane.to_owned(),
            msg_id,
        }
    } else if let Some(rest) = custom_id.strip_prefix("bb:stt_toggle:") {
        let (tok, mode) = rest.split_once(':')?;
        if !valid_page_token(tok) {
            return None;
        }
        let expand = match mode {
            "expand" => true,
            "collapse" => false,
            _ => return None,
        };
        ButtonAction::SttToggle {
            token: tok.to_owned(),
            expand,
        }
    } else if let Some(rest) = custom_id.strip_prefix("bb:stop:") {
        let (lane, msg_str) = rest.rsplit_once(':')?;
        if !valid_lane_key(lane) {
            return None;
        }
        ButtonAction::StopTurn {
            lane_key: lane.to_owned(),
            msg_id: msg_str.parse::<u64>().ok()?,
        }
    } else if let Some(rest) = custom_id.strip_prefix("bb:collab_resume:") {
        ButtonAction::CollabResume {
            chain_root: rest.parse::<u64>().ok()?,
        }
    } else {
        let rest = custom_id.strip_prefix("bb:collab_close:")?;
        ButtonAction::CollabClose {
            chain_root: rest.parse::<u64>().ok()?,
        }
    };
    Some(ParsedButtonInteraction {
        interaction_id,
        application_id,
        token,
        guild_id,
        channel_id,
        message_id,
        user_id,
        is_owner: user_id == expected_owner.get(),
        locale: d["locale"].as_str().map(str::to_owned),
        guild_locale: d["guild_locale"].as_str().map(str::to_owned),
        message_flags: d["message"]["flags"].as_u64().unwrap_or(0),
        original_content: d["message"]["content"].as_str().unwrap_or("").to_owned(),
        action,
    })
}

/// Parsed Discord `INTERACTION_CREATE` (`type=5`, `MODAL_SUBMIT`) frame.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParsedModalInteraction {
    pub interaction_id: String,
    pub application_id: String,
    pub token: String,
    pub guild_id: u64,
    pub channel_id: u64,
    pub user_id: u64,
    pub is_owner: bool,
    pub locale: Option<String>,
    pub guild_locale: Option<String>,
    pub custom_id: String,
    pub fields: BTreeMap<String, String>,
}

pub fn parse_modal_interaction(
    frame: &Value,
    expected_guild: Id,
    expected_owner: Id,
) -> Option<ParsedModalInteraction> {
    if frame["t"] != "INTERACTION_CREATE" {
        return None;
    }
    let d = &frame["d"];
    if d["type"].as_u64() != Some(5) {
        return None;
    }
    let guild_id = d["guild_id"].as_str()?.parse::<u64>().ok()?;
    if guild_id != expected_guild.get() {
        return None;
    }
    let channel_id = d["channel_id"].as_str()?.parse::<u64>().ok()?;
    let interaction_id = d["id"].as_str()?.to_owned();
    let application_id = d["application_id"].as_str().unwrap_or("").to_owned();
    let token = d["token"].as_str()?.to_owned();
    let user = d.pointer("/member/user").or_else(|| d.get("user"))?;
    if user["bot"] == true {
        return None;
    }
    let user_id = user["id"].as_str()?.parse::<u64>().ok()?;
    let custom_id = d["data"]["custom_id"].as_str()?.to_owned();
    let mut fields = BTreeMap::new();
    if let Some(rows) = d["data"]["components"].as_array() {
        for row in rows {
            if let Some(comps) = row["components"].as_array() {
                for comp in comps {
                    if let (Some(k), Some(v)) = (comp["custom_id"].as_str(), comp["value"].as_str())
                    {
                        fields.insert(k.to_owned(), v.to_owned());
                    }
                }
            }
        }
    }
    Some(ParsedModalInteraction {
        interaction_id,
        application_id,
        token,
        guild_id,
        channel_id,
        user_id,
        is_owner: user_id == expected_owner.get(),
        locale: d["locale"].as_str().map(str::to_owned),
        guild_locale: d["guild_locale"].as_str().map(str::to_owned),
        custom_id,
        fields,
    })
}

/// Restrained single-button Components V2 card for quick soft-archiving a
/// finished clone (only emitted on `[完结]` or active clone `handback`).
pub fn build_clone_archive_v2_card(
    clone_id: &str,
    summary_line: &str,
    archived: bool,
    locale: crate::i18n::Locale,
) -> Value {
    let color = if archived { 0x2ECC71 } else { 0x3498DB };
    let label = if archived {
        crate::i18n::archived_clone_button_label(locale)
    } else {
        crate::i18n::archive_clone_button_label(locale)
    };
    let row = json!({
        "type": 1,
        "components": [{
            "type": 2,
            "style": 2,
            "label": label,
            "custom_id": format!("bb:clone_arch:{clone_id}"),
            "disabled": archived
        }]
    });
    crate::components_v2::card_container(color, None, "", summary_line, None, &[row])
}

/// Discord native Modal (`type: 9` data payload) embedded under `/status` so
/// no 6th slash command is added.
pub fn build_spawn_clone_modal(owner_bot: &str, locale: crate::i18n::Locale) -> Value {
    json!({
        "custom_id": format!("bb:clone_submit:{owner_bot}"),
        "title": locale.pick("🧬 Spawn Clone Thread", "🧬 新建分身线程"),
        "components": [
            {
                "type": 1,
                "components": [{
                    "type": 4,
                    "custom_id": "name",
                    "style": 1,
                    "label": locale.pick("Clone Title", "分身名称"),
                    "placeholder": locale.pick(
                        "e.g. API latency audit (3–6 words)",
                        "如：接口延迟排查（4–12 字，对象+主题）"
                    ),
                    "min_length": 2,
                    "max_length": 60,
                    "required": true
                }]
            },
            {
                "type": 1,
                "components": [{
                    "type": 4,
                    "custom_id": "engine",
                    "style": 1,
                    "label": locale.pick("Engine (agy / codex / grok)", "引擎（agy / codex / grok）"),
                    "value": "agy",
                    "min_length": 3,
                    "max_length": 10,
                    "required": true
                }]
            },
            {
                "type": 1,
                "components": [{
                    "type": 4,
                    "custom_id": "brief",
                    "style": 2,
                    "label": locale.pick("Initial Task Goal", "首轮任务目标"),
                    "placeholder": locale.pick(
                        "Describe the goal, constraints, and expected deliverable…",
                        "描述本次目标、约束与期望产出…"
                    ),
                    "min_length": 2,
                    "max_length": 1500,
                    "required": true
                }]
            }
        ]
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn v23_button_and_modal_parsers_cover_archive_modal_and_ask() {
        let guild = Id::new(3).unwrap();
        let owner = Id::new(1).unwrap();

        let btn_frame = |comp_type: u64, custom_id: &str, values: Value, uid: &str| {
            json!({
                "t": "INTERACTION_CREATE",
                "d": {
                    "id": "9001",
                    "application_id": "40",
                    "token": "tok",
                    "type": 3,
                    "guild_id": "3",
                    "channel_id": "200",
                    "message": {"id": "555", "flags": 32768, "content": ""},
                    "member": {"user": {"id": uid, "bot": false}},
                    "data": {"component_type": comp_type, "custom_id": custom_id, "values": values}
                }
            })
        };

        let arch = parse_button_interaction(
            &btn_frame(2, "bb:clone_arch:clone-lead-1", json!([]), "1"),
            guild,
            owner,
        )
        .unwrap();
        assert!(arch.is_owner);
        assert_eq!(arch.message_flags, 32768);
        assert_eq!(
            arch.action,
            ButtonAction::CloneArchive {
                clone_id: "clone-lead-1".to_owned()
            }
        );

        let non_owner = parse_button_interaction(
            &btn_frame(2, "bb:clone_arch:clone-lead-1", json!([]), "99"),
            guild,
            owner,
        )
        .unwrap();
        assert!(!non_owner.is_owner);

        let modal_btn = parse_button_interaction(
            &btn_frame(2, "bb:clone_modal:lead-main", json!([]), "1"),
            guild,
            owner,
        )
        .unwrap();
        assert_eq!(
            modal_btn.action,
            ButtonAction::OpenCloneModal {
                owner_bot: "lead-main".to_owned()
            }
        );

        let ask_app = parse_button_interaction(
            &btn_frame(2, "bb:ask:deadbeef:approve", json!([]), "1"),
            guild,
            owner,
        )
        .unwrap();
        assert_eq!(
            ask_app.action,
            ButtonAction::AskAnswer {
                token: "deadbeef".to_owned(),
                value: "approve".to_owned()
            }
        );

        let ask_opt = parse_button_interaction(
            &btn_frame(2, "bb:ask:deadbeef:opt:2", json!([]), "1"),
            guild,
            owner,
        )
        .unwrap();
        assert_eq!(
            ask_opt.action,
            ButtonAction::AskAnswer {
                token: "deadbeef".to_owned(),
                value: "2".to_owned()
            }
        );

        let ask_sel = parse_button_interaction(
            &btn_frame(3, "bb:ask:deadbeef:sel", json!(["6"]), "1"),
            guild,
            owner,
        )
        .unwrap();
        assert_eq!(
            ask_sel.action,
            ButtonAction::AskAnswer {
                token: "deadbeef".to_owned(),
                value: "6".to_owned()
            }
        );

        let modal_frame = json!({
            "t": "INTERACTION_CREATE",
            "d": {
                "id": "9002",
                "application_id": "40",
                "token": "mtok",
                "type": 5,
                "guild_id": "3",
                "channel_id": "200",
                "member": {"user": {"id": "1", "bot": false}},
                "data": {
                    "custom_id": "bb:clone_submit:lead-main",
                    "components": [
                        {"type": 1, "components": [{"type": 4, "custom_id": "name", "value": "API Audit"}]},
                        {"type": 1, "components": [{"type": 4, "custom_id": "engine", "value": "codex"}]},
                        {"type": 1, "components": [{"type": 4, "custom_id": "brief", "value": "Check latency"}]}
                    ]
                }
            }
        });
        let parsed_modal = parse_modal_interaction(&modal_frame, guild, owner).unwrap();
        assert!(parsed_modal.is_owner);
        assert_eq!(parsed_modal.custom_id, "bb:clone_submit:lead-main");
        assert_eq!(
            parsed_modal.fields.get("name").map(String::as_str),
            Some("API Audit")
        );
        assert_eq!(
            parsed_modal.fields.get("engine").map(String::as_str),
            Some("codex")
        );
        assert_eq!(
            parsed_modal.fields.get("brief").map(String::as_str),
            Some("Check latency")
        );

        let modal_data = build_spawn_clone_modal("lead-main", crate::i18n::Locale::En);
        assert_eq!(modal_data["custom_id"], "bb:clone_submit:lead-main");
        assert_eq!(modal_data["components"].as_array().unwrap().len(), 3);

        let arch_card =
            build_clone_archive_v2_card("clone-1", "-# 🧬 Done", false, crate::i18n::Locale::En);
        assert_eq!(arch_card[0]["type"], 17);
        assert_eq!(
            arch_card[0]["components"][2]["components"][0]["custom_id"],
            "bb:clone_arch:clone-1"
        );

        // Overflow Menu Action Item (component_type = 26) reuses bb:* routing.
        for (cid, expected) in [
            (
                "bb:model_reset:lane-a",
                ButtonAction::ModelReset {
                    lane_key: "lane-a".to_owned(),
                },
            ),
            (
                "bb:lane_compact:lane-a",
                ButtonAction::LaneCompact {
                    lane_key: "lane-a".to_owned(),
                },
            ),
            (
                "bb:lane_rotate:lane-a",
                ButtonAction::LaneRotate {
                    lane_key: "lane-a".to_owned(),
                },
            ),
            (
                "bb:clone_arch:c-1",
                ButtonAction::CloneArchive {
                    clone_id: "c-1".to_owned(),
                },
            ),
        ] {
            let frame = json!({
                "t": "INTERACTION_CREATE",
                "d": {
                    "id": "9010",
                    "application_id": "40",
                    "token": "tok26",
                    "type": 3,
                    "guild_id": "3",
                    "channel_id": "200",
                    "message": {"id": "777", "flags": 32768},
                    "member": {"user": {"id": "1", "bot": false}},
                    "data": {"component_type": 26, "custom_id": cid}
                }
            });
            let parsed = parse_button_interaction(&frame, guild, owner).expect(cid);
            assert_eq!(parsed.action, expected);
            assert!(parsed.is_owner);
        }

        let ck_parsed = parse_button_interaction(
            &btn_frame(2, "bb:cockpit_refresh", json!([]), "1"),
            guild,
            owner,
        )
        .unwrap();
        assert_eq!(ck_parsed.action, ButtonAction::CockpitRefresh);
        assert!(ck_parsed.is_owner);

        let clr_parsed = parse_button_interaction(
            &btn_frame(2, "bb:cockpit_clear_recent", json!([]), "1"),
            guild,
            owner,
        )
        .unwrap();
        assert_eq!(clr_parsed.action, ButtonAction::CockpitClearRecent);
        assert!(clr_parsed.is_owner);

        let node_local = parse_button_interaction(
            &btn_frame(2, "bb:cockpit_node:local", json!([]), "1"),
            guild,
            owner,
        )
        .unwrap();
        assert_eq!(
            node_local.action,
            ButtonAction::CockpitNodeDetail {
                node_id: "local".to_owned(),
            }
        );
        let node_remote = parse_button_interaction(
            &btn_frame(2, "bb:cockpit_node:node-win", json!([]), "1"),
            guild,
            owner,
        )
        .unwrap();
        assert_eq!(
            node_remote.action,
            ButtonAction::CockpitNodeDetail {
                node_id: "node-win".to_owned(),
            }
        );
        for bad in ["all", "", "../bad", "UPPER", "bad:id"] {
            assert!(
                parse_button_interaction(
                    &btn_frame(2, &format!("bb:cockpit_node:{bad}"), json!([]), "1"),
                    guild,
                    owner,
                )
                .is_none(),
                "expected reject for {bad}"
            );
        }
        assert!(
            parse_button_interaction(
                &btn_frame(3, "bb:cockpit_node:local", json!(["local"]), "1"),
                guild,
                owner,
            )
            .is_none()
        );

        let browse_parsed = parse_button_interaction(
            &btn_frame(3, "bb:cockpit_browse_clones", json!(["ops"]), "1"),
            guild,
            owner,
        )
        .unwrap();
        assert_eq!(
            browse_parsed.action,
            ButtonAction::CockpitBrowseClones {
                owner_bot: "ops".to_owned(),
            }
        );
        assert!(browse_parsed.is_owner);

        assert!(
            parse_button_interaction(
                &btn_frame(3, "bb:cockpit_browse_clones", json!([]), "1"),
                guild,
                owner,
            )
            .is_none()
        );
        assert!(
            parse_button_interaction(
                &btn_frame(3, "bb:cockpit_browse_clones", json!(["../bad"]), "1"),
                guild,
                owner,
            )
            .is_none()
        );
        assert!(
            parse_button_interaction(
                &btn_frame(2, "bb:cockpit_browse_clones", json!(["ops"]), "1"),
                guild,
                owner,
            )
            .is_none()
        );
        let remote_browse = parse_button_interaction(
            &btn_frame(
                3,
                "bb:cockpit_browse_clones",
                json!(["node-win:worker"]),
                "1",
            ),
            guild,
            owner,
        )
        .unwrap();
        assert_eq!(
            remote_browse.action,
            ButtonAction::CockpitBrowseClones {
                owner_bot: "node-win:worker".to_owned(),
            }
        );
        for bad in ["node:a:b", "node-win:../bad", ":worker", "node-win:"] {
            assert!(
                parse_button_interaction(
                    &btn_frame(3, "bb:cockpit_browse_clones", json!([bad]), "1"),
                    guild,
                    owner,
                )
                .is_none(),
                "expected rejection for {bad}"
            );
        }
    }

    #[test]
    fn parses_resume_interrupted_and_stt_toggle_buttons_strictly() {
        let guild = Id::new(3).unwrap();
        let owner = Id::new(1).unwrap();
        let btn_frame = |comp_type: u64, custom_id: &str, values: Value, uid: &str| {
            json!({
                "t": "INTERACTION_CREATE",
                "d": {
                    "id": "9001",
                    "application_id": "40",
                    "token": "tok",
                    "type": 3,
                    "guild_id": "3",
                    "channel_id": "200",
                    "message": {"id": "555", "flags": 32768, "content": ""},
                    "member": {"user": {"id": uid, "bot": false}},
                    "data": {"component_type": comp_type, "custom_id": custom_id, "values": values}
                }
            })
        };

        let res_ok = parse_button_interaction(
            &btn_frame(2, "bb:resume:batonbird-solo:9001", json!([]), "1"),
            guild,
            owner,
        )
        .unwrap();
        assert_eq!(
            res_ok.action,
            ButtonAction::ResumeInterrupted {
                lane_key: "batonbird-solo".to_owned(),
                msg_id: 9001,
            }
        );
        assert!(
            parse_button_interaction(
                &btn_frame(2, "bb:resume:batonbird-solo:0", json!([]), "1"),
                guild,
                owner,
            )
            .is_none()
        );
        assert!(
            parse_button_interaction(
                &btn_frame(2, "bb:resume:batonbird-solo:notanid", json!([]), "1"),
                guild,
                owner,
            )
            .is_none()
        );

        let stt_exp = parse_button_interaction(
            &btn_frame(2, "bb:stt_toggle:t1a:expand", json!([]), "2"),
            guild,
            owner,
        )
        .unwrap();
        assert_eq!(
            stt_exp.action,
            ButtonAction::SttToggle {
                token: "t1a".to_owned(),
                expand: true,
            }
        );
        assert!(!stt_exp.is_owner);

        let stt_col = parse_button_interaction(
            &btn_frame(2, "bb:stt_toggle:t1a:collapse", json!([]), "1"),
            guild,
            owner,
        )
        .unwrap();
        assert_eq!(
            stt_col.action,
            ButtonAction::SttToggle {
                token: "t1a".to_owned(),
                expand: false,
            }
        );
        assert!(
            parse_button_interaction(
                &btn_frame(2, "bb:stt_toggle:t1a:other", json!([]), "1"),
                guild,
                owner,
            )
            .is_none()
        );

        let eng_ok = parse_button_interaction(
            &btn_frame(2, "bb:model_eng_ok:batonbird-solo:codex", json!([]), "1"),
            guild,
            owner,
        )
        .unwrap();
        assert_eq!(
            eng_ok.action,
            ButtonAction::ModelEngineConfirm {
                lane_key: "batonbird-solo".to_owned(),
                engine: "codex".to_owned(),
            }
        );
        let eng_no = parse_button_interaction(
            &btn_frame(2, "bb:model_eng_no:batonbird-solo", json!([]), "1"),
            guild,
            owner,
        )
        .unwrap();
        assert_eq!(
            eng_no.action,
            ButtonAction::ModelEngineCancel {
                lane_key: "batonbird-solo".to_owned(),
            }
        );
        for bad in [
            "bb:model_eng_ok:batonbird-solo:unknown",
            "bb:model_eng_ok:../bad:codex",
            "bb:model_eng_no:",
            "bb:model_eng_no:../bad",
        ] {
            assert!(
                parse_button_interaction(&btn_frame(2, bad, json!([]), "1"), guild, owner)
                    .is_none(),
                "expected rejection for {bad}"
            );
        }
    }

    #[test]
    fn parses_jobs_tier_subfilters_and_rejects_unknown_tokens() {
        let guild = Id::new(3).unwrap();
        let owner = Id::new(1).unwrap();
        let frame = |comp_type: u64, custom_id: &str, values: Value| {
            json!({
                "t": "INTERACTION_CREATE",
                "d": {
                    "id": "9100",
                    "application_id": "40",
                    "token": "tok",
                    "type": 3,
                    "guild_id": "3",
                    "channel_id": "200",
                    "message": {"id": "556", "flags": 32768, "content": ""},
                    "member": {"user": {"id": "1", "bot": false}},
                    "data": {"component_type": comp_type, "custom_id": custom_id, "values": values}
                }
            })
        };

        for sub in ["all", "t0", "t1", "t2", "other"] {
            let cid = format!("bb:jobs_sub:tier:{sub}:all:all");
            let parsed = parse_button_interaction(&frame(2, &cid, json!([])), guild, owner)
                .unwrap_or_else(|| panic!("expected valid {cid}"));
            assert_eq!(
                parsed.action,
                ButtonAction::JobsSubfilter {
                    view: "tier".to_owned(),
                    subfilter: sub.to_owned(),
                    node: "all".to_owned(),
                    owner: "all".to_owned(),
                }
            );
        }

        assert_eq!(
            parse_button_interaction(
                &frame(3, "bb:jobs_node:tier:t1:all", json!(["node-b"])),
                guild,
                owner,
            )
            .unwrap()
            .action,
            ButtonAction::JobsNode {
                view: "tier".to_owned(),
                subfilter: "t1".to_owned(),
                node: "node-b".to_owned(),
                owner: "all".to_owned(),
            }
        );
        assert_eq!(
            parse_button_interaction(
                &frame(3, "bb:jobs_owner:tier:t2:node-b", json!(["worker-a"])),
                guild,
                owner,
            )
            .unwrap()
            .action,
            ButtonAction::JobsOwner {
                view: "tier".to_owned(),
                subfilter: "t2".to_owned(),
                node: "node-b".to_owned(),
                owner: "worker-a".to_owned(),
            }
        );
        assert_eq!(
            parse_button_interaction(
                &frame(2, "bb:jobs_refresh:tier:other:all:all", json!([])),
                guild,
                owner,
            )
            .unwrap()
            .action,
            ButtonAction::JobsRefresh {
                view: "tier".to_owned(),
                subfilter: "other".to_owned(),
                node: "all".to_owned(),
                owner: "all".to_owned(),
            }
        );
        assert_eq!(
            parse_button_interaction(
                &frame(3, "bb:jobs_dispatch:tier:t0:all:all", json!(["job-1"])),
                guild,
                owner,
            )
            .unwrap()
            .action,
            ButtonAction::JobsDispatch {
                view: "tier".to_owned(),
                subfilter: "t0".to_owned(),
                node: "all".to_owned(),
                owner: "all".to_owned(),
                target_node: None,
                job_id: "job-1".to_owned(),
            }
        );

        for bad in [
            "bb:jobs_sub:tier:t3:all:all",
            "bb:jobs_sub:tier:../bad:all:all",
            "bb:jobs_refresh:tier:t3:all:all",
        ] {
            assert!(
                parse_button_interaction(&frame(2, bad, json!([])), guild, owner).is_none(),
                "expected rejection for {bad}"
            );
        }
        for bad in [
            "bb:jobs_node:tier:t3:all",
            "bb:jobs_owner:tier:../bad:node-b",
            "bb:jobs_dispatch:tier:t3:all:all",
        ] {
            assert!(
                parse_button_interaction(&frame(3, bad, json!(["x"])), guild, owner).is_none(),
                "expected rejection for {bad}"
            );
        }
    }
}

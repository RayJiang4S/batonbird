//! Native persistent one-shot delayed wake primitive (`batonbird wake`).
//!
//! Avoids holding headless `agy acp --stdio` turns open on native `schedule`
//! timers (which stall `end_turn` and trip `idle_timeout`). Records are stored
//! atomically in `<state_dir>/wakes.json` (`0600`), claimed with `fired_at`
//! persisted BEFORE dispatch (at-most-once across restarts), and auto-cancelled
//! when a target clone is archived.
use super::desktop_ipc::DesktopIpcContext;
use crate::{
    desktop_pull::DesktopQueueItem,
    i18n::Locale,
    lane_runtime::Result,
    live_trace::{
        DEFAULT_TASK_SUBJECT_COLS, compose_header_note, extract_task_subject, now_epoch_secs,
    },
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    fs,
    io::Write,
    num::NonZeroU64 as Id,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread::{self, JoinHandle},
    time::Duration,
};

pub(crate) const MAX_PENDING_WAKES: usize = 64;
pub(crate) const MAX_PENDING_WAKES_PER_ACTOR: usize = 8;
pub(crate) const MIN_WAKE_DELAY_SECS: i64 = 30;
pub(crate) const MAX_WAKE_DELAY_SECS: i64 = 30 * 86_400;
pub(crate) const MAX_WAKE_BODY_BYTES: usize = 4096;
pub(crate) const MAX_WAKE_TITLE_CHARS: usize = 80;
pub(crate) const WAKE_MISSED_EXPIRE_SECS: i64 = 24 * 3600;
const WAKE_SCAN_INTERVAL: Duration = Duration::from_secs(5);
const WAKE_SCAN_TICK: Duration = Duration::from_millis(250);
const WAKE_HISTORY_RETAIN_SECS: i64 = 7 * 86_400;
const MAX_HISTORY_WAKES: usize = 128;
const WAKES_STATE_FILE: &str = "wakes.json";
const WAKES_STATE_VERSION: u32 = 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WakeStatus {
    Pending,
    Fired,
    Cancelled,
    ExpiredMissed,
    SkippedArchived,
    Failed,
}

impl WakeStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Fired => "fired",
            Self::Cancelled => "cancelled",
            Self::ExpiredMissed => "expired_missed",
            Self::SkippedArchived => "skipped_archived",
            Self::Failed => "failed",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WakeRecord {
    pub id: String,
    pub from: String,
    pub to: String,
    pub intent: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    pub body: String,
    pub created_at: i64,
    pub fire_at: i64,
    pub status: WakeStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fired_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cancelled_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct WakeStateFile {
    version: u32,
    #[serde(default)]
    wakes: Vec<WakeRecord>,
}

fn is_leap_year(year: i64) -> bool {
    (year % 4 == 0 && year % 100 != 0) || year % 400 == 0
}

fn days_in_month(year: i64, month: i64) -> i64 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap_year(year) {
                29
            } else {
                28
            }
        }
        _ => 0,
    }
}

fn parse_ascii_digits(s: &str) -> Result<i64> {
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return Err("bad_wake_time");
    }
    s.parse::<i64>().map_err(|_| "bad_wake_time")
}

/// Strict pure-Rust RFC3339 timestamp parser returning UTC Unix epoch seconds.
///
/// Accepts `YYYY-MM-DD(T|t)HH:MM:SS(.frac)?(Z|z|+HH:MM|-HH:MM)` with explicit
/// timezone offset and exact Gregorian calendar validation (including leap years).
pub fn parse_rfc3339_utc_epoch(raw: &str) -> Result<i64> {
    let s = raw.trim();
    if s.len() < 20 {
        return Err("bad_wake_time");
    }
    let bytes = s.as_bytes();
    if bytes[4] != b'-'
        || bytes[7] != b'-'
        || (bytes[10] != b'T' && bytes[10] != b't')
        || bytes[13] != b':'
        || bytes[16] != b':'
    {
        return Err("bad_wake_time");
    }
    let year = parse_ascii_digits(&s[0..4])?;
    let month = parse_ascii_digits(&s[5..7])?;
    let day = parse_ascii_digits(&s[8..10])?;
    let hour = parse_ascii_digits(&s[11..13])?;
    let min = parse_ascii_digits(&s[14..16])?;
    let sec = parse_ascii_digits(&s[17..19])?;
    if !(1970..=9999).contains(&year)
        || !(1..=12).contains(&month)
        || !(1..=days_in_month(year, month)).contains(&day)
        || !(0..=23).contains(&hour)
        || !(0..=59).contains(&min)
        || !(0..=59).contains(&sec)
    {
        return Err("bad_wake_time");
    }

    let mut rest = &s[19..];
    if let Some(after_dot) = rest.strip_prefix('.') {
        let digits = after_dot.bytes().take_while(|b| b.is_ascii_digit()).count();
        if digits == 0 || digits > 9 {
            return Err("bad_wake_time");
        }
        rest = &after_dot[digits..];
    }

    let offset_secs = if rest == "Z" || rest == "z" {
        0i64
    } else if rest.len() == 6
        && (rest.starts_with('+') || rest.starts_with('-'))
        && rest.as_bytes()[3] == b':'
    {
        let sign = if rest.starts_with('+') { 1i64 } else { -1i64 };
        let oh = parse_ascii_digits(&rest[1..3])?;
        let om = parse_ascii_digits(&rest[4..6])?;
        if !(0..=23).contains(&oh) || !(0..=59).contains(&om) {
            return Err("bad_wake_time");
        }
        sign * (oh * 3600 + om * 60)
    } else {
        return Err("bad_wake_time");
    };

    let days = super::quota::days_from_civil(year, month, day);
    let secs = days
        .checked_mul(86_400)
        .and_then(|d| d.checked_add(hour * 3600 + min * 60 + sec))
        .and_then(|t| t.checked_sub(offset_secs))
        .ok_or("bad_wake_time")?;
    Ok(secs)
}

/// Format UTC Unix epoch seconds as `YYYY-MM-DDTHH:MM:SSZ`.
pub fn format_utc_rfc3339(epoch: i64) -> String {
    let days = epoch.div_euclid(86_400);
    let secs_of_day = epoch.rem_euclid(86_400);
    let (year, month, day) = super::quota::civil_from_days(days);
    let hour = secs_of_day / 3600;
    let min = (secs_of_day % 3600) / 60;
    let sec = secs_of_day % 60;
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{min:02}:{sec:02}Z")
}

pub(crate) struct ValidatedWakeAdd {
    pub(crate) from: String,
    pub(crate) to: String,
    pub(crate) intent: String,
    pub(crate) title: Option<String>,
    pub(crate) body: String,
    pub(crate) fire_at: i64,
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn validate_wake_add_inputs(
    from: &str,
    to: Option<&str>,
    at: Option<&str>,
    in_secs: Option<u64>,
    intent: Option<&str>,
    title: Option<&str>,
    body: &str,
    now_epoch: i64,
) -> Result<ValidatedWakeAdd> {
    let from = from.trim();
    if from.is_empty() {
        return Err("wake_invalid_actor");
    }
    let to = to.map(str::trim).filter(|s| !s.is_empty()).unwrap_or(from);
    if from.contains(':') || to.contains(':') {
        return Err("wake_federation_unsupported");
    }
    let intent = intent
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("dispatch")
        .to_ascii_lowercase();
    if intent != "dispatch" && intent != "notify" {
        return Err("bad_intent");
    }
    if body.trim().is_empty() {
        return Err("missing_text");
    }
    if body.len() > MAX_WAKE_BODY_BYTES {
        return Err("wake_body_too_large");
    }
    let clean_title = match title.map(str::trim).filter(|s| !s.is_empty()) {
        Some(t) => {
            if t.chars().any(char::is_control) || t.chars().count() > MAX_WAKE_TITLE_CHARS {
                return Err("wake_invalid_title");
            }
            Some(t.to_owned())
        }
        None => None,
    };

    let fire_at = match (at.map(str::trim).filter(|s| !s.is_empty()), in_secs) {
        (Some(raw_at), None) => parse_rfc3339_utc_epoch(raw_at)?,
        (None, Some(secs)) => {
            let delta = i64::try_from(secs).map_err(|_| "wake_delay_too_long")?;
            now_epoch.checked_add(delta).ok_or("wake_delay_too_long")?
        }
        _ => return Err("bad_wake_time"),
    };

    let delay = fire_at.saturating_sub(now_epoch);
    if delay <= 0 {
        return Err("wake_in_past");
    }
    if delay < MIN_WAKE_DELAY_SECS {
        return Err("wake_delay_too_short");
    }
    if delay > MAX_WAKE_DELAY_SECS {
        return Err("wake_delay_too_long");
    }

    Ok(ValidatedWakeAdd {
        from: from.to_owned(),
        to: to.to_owned(),
        intent,
        title: clean_title,
        body: body.to_owned(),
        fire_at,
    })
}

pub(crate) struct WakeStore {
    path: Option<PathBuf>,
    inner: Mutex<Vec<WakeRecord>>,
    seq: AtomicU64,
}

pub(crate) type ClaimedWakeBatch = (Vec<(WakeRecord, i64)>, Vec<(WakeRecord, i64)>);

impl WakeStore {
    pub(crate) fn open(state_dir: &Path) -> Result<Self> {
        let path = state_dir.join(WAKES_STATE_FILE);
        let wakes = match fs::read_to_string(&path) {
            Ok(raw) => {
                let parsed: WakeStateFile =
                    serde_json::from_str(&raw).map_err(|_| "wakes_state_corrupt")?;
                parsed.wakes
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(_) => return Err("wakes_state_read"),
        };
        Ok(Self {
            path: Some(path),
            inner: Mutex::new(wakes),
            seq: AtomicU64::new(1),
        })
    }

    #[cfg(test)]
    pub(crate) fn new_in_memory() -> Self {
        Self {
            path: None,
            inner: Mutex::new(Vec::new()),
            seq: AtomicU64::new(1),
        }
    }

    pub(crate) fn next_id(&self, now_epoch: i64) -> String {
        let seq = self.seq.fetch_add(1, Ordering::Relaxed);
        let ts = now_epoch.max(0) as u64;
        let ms_part = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| (d.as_millis() as u64) & 0xfff)
            .unwrap_or(0);
        format!("w-{ts:x}{ms_part:03x}-{seq}")
    }

    fn prune_history_locked(records: &mut Vec<WakeRecord>, now_epoch: i64) {
        let cutoff = now_epoch.saturating_sub(WAKE_HISTORY_RETAIN_SECS);
        records.retain(|r| {
            if r.status == WakeStatus::Pending {
                return true;
            }
            let ts = r.fired_at.or(r.cancelled_at).unwrap_or(r.fire_at);
            ts >= cutoff
        });
        let non_pending = records
            .iter()
            .filter(|r| r.status != WakeStatus::Pending)
            .count();
        if non_pending <= MAX_HISTORY_WAKES {
            return;
        }
        let mut to_drop = non_pending - MAX_HISTORY_WAKES;
        let mut indexed: Vec<(usize, i64)> = records
            .iter()
            .enumerate()
            .filter(|(_, r)| r.status != WakeStatus::Pending)
            .map(|(idx, r)| (idx, r.fired_at.or(r.cancelled_at).unwrap_or(r.fire_at)))
            .collect();
        indexed.sort_by_key(|(_, ts)| *ts);
        let mut drop_set = std::collections::HashSet::new();
        for (idx, _) in indexed {
            if to_drop == 0 {
                break;
            }
            drop_set.insert(idx);
            to_drop -= 1;
        }
        let mut idx = 0usize;
        records.retain(|_| {
            let keep = !drop_set.contains(&idx);
            idx += 1;
            keep
        });
    }

    fn persist_locked(&self, records: &mut Vec<WakeRecord>, now_epoch: i64) -> Result<()> {
        Self::prune_history_locked(records, now_epoch);
        let Some(ref path) = self.path else {
            return Ok(());
        };
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).map_err(|_| "wakes_state_dir")?;
        }
        let payload = WakeStateFile {
            version: WAKES_STATE_VERSION,
            wakes: records.clone(),
        };
        let bytes = serde_json::to_vec_pretty(&payload).map_err(|_| "wakes_state_encode")?;
        let seq = self.seq.fetch_add(1, Ordering::Relaxed);
        let tmp = path.with_file_name(format!(
            "{WAKES_STATE_FILE}.tmp.{}.{}",
            std::process::id(),
            seq
        ));
        let mut f =
            crate::platform::fs::open_private_write(&tmp, true).map_err(|_| "wakes_state_write")?;
        if f.write_all(&bytes).is_err() || f.sync_all().is_err() {
            drop(f);
            let _ = fs::remove_file(&tmp);
            return Err("wakes_state_write");
        }
        drop(f);
        if crate::platform::fs::replace_file_atomic(&tmp, path).is_err() {
            let _ = fs::remove_file(&tmp);
            return Err("wakes_state_rename");
        }
        Ok(())
    }

    pub(crate) fn add_record(&self, rec: WakeRecord, now_epoch: i64) -> Result<WakeRecord> {
        let mut records = self.inner.lock().map_err(|_| "wake_store_lock")?;
        let total_pending = records
            .iter()
            .filter(|r| r.status == WakeStatus::Pending)
            .count();
        if total_pending >= MAX_PENDING_WAKES {
            return Err("wake_global_cap_reached");
        }
        let actor_pending = records
            .iter()
            .filter(|r| r.status == WakeStatus::Pending && r.from == rec.from)
            .count();
        if actor_pending >= MAX_PENDING_WAKES_PER_ACTOR {
            return Err("wake_actor_cap_reached");
        }
        records.push(rec.clone());
        if let Err(e) = self.persist_locked(&mut records, now_epoch) {
            records.pop();
            return Err(e);
        }
        Ok(rec)
    }

    pub(crate) fn list_records(&self, actor: Option<&str>, include_all: bool) -> Vec<WakeRecord> {
        let actor = actor.map(str::trim).filter(|s| !s.is_empty());
        let Ok(records) = self.inner.lock() else {
            return Vec::new();
        };
        let mut out: Vec<WakeRecord> = records
            .iter()
            .filter(|r| include_all || r.status == WakeStatus::Pending)
            .filter(|r| actor.is_none_or(|a| r.from == a || r.to == a))
            .cloned()
            .collect();
        out.sort_by(|a, b| a.fire_at.cmp(&b.fire_at).then_with(|| a.id.cmp(&b.id)));
        out
    }

    pub(crate) fn list_pending(&self, actor: Option<&str>) -> Vec<WakeRecord> {
        self.list_records(actor, false)
    }

    pub(crate) fn cancel_by_id(
        &self,
        id: &str,
        reason: Option<&str>,
        now_epoch: i64,
    ) -> Result<WakeRecord> {
        let id = id.trim();
        if id.is_empty() {
            return Err("wake_not_found");
        }
        let mut records = self.inner.lock().map_err(|_| "wake_store_lock")?;
        let Some(idx) = records.iter().position(|r| r.id == id) else {
            return Err("wake_not_found");
        };
        if records[idx].status != WakeStatus::Pending {
            return Err("wake_not_pending");
        }
        let prev = records[idx].clone();
        records[idx].status = WakeStatus::Cancelled;
        records[idx].cancelled_at = Some(now_epoch);
        records[idx].note = reason
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let updated = records[idx].clone();
        if let Err(e) = self.persist_locked(&mut records, now_epoch) {
            records[idx] = prev;
            return Err(e);
        }
        Ok(updated)
    }

    pub(crate) fn cancel_wakes_for_target(&self, target: &str, reason: &str) -> usize {
        let target = target.trim();
        if target.is_empty() {
            return 0;
        }
        let now_epoch = now_epoch_secs();
        let Ok(mut records) = self.inner.lock() else {
            return 0;
        };
        let mut snapshot = Vec::new();
        for (idx, rec) in records.iter_mut().enumerate() {
            if rec.status == WakeStatus::Pending && rec.to == target {
                snapshot.push((idx, rec.clone()));
                rec.status = WakeStatus::Cancelled;
                rec.cancelled_at = Some(now_epoch);
                rec.note = Some(reason.to_owned());
            }
        }
        if snapshot.is_empty() {
            return 0;
        }
        let count = snapshot.len();
        if self.persist_locked(&mut records, now_epoch).is_err() {
            for (idx, prev) in snapshot {
                records[idx] = prev;
            }
            let _ = super::emit(json!({
                "wake_persist_failed": "cancel_for_target",
                "target": target,
            }));
            return 0;
        }
        let _ = super::emit(json!({
            "wakes_cancelled_on_archive": count,
            "target": target,
        }));
        count
    }

    /// Claim all due wakes (`fire_at <= now_epoch`), persisting `fired_at` (or
    /// `expired_missed`) BEFORE returning so restarts never double-fire.
    pub(crate) fn claim_due_wakes(&self, now_epoch: i64) -> ClaimedWakeBatch {
        let Ok(mut records) = self.inner.lock() else {
            return (Vec::new(), Vec::new());
        };
        let mut rollback: Vec<(usize, WakeRecord)> = Vec::new();
        let mut due: Vec<(WakeRecord, i64)> = Vec::new();
        let mut expired: Vec<(WakeRecord, i64)> = Vec::new();
        for (idx, rec) in records.iter_mut().enumerate() {
            if rec.status != WakeStatus::Pending || rec.fire_at > now_epoch {
                continue;
            }
            let overdue = now_epoch.saturating_sub(rec.fire_at);
            rollback.push((idx, rec.clone()));
            if overdue > WAKE_MISSED_EXPIRE_SECS {
                rec.status = WakeStatus::ExpiredMissed;
                rec.note = Some(format!("overdue_{overdue}s"));
                expired.push((rec.clone(), overdue));
            } else {
                rec.status = WakeStatus::Fired;
                rec.fired_at = Some(now_epoch);
                if overdue >= 60 {
                    rec.note = Some(format!("overdue_{overdue}s"));
                }
                due.push((rec.clone(), overdue));
            }
        }
        if rollback.is_empty() {
            return (Vec::new(), Vec::new());
        }
        if self.persist_locked(&mut records, now_epoch).is_err() {
            for (idx, prev) in rollback {
                records[idx] = prev;
            }
            let _ = super::emit(json!({"wake_persist_failed": "claim_due_wakes"}));
            return (Vec::new(), Vec::new());
        }
        (due, expired)
    }

    pub(crate) fn update_terminal_outcome(
        &self,
        id: &str,
        status: WakeStatus,
        note: Option<String>,
    ) {
        let now_epoch = now_epoch_secs();
        let Ok(mut records) = self.inner.lock() else {
            return;
        };
        let Some(rec) = records.iter_mut().find(|r| r.id == id) else {
            return;
        };
        if rec.status == WakeStatus::Pending {
            return;
        }
        let prev = rec.clone();
        rec.status = status;
        if let Some(n) = note {
            rec.note = Some(n);
        }
        if self.persist_locked(&mut records, now_epoch).is_err()
            && let Some(slot) = records.iter_mut().find(|r| r.id == id)
        {
            *slot = prev;
        }
    }
}

pub(crate) fn authorize_wake_pair(ctx: &DesktopIpcContext, from: &str, to: &str) -> Result<()> {
    let from = from.trim();
    let to = to.trim();
    if from.is_empty() || to.is_empty() {
        return Err("wake_invalid_actor");
    }
    if from.contains(':') || to.contains(':') {
        return Err("wake_federation_unsupported");
    }
    if from == to {
        if let Some(clone) = ctx.clones.get(to) {
            if clone.status != super::clone::CloneStatus::Active {
                return Err("wake_target_archived");
            }
            if crate::collab::is_restricted_shared_domain(&clone.trust_domain) {
                return Err("wake_domain_restricted");
            }
            if !ctx.clients.contains_key(&clone.owner_bot) {
                return Err("clone_owner_offline");
            }
            return Ok(());
        }
        let dom = ctx
            .daemon
            .actor_trust_domain_owned(to)
            .ok_or("wake_actor_unknown")?;
        if crate::collab::is_restricted_shared_domain(&dom) {
            return Err("wake_domain_restricted");
        }
        let is_root =
            super::desktop_ipc::resolve_desktop_target_route(&ctx.daemon, to, Some("solo"), None)
                .is_ok();
        let is_local_peer = ctx
            .daemon
            .hot_enabled_local_peers()
            .iter()
            .any(|lp| lp.actor_key == to);
        if !is_root && !is_local_peer {
            return Err("wake_actor_unknown");
        }
        return Ok(());
    }
    super::peer_bus::authorize_peer_bus_edge(ctx, from, to, false).map(|_| ())
}

fn wake_record_json(rec: &WakeRecord) -> Value {
    json!({
        "id": rec.id,
        "from": rec.from,
        "to": rec.to,
        "intent": rec.intent,
        "title": rec.title,
        "body": rec.body,
        "created_at": rec.created_at,
        "fire_at": rec.fire_at,
        "fire_at_utc": format_utc_rfc3339(rec.fire_at),
        "status": rec.status.as_str(),
        "fired_at": rec.fired_at,
        "cancelled_at": rec.cancelled_at,
        "note": rec.note,
    })
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn handle_wake_add(
    ctx: &Arc<DesktopIpcContext>,
    from: &str,
    to: Option<&str>,
    at: Option<&str>,
    in_secs: Option<u64>,
    intent: Option<&str>,
    title: Option<&str>,
    body: &str,
) -> Value {
    let now_epoch = now_epoch_secs();
    let res: Result<Value> = (|| {
        let valid =
            validate_wake_add_inputs(from, to, at, in_secs, intent, title, body, now_epoch)?;
        authorize_wake_pair(ctx, &valid.from, &valid.to)?;
        let rec = WakeRecord {
            id: ctx.wakes.next_id(now_epoch),
            from: valid.from,
            to: valid.to,
            intent: valid.intent,
            title: valid.title,
            body: valid.body,
            created_at: now_epoch,
            fire_at: valid.fire_at,
            status: WakeStatus::Pending,
            fired_at: None,
            cancelled_at: None,
            note: None,
        };
        let saved = ctx.wakes.add_record(rec, now_epoch)?;
        let _ = super::emit(json!({
            "wake_added": saved.id,
            "from": saved.from,
            "to": saved.to,
            "fire_at": saved.fire_at,
            "self_wake": saved.from == saved.to,
        }));
        Ok(json!({
            "ok": true,
            "wake": wake_record_json(&saved),
            "id": saved.id,
            "from": saved.from,
            "to": saved.to,
            "fire_at": saved.fire_at,
            "fire_at_utc": format_utc_rfc3339(saved.fire_at),
            "delay_secs": saved.fire_at.saturating_sub(now_epoch),
        }))
    })();
    res.unwrap_or_else(|e| json!({"ok": false, "error": e}))
}

pub(crate) fn handle_wake_list(
    ctx: &Arc<DesktopIpcContext>,
    actor: Option<&str>,
    all: bool,
) -> Value {
    let wakes: Vec<Value> = ctx
        .wakes
        .list_records(actor, all)
        .iter()
        .map(wake_record_json)
        .collect();
    json!({
        "ok": true,
        "count": wakes.len(),
        "wakes": wakes,
    })
}

pub(crate) fn handle_wake_cancel(ctx: &Arc<DesktopIpcContext>, id: &str) -> Value {
    match ctx
        .wakes
        .cancel_by_id(id, Some("cli_cancel"), now_epoch_secs())
    {
        Ok(rec) => {
            let _ = super::emit(json!({
                "wake_cancelled": rec.id,
                "from": rec.from,
                "to": rec.to,
            }));
            json!({
                "ok": true,
                "wake": wake_record_json(&rec),
                "id": rec.id,
                "status": rec.status.as_str(),
            })
        }
        Err(e) => json!({"ok": false, "error": e}),
    }
}

fn format_self_wake_header(
    wake: &WakeRecord,
    workspace_root: Option<&Path>,
    locale: Locale,
) -> String {
    let base = locale.pick("-# ⏰ Scheduled wake", "-# ⏰ 定时唤醒");
    let suffix = wake
        .title
        .clone()
        .or_else(|| extract_task_subject(&wake.body, workspace_root, DEFAULT_TASK_SUBJECT_COLS));
    compose_header_note(base, suffix.as_deref())
}

fn format_wake_body_with_overdue(wake: &WakeRecord, overdue_secs: i64, locale: Locale) -> String {
    if overdue_secs < 60 {
        return wake.body.clone();
    }
    match locale {
        Locale::En => format!(
            "{}\n\n(Note: delayed by {overdue_secs}s due to daemon downtime.)",
            wake.body
        ),
        Locale::ZhCn => format!(
            "{}\n\n（注：因守护进程离线，本次唤醒延迟 {overdue_secs}s 补发。）",
            wake.body
        ),
    }
}

pub(crate) fn dispatch_claimed_wake(
    ctx: Arc<DesktopIpcContext>,
    wake: WakeRecord,
    overdue_secs: i64,
) {
    if let Err(err) = authorize_wake_pair(&ctx, &wake.from, &wake.to) {
        if matches!(err, "wake_target_archived" | "peer_bus_clone_archived") {
            ctx.wakes.update_terminal_outcome(
                &wake.id,
                WakeStatus::SkippedArchived,
                Some(err.to_owned()),
            );
            let _ = super::emit(json!({
                "wake_skipped_archived": wake.id,
                "from": wake.from,
                "to": wake.to,
            }));
        } else {
            ctx.wakes
                .update_terminal_outcome(&wake.id, WakeStatus::Failed, Some(err.to_owned()));
            let _ = super::emit(json!({
                "wake_dispatch_failed": wake.id,
                "from": wake.from,
                "to": wake.to,
                "error": err,
            }));
        }
        return;
    }

    let locale = ctx.daemon.default_locale;
    let body_with_note = format_wake_body_with_overdue(&wake, overdue_secs, locale);
    let msg_id = super::peer_bus::next_local_msg_id();
    let now_epoch = now_epoch_secs();
    let self_wake = wake.from == wake.to;

    let res: Result<()> = if self_wake {
        if let Some(target_clone) = ctx.clones.get(&wake.to) {
            if target_clone.status != super::clone::CloneStatus::Active {
                ctx.wakes.update_terminal_outcome(
                    &wake.id,
                    WakeStatus::SkippedArchived,
                    Some("clone_archived".to_owned()),
                );
                let _ = super::emit(json!({
                    "wake_skipped_archived": wake.id,
                    "from": wake.from,
                    "to": wake.to,
                }));
                return;
            }
            let api = match ctx.clients.get(&target_clone.owner_bot).cloned() {
                Some(a) => a,
                None => {
                    ctx.wakes.update_terminal_outcome(
                        &wake.id,
                        WakeStatus::Failed,
                        Some("clone_owner_offline".to_owned()),
                    );
                    let _ = super::emit(json!({
                        "wake_dispatch_failed": wake.id,
                        "from": wake.from,
                        "to": wake.to,
                        "error": "clone_owner_offline",
                    }));
                    return;
                }
            };
            let title_line = wake
                .title
                .as_deref()
                .map(|t| format!("title={t}"))
                .unwrap_or_else(|| "self_wake".to_owned());
            let prompt = format!(
                "[SCHEDULED_WAKE | id={} | {}]\n\n{}",
                wake.id, title_line, body_with_note
            );
            if let Some(ref desktop_actor) = target_clone.desktop_actor {
                let header_note = format_self_wake_header(&wake, Some(&target_clone.cwd), locale);
                let item = DesktopQueueItem {
                    seq: 0,
                    bot: desktop_actor.clone(),
                    lane_key: target_clone.clone_id.clone(),
                    guild: ctx.daemon.config.guild.get(),
                    channel: target_clone.thread_id,
                    channel_alias: Some(target_clone.clone_id.clone()),
                    msg_id,
                    reference_id: None,
                    sender_id: ctx.daemon.config.owner.get(),
                    sender_is_bot: false,
                    sender_actor: Some(wake.from.clone()),
                    sender_label: "scheduled-wake".to_owned(),
                    content: body_with_note,
                    prompt,
                    is_collab: false,
                    deliver_to_home: false,
                    chain_root: msg_id,
                    hop: 0,
                    effective_max_hops: 0,
                    one_way_wakeup: true,
                    received_epoch: now_epoch,
                    trace_channel: target_clone.thread_id,
                    trace_card_id: None,
                    offline_notified: true,
                    ping_owner_on_reply: false,
                };
                match ctx.hub.as_ref() {
                    Some(hub) => {
                        let (_, transcript_path, ws_opt) =
                            super::clone::resolve_clone_desktop_meta(&ctx.daemon, &target_clone)
                                .unwrap_or((PathBuf::new(), None, Some(target_clone.cwd.clone())));
                        hub.enqueue_local_notify_traced(
                            item,
                            api,
                            transcript_path,
                            ws_opt.or_else(|| Some(target_clone.cwd.clone())),
                            Some(header_note),
                        )
                        .map(|_| ())
                    }
                    None => Err("desktop_hub_missing"),
                }
            } else if ctx.telemetry.is_draining() {
                Err("draining")
            } else {
                let header_note = format_self_wake_header(&wake, Some(&target_clone.cwd), locale);
                super::clone::execute_clone_turn(
                    &ctx.daemon,
                    &ctx.clones,
                    &api,
                    &ctx.conv_locks,
                    &ctx.overrides,
                    &ctx.model_catalog,
                    &ctx.session_pool,
                    &ctx.live,
                    &target_clone.clone_id,
                    msg_id,
                    &prompt,
                    Some(header_note),
                    super::clone::CloneTurnNotifyMode::BackgroundSilent {
                        alert_owner_on_failure: true,
                    },
                )
                .map(|_| ())
            }
        } else if super::desktop_ipc::resolve_desktop_target_route(
            &ctx.daemon,
            &wake.to,
            Some("solo"),
            None,
        )
        .is_ok()
        {
            let header_note = format_self_wake_header(&wake, None, locale);
            super::desktop_ipc::handle_local_notify_with_header(
                &ctx,
                &wake.to,
                Some("scheduled-wake"),
                &body_with_note,
                true,
                Some(header_note),
            )
            .map(|_| ())
        } else if let Some(lp) = ctx.daemon.hot_local_peer(&wake.to) {
            if !lp.enabled {
                Err("wake_target_disabled")
            } else {
                let item = DesktopQueueItem {
                    seq: 0,
                    bot: wake.to.clone(),
                    lane_key: format!("local-{}", wake.to),
                    guild: 0,
                    channel: 0,
                    channel_alias: Some("local_peer".to_owned()),
                    msg_id,
                    reference_id: None,
                    sender_id: 0,
                    sender_is_bot: false,
                    sender_actor: Some(wake.from.clone()),
                    sender_label: "scheduled-wake".to_owned(),
                    content: body_with_note.clone(),
                    prompt: format!("[SCHEDULED_WAKE | id={}]\n\n{}", wake.id, body_with_note),
                    is_collab: false,
                    deliver_to_home: false,
                    chain_root: msg_id,
                    hop: 0,
                    effective_max_hops: 0,
                    one_way_wakeup: true,
                    received_epoch: now_epoch,
                    trace_channel: 0,
                    trace_card_id: None,
                    offline_notified: true,
                    ping_owner_on_reply: false,
                };
                match ctx.hub.as_ref() {
                    Some(hub) => hub.enqueue_local_notify(item).map(|_| ()),
                    None => Err("desktop_hub_missing"),
                }
            }
        } else {
            Err("wake_actor_unknown")
        }
    } else {
        let cross_body = match wake.title.as_deref() {
            Some(t) => format!("[Scheduled wake · {t}]\n\n{body_with_note}"),
            None => body_with_note,
        };
        match super::peer_bus::dispatch_peer_send_inner(
            &ctx,
            &wake.from,
            &wake.to,
            &wake.intent,
            None,
            &cross_body,
            true,
            false,
        ) {
            Ok(v) if v["ok"] == true => Ok(()),
            Ok(v) => {
                let err_str = v["error"].as_str().unwrap_or("peer_send_failed").to_owned();
                ctx.wakes.update_terminal_outcome(
                    &wake.id,
                    WakeStatus::Failed,
                    Some(err_str.clone()),
                );
                let _ = super::emit(json!({
                    "wake_fired": wake.id,
                    "from": wake.from,
                    "to": wake.to,
                    "self_wake": false,
                    "overdue_secs": overdue_secs,
                    "ok": false,
                    "error": err_str,
                }));
                return;
            }
            Err(e) => Err(e),
        }
    };

    if let Err(err) = res {
        if err == "clone_archived" || err == "peer_bus_clone_archived" {
            ctx.wakes.update_terminal_outcome(
                &wake.id,
                WakeStatus::SkippedArchived,
                Some(err.to_owned()),
            );
            let _ = super::emit(json!({
                "wake_skipped_archived": wake.id,
                "from": wake.from,
                "to": wake.to,
            }));
            return;
        }
        ctx.wakes
            .update_terminal_outcome(&wake.id, WakeStatus::Failed, Some(err.to_owned()));
        let _ = super::emit(json!({
            "wake_fired": wake.id,
            "from": wake.from,
            "to": wake.to,
            "self_wake": self_wake,
            "overdue_secs": overdue_secs,
            "ok": false,
            "error": err,
        }));
        return;
    }

    let _ = super::emit(json!({
        "wake_fired": wake.id,
        "from": wake.from,
        "to": wake.to,
        "self_wake": self_wake,
        "overdue_secs": overdue_secs,
        "ok": true,
    }));
}

pub(crate) fn spawn_wake_scanner(
    ctx: Arc<DesktopIpcContext>,
    stopping: Arc<AtomicBool>,
) -> JoinHandle<()> {
    thread::Builder::new()
        .name("wake-scanner".to_owned())
        .spawn(move || {
            let ticks = (WAKE_SCAN_INTERVAL.as_millis() / WAKE_SCAN_TICK.as_millis()).max(1);
            while !stopping.load(Ordering::Acquire) {
                let (due, expired) = ctx.wakes.claim_due_wakes(now_epoch_secs());
                for (wake, overdue) in expired {
                    let _ = super::emit(json!({
                        "wake_expired_missed": wake.id,
                        "from": wake.from,
                        "to": wake.to,
                        "overdue_secs": overdue,
                    }));
                }
                for (wake, overdue) in due {
                    let ctx_w = Arc::clone(&ctx);
                    let wid = wake.id.clone();
                    let _ = thread::Builder::new()
                        .name(format!("wake-fire-{wid}"))
                        .spawn(move || dispatch_claimed_wake(ctx_w, wake, overdue));
                }
                for _ in 0..ticks {
                    if stopping.load(Ordering::Acquire) {
                        break;
                    }
                    thread::sleep(WAKE_SCAN_TICK);
                }
            }
        })
        .expect("spawn wake scanner")
}

#[allow(dead_code)]
fn _keep_id_import(_: Id) {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rfc3339_parser_handles_offsets_leap_years_and_rejects_invalid() {
        let z = parse_rfc3339_utc_epoch("2026-12-28T09:30:00Z").unwrap();
        assert_eq!(format_utc_rfc3339(z), "2026-12-28T09:30:00Z");

        let plus8 = parse_rfc3339_utc_epoch("2026-12-28T17:30:00+08:00").unwrap();
        assert_eq!(plus8, z);

        let minus5 = parse_rfc3339_utc_epoch("2026-12-28T04:30:00-05:00").unwrap();
        assert_eq!(minus5, z);

        let frac = parse_rfc3339_utc_epoch("2026-12-28t09:30:00.123456z").unwrap();
        assert_eq!(frac, z);

        let leap = parse_rfc3339_utc_epoch("2028-02-29T12:00:00Z").unwrap();
        assert_eq!(format_utc_rfc3339(leap), "2028-02-29T12:00:00Z");

        for bad in [
            "2027-02-29T12:00:00Z",
            "2026-04-31T12:00:00Z",
            "2026-12-28T09:30:00",
            "2026-12-28 09:30:00Z",
            "2026-12-28T09:30:00.Z",
            "2026-12-28T09:30:00+25:00",
            "2026-12-28T09:30:00+08:60",
            "2026-12-28T09:30:00Zextra",
            "2026-12-28T24:00:00Z",
            "1969-12-31T23:59:59Z",
        ] {
            assert_eq!(parse_rfc3339_utc_epoch(bad), Err("bad_wake_time"), "{bad}");
        }
    }

    #[test]
    fn validates_wake_add_guardrails() {
        let now = 1_800_000_000;
        let ok = validate_wake_add_inputs(
            "bot-a",
            None,
            None,
            Some(60),
            None,
            Some("Check build"),
            "ping me",
            now,
        )
        .unwrap();
        assert_eq!(ok.from, "bot-a");
        assert_eq!(ok.to, "bot-a");
        assert_eq!(ok.intent, "dispatch");
        assert_eq!(ok.fire_at, now + 60);

        assert_eq!(
            validate_wake_add_inputs(
                "bot-a",
                Some("node:bot-b"),
                None,
                Some(60),
                None,
                None,
                "x",
                now
            )
            .err(),
            Some("wake_federation_unsupported")
        );
        assert_eq!(
            validate_wake_add_inputs("bot-a", None, None, Some(10), None, None, "x", now).err(),
            Some("wake_delay_too_short")
        );
        assert_eq!(
            validate_wake_add_inputs(
                "bot-a",
                None,
                None,
                Some((MAX_WAKE_DELAY_SECS + 1) as u64),
                None,
                None,
                "x",
                now
            )
            .err(),
            Some("wake_delay_too_long")
        );
        assert_eq!(
            validate_wake_add_inputs(
                "bot-a",
                None,
                Some(&format_utc_rfc3339(now - 10)),
                None,
                None,
                None,
                "x",
                now
            )
            .err(),
            Some("wake_in_past")
        );
        assert_eq!(
            validate_wake_add_inputs(
                "bot-a",
                None,
                Some(&format_utc_rfc3339(now + 60)),
                Some(60),
                None,
                None,
                "x",
                now
            )
            .err(),
            Some("bad_wake_time")
        );
        assert_eq!(
            validate_wake_add_inputs(
                "bot-a",
                None,
                None,
                Some(60),
                Some("handback"),
                None,
                "x",
                now
            )
            .err(),
            Some("bad_intent")
        );
        assert_eq!(
            validate_wake_add_inputs(
                "bot-a",
                None,
                None,
                Some(60),
                None,
                Some("bad\ntitle"),
                "x",
                now
            )
            .err(),
            Some("wake_invalid_title")
        );
        let too_long_title = "t".repeat(MAX_WAKE_TITLE_CHARS + 1);
        assert_eq!(
            validate_wake_add_inputs(
                "bot-a",
                None,
                None,
                Some(60),
                None,
                Some(&too_long_title),
                "x",
                now
            )
            .err(),
            Some("wake_invalid_title")
        );
        let too_large_body = "b".repeat(MAX_WAKE_BODY_BYTES + 1);
        assert_eq!(
            validate_wake_add_inputs(
                "bot-a",
                None,
                None,
                Some(60),
                None,
                None,
                &too_large_body,
                now
            )
            .err(),
            Some("wake_body_too_large")
        );
    }

    #[test]
    fn store_persists_0600_caps_claims_at_most_once_and_expires_missed() {
        let dir = std::env::temp_dir().join(format!("batonbird-wake-store-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let store = WakeStore::open(&dir).unwrap();
        let now = 1_800_000_000;

        // Per-actor cap of 8
        for i in 0..MAX_PENDING_WAKES_PER_ACTOR {
            let rec = WakeRecord {
                id: format!("w-a-{i}"),
                from: "actor-0".to_owned(),
                to: "actor-0".to_owned(),
                intent: "dispatch".to_owned(),
                title: None,
                body: "hello".to_owned(),
                created_at: now,
                fire_at: now + 60 + i as i64,
                status: WakeStatus::Pending,
                fired_at: None,
                cancelled_at: None,
                note: None,
            };
            store.add_record(rec, now).unwrap();
        }
        let extra = WakeRecord {
            id: "w-a-overflow".to_owned(),
            from: "actor-0".to_owned(),
            to: "actor-0".to_owned(),
            intent: "dispatch".to_owned(),
            title: None,
            body: "hello".to_owned(),
            created_at: now,
            fire_at: now + 200,
            status: WakeStatus::Pending,
            fired_at: None,
            cancelled_at: None,
            note: None,
        };
        assert_eq!(
            store.add_record(extra, now).err(),
            Some("wake_actor_cap_reached")
        );

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(dir.join(WAKES_STATE_FILE))
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600);
        }

        // Global cap of 64 across actors
        for a in 1..8 {
            for i in 0..MAX_PENDING_WAKES_PER_ACTOR {
                let rec = WakeRecord {
                    id: format!("w-{a}-{i}"),
                    from: format!("actor-{a}"),
                    to: format!("actor-{a}"),
                    intent: "dispatch".to_owned(),
                    title: None,
                    body: "hello".to_owned(),
                    created_at: now,
                    fire_at: now + 600 + (a * 10 + i) as i64,
                    status: WakeStatus::Pending,
                    fired_at: None,
                    cancelled_at: None,
                    note: None,
                };
                store.add_record(rec, now).unwrap();
            }
        }
        assert_eq!(store.list_pending(None).len(), MAX_PENDING_WAKES);
        let global_overflow = WakeRecord {
            id: "w-global-overflow".to_owned(),
            from: "actor-99".to_owned(),
            to: "actor-99".to_owned(),
            intent: "dispatch".to_owned(),
            title: None,
            body: "hello".to_owned(),
            created_at: now,
            fire_at: now + 900,
            status: WakeStatus::Pending,
            fired_at: None,
            cancelled_at: None,
            note: None,
        };
        assert_eq!(
            store.add_record(global_overflow, now).err(),
            Some("wake_global_cap_reached")
        );

        // Claim due wake with 120s overdue, verify persisted fired_at prevents double-fire after reopen
        let (due, expired) = store.claim_due_wakes(now + 180);
        assert!(expired.is_empty());
        assert_eq!(due.len(), MAX_PENDING_WAKES_PER_ACTOR);
        assert!(
            due.iter()
                .all(|(r, _)| r.status == WakeStatus::Fired && r.fired_at == Some(now + 180))
        );

        let reopened = WakeStore::open(&dir).unwrap();
        let (due2, expired2) = reopened.claim_due_wakes(now + 180);
        assert!(due2.is_empty());
        assert!(expired2.is_empty());

        // Cancel wakes targeting actor-1
        assert_eq!(
            reopened.cancel_wakes_for_target("actor-1", "clone_archived"),
            MAX_PENDING_WAKES_PER_ACTOR
        );

        // Remaining actor-2..7 wakes expire after >24h overdue
        let (due3, expired3) = reopened.claim_due_wakes(now + 600 + WAKE_MISSED_EXPIRE_SECS + 1000);
        assert!(due3.is_empty());
        assert_eq!(expired3.len(), 6 * MAX_PENDING_WAKES_PER_ACTOR);
        assert!(
            expired3
                .iter()
                .all(|(r, _)| r.status == WakeStatus::ExpiredMissed)
        );
        assert!(reopened.list_pending(None).is_empty());

        let _ = fs::remove_dir_all(&dir);
    }
}

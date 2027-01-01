//! Persistent `0600` FIFO queue for `desktop_pull` bots.
use crate::lane_runtime::{Result, ensure_private_dir};
use crate::platform::fs::{open_private_write, replace_file_atomic};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, VecDeque},
    fs,
    io::Write,
    path::{Path, PathBuf},
};

/// Durable queue entry delivered to a `desktop_pull` bot's `wait` consumer.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DesktopQueueItem {
    pub seq: u64,
    pub bot: String,
    pub lane_key: String,
    pub guild: u64,
    pub channel: u64,
    #[serde(default)]
    pub channel_alias: Option<String>,
    pub msg_id: u64,
    pub sender_id: u64,
    pub sender_label: String,
    pub sender_is_bot: bool,
    #[serde(default)]
    pub sender_actor: Option<String>,
    pub content: String,
    pub prompt: String,
    #[serde(default)]
    pub reference_id: Option<u64>,
    pub received_epoch: i64,
    pub is_collab: bool,
    pub deliver_to_home: bool,
    #[serde(default)]
    pub one_way_wakeup: bool,
    #[serde(default)]
    pub hop: u32,
    #[serde(default)]
    pub effective_max_hops: u32,
    #[serde(default)]
    pub chain_root: u64,
    pub trace_channel: u64,
    #[serde(default)]
    pub trace_card_id: Option<u64>,
    #[serde(default)]
    pub offline_notified: bool,
    #[serde(default)]
    pub ping_owner_on_reply: bool,
}

/// Durable crash-safe metadata tying an active `desktop_push` `auto` reply
/// `in_flight` item to its injected `USER_INPUT` transcript step and fingerprint.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersistedAutoReplyMeta {
    pub msg_id: u64,
    pub channel: u64,
    pub fingerprint: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefix_fingerprint: Option<(usize, u64)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub matched_user_step: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_user_id: Option<u64>,
    #[serde(default)]
    pub ping_owner_on_reply: bool,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct PersistedQueue {
    version: u32,
    next_seq: u64,
    pending: VecDeque<DesktopQueueItem>,
    in_flight: BTreeMap<String, DesktopQueueItem>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    in_flight_auto_reply: BTreeMap<String, PersistedAutoReplyMeta>,
}

/// Single-process durable queue for one or more `desktop_pull` bots sharing a directory.
pub struct DesktopQueue {
    dir: PathBuf,
    path: PathBuf,
    state: PersistedQueue,
}

impl DesktopQueue {
    pub fn open(dir: &Path) -> Result<Self> {
        ensure_private_dir(dir)?;
        let path = dir.join("desktop-queue.json");
        let state = if path.exists() {
            let raw = fs::read(&path).map_err(|_| "desktop_queue_read")?;
            let parsed: PersistedQueue =
                serde_json::from_slice(&raw).map_err(|_| "desktop_queue_corrupt")?;
            if parsed.version != 1 {
                return Err("desktop_queue_version");
            }
            parsed
        } else {
            PersistedQueue {
                version: 1,
                next_seq: 1,
                pending: VecDeque::new(),
                in_flight: BTreeMap::new(),
                in_flight_auto_reply: BTreeMap::new(),
            }
        };
        Ok(Self {
            dir: dir.to_path_buf(),
            path,
            state,
        })
    }

    fn persist(&self) -> Result<()> {
        let temp = self
            .dir
            .join(format!(".desktop-queue-{}.tmp", std::process::id()));
        let bytes = serde_json::to_vec(&self.state).map_err(|_| "desktop_queue_encode")?;
        let mut f = open_private_write(&temp, false).map_err(|_| "desktop_queue_write")?;
        if f.write_all(&bytes).and_then(|_| f.sync_all()).is_err() {
            drop(f);
            let _ = fs::remove_file(&temp);
            return Err("desktop_queue_write");
        }
        drop(f);
        replace_file_atomic(&temp, &self.path).map_err(|_| {
            let _ = fs::remove_file(&temp);
            "desktop_queue_write"
        })?;
        let _ = crate::platform::fs::sync_dir(&self.dir);
        Ok(())
    }

    /// Enqueue a new message idempotently (deduplicated by `(channel, msg_id)`).
    pub fn enqueue(&mut self, mut item: DesktopQueueItem) -> Result<Option<DesktopQueueItem>> {
        let dup = self
            .state
            .pending
            .iter()
            .any(|q| q.channel == item.channel && q.msg_id == item.msg_id)
            || self
                .state
                .in_flight
                .values()
                .any(|q| q.channel == item.channel && q.msg_id == item.msg_id);
        if dup {
            return Ok(None);
        }
        item.seq = self.state.next_seq;
        self.state.next_seq = self.state.next_seq.saturating_add(1);
        self.state.pending.push_back(item.clone());
        self.persist()?;
        Ok(Some(item))
    }

    /// Claim the oldest pending item for `bot` (moves into `in_flight`).
    pub fn claim_next(&mut self, bot: &str) -> Result<Option<DesktopQueueItem>> {
        if self.state.in_flight.contains_key(bot) {
            return Ok(None);
        }
        let pos = self.state.pending.iter().position(|q| q.bot == bot);
        let Some(idx) = pos else {
            return Ok(None);
        };
        let Some(item) = self.state.pending.remove(idx) else {
            return Ok(None);
        };
        // One-way terminal wakeups (`[完结]`/`[通知]`/`[失败通知]`) have no paired
        // reply to close them, so never occupy `in_flight` or report fake BUSY status.
        if !item.one_way_wakeup {
            self.state.in_flight_auto_reply.remove(bot);
            self.state.in_flight.insert(bot.to_owned(), item.clone());
        }
        self.persist()?;
        Ok(Some(item))
    }

    /// Roll an undelivered claimed item back to the front of `pending` so no message drops.
    pub fn requeue_front(&mut self, bot: &str, item: DesktopQueueItem) -> Result<()> {
        if self
            .state
            .in_flight
            .get(bot)
            .is_some_and(|cur| cur.msg_id == item.msg_id)
        {
            self.state.in_flight.remove(bot);
            self.state.in_flight_auto_reply.remove(bot);
        }
        self.state.pending.push_front(item);
        self.persist()
    }

    /// Claim the oldest pending item for `desktop_push` delivery without
    /// blocking on a prior unreplied `in_flight` item. One-way wakeups leave
    /// existing `in_flight` untouched; human/replyable turns displace it and
    /// return the displaced item so explicit `--reply-to` remains reachable.
    pub fn claim_next_push(
        &mut self,
        bot: &str,
    ) -> Result<Option<(DesktopQueueItem, Option<DesktopQueueItem>)>> {
        self.claim_next_push_with_policy(bot, true)
    }

    /// Policy-aware variant of `claim_next_push`. When `allow_one_way` is false
    /// (actor is authoritatively running), skips queued `one_way_wakeup` items
    /// while still allowing replyable human turns to proceed immediately.
    pub fn claim_next_push_with_policy(
        &mut self,
        bot: &str,
        allow_one_way: bool,
    ) -> Result<Option<(DesktopQueueItem, Option<DesktopQueueItem>)>> {
        let pos = self
            .state
            .pending
            .iter()
            .position(|q| q.bot == bot && (allow_one_way || !q.one_way_wakeup));
        let Some(idx) = pos else {
            return Ok(None);
        };
        let Some(item) = self.state.pending.remove(idx) else {
            return Ok(None);
        };
        let displaced = if item.one_way_wakeup {
            None
        } else {
            self.state.in_flight_auto_reply.remove(bot);
            self.state.in_flight.insert(bot.to_owned(), item.clone())
        };
        self.persist()?;
        Ok(Some((item, displaced)))
    }

    pub fn in_flight(&self, bot: &str) -> Option<DesktopQueueItem> {
        self.state.in_flight.get(bot).cloned()
    }

    pub fn in_flight_auto_reply(&self, bot: &str) -> Option<PersistedAutoReplyMeta> {
        let cur = self.state.in_flight.get(bot)?;
        let meta = self.state.in_flight_auto_reply.get(bot)?;
        (meta.msg_id == cur.msg_id).then(|| meta.clone())
    }

    pub fn set_in_flight_auto_reply(
        &mut self,
        bot: &str,
        meta: PersistedAutoReplyMeta,
    ) -> Result<bool> {
        let matches = self
            .state
            .in_flight
            .get(bot)
            .is_some_and(|cur| cur.msg_id == meta.msg_id);
        if !matches {
            return Ok(false);
        }
        self.state.in_flight_auto_reply.insert(bot.to_owned(), meta);
        self.persist()?;
        Ok(true)
    }

    pub fn set_in_flight_matched_user_step(
        &mut self,
        bot: &str,
        msg_id: u64,
        step_index: u64,
    ) -> Result<bool> {
        let matches = self
            .state
            .in_flight
            .get(bot)
            .is_some_and(|cur| cur.msg_id == msg_id);
        if !matches {
            return Ok(false);
        }
        let Some(meta) = self.state.in_flight_auto_reply.get_mut(bot) else {
            return Ok(false);
        };
        if meta.msg_id != msg_id || meta.matched_user_step == Some(step_index) {
            return Ok(false);
        }
        meta.matched_user_step = Some(step_index);
        self.persist()?;
        Ok(true)
    }

    pub fn has_pending(&self, bot: &str, msg_id: u64) -> bool {
        self.state
            .pending
            .iter()
            .any(|q| q.bot == bot && q.msg_id == msg_id)
    }

    pub fn set_trace_card(
        &mut self,
        bot: &str,
        msg_id: u64,
        card_id: u64,
        offline_notified: bool,
    ) -> Result<bool> {
        if let Some(item) = self
            .state
            .pending
            .iter_mut()
            .find(|q| q.bot == bot && q.msg_id == msg_id)
        {
            item.trace_card_id = Some(card_id);
            item.offline_notified = offline_notified;
            self.persist()?;
            return Ok(true);
        }
        if let Some(item) = self.state.in_flight.get_mut(bot)
            && item.msg_id == msg_id
        {
            item.trace_card_id = Some(card_id);
            item.offline_notified = offline_notified;
            self.persist()?;
            return Ok(true);
        }
        Ok(false)
    }

    pub fn complete_in_flight(
        &mut self,
        bot: &str,
        msg_id: Option<u64>,
    ) -> Result<Option<DesktopQueueItem>> {
        let matches = self
            .state
            .in_flight
            .get(bot)
            .is_some_and(|item| msg_id.is_none() || msg_id == Some(item.msg_id));
        if !matches {
            return Ok(None);
        }
        let removed = self.state.in_flight.remove(bot);
        self.state.in_flight_auto_reply.remove(bot);
        self.persist()?;
        Ok(removed)
    }

    pub fn pending_count(&self, bot: &str) -> usize {
        self.state.pending.iter().filter(|q| q.bot == bot).count()
    }
}

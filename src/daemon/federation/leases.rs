//! Durable private (`0600` on Unix) one-shot reply-lease stores persisted as
//! SHA-256 digests so plaintext `reply_token` values never sit on disk on the
//! issuing node.
use super::auth::{random_hex, sha256_hex};
use crate::lane_runtime::{Result, ensure_private_dir};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    sync::Mutex,
};

const LEASES_FILE: &str = "leases.json";
const INBOUND_REPLIES_FILE: &str = "inbound_replies.json";

fn persist_json_0600<T: Serialize>(path: &Path, value: &T) -> Result<()> {
    let parent = path.parent().ok_or("federation_state_path")?;
    ensure_private_dir(parent)?;
    let mut buf = serde_json::to_vec_pretty(value).map_err(|_| "federation_encode")?;
    buf.push(b'\n');
    crate::platform::fs::write_private_file_atomic(path, &buf).map_err(|_| "federation_state_write")
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OutboundReplyLease {
    pub reply_token_sha256: String,
    pub thread_id: String,
    pub remote_node: String,
    pub expected_remote_actor: String,
    pub local_initiator_actor: String,
    pub created_epoch: i64,
    pub expires_epoch: i64,
    pub remaining_replies: u32,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct OutboundLeasesState {
    version: u32,
    leases: BTreeMap<String, OutboundReplyLease>,
}

pub(crate) struct OutboundLeaseStore {
    path: PathBuf,
    state: Mutex<OutboundLeasesState>,
}

impl OutboundLeaseStore {
    pub(crate) fn open(fed_dir: &Path) -> Result<Self> {
        ensure_private_dir(fed_dir)?;
        let path = fed_dir.join(LEASES_FILE);
        let state = if path.exists() {
            let raw = fs::read(&path).map_err(|_| "federation_leases_read")?;
            serde_json::from_slice::<OutboundLeasesState>(&raw).unwrap_or(OutboundLeasesState {
                version: 1,
                leases: BTreeMap::new(),
            })
        } else {
            OutboundLeasesState {
                version: 1,
                leases: BTreeMap::new(),
            }
        };
        Ok(Self {
            path,
            state: Mutex::new(state),
        })
    }

    pub(crate) fn issue_lease(
        &self,
        thread_id: &str,
        remote_node: &str,
        expected_remote_actor: &str,
        local_initiator_actor: &str,
        ttl_secs: u64,
        now_epoch: i64,
    ) -> Result<(String, OutboundReplyLease)> {
        let token = random_hex(32)?;
        let token_hash = sha256_hex(token.as_bytes());
        let lease = OutboundReplyLease {
            reply_token_sha256: token_hash.clone(),
            thread_id: thread_id.to_owned(),
            remote_node: remote_node.to_owned(),
            expected_remote_actor: expected_remote_actor.to_owned(),
            local_initiator_actor: local_initiator_actor.to_owned(),
            created_epoch: now_epoch,
            expires_epoch: now_epoch.saturating_add(ttl_secs as i64),
            remaining_replies: 1,
        };
        let mut st = self.state.lock().map_err(|_| "federation_leases_lock")?;
        st.leases
            .retain(|_, l| l.expires_epoch > now_epoch && l.remaining_replies > 0);
        st.leases.insert(token_hash, lease.clone());
        persist_json_0600(&self.path, &*st)?;
        Ok((token, lease))
    }

    pub(crate) fn revoke_lease(&self, reply_token_sha256: &str) {
        if let Ok(mut st) = self.state.lock()
            && st.leases.remove(reply_token_sha256).is_some()
        {
            let _ = persist_json_0600(&self.path, &*st);
        }
    }

    /// Atomically validate and destroy a one-shot outbound reply lease.
    pub(crate) fn consume_lease(
        &self,
        reply_token: &str,
        thread_id: &str,
        remote_node: &str,
        remote_actor: &str,
        target_local_actor: &str,
        now_epoch: i64,
    ) -> Result<OutboundReplyLease> {
        let token_hash = sha256_hex(reply_token.trim().as_bytes());
        let mut st = self.state.lock().map_err(|_| "federation_leases_lock")?;
        let Some(existing) = st.leases.get(&token_hash).cloned() else {
            return Err("reply_token_invalid");
        };
        if existing.expires_epoch <= now_epoch {
            st.leases.remove(&token_hash);
            let _ = persist_json_0600(&self.path, &*st);
            return Err("reply_token_expired");
        }
        if existing.remaining_replies == 0
            || existing.thread_id != thread_id
            || existing.remote_node != remote_node
            || existing.expected_remote_actor != remote_actor
            || existing.local_initiator_actor != target_local_actor
        {
            return Err("reply_token_mismatch");
        }
        st.leases.remove(&token_hash);
        persist_json_0600(&self.path, &*st)?;
        Ok(existing)
    }

    pub(crate) fn active_count(&self, now_epoch: i64) -> usize {
        self.state
            .lock()
            .map(|st| {
                st.leases
                    .values()
                    .filter(|l| l.expires_epoch > now_epoch && l.remaining_replies > 0)
                    .count()
            })
            .unwrap_or(0)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InboundReplyGrant {
    pub thread_id: String,
    pub local_actor: String,
    pub return_node: String,
    pub return_actor: String,
    pub reply_token: String,
    pub received_epoch: i64,
    pub expires_epoch: i64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct InboundRepliesState {
    version: u32,
    grants: BTreeMap<String, InboundReplyGrant>,
}

pub(crate) struct InboundReplyStore {
    path: PathBuf,
    state: Mutex<InboundRepliesState>,
}

impl InboundReplyStore {
    fn key(thread_id: &str, local_actor: &str, return_node: &str, return_actor: &str) -> String {
        format!("{thread_id}\n{local_actor}\n{return_node}\n{return_actor}")
    }

    pub(crate) fn open(fed_dir: &Path) -> Result<Self> {
        ensure_private_dir(fed_dir)?;
        let path = fed_dir.join(INBOUND_REPLIES_FILE);
        let state = if path.exists() {
            let raw = fs::read(&path).map_err(|_| "federation_inbound_read")?;
            serde_json::from_slice::<InboundRepliesState>(&raw).unwrap_or(InboundRepliesState {
                version: 1,
                grants: BTreeMap::new(),
            })
        } else {
            InboundRepliesState {
                version: 1,
                grants: BTreeMap::new(),
            }
        };
        Ok(Self {
            path,
            state: Mutex::new(state),
        })
    }

    pub(crate) fn store_grant(&self, grant: InboundReplyGrant, now_epoch: i64) -> Result<()> {
        let mut st = self.state.lock().map_err(|_| "federation_inbound_lock")?;
        st.grants.retain(|_, g| g.expires_epoch > now_epoch);
        let k = Self::key(
            &grant.thread_id,
            &grant.local_actor,
            &grant.return_node,
            &grant.return_actor,
        );
        st.grants.insert(k, grant);
        persist_json_0600(&self.path, &*st)
    }

    pub(crate) fn peek_grant(
        &self,
        thread_id: &str,
        local_actor: &str,
        return_node: &str,
        return_actor: &str,
        now_epoch: i64,
    ) -> Result<InboundReplyGrant> {
        let mut st = self.state.lock().map_err(|_| "federation_inbound_lock")?;
        let k = Self::key(thread_id, local_actor, return_node, return_actor);
        let Some(grant) = st.grants.get(&k).cloned() else {
            return Err("federation_reply_lease_missing");
        };
        if grant.expires_epoch <= now_epoch {
            st.grants.remove(&k);
            let _ = persist_json_0600(&self.path, &*st);
            return Err("federation_reply_lease_expired");
        }
        Ok(grant)
    }

    pub(crate) fn remove_grant(
        &self,
        thread_id: &str,
        local_actor: &str,
        return_node: &str,
        return_actor: &str,
    ) {
        let k = Self::key(thread_id, local_actor, return_node, return_actor);
        if let Ok(mut st) = self.state.lock()
            && st.grants.remove(&k).is_some()
        {
            let _ = persist_json_0600(&self.path, &*st);
        }
    }

    pub(crate) fn active_count(&self, now_epoch: i64) -> usize {
        self.state
            .lock()
            .map(|st| {
                st.grants
                    .values()
                    .filter(|g| g.expires_epoch > now_epoch)
                    .count()
            })
            .unwrap_or(0)
    }
}

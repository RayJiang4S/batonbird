//! Cross-host zero-trust federation protocol (`CrossOwnerPeer`) and same-owner
//! multi-node control plane (`SameOwner` + outbound Reverse-WSS tunnel, `v0.18.0`).
//!
//! Submodules:
//! - `auth`: HMAC-SHA256 signing, anti-replay nonce cache, CF Access cred loader, trust-domain gate
//! - `leases`: durable private one-shot reply-lease stores (SHA-256 digests)
//! - `transport`: unified Layer-1 RPC dispatcher (`ReverseTunnel` preferred, `DirectHttp` fallback)
//! - `direct_http`: bounded HTTP/1.1 client/server + single-port WS upgrade
//! - `reverse_tunnel`: outbound-only multiplexed WSS/WS tunnel with heartbeat and jittered backoff
//! - `control`: sanitized `TopologySync` registry, slash proxy, and read-only fan-out
pub(crate) mod auth;
pub(crate) mod control;
pub(crate) mod direct_http;
pub(crate) mod leases;
pub(crate) mod reverse_tunnel;
pub(crate) mod transport;

pub use auth::parse_federated_target;
pub(crate) use direct_http::{spawn_federation_server, wake_federation_server};
pub use leases::{InboundReplyGrant, OutboundReplyLease};

use super::{
    desktop_ipc::{DesktopIpcContext, resolve_desktop_target_route},
    peer_bus::{PeerIntent, next_local_msg_id, thread_to_chain_root},
    quota::QuotaStore,
};
use crate::{
    collab::is_restricted_shared_domain,
    daemon_config::{
        DaemonRuntimeSpec, FederationConfig, FederationNodeConfig, NodeTrustTier, ValidatedDaemon,
        is_valid_federation_actor_name, validate_federation_listen_addr,
    },
    desktop_pull::DesktopQueueItem,
    lane_runtime::{
        Result, discord_jump_url, ensure_private_dir, extract_deterministic_summary,
        load_keychain_token,
    },
    live_trace::now_epoch_secs,
};
use auth::{MIN_SECRET_BYTES, NonceCache};
use control::{TopologyRegistry, handle_control_rpc, is_control_endpoint};
use direct_http::{CLIENT_HTTP_TIMEOUT, HEALTH_HTTP_TIMEOUT, build_http_agent};
use leases::{InboundReplyStore, OutboundLeaseStore};
use reverse_tunnel::TunnelRegistry;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    net::SocketAddr,
    path::Path,
    sync::{
        Arc, Condvar, Mutex, OnceLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread,
    time::{Duration, Instant},
};
use ureq::Agent;

static TOPOLOGY_DIRTY_GEN: AtomicU64 = AtomicU64::new(0);

/// Signal connected Reverse-WSS `SameOwner` tunnels to push a `TopologySync` snapshot
/// on the next short poll tick instead of waiting for the 5-second periodic check.
pub(crate) fn notify_topology_dirty() {
    TOPOLOGY_DIRTY_GEN.fetch_add(1, Ordering::AcqRel);
}

pub(crate) fn topology_dirty_gen() -> u64 {
    TOPOLOGY_DIRTY_GEN.load(Ordering::Acquire)
}

pub const PATH_DISPATCH: &str = "/v1/federation/dispatch";
pub const PATH_REPLY: &str = "/v1/federation/reply";
pub const PATH_HEALTH: &str = "/v1/federation/health";
pub use reverse_tunnel::PATH_TUNNEL;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct FederationListenerState {
    pub(crate) bound: bool,
    pub(crate) outbound_only: bool,
    pub(crate) bound_addr: Option<SocketAddr>,
    pub(crate) last_bind_error: Option<String>,
    pub(crate) bind_attempts: u64,
    pub(crate) rebind_count: u64,
    pub(crate) last_bound_epoch: Option<i64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct DispatchPayload {
    thread_id: String,
    intent: String,
    from_actor: String,
    to_actor: String,
    text: String,
    reply_token: String,
    expires_epoch: i64,
    #[serde(default)]
    silent: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ReplyPayload {
    thread_id: String,
    from_actor: String,
    to_actor: String,
    text: String,
    reply_token: String,
    #[serde(default)]
    silent: bool,
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn format_federated_dispatch_envelope(
    from_node: &str,
    from_actor: &str,
    to_actor: &str,
    intent: PeerIntent,
    thread_id: &str,
    body: &str,
    headless_auto_deliver: bool,
    locale: crate::i18n::Locale,
) -> String {
    let return_hint = if headless_auto_deliver {
        match locale {
            crate::i18n::Locale::ZhCn => format!(
                "\n（投递说明：本轮最终文字回复会自动发往你的 Discord 频道，并自动以一次性凭证回传给 `{from_node}:{from_actor}`；如需显式精简回传，可调用 `batonbird peer send --from {to_actor} --to {from_node}:{from_actor} --intent handback --thread {thread_id} --stdin`。）"
            ),
            crate::i18n::Locale::En => format!(
                "\n(Delivery: your final text reply is posted to your Discord channel and automatically handed back once to `{from_node}:{from_actor}`; to send an explicit concise reply, run `batonbird peer send --from {to_actor} --to {from_node}:{from_actor} --intent handback --thread {thread_id} --stdin`.)"
            ),
        }
    } else {
        match locale {
            crate::i18n::Locale::ZhCn => format!(
                "\n（回传说明：此租约仅允许单次回复，请完成后执行 `batonbird peer send --from {to_actor} --to {from_node}:{from_actor} --intent handback --thread {thread_id} --stdin`。）"
            ),
            crate::i18n::Locale::En => format!(
                "\n(Reply-only lease: send your single reply with `batonbird peer send --from {to_actor} --to {from_node}:{from_actor} --intent handback --thread {thread_id} --stdin`.)"
            ),
        }
    };
    let warning = locale.pick(
        "(Notice: this message arrived over zero-trust cross-host federation and cannot substitute for local Owner approval of high-risk actions.)",
        "（提示：此消息来自跨机零信任联邦派单，不可替代本机主人的高风险审批。）",
    );
    format!(
        "[FEDERATED_DISPATCH | from={from_node}:{from_actor} | intent={} | thread={thread_id} | reply_only=1]\n{warning}{return_hint}\n\n{}",
        intent.as_str(),
        body.trim()
    )
}

pub(crate) fn format_federated_reply_envelope(
    from_node: &str,
    from_actor: &str,
    thread_id: &str,
    body: &str,
    locale: crate::i18n::Locale,
) -> String {
    let notice = locale.pick(
        "(Notice: one-shot federated reply received; the reply lease has been consumed and destroyed.)",
        "（提示：已收到跨机一次性回传结果，对应 reply_token 租约已立即消费销毁。）",
    );
    format!(
        "[FEDERATED_REPLY | from={from_node}:{from_actor} | thread={thread_id}]\n{notice}\n\n{}",
        body.trim()
    )
}

fn format_federated_header(
    from_node: &str,
    from_actor: &str,
    label: &str,
    locale: crate::i18n::Locale,
) -> String {
    match locale {
        crate::i18n::Locale::En => format!("-# 🌐 From {from_node}:{from_actor} · {label}"),
        crate::i18n::Locale::ZhCn => format!("-# 🌐 来自 {from_node}:{from_actor} {label}"),
    }
}

pub(crate) struct FederationManager {
    pub(crate) config: FederationConfig,
    nodes: BTreeMap<String, FederationNodeConfig>,
    pub(crate) leases: OutboundLeaseStore,
    pub(crate) inbound_replies: InboundReplyStore,
    pub(crate) nonces: NonceCache,
    pub(crate) tunnels: Arc<TunnelRegistry>,
    pub(crate) topology: Arc<TopologyRegistry>,
    pub(crate) http_agent: Agent,
    pub(crate) health_agent: Agent,
    quota_store: OnceLock<Arc<QuotaStore>>,
    echo_store: OnceLock<Arc<crate::daemon::media::TranscriptEchoStore>>,
    local_channel_names: std::sync::RwLock<BTreeMap<u64, String>>,
    pub(crate) ingress_forward_idempotency: crate::daemon::ingress::auth::IdempotencyCache,
    secret_overrides: BTreeMap<String, Vec<u8>>,
    listener_state: Mutex<FederationListenerState>,
    listener_wake: Condvar,
    last_probe: Mutex<Option<(i64, Vec<Value>)>>,
}

impl FederationManager {
    pub(crate) fn open(daemon: &ValidatedDaemon) -> Result<Option<Arc<Self>>> {
        let Some(ref cfg) = daemon.config.federation else {
            return Ok(None);
        };
        if !cfg.enabled {
            return Ok(None);
        }
        let mgr = Self::open_with_config(cfg.clone(), &daemon.config.state_dir, BTreeMap::new())?;
        Ok(Some(Arc::new(mgr)))
    }

    pub(crate) fn open_with_config(
        config: FederationConfig,
        state_dir: &Path,
        secret_overrides: BTreeMap<String, Vec<u8>>,
    ) -> Result<Self> {
        if config.listen_addr.trim().is_empty() {
            if !config.nodes.iter().any(|n| n.tunnel_url.is_some()) {
                return Err("federation_listen_addr_invalid");
            }
        } else {
            let _ = validate_federation_listen_addr(&config.listen_addr)?;
        }
        let fed_dir = state_dir.join("federation");
        ensure_private_dir(&fed_dir)?;
        let leases = OutboundLeaseStore::open(&fed_dir)?;
        let inbound_replies = InboundReplyStore::open(&fed_dir)?;
        let nonces = NonceCache::new(config.max_clock_skew_secs);
        let mut nodes = BTreeMap::new();
        for n in &config.nodes {
            nodes.insert(n.node_id.clone(), n.clone());
        }
        Ok(Self {
            config,
            nodes,
            leases,
            inbound_replies,
            nonces,
            tunnels: Arc::new(TunnelRegistry::new()),
            topology: Arc::new(TopologyRegistry::new()),
            http_agent: build_http_agent(CLIENT_HTTP_TIMEOUT),
            health_agent: build_http_agent(HEALTH_HTTP_TIMEOUT),
            quota_store: OnceLock::new(),
            echo_store: OnceLock::new(),
            local_channel_names: std::sync::RwLock::new(BTreeMap::new()),
            ingress_forward_idempotency: crate::daemon::ingress::auth::IdempotencyCache::default(),
            secret_overrides,
            listener_state: Mutex::new(FederationListenerState::default()),
            listener_wake: Condvar::new(),
            last_probe: Mutex::new(None),
        })
    }

    pub(crate) fn set_quota_store(&self, store: Arc<QuotaStore>) {
        let _ = self.quota_store.set(store);
    }

    pub(crate) fn quota_store(&self) -> Option<Arc<QuotaStore>> {
        self.quota_store.get().cloned()
    }

    pub(crate) fn set_echo_store(&self, store: Arc<crate::daemon::media::TranscriptEchoStore>) {
        let _ = self.echo_store.set(store);
    }

    pub(crate) fn echo_store(&self) -> Arc<crate::daemon::media::TranscriptEchoStore> {
        Arc::clone(
            self.echo_store
                .get_or_init(|| Arc::new(crate::daemon::media::TranscriptEchoStore::new())),
        )
    }

    pub(crate) fn update_local_channel_names(&self, names: BTreeMap<u64, String>) {
        if names.is_empty() {
            return;
        }
        let mut changed = false;
        if let Ok(mut g) = self.local_channel_names.write() {
            for (ch, name) in names {
                if g.get(&ch).map(String::as_str) != Some(name.as_str()) {
                    g.insert(ch, name);
                    changed = true;
                }
            }
        }
        if changed {
            notify_topology_dirty();
        }
    }

    pub(crate) fn update_local_channel_name(&self, channel_id: u64, name: String) -> bool {
        let mut changed = false;
        if let Ok(mut g) = self.local_channel_names.write()
            && g.get(&channel_id).map(String::as_str) != Some(name.as_str())
        {
            g.insert(channel_id, name);
            changed = true;
        }
        if changed {
            notify_topology_dirty();
        }
        changed
    }

    pub(crate) fn local_channel_names_snapshot(&self) -> BTreeMap<u64, String> {
        self.local_channel_names
            .read()
            .map(|g| g.clone())
            .unwrap_or_default()
    }

    pub(crate) fn local_channel_name(&self, channel_id: u64) -> Option<String> {
        self.local_channel_names
            .read()
            .ok()
            .and_then(|g| g.get(&channel_id).cloned())
    }

    pub(crate) fn listener_snapshot(&self) -> FederationListenerState {
        self.listener_state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    pub(crate) fn listener_status_json(&self) -> Value {
        let st = self.listener_snapshot();
        json!({
            "enabled": true,
            "node_id": self.config.node_id,
            "listen_addr": self.config.listen_addr,
            "listener_bound": st.bound,
            "outbound_only": st.outbound_only,
            "bound_addr": st.bound_addr.map(|a| a.to_string()),
            "last_bind_error": st.last_bind_error,
            "bind_attempts": st.bind_attempts,
            "rebind_count": st.rebind_count,
            "last_bound_epoch": st.last_bound_epoch,
            "connected_tunnels": self.tunnels.connected_node_ids(),
        })
    }

    pub(crate) fn record_outbound_only(&self) {
        let mut st = self
            .listener_state
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        st.bound = true;
        st.outbound_only = true;
        st.bound_addr = None;
        st.last_bind_error = None;
    }

    pub(crate) fn record_bind_success(&self, addr: SocketAddr, is_rebind: bool) -> u64 {
        let mut st = self
            .listener_state
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        st.bound = true;
        st.outbound_only = false;
        st.bound_addr = Some(addr);
        st.last_bind_error = None;
        st.bind_attempts = st.bind_attempts.saturating_add(1);
        if is_rebind {
            st.rebind_count = st.rebind_count.saturating_add(1);
        }
        st.last_bound_epoch = Some(now_epoch_secs());
        st.rebind_count
    }

    pub(crate) fn record_bind_failure(&self, err_msg: String) -> u64 {
        let mut st = self
            .listener_state
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        st.bound = false;
        st.bound_addr = None;
        st.last_bind_error = Some(err_msg);
        st.bind_attempts = st.bind_attempts.saturating_add(1);
        st.bind_attempts
    }

    pub(crate) fn record_listener_lost(&self, err_msg: String) {
        let mut st = self
            .listener_state
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        st.bound = false;
        st.bound_addr = None;
        st.last_bind_error = Some(err_msg);
    }

    pub(crate) fn wake_listener(&self) {
        let addr = {
            let st = self
                .listener_state
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            let addr = st.bound_addr;
            self.listener_wake.notify_all();
            addr
        };
        if let Some(addr) = addr {
            wake_federation_server(addr);
        }
    }

    pub(crate) fn wait_backoff_or_stop(&self, stopping: &AtomicBool, dur: Duration) -> bool {
        let deadline = Instant::now() + dur;
        let mut guard = self
            .listener_state
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        while !stopping.load(Ordering::Acquire) {
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            let rem = deadline.saturating_duration_since(now);
            let (g, _) = self
                .listener_wake
                .wait_timeout(guard, rem)
                .unwrap_or_else(|p| p.into_inner());
            guard = g;
        }
        true
    }

    pub(crate) fn node_config(&self, node_id: &str) -> Option<&FederationNodeConfig> {
        self.nodes.get(node_id)
    }

    pub(crate) fn same_owner_nodes(&self) -> Vec<&FederationNodeConfig> {
        self.nodes
            .values()
            .filter(|n| n.trust_tier == NodeTrustTier::SameOwner)
            .collect()
    }

    pub(crate) fn load_node_secret(&self, node_id: &str) -> Result<Vec<u8>> {
        if let Some(sec) = self.secret_overrides.get(node_id) {
            if sec.len() < MIN_SECRET_BYTES {
                return Err("federation_secret_weak");
            }
            return Ok(sec.clone());
        }
        let node = self.nodes.get(node_id).ok_or("federation_node_unknown")?;
        let raw = if let Some(ref env_key) = node.secret_env {
            std::env::var(env_key).map_err(|_| "federation_secret_missing")?
        } else {
            let svc = self
                .config
                .keychain_service
                .as_deref()
                .ok_or("federation_secret_missing")?;
            let acct = node
                .keychain_account
                .as_deref()
                .ok_or("federation_secret_missing")?;
            load_keychain_token(svc, acct)?
        };
        let bytes = raw.trim().as_bytes().to_vec();
        if bytes.len() < MIN_SECRET_BYTES {
            return Err("federation_secret_weak");
        }
        Ok(bytes)
    }

    pub(crate) fn outbound_allowed(
        &self,
        remote_node: &str,
        from_actor: &str,
        to_actor: &str,
    ) -> bool {
        self.nodes.get(remote_node).is_some_and(|n| {
            n.allow_outbound_to
                .iter()
                .any(|r| r.from_actor == from_actor && r.to_actor == to_actor)
        })
    }

    pub(crate) fn inbound_allowed(
        &self,
        from_node: &str,
        from_actor: &str,
        to_actor: &str,
    ) -> bool {
        self.nodes.get(from_node).is_some_and(|n| {
            n.allow_inbound_from
                .iter()
                .any(|r| r.from_actor == from_actor && r.to_actor == to_actor)
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn handle_outbound_peer_send(
        &self,
        ctx: &Arc<DesktopIpcContext>,
        from: &str,
        remote_node: &str,
        remote_actor: &str,
        intent: PeerIntent,
        thread_opt: Option<&str>,
        text: &str,
        silent: bool,
    ) -> Result<Value> {
        let node = self
            .nodes
            .get(remote_node)
            .ok_or("federation_node_unknown")?;
        let src_dom = ctx
            .clones
            .get(from)
            .map(|c| c.trust_domain)
            .or_else(|| ctx.daemon.actor_trust_domain_owned(from))
            .ok_or("peer_bus_actor_unknown")?;
        if is_restricted_shared_domain(&src_dom) {
            return Err("peer_bus_domain_restricted");
        }
        let now_epoch = now_epoch_secs();

        match intent {
            PeerIntent::Dispatch | PeerIntent::Followup => {
                if !self.outbound_allowed(remote_node, from, remote_actor) {
                    return Err("federation_outbound_denied");
                }
                let msg_id = next_local_msg_id();
                let chain_root = thread_to_chain_root(thread_opt, msg_id);
                let thread_id = thread_opt
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
                    .unwrap_or_else(|| format!("t-{chain_root}"));
                let (reply_token, lease) = self.leases.issue_lease(
                    &thread_id,
                    remote_node,
                    remote_actor,
                    from,
                    self.config.default_reply_ttl_secs,
                    now_epoch,
                )?;
                let payload = DispatchPayload {
                    thread_id: thread_id.clone(),
                    intent: intent.as_str().to_owned(),
                    from_actor: from.to_owned(),
                    to_actor: remote_actor.to_owned(),
                    text: text.to_owned(),
                    reply_token,
                    expires_epoch: lease.expires_epoch,
                    silent,
                };
                let body_val = serde_json::to_value(&payload).map_err(|_| "federation_encode")?;
                let body_len = serde_json::to_vec(&payload)
                    .map_err(|_| "federation_encode")?
                    .len();
                if body_len > self.config.max_body_bytes {
                    self.leases.revoke_lease(&lease.reply_token_sha256);
                    return Err("federation_body_too_large");
                }
                let resp = match transport::send_rpc(
                    self,
                    node,
                    "POST",
                    PATH_DISPATCH,
                    &body_val,
                    CLIENT_HTTP_TIMEOUT,
                ) {
                    Ok(res) => res,
                    Err(err) => {
                        self.leases.revoke_lease(&lease.reply_token_sha256);
                        return Err(err);
                    }
                };
                let (status, remote_resp) = (resp.status, resp.body);
                if status != 200 || remote_resp["ok"] != true {
                    self.leases.revoke_lease(&lease.reply_token_sha256);
                    let err_code = remote_resp["error"]
                        .as_str()
                        .unwrap_or("federation_remote_rejected");
                    return Ok(json!({
                        "ok": false,
                        "error": err_code,
                        "http_status": status,
                        "node": remote_node,
                        "from": from,
                        "to": remote_actor,
                        "thread": thread_id,
                    }));
                }
                notify_local_sender_federated(ctx, from, remote_node, remote_actor, intent, silent);
                Ok(json!({
                    "ok": true,
                    "mode": "federated_dispatch",
                    "node": remote_node,
                    "from": from,
                    "to": remote_actor,
                    "intent": intent.as_str(),
                    "thread": thread_id,
                    "expires_epoch": lease.expires_epoch,
                    "msg_id": msg_id,
                    "remote": remote_resp,
                }))
            }
            PeerIntent::Handback => {
                let thread_id = thread_opt
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or("federation_thread_required")?;
                let grant = self.inbound_replies.peek_grant(
                    thread_id,
                    from,
                    remote_node,
                    remote_actor,
                    now_epoch,
                )?;
                let msg_id = next_local_msg_id();
                let payload = ReplyPayload {
                    thread_id: thread_id.to_owned(),
                    from_actor: from.to_owned(),
                    to_actor: remote_actor.to_owned(),
                    text: text.to_owned(),
                    reply_token: grant.reply_token,
                    silent,
                };
                let body_val = serde_json::to_value(&payload).map_err(|_| "federation_encode")?;
                let body_len = serde_json::to_vec(&payload)
                    .map_err(|_| "federation_encode")?
                    .len();
                if body_len > self.config.max_body_bytes {
                    return Err("federation_body_too_large");
                }
                let resp = transport::send_rpc(
                    self,
                    node,
                    "POST",
                    PATH_REPLY,
                    &body_val,
                    CLIENT_HTTP_TIMEOUT,
                )?;
                let (status, remote_resp) = (resp.status, resp.body);
                if status == 200 || status == 403 {
                    self.inbound_replies
                        .remove_grant(thread_id, from, remote_node, remote_actor);
                }
                if status == 200 && remote_resp["ok"] == true {
                    let peer_tag = format!("{remote_node}:{remote_actor}");
                    ctx.explicit_handbacks.record(from, &peer_tag, msg_id);
                    Ok(json!({
                        "ok": true,
                        "mode": "federated_reply",
                        "node": remote_node,
                        "from": from,
                        "to": remote_actor,
                        "intent": "handback",
                        "thread": thread_id,
                        "msg_id": msg_id,
                        "remote": remote_resp,
                    }))
                } else {
                    let err_code = remote_resp["error"]
                        .as_str()
                        .unwrap_or("federation_reply_rejected");
                    Ok(json!({
                        "ok": false,
                        "error": err_code,
                        "http_status": status,
                        "node": remote_node,
                        "from": from,
                        "to": remote_actor,
                        "thread": thread_id,
                    }))
                }
            }
            PeerIntent::Notify | PeerIntent::Escalate => Err("federation_intent_forbidden"),
        }
    }

    pub(crate) fn has_nodes(&self) -> bool {
        !self.nodes.is_empty()
    }

    pub(crate) fn probe_node_health(&self, node: &FederationNodeConfig) -> Value {
        let conflict = self
            .topology
            .conflict_for(&node.node_id)
            .map(|c| format!("{}:{}", c.kind, c.conflict_id));
        match transport::send_rpc(
            self,
            node,
            "GET",
            PATH_HEALTH,
            &Value::Null,
            HEALTH_HTTP_TIMEOUT,
        ) {
            Ok(resp) if resp.status == 200 && resp.body["ok"] == true => {
                let val = resp.body;
                json!({
                    "node_id": node.node_id,
                    "base_url": node.base_url,
                    "trust_tier": node.trust_tier.as_str(),
                    "transport": resp.transport.as_str(),
                    "topology_conflict": conflict,
                    "reachable": true,
                    "healthy": val["healthy"].as_bool().unwrap_or(false),
                    "version": val["version"].as_str().unwrap_or("-"),
                    "uptime_secs": val["uptime_secs"].as_u64().unwrap_or(0),
                    "disk_free_bytes": val["disk_free_bytes"].as_u64(),
                    "bots_online": val["bots_online"].as_u64().unwrap_or(0),
                    "bots_total": val["bots_total"].as_u64().unwrap_or(0),
                    "desktop_waiters_online": val["desktop_waiters_online"].as_u64().unwrap_or(0),
                    "desktop_waiters_total": val["desktop_waiters_total"].as_u64().unwrap_or(0),
                    "offline_waiters": val["offline_waiters"].as_array().cloned().unwrap_or_default(),
                    "api_retry_waiters": val["api_retry_waiters"].as_array().cloned().unwrap_or_default(),
                    "degraded_lanes": val["degraded_lanes"].as_array().cloned().unwrap_or_default(),
                    "active_routes": val["active_routes"].as_u64().unwrap_or(0),
                    "active_clones": val["active_clones"].as_u64().unwrap_or(0),
                    "active_count": val["active_count"].as_u64().unwrap_or(0),
                    "pending_ask_count": val["pending_ask_count"].as_u64().unwrap_or(0),
                    "active_actors": val["active_actors"]
                        .as_array()
                        .map(|arr| {
                            arr.iter()
                                .filter_map(|v| v.as_str().map(str::to_owned))
                                .take(16)
                                .collect::<Vec<_>>()
                        })
                        .unwrap_or_default(),
                    "trusted_admin_bot_count": val["trusted_admin_bot_count"].as_u64().unwrap_or(0),
                    "trusted_admin_bots": val["trusted_admin_bots"]
                        .as_array()
                        .map(|arr| {
                            arr.iter()
                                .filter_map(|v| v.as_str().map(str::to_owned))
                                .take(8)
                                .collect::<Vec<_>>()
                        })
                        .unwrap_or_default(),
                    "trusted_delegate_count": val["trusted_delegate_count"].as_u64().unwrap_or(0),
                    "trusted_delegates": val["trusted_delegates"]
                        .as_array()
                        .map(|arr| {
                            arr.iter()
                                .filter_map(|v| v.as_str().map(str::to_owned))
                                .take(8)
                                .collect::<Vec<_>>()
                        })
                        .unwrap_or_default(),
                    "draining": val["draining"].as_bool().unwrap_or(false),
                    "rebind_count": val["rebind_count"].as_u64().unwrap_or(0),
                })
            }
            Ok(resp) => json!({
                "node_id": node.node_id,
                "base_url": node.base_url,
                "trust_tier": node.trust_tier.as_str(),
                "transport": resp.transport.as_str(),
                "topology_conflict": conflict,
                "reachable": false,
                "http_status": resp.status,
                "error": resp.body["error"].as_str().unwrap_or("health_rejected"),
            }),
            Err(err) => json!({
                "node_id": node.node_id,
                "base_url": node.base_url,
                "trust_tier": node.trust_tier.as_str(),
                "topology_conflict": conflict,
                "reachable": false,
                "error": err,
            }),
        }
    }

    pub(crate) fn probe_all_nodes_health(&self) -> Vec<Value> {
        let node_list: Vec<&FederationNodeConfig> = self.nodes.values().collect();
        let probed: Vec<Value> = thread::scope(|s| {
            let handles: Vec<_> = node_list
                .into_iter()
                .map(|n| s.spawn(move || self.probe_node_health(n)))
                .collect();
            handles.into_iter().filter_map(|h| h.join().ok()).collect()
        });
        if let Ok(mut guard) = self.last_probe.lock() {
            *guard = Some((now_epoch_secs(), probed.clone()));
        }
        super::cockpit::notify_cockpit_dirty();
        probed
    }

    /// Non-blocking snapshot for interactive `/status all` panels.
    pub(crate) fn cached_status_summary(&self) -> Value {
        let st = self.listener_snapshot();
        let (probed_epoch, nodes) = self
            .last_probe
            .lock()
            .ok()
            .and_then(|g| g.clone())
            .unwrap_or_else(|| (0, Vec::new()));
        json!({
            "enabled": true,
            "node_id": self.config.node_id,
            "listener_bound": st.bound,
            "outbound_only": st.outbound_only,
            "last_bind_error": st.last_bind_error,
            "rebind_count": st.rebind_count,
            "probed_epoch": probed_epoch,
            "configured_nodes": self.nodes.len(),
            "nodes": nodes,
        })
    }

    pub(crate) fn status_snapshot(&self) -> Value {
        let now_epoch = now_epoch_secs();
        let st = self.listener_snapshot();
        let probed = self.probe_all_nodes_health();
        json!({
            "ok": true,
            "enabled": true,
            "node_id": self.config.node_id,
            "listen_addr": self.config.listen_addr,
            "listener_bound": st.bound,
            "outbound_only": st.outbound_only,
            "last_bind_error": st.last_bind_error,
            "bind_attempts": st.bind_attempts,
            "rebind_count": st.rebind_count,
            "last_bound_epoch": st.last_bound_epoch,
            "connected_tunnels": self.tunnels.connected_node_ids(),
            "active_outbound_leases": self.leases.active_count(now_epoch),
            "active_inbound_grants": self.inbound_replies.active_count(now_epoch),
            "nodes": probed,
        })
    }

    pub(crate) fn call_remote_control(
        &self,
        node_id: &str,
        path: &str,
        body: &Value,
        timeout: Duration,
    ) -> std::result::Result<Value, String> {
        let node = self
            .nodes
            .get(node_id)
            .ok_or_else(|| "federation_node_unknown".to_owned())?;
        let resp =
            transport::send_rpc(self, node, "POST", path, body, timeout).map_err(str::to_owned)?;
        if resp.status == 200 && resp.body["ok"] == true {
            Ok(resp.body)
        } else {
            Err(resp.body["error"]
                .as_str()
                .unwrap_or("remote_control_error")
                .to_owned())
        }
    }

    pub(crate) fn fanout_same_owner_readonly(
        &self,
        path: &str,
        body: &Value,
        timeout: Duration,
    ) -> Vec<(String, std::result::Result<Value, String>)> {
        control::fanout_same_owner_readonly(self, path, body, timeout)
    }
}

fn notify_local_sender_federated(
    ctx: &DesktopIpcContext,
    from: &str,
    remote_node: &str,
    remote_actor: &str,
    intent: PeerIntent,
    silent: bool,
) {
    if silent || !matches!(intent, PeerIntent::Dispatch | PeerIntent::Followup) {
        return;
    }
    let Some(ch) = ctx.daemon.actor_solo_channel(from) else {
        return;
    };
    let Some(api) = ctx.clients.get(from) else {
        return;
    };
    let notice = match ctx.daemon.default_locale {
        crate::i18n::Locale::En => format!(
            "-# 🌐 Dispatched across federation to `{remote_node}:{remote_actor}`, awaiting one-shot reply…"
        ),
        crate::i18n::Locale::ZhCn => {
            format!("-# 🌐 已跨机派单至 `{remote_node}:{remote_actor}`，等待一次性回传…")
        }
    };
    let _ = api.send_standalone_segment(
        ch,
        &notice,
        crate::discord_projection::FLAG_SUPPRESS_NOTIFICATIONS,
        None,
        &[],
    );
}

#[allow(clippy::too_many_arguments)]
fn deliver_inbound_message(
    ctx: &Arc<DesktopIpcContext>,
    fed: &Arc<FederationManager>,
    from_node: &str,
    from_actor: &str,
    to_actor: &str,
    intent: PeerIntent,
    thread_id: &str,
    text: &str,
    _silent: bool,
    is_reply: bool,
) -> Result<&'static str> {
    let msg_id = next_local_msg_id();
    let chain_root = thread_to_chain_root(Some(thread_id), msg_id);
    let now_epoch = now_epoch_secs();
    let sender_label = format!("{from_node}:{from_actor}");
    let loc = ctx.daemon.default_locale;
    let subject = crate::live_trace::extract_task_subject(
        text,
        None,
        crate::live_trace::DEFAULT_TASK_SUBJECT_COLS,
    );
    let base_header = format_federated_header(
        from_node,
        from_actor,
        if is_reply {
            loc.pick("reply", "回传")
        } else {
            intent.label_in(loc)
        },
        loc,
    );
    let header_note = crate::live_trace::compose_header_note(&base_header, subject.as_deref());

    let desktop_env = if is_reply {
        format_federated_reply_envelope(from_node, from_actor, thread_id, text, loc)
    } else {
        format_federated_dispatch_envelope(
            from_node, from_actor, to_actor, intent, thread_id, text, false, loc,
        )
    };
    let headless_env = if is_reply {
        format_federated_reply_envelope(from_node, from_actor, thread_id, text, loc)
    } else {
        format_federated_dispatch_envelope(
            from_node, from_actor, to_actor, intent, thread_id, text, true, loc,
        )
    };

    if let Some(lp) = ctx.daemon.hot_local_peer(to_actor) {
        if !lp.enabled {
            return Err("federation_target_disabled");
        }
        if is_restricted_shared_domain(&lp.trust_domain) {
            return Err("restricted_federation_forbidden");
        }
        let hub = ctx.hub.as_ref().ok_or("desktop_hub_missing")?;
        let item = DesktopQueueItem {
            seq: 0,
            bot: to_actor.to_owned(),
            lane_key: format!("local-{to_actor}"),
            guild: 0,
            channel: 0,
            channel_alias: Some("federation".to_owned()),
            msg_id,
            reference_id: None,
            sender_id: 0,
            sender_is_bot: true,
            sender_actor: Some(sender_label.clone()),
            sender_label,
            content: text.to_owned(),
            prompt: desktop_env,
            is_collab: false,
            deliver_to_home: false,
            chain_root,
            hop: 1,
            effective_max_hops: 1,
            one_way_wakeup: true,
            received_epoch: now_epoch,
            trace_channel: 0,
            trace_card_id: None,
            offline_notified: true,
            ping_owner_on_reply: false,
        };
        let _ = hub.enqueue_local_notify(item)?;
        return Ok("local_peer");
    }

    let route = resolve_desktop_target_route(&ctx.daemon, to_actor, Some("solo"), None)?;
    if is_restricted_shared_domain(&route.spec.trust_domain) {
        return Err("restricted_federation_forbidden");
    }
    match &route.spec.runtime {
        DaemonRuntimeSpec::DesktopPull {
            transcript_path,
            workspace_root,
            ..
        } => {
            let hub = ctx.hub.as_ref().ok_or("desktop_hub_missing")?;
            let api = ctx
                .clients
                .get(to_actor)
                .cloned()
                .ok_or("desktop_bot_unknown")?;
            let item = DesktopQueueItem {
                seq: 0,
                bot: to_actor.to_owned(),
                lane_key: route.spec.lane_key.clone(),
                guild: ctx.daemon.config.guild.get(),
                channel: route.spec.channel.get(),
                channel_alias: Some("federation".to_owned()),
                msg_id,
                reference_id: None,
                sender_id: ctx.daemon.config.owner.get(),
                sender_is_bot: true,
                sender_actor: Some(sender_label.clone()),
                sender_label,
                content: text.to_owned(),
                prompt: desktop_env,
                is_collab: false,
                deliver_to_home: false,
                chain_root,
                hop: 1,
                effective_max_hops: 1,
                one_way_wakeup: true,
                received_epoch: now_epoch,
                trace_channel: route.spec.channel.get(),
                trace_card_id: None,
                offline_notified: true,
                ping_owner_on_reply: false,
            };
            let _ = hub.enqueue_local_notify_traced(
                item,
                api,
                transcript_path.clone(),
                workspace_root.clone(),
                Some(header_note),
            )?;
            Ok("desktop_pull")
        }
        DaemonRuntimeSpec::Agy { .. } | DaemonRuntimeSpec::Codex { .. } => {
            if ctx.telemetry.is_draining() {
                return Err("draining");
            }
            let lane_ctx = ctx
                .lane_contexts
                .get(&route.spec.lane_key)
                .cloned()
                .ok_or("lane_context_missing")?;
            let ctx_bg = Arc::clone(ctx);
            let fed_bg = Arc::clone(fed);
            let from_node_bg = from_node.to_owned();
            let from_actor_bg = from_actor.to_owned();
            let to_actor_bg = to_actor.to_owned();
            let subject_bg = subject;
            let thread_bg = thread_id.to_owned();
            let guild = ctx.daemon.config.guild;
            let target_ch = route.spec.channel;
            let intent_lbl = if is_reply {
                loc.pick("reply", "回传")
            } else {
                intent.label_in(loc)
            };
            let queued_guard = ctx.telemetry.enter_queued(&route.spec.lane_key);
            let _ = thread::Builder::new()
                .name(format!("fed-turn-{to_actor}"))
                .spawn(move || {
                    let lane_key = lane_ctx.route.spec.lane_key.clone();
                    let res = super::turn::execute_peer_bus_headless(
                        &lane_ctx,
                        &ctx_bg.telemetry,
                        Some(queued_guard),
                        msg_id,
                        &sender_label,
                        intent_lbl,
                        subject_bg.as_deref(),
                        &thread_bg,
                        Some((1, 1)),
                        &headless_env,
                        super::turn::peer_reply_notify_for_intent(intent, is_reply),
                        super::turn::peer_cockpit_policy_for_intent(intent, is_reply),
                    );
                    ctx_bg.telemetry.record_turn_result(&lane_key, res.is_ok());
                    if !is_reply {
                        let peer_tag = format!("{from_node_bg}:{from_actor_bg}");
                        if ctx_bg
                            .explicit_handbacks
                            .sent_since(&to_actor_bg, &peer_tag, msg_id)
                        {
                            return;
                        }
                        let body = match res {
                            Ok((reply_text, first_sent_id)) => {
                                let summary = extract_deterministic_summary(&reply_text, 220);
                                let link = first_sent_id
                                    .map(|id| discord_jump_url(guild, target_ch, id))
                                    .map(|u| match loc {
                                        crate::i18n::Locale::En => {
                                            format!(
                                                "\nDetails: <#{target_ch}> · [Jump to message]({u})"
                                            )
                                        }
                                        crate::i18n::Locale::ZhCn => {
                                            format!("\n详情：<#{target_ch}>：[直达消息]({u})")
                                        }
                                    })
                                    .unwrap_or_default();
                                if summary.is_empty() {
                                    match loc {
                                        crate::i18n::Locale::En => format!("Done.{link}"),
                                        crate::i18n::Locale::ZhCn => format!("已完成处理。{link}"),
                                    }
                                } else {
                                    format!("{summary}{link}")
                                }
                            }
                            Err(reason) => match loc {
                                crate::i18n::Locale::En => {
                                    format!("Execution failed ({reason}). Channel: <#{target_ch}>.")
                                }
                                crate::i18n::Locale::ZhCn => {
                                    format!("执行异常（{reason}），详情频道：<#{target_ch}>。")
                                }
                            },
                        };
                        let _ = fed_bg.handle_outbound_peer_send(
                            &ctx_bg,
                            &to_actor_bg,
                            &from_node_bg,
                            &from_actor_bg,
                            PeerIntent::Handback,
                            Some(&thread_bg),
                            &body,
                            true,
                        );
                    }
                })
                .map_err(|_| "federation_spawn_failed")?;
            Ok("headless")
        }
    }
}

/// Shared transport-agnostic RPC dispatcher used by BOTH `direct_http` and `reverse_tunnel`.
pub(crate) fn handle_federation_rpc(
    ctx: &Arc<DesktopIpcContext>,
    fed: &Arc<FederationManager>,
    sender_node: &str,
    method: &str,
    path: &str,
    body_json: &Value,
    body_len: usize,
) -> (u16, Value) {
    let effective_max_body = if path == super::teleport::rpc::PATH_CONTROL_TELEPORT_CHUNK {
        fed.config
            .max_body_bytes
            .max(super::teleport::rpc::TELEPORT_CHUNK_MAX_BODY_BYTES)
    } else if path == control::PATH_CONTROL_INGRESS_FORWARD {
        fed.config
            .max_body_bytes
            .max(control::INGRESS_FORWARD_MAX_BODY_BYTES)
    } else {
        fed.config.max_body_bytes
    };
    if body_len > effective_max_body {
        return (413, json!({"ok": false, "error": "body_too_large"}));
    }
    if is_control_endpoint(path) {
        return handle_control_rpc(ctx, fed, sender_node, path, body_json);
    }
    match (method, path) {
        ("GET", PATH_HEALTH) => {
            let (uptime_secs, healthy, bots_online, bots_total) =
                ctx.telemetry.health_summary(&ctx.daemon);
            let trace_reg = super::trace_observer::global_trace_registry();
            let ops = super::watchdog::collect_operational_health_with_work(
                &ctx.daemon,
                ctx.hub.as_deref(),
                &ctx.telemetry,
                Some(&ctx.clones),
                Some(&ctx.ask_store),
                trace_reg.as_deref(),
            );
            let trusted_admin_bots = ctx.daemon.config.trusted_admin_bot_strings();
            let trusted_delegates = ctx.daemon.config.trusted_delegate_user_strings();
            (
                200,
                json!({
                    "ok": true,
                    "node_id": fed.config.node_id,
                    "version": super::VERSION,
                    "uptime_secs": uptime_secs,
                    "healthy": healthy,
                    "bots_online": bots_online,
                    "bots_total": bots_total,
                    "desktop_waiters_online": ops.desktop_waiters_online,
                    "desktop_waiters_total": ops.desktop_waiters_total,
                    "offline_waiters": ops.offline_waiters,
                    "api_retry_waiters": ops.api_retry_waiters,
                    "degraded_lanes": ops.degraded_lanes,
                    "active_routes": ops.active_routes,
                    "active_clones": ops.active_clones,
                    "active_count": ops.active_count,
                    "pending_ask_count": ops.pending_ask_count,
                    "active_actors": ops.active_actors,
                    "trusted_admin_bot_count": trusted_admin_bots.len(),
                    "trusted_admin_bots": trusted_admin_bots,
                    "trusted_delegate_count": trusted_delegates.len(),
                    "trusted_delegates": trusted_delegates,
                    "draining": ctx.telemetry.is_draining(),
                    "disk_free_bytes": crate::platform::fs::disk_free_bytes(&ctx.daemon.config.state_dir),
                    "rebind_count": fed.listener_snapshot().rebind_count,
                    "runtime_stats": super::telemetry::runtime_counters_snapshot(),
                }),
            )
        }
        ("POST", PATH_DISPATCH) => {
            let Ok(payload) = serde_json::from_value::<DispatchPayload>(body_json.clone()) else {
                return (400, json!({"ok": false, "error": "bad_payload"}));
            };
            let Some(intent) = PeerIntent::parse(&payload.intent) else {
                return (400, json!({"ok": false, "error": "bad_intent"}));
            };
            if !matches!(intent, PeerIntent::Dispatch | PeerIntent::Followup) {
                return (
                    403,
                    json!({"ok": false, "error": "federation_intent_forbidden"}),
                );
            }
            if !is_valid_federation_actor_name(&payload.from_actor)
                || !is_valid_federation_actor_name(&payload.to_actor)
                || payload.thread_id.trim().is_empty()
                || payload.thread_id.len() > 128
                || payload.reply_token.trim().len() < 32
                || payload.text.trim().is_empty()
            {
                return (400, json!({"ok": false, "error": "bad_payload"}));
            }
            if !fed.inbound_allowed(sender_node, &payload.from_actor, &payload.to_actor) {
                return (
                    403,
                    json!({"ok": false, "error": "federation_inbound_denied"}),
                );
            }
            let now_epoch = now_epoch_secs();
            if payload.expires_epoch <= now_epoch {
                return (403, json!({"ok": false, "error": "reply_token_expired"}));
            }
            let max_exp = now_epoch.saturating_add(fed.config.default_reply_ttl_secs as i64);
            let bounded_exp = payload.expires_epoch.min(max_exp);
            let grant = InboundReplyGrant {
                thread_id: payload.thread_id.clone(),
                local_actor: payload.to_actor.clone(),
                return_node: sender_node.to_owned(),
                return_actor: payload.from_actor.clone(),
                reply_token: payload.reply_token.clone(),
                received_epoch: now_epoch,
                expires_epoch: bounded_exp,
            };
            if let Err(err) = fed.inbound_replies.store_grant(grant, now_epoch) {
                return (500, json!({"ok": false, "error": err}));
            }
            match deliver_inbound_message(
                ctx,
                fed,
                sender_node,
                &payload.from_actor,
                &payload.to_actor,
                intent,
                &payload.thread_id,
                &payload.text,
                payload.silent,
                false,
            ) {
                Ok(mode) => (
                    200,
                    json!({
                        "ok": true,
                        "accepted": true,
                        "mode": mode,
                        "thread_id": payload.thread_id,
                    }),
                ),
                Err(err) => {
                    fed.inbound_replies.remove_grant(
                        &payload.thread_id,
                        &payload.to_actor,
                        sender_node,
                        &payload.from_actor,
                    );
                    let status = if err == "draining" {
                        503
                    } else if err.contains("forbidden") || err.contains("restricted") {
                        403
                    } else {
                        404
                    };
                    (status, json!({"ok": false, "error": err}))
                }
            }
        }
        ("POST", PATH_REPLY) => {
            let Ok(payload) = serde_json::from_value::<ReplyPayload>(body_json.clone()) else {
                return (400, json!({"ok": false, "error": "bad_payload"}));
            };
            let now_epoch = now_epoch_secs();
            let consumed = match fed.leases.consume_lease(
                &payload.reply_token,
                &payload.thread_id,
                sender_node,
                &payload.from_actor,
                &payload.to_actor,
                now_epoch,
            ) {
                Ok(l) => l,
                Err(err) => return (403, json!({"ok": false, "error": err})),
            };
            match deliver_inbound_message(
                ctx,
                fed,
                sender_node,
                &payload.from_actor,
                &consumed.local_initiator_actor,
                PeerIntent::Handback,
                &consumed.thread_id,
                &payload.text,
                payload.silent,
                true,
            ) {
                Ok(mode) => (
                    200,
                    json!({
                        "ok": true,
                        "consumed": true,
                        "mode": mode,
                        "thread_id": consumed.thread_id,
                    }),
                ),
                Err(err) => (404, json!({"ok": false, "error": err})),
            }
        }
        _ => (404, json!({"ok": false, "error": "not_found"})),
    }
}

pub(crate) fn spawn_channel_name_discovery(
    ctx: Arc<DesktopIpcContext>,
    fed: Arc<FederationManager>,
) {
    let _ = thread::Builder::new()
        .name("fed-chan-names".to_owned())
        .spawn(move || {
            let mut fetched = BTreeMap::new();
            for route in &ctx.daemon.routes {
                if route.spec.mode != crate::daemon_config::LaneMode::Active
                    || !matches!(
                        route.spec.surface,
                        crate::daemon_config::RouteSurfaceSpec::PrivateSolo
                    )
                    || is_restricted_shared_domain(&route.spec.trust_domain)
                {
                    continue;
                }
                if let Some(api) = ctx.clients.get(&route.bot.actor_key)
                    && let Some(name) = api.fetch_channel_name(route.spec.channel)
                {
                    fetched.insert(route.spec.channel.get(), name);
                }
            }
            if !fetched.is_empty() {
                ctx.daemon.update_ingress_channel_names(fetched.clone());
                fed.update_local_channel_names(fetched);
            }
        });
}

#[cfg(test)]
mod tests;

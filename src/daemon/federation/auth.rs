//! Zero-trust HMAC-SHA256 authentication, anti-replay nonce cache, target
//! parsing, optional Cloudflare Access service-token header loading, and
//! `SameOwner` `trust_domain` authorization checks.
use super::FederationManager;
use crate::{
    collab::is_restricted_shared_domain,
    daemon_config::{
        FederationConfig, FederationNodeConfig, NodeTrustTier, is_valid_federation_actor_name,
        is_valid_federation_node_id,
    },
    lane_runtime::{Result, load_keychain_token},
    live_trace::now_epoch_secs,
};
use ring::{
    digest::{SHA256, digest},
    hmac,
    rand::{SecureRandom, SystemRandom},
};
use std::{collections::BTreeMap, sync::Mutex};

pub(crate) const HDR_NODE: &str = "X-BB-Node";
pub(crate) const HDR_TIMESTAMP: &str = "X-BB-Timestamp";
pub(crate) const HDR_NONCE: &str = "X-BB-Nonce";
pub(crate) const HDR_SIGNATURE: &str = "X-BB-Signature";
pub(crate) const HDR_CF_ACCESS_CLIENT_ID: &str = "CF-Access-Client-Id";
pub(crate) const HDR_CF_ACCESS_CLIENT_SECRET: &str = "CF-Access-Client-Secret";

pub(crate) const MAX_NONCE_ENTRIES: usize = 16_384;
pub(crate) const MIN_SECRET_BYTES: usize = 16;

pub(crate) fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

pub(crate) fn decode_hex(raw: &str) -> Option<Vec<u8>> {
    let bytes = raw.as_bytes();
    if bytes.is_empty() || !bytes.len().is_multiple_of(2) {
        return None;
    }
    let mut out = Vec::with_capacity(bytes.len() / 2);
    for chunk in bytes.as_chunks::<2>().0 {
        let hi = hex_nibble(chunk[0])?;
        let lo = hex_nibble(chunk[1])?;
        out.push((hi << 4) | lo);
    }
    Some(out)
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

pub(crate) fn sha256_hex(data: &[u8]) -> String {
    hex_encode(digest(&SHA256, data).as_ref())
}

pub(crate) fn random_hex(byte_len: usize) -> Result<String> {
    let rng = SystemRandom::new();
    let mut buf = vec![0u8; byte_len];
    rng.fill(&mut buf).map_err(|_| "federation_rng")?;
    Ok(hex_encode(&buf))
}

pub(crate) fn canonical_signing_string(
    method: &str,
    path: &str,
    node: &str,
    ts: i64,
    nonce: &str,
    body: &[u8],
) -> String {
    format!(
        "{method}\n{path}\n{node}\n{ts}\n{nonce}\n{}",
        sha256_hex(body)
    )
}

pub(crate) fn sign_request(
    secret: &[u8],
    method: &str,
    path: &str,
    node: &str,
    ts: i64,
    nonce: &str,
    body: &[u8],
) -> String {
    let key = hmac::Key::new(hmac::HMAC_SHA256, secret);
    let msg = canonical_signing_string(method, path, node, ts, nonce, body);
    hex_encode(hmac::sign(&key, msg.as_bytes()).as_ref())
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn verify_signature(
    secret: &[u8],
    method: &str,
    path: &str,
    node: &str,
    ts: i64,
    nonce: &str,
    body: &[u8],
    sig_hex: &str,
) -> bool {
    let Some(sig_bytes) = decode_hex(sig_hex.trim()) else {
        return false;
    };
    if sig_bytes.len() != 32 {
        return false;
    }
    let key = hmac::Key::new(hmac::HMAC_SHA256, secret);
    let msg = canonical_signing_string(method, path, node, ts, nonce, body);
    hmac::verify(&key, msg.as_bytes(), &sig_bytes).is_ok()
}

pub fn parse_federated_target(raw: &str) -> Result<(&str, &str)> {
    let (node, actor) = raw.split_once(':').ok_or("federation_target_invalid")?;
    if actor.contains(':')
        || !is_valid_federation_node_id(node)
        || !is_valid_federation_actor_name(actor)
    {
        return Err("federation_target_invalid");
    }
    Ok((node, actor))
}

/// Bounded anti-replay nonce cache keyed by `(node_id, nonce)`.
pub(crate) struct NonceCache {
    ttl_secs: i64,
    entries: Mutex<BTreeMap<(String, String), i64>>,
}

impl NonceCache {
    pub(crate) fn new(max_clock_skew_secs: u64) -> Self {
        let ttl_secs = max_clock_skew_secs.saturating_mul(2).max(120) as i64;
        Self {
            ttl_secs,
            entries: Mutex::new(BTreeMap::new()),
        }
    }

    /// Record `(node_id, nonce)` after HMAC verification succeeds.
    /// Returns `false` if already seen inside the replay window.
    pub(crate) fn check_and_record(&self, node_id: &str, nonce: &str, now_epoch: i64) -> bool {
        let Ok(mut map) = self.entries.lock() else {
            return false;
        };
        map.retain(|_, exp| *exp > now_epoch);
        let key = (node_id.to_owned(), nonce.to_owned());
        if map.contains_key(&key) {
            return false;
        }
        while map.len() >= MAX_NONCE_ENTRIES {
            let Some(oldest) = map
                .iter()
                .min_by_key(|(_, exp)| **exp)
                .map(|(k, _)| k.clone())
            else {
                break;
            };
            map.remove(&oldest);
        }
        map.insert(key, now_epoch.saturating_add(self.ttl_secs));
        true
    }
}

pub(crate) fn authenticate_request(
    fed: &FederationManager,
    method: &str,
    path: &str,
    headers: &BTreeMap<String, String>,
    body: &[u8],
) -> std::result::Result<String, &'static str> {
    let node_id = headers
        .get(&HDR_NODE.to_ascii_lowercase())
        .map(String::as_str)
        .filter(|s| is_valid_federation_node_id(s))
        .ok_or("missing_or_invalid_node")?;
    let ts_raw = headers
        .get(&HDR_TIMESTAMP.to_ascii_lowercase())
        .map(String::as_str)
        .ok_or("missing_timestamp")?;
    let ts = ts_raw.parse::<i64>().map_err(|_| "invalid_timestamp")?;
    let nonce = headers
        .get(&HDR_NONCE.to_ascii_lowercase())
        .map(String::as_str)
        .filter(|s| s.len() >= 16 && s.len() <= 128 && s.bytes().all(|b| b.is_ascii_hexdigit()))
        .ok_or("missing_or_invalid_nonce")?;
    let sig_hex = headers
        .get(&HDR_SIGNATURE.to_ascii_lowercase())
        .map(String::as_str)
        .ok_or("missing_signature")?;
    if fed.node_config(node_id).is_none() {
        return Err("unknown_node");
    }
    let now_epoch = now_epoch_secs();
    let max_skew = fed.config.max_clock_skew_secs as i64;
    if (now_epoch - ts).abs() > max_skew {
        return Err("timestamp_skew");
    }
    let secret = fed
        .load_node_secret(node_id)
        .map_err(|_| "secret_unavailable")?;
    if !verify_signature(&secret, method, path, node_id, ts, nonce, body, sig_hex) {
        return Err("bad_signature");
    }
    if !fed.nonces.check_and_record(node_id, nonce, now_epoch) {
        return Err("nonce_replay");
    }
    Ok(node_id.to_owned())
}

fn load_optional_cred_with(
    config: &FederationConfig,
    account: Option<&str>,
    env_name: Option<&str>,
    env_lookup: &dyn Fn(&str) -> std::result::Result<String, std::env::VarError>,
    keychain_lookup: &dyn Fn(&str, &str) -> Result<String>,
) -> Result<Option<String>> {
    if let Some(env_key) = env_name {
        let val = env_lookup(env_key).map_err(|_| "federation_cf_access_missing")?;
        let trimmed = val.trim().to_owned();
        if trimmed.is_empty() || trimmed.chars().any(char::is_control) {
            return Err("federation_cf_access_invalid");
        }
        return Ok(Some(trimmed));
    }
    if let Some(acct) = account {
        let svc = config
            .keychain_service
            .as_deref()
            .ok_or("federation_cf_access_missing")?;
        let val = keychain_lookup(svc, acct)?;
        let trimmed = val.trim().to_owned();
        if trimmed.is_empty() || trimmed.chars().any(char::is_control) {
            return Err("federation_cf_access_invalid");
        }
        return Ok(Some(trimmed));
    }
    Ok(None)
}

pub(crate) fn resolve_cf_access_headers_with(
    config: &FederationConfig,
    node: &FederationNodeConfig,
    env_lookup: &dyn Fn(&str) -> std::result::Result<String, std::env::VarError>,
    keychain_lookup: &dyn Fn(&str, &str) -> Result<String>,
) -> Result<Option<(String, String)>> {
    let client_id = load_optional_cred_with(
        config,
        node.cf_access_client_id_account.as_deref(),
        node.cf_access_client_id_env.as_deref(),
        env_lookup,
        keychain_lookup,
    )?;
    let client_secret = load_optional_cred_with(
        config,
        node.cf_access_client_secret_account.as_deref(),
        node.cf_access_client_secret_env.as_deref(),
        env_lookup,
        keychain_lookup,
    )?;
    match (client_id, client_secret) {
        (Some(id), Some(secret)) => Ok(Some((id, secret))),
        (None, None) => Ok(None),
        _ => Err("federation_cf_access_incomplete"),
    }
}

/// Resolve optional Cloudflare Access service-token headers from the OS
/// credential store or environment variables (never stored in `daemon.json`).
pub(crate) fn load_cf_access_headers(
    config: &FederationConfig,
    node: &FederationNodeConfig,
) -> Result<Option<(String, String)>> {
    resolve_cf_access_headers_with(config, node, &|k| std::env::var(k), &load_keychain_token)
}

/// Fail-closed authorization check for same-owner control-plane and topology
/// operations. `CrossOwnerPeer` nodes and restricted shared domains are always
/// denied; empty `allowed_trust_domains` denies everything.
pub(crate) fn is_domain_allowed_for_node(node: &FederationNodeConfig, trust_domain: &str) -> bool {
    let dom = trust_domain.trim();
    if dom.is_empty() || node.trust_tier != NodeTrustTier::SameOwner {
        return false;
    }
    if is_restricted_shared_domain(dom) {
        return false;
    }
    node.allowed_trust_domains.iter().any(|d| d.trim() == dom)
}

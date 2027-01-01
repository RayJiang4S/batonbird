//! Trusted supervisor side of the Discord HTTP client. The endpoint,
//! bot and limits come from the host. Never accept them from a worker.
//! The host still owns the live audience check and shared rate limiter.
use crate::presentation::CodeAttachment;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    num::NonZeroU64,
    sync::Mutex,
    time::{Duration, Instant},
};
use ureq::{
    Agent,
    http::{HeaderValue, Request},
};

pub(crate) const DEFAULT_SCOPE_CACHE_TTL: Duration = Duration::from_secs(60);
pub(crate) const DEFAULT_SCOPE_RETRY_BACKOFF: Duration = Duration::from_millis(300);
const SCOPE_HTTP_TIMEOUT: Duration = Duration::from_secs(5);
const POST_HTTP_TIMEOUT: Duration = Duration::from_secs(10);
const LARGE_UPLOAD_HTTP_TIMEOUT: Duration = Duration::from_secs(30);
const LARGE_UPLOAD_THRESHOLD_BYTES: usize = 1024 * 1024;
const MAX_SCOPE_CACHE_ENTRIES: usize = 128;
pub(crate) const MEMBER_PROFILE_CACHE_TTL: Duration = Duration::from_secs(300);
const MAX_MEMBER_PROFILE_CACHE_ENTRIES: usize = 256;

type MemberCacheEntry = (Instant, i64, GuildMemberProfile);

/// Minimal non-sensitive Discord Guild member profile fetched via targeted
/// `GET /guilds/{guild}/members/{user}` (requires zero privileged intents).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct GuildMemberProfile {
    pub(crate) user_id: u64,
    pub(crate) username: Option<String>,
    pub(crate) global_name: Option<String>,
    pub(crate) server_nick: Option<String>,
    pub(crate) is_bot: bool,
    pub(crate) in_guild: bool,
}

impl GuildMemberProfile {
    pub(crate) fn display_name(&self) -> Option<&str> {
        self.server_nick
            .as_deref()
            .or(self.global_name.as_deref())
            .or(self.username.as_deref())
    }
}

enum MemberGetOutcome {
    Ok(Value),
    NotFound,
    Denied,
    RateLimited(Value),
    Transient,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct ScopeCacheKey {
    pub(crate) guild: u64,
    pub(crate) channel: u64,
    pub(crate) owner: u64,
    pub(crate) guild_owner: u64,
    pub(crate) bot: u64,
    pub(crate) allowed_bots: Vec<u64>,
    pub(crate) trusted_admin_bots: Vec<u64>,
    pub(crate) allowed_delegates: Vec<u64>,
}

pub(crate) enum ScopeGetOutcome {
    Ok(Value),
    RateLimited(Value),
    Denied,
    Transient,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PatchV2Outcome {
    Ok,
    NotFound,
    Failed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DiscordHttpError {
    pub status: Option<u16>,
    pub discord_code: Option<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TracePatchOutcome {
    Ok,
    Permanent {
        status: u16,
        discord_code: Option<u64>,
    },
    Transient {
        status: Option<u16>,
        discord_code: Option<u64>,
    },
}

const MAX_LAST_POST_ERRORS: usize = 64;

fn extract_discord_code_from_bytes(bytes: &[u8]) -> Option<u64> {
    let parsed = crate::turn_stream::decode_json(bytes).ok()?;
    parsed["code"].as_u64()
}

fn extract_http_error(resp: &Value) -> DiscordHttpError {
    let status = resp["status"].as_u64().and_then(|s| u16::try_from(s).ok());
    let discord_code = resp["discord_code"].as_u64().or_else(|| {
        resp["body"]
            .as_str()
            .and_then(|raw| extract_discord_code_from_bytes(raw.as_bytes()))
    });
    DiscordHttpError {
        status,
        discord_code,
    }
}

fn classify_trace_patch_outcome(resp: &Value) -> TracePatchOutcome {
    let err = extract_http_error(resp);
    match err.status {
        Some(200) => TracePatchOutcome::Ok,
        Some(status @ (400 | 401 | 403 | 404)) => TracePatchOutcome::Permanent {
            status,
            discord_code: err.discord_code,
        },
        _ => TracePatchOutcome::Transient {
            status: err.status,
            discord_code: err.discord_code,
        },
    }
}

fn parse_channel_id_from_path(path: &str) -> Option<u64> {
    let rest = path.strip_prefix("/channels/")?;
    let id_str = rest.split('/').next()?;
    id_str.parse::<u64>().ok()
}

fn emit_trace_op_failed(op: &str, channel: NonZeroU64, resp: &Value, fallback: bool) {
    let err = extract_http_error(resp);
    let mut obj = json!({
        "trace_op_failed": op,
        "channel": channel.get(),
    });
    if let Some(status) = err.status {
        obj["status"] = json!(status);
    }
    if let Some(code) = err.discord_code {
        obj["discord_code"] = json!(code);
    }
    if fallback {
        obj["fallback"] = json!(true);
    }
    let _ = crate::daemon::emit(obj);
}

fn emit_interaction_callback_failed(op: &str, resp: &Value, elapsed_ms: u128, attempts: u8) {
    let err = extract_http_error(resp);
    let mut obj = json!({
        "interaction_callback_failed": op,
        "attempts": attempts,
        "elapsed_ms": elapsed_ms,
    });
    if let Some(status) = err.status {
        obj["status"] = json!(status);
    }
    if let Some(code) = err.discord_code {
        obj["discord_code"] = json!(code);
    }
    let _ = crate::daemon::emit(obj);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ScopeFetchError {
    InvalidInput,
    RateLimited,
    Denied,
    Transient,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ScopeCheckFailure {
    InvalidInput,
    Fetch(ScopeFetchError),
    Audience(crate::gateway::audience::ScopeDenyReason),
}

impl ScopeCheckFailure {
    pub(crate) fn to_diagnostic_json(&self) -> Value {
        match self {
            Self::InvalidInput => json!({"reason": "invalid_input"}),
            Self::Fetch(ScopeFetchError::InvalidInput) => json!({"reason": "fetch_invalid_input"}),
            Self::Fetch(ScopeFetchError::RateLimited) => json!({"reason": "fetch_rate_limited"}),
            Self::Fetch(ScopeFetchError::Denied) => json!({"reason": "fetch_denied"}),
            Self::Fetch(ScopeFetchError::Transient) => json!({"reason": "fetch_transient"}),
            Self::Audience(reason) => reason.to_diagnostic_json(),
        }
    }
}

pub struct PreviewHttp {
    agent: Agent,
    scope_agent: Option<Agent>,
    post_agent: Option<Agent>,
    upload_agent: Option<Agent>,
    authorization: HeaderValue,
}

impl PreviewHttp {
    #[cfg(test)]
    pub(crate) fn fixture(middleware: impl ureq::middleware::Middleware + 'static) -> Self {
        Self {
            agent: Agent::config_builder()
                .http_status_as_error(false)
                .middleware(middleware)
                .build()
                .into(),
            scope_agent: None,
            post_agent: None,
            upload_agent: None,
            authorization: HeaderValue::from_static("Bot fixture"),
        }
    }

    /// Supply a bot header from the same installation as the final writer.
    /// No environment, config, credentials or network are accessed on setup.
    pub fn new(mut authorization: HeaderValue) -> Option<Self> {
        let token = authorization.to_str().ok()?.strip_prefix("Bot ")?;
        if token.is_empty() || token.bytes().any(|c| c.is_ascii_whitespace()) {
            return None;
        }
        authorization.set_sensitive(true);
        let agent = Agent::config_builder()
            .https_only(true)
            .proxy(None)
            .max_redirects(0)
            .http_status_as_error(false)
            .timeout_global(Some(Duration::from_secs(3)))
            .max_response_header_size(16384)
            .build()
            .into();
        let scope_agent = Agent::config_builder()
            .https_only(true)
            .proxy(None)
            .max_redirects(0)
            .http_status_as_error(false)
            .timeout_global(Some(SCOPE_HTTP_TIMEOUT))
            .max_response_header_size(16384)
            .build()
            .into();
        let post_agent = Agent::config_builder()
            .https_only(true)
            .proxy(None)
            .max_redirects(0)
            .http_status_as_error(false)
            .timeout_global(Some(POST_HTTP_TIMEOUT))
            .max_response_header_size(16384)
            .build()
            .into();
        let upload_agent = Agent::config_builder()
            .https_only(true)
            .proxy(None)
            .max_redirects(0)
            .http_status_as_error(false)
            .timeout_global(Some(LARGE_UPLOAD_HTTP_TIMEOUT))
            .max_response_header_size(16384)
            .build()
            .into();
        Some(Self {
            agent,
            scope_agent: Some(scope_agent),
            post_agent: Some(post_agent),
            upload_agent: Some(upload_agent),
            authorization,
        })
    }

    /// Read-only GET helper dedicated to Discord scope checks.
    /// Retries up to 3 times with backoff (`1x`, `3x`, `8x`) on transport/timeout/5xx/malformed-200.
    /// Never retries `4xx` or `429`, and is never used for write operations.
    fn send_scope_get(&self, path: &str, retry_backoff: Duration) -> ScopeGetOutcome {
        const BACKOFF_MULTIPLIERS: [u32; 3] = [1, 3, 8];
        let agent = self.scope_agent.as_ref().unwrap_or(&self.agent);
        for attempt in 0..=BACKOFF_MULTIPLIERS.len() {
            let Ok(request) = Request::builder()
                .method("GET")
                .uri(format!("https://discord.com/api/v10{path}"))
                .header("Authorization", self.authorization.clone())
                .body(Vec::<u8>::new())
            else {
                return ScopeGetOutcome::Transient;
            };
            let outcome = match agent.run(request) {
                Ok(mut reply) => {
                    let status = reply.status().as_u16();
                    if status == 200 {
                        match reply
                            .body_mut()
                            .with_config()
                            .limit(65536)
                            .read_to_vec()
                            .ok()
                            .and_then(|data| String::from_utf8(data).ok())
                            .and_then(|text| crate::turn_stream::decode_json(text.as_bytes()).ok())
                        {
                            Some(parsed) => ScopeGetOutcome::Ok(parsed),
                            None => ScopeGetOutcome::Transient,
                        }
                    } else if status == 429 {
                        let mut result = json!({"status": 429});
                        let mut headers = reply.headers().get_all("retry-after").iter();
                        if let Some(value) = headers.next()
                            && let Ok(raw) = value.to_str()
                            && headers.next().is_none()
                        {
                            result["retry_after"] = json!(raw);
                        }
                        if let Ok(data) = reply.body_mut().with_config().limit(65536).read_to_vec()
                            && let Ok(text) = String::from_utf8(data)
                        {
                            result["body"] = json!(text);
                        }
                        return ScopeGetOutcome::RateLimited(result);
                    } else if (400..500).contains(&status) {
                        return ScopeGetOutcome::Denied;
                    } else {
                        ScopeGetOutcome::Transient
                    }
                }
                Err(_) => ScopeGetOutcome::Transient,
            };
            if matches!(outcome, ScopeGetOutcome::Ok(_)) {
                return outcome;
            }
            if let Some(&mult) = BACKOFF_MULTIPLIERS.get(attempt)
                && !retry_backoff.is_zero()
            {
                std::thread::sleep(retry_backoff.saturating_mul(mult));
            }
        }
        ScopeGetOutcome::Transient
    }

    /// Targeted single-member REST GET helper (`GET /guilds/{guild}/members/{user}`).
    /// Distinguishes `404 NotFound` (user not in guild) from other `4xx` denials.
    fn send_member_get(&self, path: &str, retry_backoff: Duration) -> MemberGetOutcome {
        const BACKOFF_MULTIPLIERS: [u32; 3] = [1, 3, 8];
        let agent = self.scope_agent.as_ref().unwrap_or(&self.agent);
        for attempt in 0..=BACKOFF_MULTIPLIERS.len() {
            let Ok(request) = Request::builder()
                .method("GET")
                .uri(format!("https://discord.com/api/v10{path}"))
                .header("Authorization", self.authorization.clone())
                .body(Vec::<u8>::new())
            else {
                return MemberGetOutcome::Transient;
            };
            let outcome = match agent.run(request) {
                Ok(mut reply) => {
                    let status = reply.status().as_u16();
                    if status == 200 {
                        match reply
                            .body_mut()
                            .with_config()
                            .limit(65536)
                            .read_to_vec()
                            .ok()
                            .and_then(|data| String::from_utf8(data).ok())
                            .and_then(|text| crate::turn_stream::decode_json(text.as_bytes()).ok())
                        {
                            Some(parsed) => MemberGetOutcome::Ok(parsed),
                            None => MemberGetOutcome::Transient,
                        }
                    } else if status == 429 {
                        let mut result = json!({"status": 429});
                        let mut headers = reply.headers().get_all("retry-after").iter();
                        if let Some(value) = headers.next()
                            && let Ok(raw) = value.to_str()
                            && headers.next().is_none()
                        {
                            result["retry_after"] = json!(raw);
                        }
                        if let Ok(data) = reply.body_mut().with_config().limit(65536).read_to_vec()
                            && let Ok(text) = String::from_utf8(data)
                        {
                            result["body"] = json!(text);
                        }
                        return MemberGetOutcome::RateLimited(result);
                    } else if status == 404 {
                        return MemberGetOutcome::NotFound;
                    } else if (400..500).contains(&status) {
                        return MemberGetOutcome::Denied;
                    } else {
                        MemberGetOutcome::Transient
                    }
                }
                Err(_) => MemberGetOutcome::Transient,
            };
            if matches!(outcome, MemberGetOutcome::Ok(_)) {
                return outcome;
            }
            if let Some(&mult) = BACKOFF_MULTIPLIERS.get(attempt)
                && !retry_backoff.is_zero()
            {
                std::thread::sleep(retry_backoff.saturating_mul(mult));
            }
        }
        MemberGetOutcome::Transient
    }

    /// Read-only GET helper for bounded message list sweeps (512 KiB limit, 5s timeout).
    fn send_list_get(&self, path: &str) -> Option<Value> {
        let agent = self.scope_agent.as_ref().unwrap_or(&self.agent);
        let request = Request::builder()
            .method("GET")
            .uri(format!("https://discord.com/api/v10{path}"))
            .header("Authorization", self.authorization.clone())
            .body(Vec::<u8>::new())
            .ok()?;
        let mut reply = agent.run(request).ok()?;
        let status = reply.status().as_u16();
        let mut result = json!({"status": status});
        if matches!(status, 401 | 403 | 404) {
            return Some(result);
        }
        if !matches!(status, 200 | 429) {
            return None;
        }
        if status == 429 {
            let mut headers = reply.headers().get_all("retry-after").iter();
            if let Some(value) = headers.next() {
                result["retry_after"] = json!(value.to_str().ok()?);
                if headers.next().is_some() {
                    return Some(json!({"status": 429}));
                }
            }
        }
        let data = reply
            .body_mut()
            .with_config()
            .limit(512 * 1024)
            .read_to_vec()
            .ok()?;
        result["body"] = json!(String::from_utf8(data).ok()?);
        Some(result)
    }

    fn send(&self, method: &str, path: &str, body: Vec<u8>) -> Option<Value> {
        self.send_with_agent(&self.agent, method, path, "application/json", body)
    }

    /// Single non-retried write using the 10s cold-start TLS write agent.
    fn send_with_post_agent(&self, method: &str, path: &str, body: Vec<u8>) -> Option<Value> {
        let agent = self.post_agent.as_ref().unwrap_or(&self.agent);
        self.send_with_agent(agent, method, path, "application/json", body)
    }

    /// Single non-retried POST using the 10s cold-start TLS write agent.
    fn send_post(&self, path: &str, body: Vec<u8>) -> Option<Value> {
        self.send_with_post_agent("POST", path, body)
    }

    /// POST a Discord interaction callback, retrying once on a separate
    /// connection pool when attempt 1 hits a transport/stale-EOF error
    /// (no HTTP status) within 1500ms. Never retries HTTP status responses.
    fn send_interaction_callback(&self, path: &str, body: &[u8]) -> (Option<Value>, u8) {
        let started = Instant::now();
        let first =
            self.send_with_agent(&self.agent, "POST", path, "application/json", body.to_vec());
        if first.is_some() || started.elapsed() >= Duration::from_millis(1500) {
            return (first, 1);
        }
        let retry_agent = self.scope_agent.as_ref().unwrap_or(&self.agent);
        let second =
            self.send_with_agent(retry_agent, "POST", path, "application/json", body.to_vec());
        (second, 2)
    }

    fn send_multipart(
        &self,
        path: &str,
        payload_json: &[u8],
        files: &[CodeAttachment],
    ) -> Option<Value> {
        let total_file_bytes: usize = files.iter().map(|f| f.bytes.len()).sum();
        let (boundary, body) = build_multipart_body(payload_json, files)?;
        let content_type = format!("multipart/form-data; boundary={boundary}");
        let agent = if total_file_bytes > LARGE_UPLOAD_THRESHOLD_BYTES {
            self.upload_agent
                .as_ref()
                .or(self.post_agent.as_ref())
                .unwrap_or(&self.agent)
        } else {
            self.post_agent.as_ref().unwrap_or(&self.agent)
        };
        self.send_with_agent(agent, "POST", path, &content_type, body)
    }

    fn send_with_agent(
        &self,
        agent: &Agent,
        method: &str,
        path: &str,
        content_type: &str,
        body: Vec<u8>,
    ) -> Option<Value> {
        let request = Request::builder()
            .method(method)
            .uri(format!("https://discord.com/api/v10{path}"))
            .header("Content-Type", content_type)
            .header("Authorization", self.authorization.clone())
            .body(body)
            .ok()?;
        let mut reply = agent.run(request).ok()?;
        let status = reply.status().as_u16();
        let mut result = json!({"status":status});
        if status == 204 {
            return Some(result);
        }
        if status == 429 {
            let mut headers = reply.headers().get_all("retry-after").iter();
            if let Some(value) = headers.next() {
                result["retry_after"] = json!(value.to_str().ok()?);
                if headers.next().is_some() {
                    return Some(json!({"status":429}));
                }
            }
            let data = reply
                .body_mut()
                .with_config()
                .limit(65536)
                .read_to_vec()
                .ok()?;
            if let Some(code) = extract_discord_code_from_bytes(&data) {
                result["discord_code"] = json!(code);
            }
            result["body"] = json!(String::from_utf8(data).ok()?);
            return Some(result);
        }
        if (400..=599).contains(&status) {
            // Preserve HTTP status and integer Discord error code without storing raw error text.
            if let Ok(data) = reply.body_mut().with_config().limit(4096).read_to_vec()
                && let Some(code) = extract_discord_code_from_bytes(&data)
            {
                result["discord_code"] = json!(code);
            }
            return Some(result);
        }
        if !matches!(status, 200 | 201) {
            return None;
        }
        let data = reply
            .body_mut()
            .with_config()
            .limit(65536)
            .read_to_vec()
            .ok()?;
        result["body"] = json!(String::from_utf8(data).ok()?);
        Some(result)
    }

    /// Single non-retried webhook request (`POST`/`PATCH`/`DELETE`) without bot `Authorization`
    /// header (Discord authenticates webhook executions using the secret token in the URL path).
    fn send_webhook_request(
        &self,
        method: &str,
        path: &str,
        content_type: Option<&str>,
        body: Vec<u8>,
        large_upload: bool,
    ) -> Option<Value> {
        let agent = if large_upload {
            self.upload_agent
                .as_ref()
                .or(self.post_agent.as_ref())
                .unwrap_or(&self.agent)
        } else {
            self.post_agent.as_ref().unwrap_or(&self.agent)
        };
        let mut builder = Request::builder()
            .method(method)
            .uri(format!("https://discord.com/api/v10{path}"));
        if let Some(ct) = content_type {
            builder = builder.header("Content-Type", ct);
        }
        let request = builder.body(body).ok()?;
        let mut reply = agent.run(request).ok()?;
        let status = reply.status().as_u16();
        let mut result = json!({"status": status});
        if status == 204 {
            return Some(result);
        }
        if (400..=599).contains(&status) {
            if let Ok(data) = reply.body_mut().with_config().limit(4096).read_to_vec()
                && let Some(code) = extract_discord_code_from_bytes(&data)
            {
                result["discord_code"] = json!(code);
            }
            return Some(result);
        }
        if !matches!(status, 200 | 201) {
            return None;
        }
        let data = reply
            .body_mut()
            .with_config()
            .limit(65536)
            .read_to_vec()
            .ok()?;
        result["body"] = json!(String::from_utf8(data).ok()?);
        Some(result)
    }

    fn send_webhook_post(
        &self,
        path: &str,
        content_type: &str,
        body: Vec<u8>,
        large_upload: bool,
    ) -> Option<Value> {
        self.send_webhook_request("POST", path, Some(content_type), body, large_upload)
    }
}

pub(crate) const VOICE_ECHO_WEBHOOK_NAME: &str = "BatonBird Voice Echo";

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct DiscordUserProfile {
    pub(crate) display_name: String,
    pub(crate) avatar_url: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ChannelWebhookCreds {
    pub(crate) id: String,
    pub(crate) token: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum WebhookResolveOutcome {
    Ready(ChannelWebhookCreds),
    Forbidden,
    Transient,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum WebhookSendOutcome {
    Sent(NonZeroU64),
    NotFoundOrInvalid,
    Failed,
}

fn sanitize_discord_webhook_username(raw: &str) -> String {
    let cleaned: String = raw
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    let trimmed = cleaned.trim();
    let mut out = String::new();
    for ch in trimmed.chars() {
        if out.chars().count() >= 80 {
            break;
        }
        out.push(ch);
    }
    // Avoid Discord-reserved webhook username substrings ("clyde", "discord").
    let lower = out.to_ascii_lowercase();
    if lower.contains("discord") || lower.contains("clyde") {
        let mut safe = out;
        for banned in ["discord", "Discord", "DISCORD", "clyde", "Clyde", "CLYDE"] {
            safe = safe.replace(banned, "User");
        }
        safe = safe.chars().take(80).collect();
        let t = safe.trim();
        return if t.is_empty() {
            "Voice Echo".to_owned()
        } else {
            t.to_owned()
        };
    }
    let t = out.trim();
    if t.is_empty() {
        "Voice Echo".to_owned()
    } else {
        t.to_owned()
    }
}

fn valid_webhook_id(raw: &str) -> bool {
    !raw.is_empty() && raw.len() <= 32 && raw.bytes().all(|b| b.is_ascii_digit())
}

fn valid_webhook_token(raw: &str) -> bool {
    !raw.is_empty()
        && raw.len() <= 256
        && !raw
            .chars()
            .any(|c| c.is_control() || c.is_whitespace() || matches!(c, '/' | '?' | '#'))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum ThreadPatchBucket {
    Rename,
    State,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ThreadRenameOutcome {
    Renamed,
    RateLimited,
    Failed,
}

fn is_global_rate_limit(result: &Value) -> bool {
    result["body"]
        .as_str()
        .and_then(|raw| crate::turn_stream::decode_json(raw.as_bytes()).ok())
        .and_then(|v| v["global"].as_bool())
        == Some(true)
}

/// One trusted supervisor per bot. Reuse it across leases to share backoff.
/// The worker never receives credentials or a choice of host or destination.
pub struct DiscordPreview {
    http: PreviewHttp,
    bot: NonZeroU64,
    cooldown: Mutex<Option<Instant>>,
    thread_patch_cooldowns: Mutex<BTreeMap<(ThreadPatchBucket, NonZeroU64), Instant>>,
    scope_cache: Mutex<BTreeMap<ScopeCacheKey, Instant>>,
    member_cache: Mutex<BTreeMap<(u64, u64), MemberCacheEntry>>,
    last_post_errors: Mutex<BTreeMap<u64, DiscordHttpError>>,
    scope_cache_ttl: Duration,
    scope_retry_backoff: Duration,
    #[expect(dead_code)]
    review: fn(&str) -> bool,
}

impl DiscordPreview {
    /// A read-only identity check must match the installation, even when
    /// multiple bots can access the same private channel.
    pub fn connect(http: PreviewHttp, bot: NonZeroU64, review: fn(&str) -> bool) -> Option<Self> {
        let response = http.send("GET", "/users/@me", Vec::new())?;
        let identity = success(&response)?;
        if identity["bot"] != true || identity["id"] != bot.to_string() {
            return None;
        }
        Some(Self {
            http,
            bot,
            cooldown: Mutex::new(None),
            thread_patch_cooldowns: Mutex::new(BTreeMap::new()),
            scope_cache: Mutex::new(BTreeMap::new()),
            member_cache: Mutex::new(BTreeMap::new()),
            last_post_errors: Mutex::new(BTreeMap::new()),
            scope_cache_ttl: DEFAULT_SCOPE_CACHE_TTL,
            scope_retry_backoff: DEFAULT_SCOPE_RETRY_BACKOFF,
            review,
        })
    }

    #[cfg(test)]
    pub(crate) fn with_scope_tuning(mut self, ttl: Duration, retry_backoff: Duration) -> Self {
        self.scope_cache_ttl = ttl;
        self.scope_retry_backoff = retry_backoff;
        self
    }

    pub(crate) fn scope_cache_hit(&self, key: &ScopeCacheKey) -> bool {
        let Ok(mut cache) = self.scope_cache.lock() else {
            return false;
        };
        let now = Instant::now();
        match cache.get(key).copied() {
            Some(expires_at) if expires_at > now => true,
            Some(_) => {
                cache.remove(key);
                false
            }
            None => false,
        }
    }

    pub(crate) fn scope_cache_store(&self, key: ScopeCacheKey) {
        if self.scope_cache_ttl.is_zero() {
            return;
        }
        let Ok(mut cache) = self.scope_cache.lock() else {
            return;
        };
        let now = Instant::now();
        cache.retain(|_, exp| *exp > now);
        if cache.len() >= MAX_SCOPE_CACHE_ENTRIES
            && let Some(oldest_key) = cache
                .iter()
                .min_by_key(|(_, exp)| **exp)
                .map(|(k, _)| k.clone())
        {
            cache.remove(&oldest_key);
        }
        cache.insert(key, now + self.scope_cache_ttl);
    }

    pub(crate) fn invalidate_scope_channel(&self, guild: u64, channel: u64) {
        if let Ok(mut cache) = self.scope_cache.lock() {
            cache.retain(|k, _| !(k.guild == guild && k.channel == channel));
        }
    }

    pub(crate) fn invalidate_all_scopes(&self) {
        if let Ok(mut cache) = self.scope_cache.lock() {
            cache.clear();
        }
    }

    pub(crate) fn matches(&self, root: &Value) -> bool {
        root["bot"] == self.bot.to_string()
    }

    pub(crate) fn gateway_after(&self, channel: u64, through: u64) -> Option<Value> {
        success(&self.guarded(|| {
            self.http.send(
                "GET",
                &format!("/channels/{channel}/messages?after={through}&limit=10"),
                vec![],
            )
        }))
    }

    /// Fetch up to `limit` messages strictly after `after_id`, sorted ascending by Snowflake ID.
    pub fn fetch_messages_after(
        &self,
        channel: NonZeroU64,
        after_id: u64,
        limit: u8,
    ) -> Option<Vec<Value>> {
        let clamped = limit.clamp(1, 100);
        let path = format!("/channels/{channel}/messages?after={after_id}&limit={clamped}");
        let parsed = success(&self.guarded(|| self.http.send_list_get(&path)))?;
        let arr = parsed.as_array()?;
        let mut items: Vec<(u64, Value)> = arr
            .iter()
            .filter_map(|m| {
                let id = m["id"].as_str()?.parse::<u64>().ok()?;
                (id > after_id).then(|| (id, m.clone()))
            })
            .collect();
        items.sort_by_key(|(id, _)| *id);
        Some(items.into_iter().map(|(_, v)| v).collect())
    }

    pub fn last_channel_post_error(&self, channel: u64) -> Option<DiscordHttpError> {
        self.last_post_errors.lock().ok()?.get(&channel).copied()
    }

    fn delete_message_raw(&self, channel: NonZeroU64, msg_id: NonZeroU64) -> Value {
        if msg_id <= channel {
            return json!({"status": 400});
        }
        let path = format!("/channels/{channel}/messages/{msg_id}");
        self.guarded(|| self.http.send("DELETE", &path, Vec::new()))
    }

    /// Best-effort DELETE of a bot message (returns true on 204 or already-deleted 404).
    pub fn delete_message(&self, channel: NonZeroU64, msg_id: NonZeroU64) -> bool {
        let resp = self.delete_message_raw(channel, msg_id);
        matches!(resp["status"].as_u64(), Some(204 | 404))
    }

    pub(crate) fn gateway_head(&self, channel: u64) -> Option<Value> {
        success(&self.guarded(|| {
            self.http.send(
                "GET",
                &format!("/channels/{channel}/messages?limit=1"),
                vec![],
            )
        }))
    }

    pub fn channel_head_id(&self, channel: NonZeroU64) -> Option<u64> {
        let rows = self.gateway_head(channel.get())?;
        rows.as_array()?.first()?["id"].as_str()?.parse().ok()
    }

    /// Best-effort Discord typing indicator. Returns true on 204.
    pub fn trigger_typing(&self, channel: NonZeroU64) -> bool {
        let path = format!("/channels/{channel}/typing");
        self.guarded(|| self.http.send("POST", &path, Vec::new()))["status"] == 204
    }

    /// Add a Unicode emoji reaction (`PUT .../reactions/{emoji}/@me`).
    pub fn add_reaction(&self, channel: NonZeroU64, msg_id: NonZeroU64, emoji: &str) -> bool {
        if msg_id <= channel
            || emoji.is_empty()
            || emoji.len() > 64
            || emoji
                .chars()
                .any(|c| c.is_control() || c.is_whitespace() || matches!(c, '/' | '?' | '#'))
        {
            return false;
        }
        let mut encoded = String::with_capacity(emoji.len() * 3);
        for b in emoji.bytes() {
            if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
                encoded.push(b as char);
            } else {
                use std::fmt::Write as _;
                let _ = write!(encoded, "%{b:02X}");
            }
        }
        let path = format!("/channels/{channel}/messages/{msg_id}/reactions/{encoded}/@me");
        self.guarded(|| self.http.send("PUT", &path, Vec::new()))["status"] == 204
    }

    /// Send a standalone message (no `message_reference`) with explicit flags,
    /// optional single peer mention, and optional text attachments.
    pub fn send_standalone_segment(
        &self,
        channel: NonZeroU64,
        text: &str,
        flags: u64,
        mention_bot: Option<u64>,
        attachments: &[CodeAttachment],
    ) -> Option<NonZeroU64> {
        let single = mention_bot.filter(|id| *id != 0);
        let users = single.as_slice();
        self.send_standalone_segment_with_mentions(channel, text, flags, users, attachments)
    }

    /// Send a standalone message (no `message_reference`) with explicit flags,
    /// deduplicated `allowed_mentions.users` (capped at 10, `parse: []`), and
    /// optional text attachments.
    pub fn send_standalone_segment_with_mentions(
        &self,
        channel: NonZeroU64,
        text: &str,
        flags: u64,
        mention_users: &[u64],
        attachments: &[CodeAttachment],
    ) -> Option<NonZeroU64> {
        if text.trim().is_empty()
            || text.encode_utf16().count() > 2000
            || text.contains('\0')
            || text.trim() == "NO_REPLY"
        {
            return None;
        }
        let mut req =
            crate::discord_projection::post_followup_with_flags(channel.get(), text, flags);
        let users: Vec<String> = crate::lane_runtime::dedup_mention_users(mention_users)
            .into_iter()
            .map(|id| id.to_string())
            .collect();
        if !users.is_empty() {
            req["body"]["allowed_mentions"] =
                json!({"parse":[], "users":users, "replied_user":false});
        }
        let raw = self.send_json_or_multipart(&req, attachments)?;
        let ack = crate::turn_stream::decode_json(&raw).ok()?;
        ack["id"]
            .as_str()?
            .parse::<NonZeroU64>()
            .ok()
            .filter(|id| *id > channel)
    }

    /// Send a reply segment referencing `reply_to` with controlled
    /// `allowed_mentions.replied_user` (forced `false` when `SUPPRESS_NOTIFICATIONS` is set).
    /// Used for headless Clone Thread owner replies so segment 0 triggers a native
    /// zero-clutter app badge without adding `@owner` to the message text.
    pub fn send_reply_segment(
        &self,
        channel: NonZeroU64,
        reply_to: NonZeroU64,
        text: &str,
        flags: u64,
        notify_replied_user: bool,
        attachments: &[CodeAttachment],
    ) -> Option<NonZeroU64> {
        self.send_reply_segment_with_mentions(
            channel,
            reply_to,
            text,
            flags,
            notify_replied_user,
            &[],
            attachments,
        )
    }

    /// Like `send_reply_segment`, optionally adding one explicit user/bot ID in
    /// `allowed_mentions.users` (used for L2 `--badge-only` owner replies and
    /// explicit peer-bot mentions on reply segments).
    #[allow(clippy::too_many_arguments)]
    pub fn send_reply_segment_with_mention(
        &self,
        channel: NonZeroU64,
        reply_to: NonZeroU64,
        text: &str,
        flags: u64,
        notify_replied_user: bool,
        mention_user: Option<u64>,
        attachments: &[CodeAttachment],
    ) -> Option<NonZeroU64> {
        let single = mention_user.filter(|id| *id != 0);
        self.send_reply_segment_with_mentions(
            channel,
            reply_to,
            text,
            flags,
            notify_replied_user,
            single.as_slice(),
            attachments,
        )
    }

    /// Like `send_reply_segment`, adding deduplicated explicit user/bot IDs in
    /// `allowed_mentions.users` (capped at 10, `parse: []`).
    #[allow(clippy::too_many_arguments)]
    pub fn send_reply_segment_with_mentions(
        &self,
        channel: NonZeroU64,
        reply_to: NonZeroU64,
        text: &str,
        flags: u64,
        notify_replied_user: bool,
        mention_users: &[u64],
        attachments: &[CodeAttachment],
    ) -> Option<NonZeroU64> {
        if text.trim().is_empty()
            || text.encode_utf16().count() > 2000
            || text.contains('\0')
            || text.trim() == "NO_REPLY"
        {
            return None;
        }
        let mut req = crate::discord_projection::post_reply_with_mentions(
            channel.get(),
            reply_to.get(),
            text,
            flags,
            mention_users,
            notify_replied_user,
        );
        req["body"]["message_reference"]["fail_if_not_exists"] = json!(false);
        let raw = self.send_json_or_multipart(&req, attachments)?;
        let ack = crate::turn_stream::decode_json(&raw).ok()?;
        ack["id"]
            .as_str()?
            .parse::<NonZeroU64>()
            .ok()
            .filter(|id| *id > channel)
    }

    /// Send a reply message referencing `reply_to` with optional interactive
    /// components (e.g. voice transcript expand button). Never retries POSTs.
    pub fn send_reply_with_components(
        &self,
        channel: NonZeroU64,
        reply_to: NonZeroU64,
        text: &str,
        flags: u64,
        notify_replied_user: bool,
        components: &[Value],
    ) -> Option<NonZeroU64> {
        if text.trim().is_empty()
            || text.encode_utf16().count() > 2000
            || text.contains('\0')
            || text.trim() == "NO_REPLY"
        {
            return None;
        }
        let mut req = crate::discord_projection::post_with_options(
            channel.get(),
            reply_to.get(),
            text,
            flags,
            notify_replied_user,
        );
        req["body"]["message_reference"]["fail_if_not_exists"] = json!(false);
        if !components.is_empty() {
            req["body"]["components"] = Value::Array(components.to_vec());
        }
        let raw = self.send_json_or_multipart(&req, &[])?;
        let ack = crate::turn_stream::decode_json(&raw).ok()?;
        ack["id"]
            .as_str()?
            .parse::<NonZeroU64>()
            .ok()
            .filter(|id| *id > channel)
    }

    /// Send a standalone message carrying optional interactive components and binary/text
    /// attachments (used by External Voice Ingress L3 echoes with `.m4a` + expand button).
    pub fn send_standalone_with_components_and_attachments(
        &self,
        channel: NonZeroU64,
        text: &str,
        flags: u64,
        components: &[Value],
        attachments: &[CodeAttachment],
    ) -> Option<NonZeroU64> {
        if text.trim().is_empty()
            || text.encode_utf16().count() > 2000
            || text.contains('\0')
            || text.trim() == "NO_REPLY"
        {
            return None;
        }
        let mut req =
            crate::discord_projection::post_followup_with_flags(channel.get(), text, flags);
        if !components.is_empty() {
            req["body"]["components"] = Value::Array(components.to_vec());
        }
        let raw = self.send_json_or_multipart(&req, attachments)?;
        let ack = crate::turn_stream::decode_json(&raw).ok()?;
        ack["id"]
            .as_str()?
            .parse::<NonZeroU64>()
            .ok()
            .filter(|id| *id > channel)
    }

    /// Send a standalone message with interactive components (e.g. local peer-bus
    /// escalation card with `继续 +10轮` / `结案` buttons). Never retries POSTs.
    pub fn send_standalone_interactive(
        &self,
        channel: NonZeroU64,
        text: &str,
        flags: u64,
        mention_bot: Option<u64>,
        components: &Value,
    ) -> Option<NonZeroU64> {
        if text.trim().is_empty()
            || text.encode_utf16().count() > 2000
            || text.contains('\0')
            || text.trim() == "NO_REPLY"
        {
            return None;
        }
        let mut req =
            crate::discord_projection::post_followup_with_flags(channel.get(), text, flags);
        if let Some(bot_id) = mention_bot.filter(|id| *id != 0) {
            req["body"]["allowed_mentions"] =
                json!({"parse":[], "users":[bot_id.to_string()], "replied_user":false});
        }
        req["body"]["components"] = components.clone();
        let raw = self.send_json_or_multipart(&req, &[])?;
        let ack = crate::turn_stream::decode_json(&raw).ok()?;
        ack["id"]
            .as_str()?
            .parse::<NonZeroU64>()
            .ok()
            .filter(|id| *id > channel)
    }

    /// Create a public Discord Thread inside a private solo channel so it inherits
    /// exact parent permissions without requiring Server Boost Lv2.
    pub fn create_thread(
        &self,
        parent_channel: NonZeroU64,
        name: &str,
        auto_archive_mins: u32,
    ) -> Option<NonZeroU64> {
        let trimmed = name.trim();
        if trimmed.is_empty()
            || trimmed.chars().count() > 100
            || trimmed.chars().any(char::is_control)
        {
            return None;
        }
        let path = format!("/channels/{parent_channel}/threads");
        let body = serde_json::to_vec(&json!({
            "name": trimmed,
            "auto_archive_duration": auto_archive_mins,
            "type": 11,
        }))
        .ok()?;
        let resp = self.guarded(|| self.http.send_post(&path, body));
        let status = resp["status"].as_u64()?;
        if !matches!(status, 200 | 201) {
            return None;
        }
        let raw = resp["body"].as_str()?;
        let parsed = crate::turn_stream::decode_json(raw.as_bytes()).ok()?;
        parsed["id"].as_str()?.parse::<NonZeroU64>().ok()
    }

    /// Add a user to a Discord Thread (`PUT /channels/{thread}/thread-members/{user}`)
    /// so newly created or first-time adopted Clone Threads appear under Joined
    /// immediately without sending a mention notification.
    pub fn add_thread_member(
        &self,
        thread_id: NonZeroU64,
        user_id: NonZeroU64,
    ) -> std::result::Result<(), String> {
        let path = format!("/channels/{thread_id}/thread-members/{user_id}");
        let resp = self.guarded(|| self.http.send("PUT", &path, Vec::new()));
        match resp["status"].as_u64() {
            Some(204 | 200) => Ok(()),
            Some(code) => Err(format!("http_{code}")),
            None => Err("transport_error".to_owned()),
        }
    }

    /// Archive/unarchive and lock/unlock a Discord Thread. If locking returns 403
    /// (missing MANAGE_THREADS), falls back once to updating `archived` only.
    /// Returns `Some(applied_locked)` on success.
    pub fn modify_thread_state(
        &self,
        thread: NonZeroU64,
        archived: bool,
        locked: bool,
    ) -> Option<bool> {
        let path = format!("/channels/{thread}");
        let body = serde_json::to_vec(&json!({
            "archived": archived,
            "locked": locked,
        }))
        .ok()?;
        let resp = self.guarded_thread_patch(ThreadPatchBucket::State, thread, || {
            self.http.send_with_post_agent("PATCH", &path, body)
        });
        match resp["status"].as_u64() {
            Some(200) => Some(locked),
            Some(403) => {
                let fallback_body = serde_json::to_vec(&json!({ "archived": archived })).ok()?;
                let fallback = self.guarded_thread_patch(ThreadPatchBucket::State, thread, || {
                    self.http
                        .send_with_post_agent("PATCH", &path, fallback_body)
                });
                (fallback["status"].as_u64() == Some(200)).then_some(false)
            }
            _ => None,
        }
    }

    /// Update a Discord Thread's `auto_archive_duration` (only valid Discord
    /// presets: 60, 1440, 4320, or 10080 minutes).
    pub fn update_thread_auto_archive(&self, thread: NonZeroU64, auto_archive_mins: u32) -> bool {
        if !matches!(auto_archive_mins, 60 | 1440 | 4320 | 10080) {
            return false;
        }
        let path = format!("/channels/{thread}");
        let Ok(body) = serde_json::to_vec(&json!({ "auto_archive_duration": auto_archive_mins }))
        else {
            return false;
        };
        let resp = self.guarded_thread_patch(ThreadPatchBucket::State, thread, || {
            self.http.send_with_post_agent("PATCH", &path, body)
        });
        resp["status"].as_u64() == Some(200)
    }

    /// Rename a Discord Thread (`PATCH /channels/{thread}` with `{"name": ...}`),
    /// isolating Discord's strict 2/10m per-thread rename 429 bucket from the
    /// bot-wide cooldown.
    pub fn rename_thread_ex(&self, thread: NonZeroU64, name: &str) -> ThreadRenameOutcome {
        let trimmed = name.trim();
        if trimmed.is_empty()
            || trimmed.chars().count() > 100
            || trimmed.chars().any(char::is_control)
        {
            return ThreadRenameOutcome::Failed;
        }
        let path = format!("/channels/{thread}");
        let Ok(body) = serde_json::to_vec(&json!({ "name": trimmed })) else {
            return ThreadRenameOutcome::Failed;
        };
        let resp = self.guarded_thread_patch(ThreadPatchBucket::Rename, thread, || {
            self.http.send_with_post_agent("PATCH", &path, body)
        });
        match resp["status"].as_u64() {
            Some(200) => ThreadRenameOutcome::Renamed,
            Some(429) => ThreadRenameOutcome::RateLimited,
            _ => ThreadRenameOutcome::Failed,
        }
    }

    /// Rename a Discord Thread (`PATCH /channels/{thread}` with `{"name": ...}`).
    pub fn rename_thread(&self, thread: NonZeroU64, name: &str) -> bool {
        self.rename_thread_ex(thread, name) == ThreadRenameOutcome::Renamed
    }

    /// Post a silent trace/progress card replying to `original` (arbitrary redacted
    /// text `<= 1950` UTF-16 units) with `flags: 4096` and `allowed_mentions.parse: []`.
    pub fn trace_post(
        &self,
        channel: NonZeroU64,
        original: NonZeroU64,
        content: &str,
    ) -> Option<NonZeroU64> {
        self.trace_post_with_components(channel, original, content, None)
    }

    /// Post a silent trace/progress card with optional Discord ActionRow components.
    pub fn trace_post_with_components(
        &self,
        channel: NonZeroU64,
        original: NonZeroU64,
        content: &str,
        components: Option<&Value>,
    ) -> Option<NonZeroU64> {
        if content.trim().is_empty()
            || content.contains('\0')
            || content.encode_utf16().count() > 1950
        {
            return None;
        }
        let mut req = crate::discord_projection::post(channel.get(), original.get(), content, true);
        req["body"]["nonce"] = json!(format!("bb:p:{original}"));
        req["body"]["enforce_nonce"] = json!(true);
        if let Some(comp) = components {
            req["body"]["components"] = comp.clone();
        }
        let path = req["path"].as_str()?.to_owned();
        let bytes = serde_json::to_vec(&req["body"]).ok()?;
        let resp = self.guarded(|| self.http.send("POST", &path, bytes));
        let body = success(&resp)?;
        body["id"]
            .as_str()?
            .parse::<NonZeroU64>()
            .ok()
            .filter(|id| *id > original && *id != channel)
    }

    /// Post a standalone silent trace/progress card into `channel` (no
    /// `message_reference`), keyed by `home_trace_nonce(original)` for
    /// cross-channel home execution of a bridge-originated turn.
    pub fn trace_post_standalone(
        &self,
        channel: NonZeroU64,
        original: NonZeroU64,
        content: &str,
    ) -> Option<NonZeroU64> {
        self.trace_post_standalone_with_components(channel, original, content, None)
    }

    /// Post a standalone silent trace/progress card with optional ActionRow components.
    pub fn trace_post_standalone_with_components(
        &self,
        channel: NonZeroU64,
        original: NonZeroU64,
        content: &str,
        components: Option<&Value>,
    ) -> Option<NonZeroU64> {
        if content.trim().is_empty()
            || content.contains('\0')
            || content.encode_utf16().count() > 1950
        {
            return None;
        }
        let mut req = crate::discord_projection::post_followup_quiet(channel.get(), content, true);
        req["body"]["nonce"] = json!(crate::discord_projection::home_trace_nonce(original.get()));
        req["body"]["enforce_nonce"] = json!(true);
        if let Some(comp) = components {
            req["body"]["components"] = comp.clone();
        }
        let path = req["path"].as_str()?.to_owned();
        let bytes = serde_json::to_vec(&req["body"]).ok()?;
        let resp = self.guarded(|| self.http.send("POST", &path, bytes));
        let body = success(&resp)?;
        body["id"]
            .as_str()?
            .parse::<NonZeroU64>()
            .ok()
            .filter(|id| *id > original && *id != channel)
    }

    /// Update an existing silent trace card (or collapse it to its final timestamped
    /// summary) with `allowed_mentions.parse: []` and `<= 1950` UTF-16 units.
    pub fn trace_patch(
        &self,
        channel: NonZeroU64,
        original: NonZeroU64,
        card: NonZeroU64,
        content: &str,
    ) -> bool {
        self.trace_patch_with_components(channel, original, card, content, None)
    }

    /// Update an existing silent trace card and optionally replace/clear `components`.
    pub fn trace_patch_with_components(
        &self,
        channel: NonZeroU64,
        original: NonZeroU64,
        card: NonZeroU64,
        content: &str,
        components: Option<&Value>,
    ) -> bool {
        if card <= original
            || card == channel
            || content.trim().is_empty()
            || content.contains('\0')
            || content.encode_utf16().count() > 1950
        {
            return false;
        }
        let path = format!("/channels/{channel}/messages/{card}");
        let mut body = json!({
            "content": content,
            "allowed_mentions": {"parse": [], "replied_user": false}
        });
        if let Some(comp) = components {
            body["components"] = comp.clone();
            // Clear any running Components V2 trace card on completion collapse.
            body["embeds"] = json!([]);
        }
        let Ok(bytes) = serde_json::to_vec(&body) else {
            return false;
        };
        let resp = self.guarded(|| self.http.send("PATCH", &path, bytes));
        let ok = resp["status"] == 200;
        crate::daemon::telemetry::record_trace_edit(ok);
        if !ok {
            emit_trace_op_failed("edit", channel, &resp, false);
        }
        if ok && components.is_some() {
            crate::daemon::trace_observer::unregister_global_trace(card.get());
        }
        ok
    }

    /// Edit an existing plain-text message without emitting live-trace telemetry.
    pub fn patch_plain_text_message(
        &self,
        channel: NonZeroU64,
        msg_id: NonZeroU64,
        content: &str,
    ) -> bool {
        if msg_id <= channel
            || content.trim().is_empty()
            || content.contains('\0')
            || content.encode_utf16().count() > 1950
        {
            return false;
        }
        let path = format!("/channels/{channel}/messages/{msg_id}");
        let body = json!({
            "content": content,
            "allowed_mentions": {"parse": [], "replied_user": false}
        });
        let Ok(bytes) = serde_json::to_vec(&body) else {
            return false;
        };
        self.guarded(|| self.http.send("PATCH", &path, bytes))["status"] == 200
    }

    /// Post an unanchored standalone silent Embed trace card (used by the passive
    /// desktop transcript observer when no explicit Discord message ID triggered the turn).
    pub fn trace_post_standalone_embed_unanchored(
        &self,
        channel: NonZeroU64,
        content: &str,
        embed: &Value,
    ) -> Option<NonZeroU64> {
        if !embed.is_object() || content.contains('\0') || content.encode_utf16().count() > 1950 {
            return None;
        }
        let path = format!("/channels/{channel}/messages");
        let body = json!({
            "content": content,
            "embeds": [embed],
            "flags": 4096,
            "allowed_mentions": {"parse": [], "replied_user": false}
        });
        let bytes = serde_json::to_vec(&body).ok()?;
        let resp = self.guarded(|| self.http.send_post(&path, bytes));
        let status = resp["status"].as_u64()?;
        if !matches!(status, 200 | 201) {
            return None;
        }
        let raw = resp["body"].as_str()?;
        let parsed = crate::turn_stream::decode_json(raw.as_bytes()).ok()?;
        parsed["id"]
            .as_str()?
            .parse::<NonZeroU64>()
            .ok()
            .filter(|id| *id > channel)
    }

    /// Update an existing silent Embed trace card by `(channel, card)` without requiring
    /// a reply anchor, returning a classified `TracePatchOutcome`.
    pub fn trace_patch_embed_by_id_checked(
        &self,
        channel: NonZeroU64,
        card: NonZeroU64,
        content: &str,
        embed: &Value,
    ) -> TracePatchOutcome {
        if card <= channel
            || !embed.is_object()
            || content.contains('\0')
            || content.encode_utf16().count() > 1950
        {
            return TracePatchOutcome::Permanent {
                status: 400,
                discord_code: None,
            };
        }
        let path = format!("/channels/{channel}/messages/{card}");
        let body = json!({
            "content": content,
            "embeds": [embed],
            "allowed_mentions": {"parse": [], "replied_user": false}
        });
        let Ok(bytes) = serde_json::to_vec(&body) else {
            return TracePatchOutcome::Permanent {
                status: 400,
                discord_code: None,
            };
        };
        let resp = self.guarded(|| self.http.send("PATCH", &path, bytes));
        let outcome = classify_trace_patch_outcome(&resp);
        let ok = outcome == TracePatchOutcome::Ok;
        crate::daemon::telemetry::record_trace_edit(ok);
        if !ok {
            emit_trace_op_failed("edit", channel, &resp, false);
        }
        outcome
    }

    /// Update an existing silent Embed trace card by `(channel, card)` without requiring
    /// a reply anchor (supports adopted cards across daemon restarts).
    pub fn trace_patch_embed_by_id(
        &self,
        channel: NonZeroU64,
        card: NonZeroU64,
        content: &str,
        embed: &Value,
    ) -> bool {
        matches!(
            self.trace_patch_embed_by_id_checked(channel, card, content, embed),
            TracePatchOutcome::Ok
        )
    }

    /// Collapse any active Embed trace card into a plain 1-line subtext by clearing
    /// both `embeds: []` and `components: []`, and unregister it from the active ledger.
    pub fn trace_collapse_by_id(
        &self,
        channel: NonZeroU64,
        card: NonZeroU64,
        content: &str,
    ) -> bool {
        if card <= channel
            || content.trim().is_empty()
            || content.contains('\0')
            || content.encode_utf16().count() > 1950
        {
            return false;
        }
        let path = format!("/channels/{channel}/messages/{card}");
        let body = json!({
            "content": content,
            "embeds": [],
            "components": [],
            "allowed_mentions": {"parse": [], "replied_user": false}
        });
        let Ok(bytes) = serde_json::to_vec(&body) else {
            return false;
        };
        let ok = self.guarded(|| self.http.send("PATCH", &path, bytes))["status"] == 200;
        if ok {
            crate::daemon::trace_observer::unregister_global_trace(card.get());
        }
        ok
    }

    /// Post a silent Components V2 trace card replying to `original`.
    /// Never includes `content` or `embeds` keys (forbidden by Discord V2).
    pub fn trace_post_v2_with_components(
        &self,
        channel: NonZeroU64,
        original: NonZeroU64,
        components: &Value,
    ) -> Option<NonZeroU64> {
        if components.as_array().is_none_or(Vec::is_empty) {
            return None;
        }
        let path = format!("/channels/{channel}/messages");
        let body = json!({
            "flags": crate::components_v2::FLAGS_V2_SILENT,
            "components": components,
            "allowed_mentions": {"parse": [], "replied_user": false},
            "message_reference": {
                "channel_id": channel.to_string(),
                "message_id": original.to_string(),
                "fail_if_not_exists": true
            },
            "nonce": format!("bb:p:{original}"),
            "enforce_nonce": true
        });
        let bytes = serde_json::to_vec(&body).ok()?;
        let resp = self.guarded(|| self.http.send("POST", &path, bytes));
        let res = success(&resp).and_then(|parsed| {
            parsed["id"]
                .as_str()?
                .parse::<NonZeroU64>()
                .ok()
                .filter(|id| *id > original && *id != channel)
        });
        crate::daemon::telemetry::record_trace_post(res.is_some());
        if res.is_none() {
            emit_trace_op_failed("post", channel, &resp, false);
        }
        res
    }

    /// Post a standalone silent Components V2 trace card (no `message_reference`).
    pub fn trace_post_standalone_v2_with_components(
        &self,
        channel: NonZeroU64,
        original: NonZeroU64,
        components: &Value,
    ) -> Option<NonZeroU64> {
        if components.as_array().is_none_or(Vec::is_empty) {
            return None;
        }
        let path = format!("/channels/{channel}/messages");
        let body = json!({
            "flags": crate::components_v2::FLAGS_V2_SILENT,
            "components": components,
            "allowed_mentions": {"parse": [], "replied_user": false},
            "nonce": crate::discord_projection::home_trace_nonce(original.get()),
            "enforce_nonce": true
        });
        let bytes = serde_json::to_vec(&body).ok()?;
        let resp = self.guarded(|| self.http.send("POST", &path, bytes));
        let res = success(&resp).and_then(|parsed| {
            parsed["id"]
                .as_str()?
                .parse::<NonZeroU64>()
                .ok()
                .filter(|id| *id > original && *id != channel)
        });
        crate::daemon::telemetry::record_trace_post(res.is_some());
        if res.is_none() {
            emit_trace_op_failed("post", channel, &resp, false);
        }
        res
    }

    /// Post an unanchored standalone silent Components V2 trace card (passive observer).
    pub fn trace_post_standalone_v2_unanchored(
        &self,
        channel: NonZeroU64,
        components: &Value,
    ) -> Option<NonZeroU64> {
        if components.as_array().is_none_or(Vec::is_empty) {
            return None;
        }
        let path = format!("/channels/{channel}/messages");
        let body = json!({
            "flags": crate::components_v2::FLAGS_V2_SILENT,
            "components": components,
            "allowed_mentions": {"parse": [], "replied_user": false}
        });
        let bytes = serde_json::to_vec(&body).ok()?;
        let resp = self.guarded(|| self.http.send_post(&path, bytes));
        let res = resp["status"]
            .as_u64()
            .filter(|s| matches!(s, 200 | 201))
            .and_then(|_| resp["body"].as_str())
            .and_then(|raw| crate::turn_stream::decode_json(raw.as_bytes()).ok())
            .and_then(|parsed| {
                parsed["id"]
                    .as_str()?
                    .parse::<NonZeroU64>()
                    .ok()
                    .filter(|id| *id > channel)
            });
        crate::daemon::telemetry::record_trace_post(res.is_some());
        if res.is_none() {
            emit_trace_op_failed("post", channel, &resp, false);
        }
        res
    }

    /// Repost a live Components V2 trace card silently at the bottom of the channel.
    /// Intentionally omits `enforce_nonce` so it never collides with an earlier card.
    pub fn trace_repost_v2_silent(
        &self,
        channel: NonZeroU64,
        original: NonZeroU64,
        components: &Value,
    ) -> Option<NonZeroU64> {
        if components.as_array().is_none_or(Vec::is_empty) {
            return None;
        }
        let path = format!("/channels/{channel}/messages");
        let body = json!({
            "flags": crate::components_v2::FLAGS_V2_SILENT,
            "components": components,
            "allowed_mentions": {"parse": [], "replied_user": false}
        });
        let bytes = serde_json::to_vec(&body).ok()?;
        let resp = self.guarded(|| self.http.send_post(&path, bytes));
        let res = resp["status"]
            .as_u64()
            .filter(|s| matches!(s, 200 | 201))
            .and_then(|_| resp["body"].as_str())
            .and_then(|raw| crate::turn_stream::decode_json(raw.as_bytes()).ok())
            .and_then(|parsed| {
                parsed["id"]
                    .as_str()?
                    .parse::<NonZeroU64>()
                    .ok()
                    .filter(|id| *id > original && *id != channel)
            });
        crate::daemon::telemetry::record_trace_post(res.is_some());
        if res.is_none() {
            emit_trace_op_failed("post", channel, &resp, false);
        }
        res
    }

    /// Update an existing silent Components V2 trace card (no `content` or `embeds`),
    /// returning a classified `TracePatchOutcome`.
    pub fn trace_patch_v2_checked(
        &self,
        channel: NonZeroU64,
        original: NonZeroU64,
        card: NonZeroU64,
        components: &Value,
    ) -> TracePatchOutcome {
        if card <= original || card == channel || components.as_array().is_none_or(Vec::is_empty) {
            return TracePatchOutcome::Permanent {
                status: 400,
                discord_code: None,
            };
        }
        let path = format!("/channels/{channel}/messages/{card}");
        let body = json!({
            "flags": crate::components_v2::FLAGS_V2_SILENT,
            "components": components,
            "allowed_mentions": {"parse": [], "replied_user": false}
        });
        let Ok(bytes) = serde_json::to_vec(&body) else {
            return TracePatchOutcome::Permanent {
                status: 400,
                discord_code: None,
            };
        };
        let resp = self.guarded(|| self.http.send("PATCH", &path, bytes));
        let outcome = classify_trace_patch_outcome(&resp);
        let ok = outcome == TracePatchOutcome::Ok;
        crate::daemon::telemetry::record_trace_edit(ok);
        if !ok {
            emit_trace_op_failed("edit", channel, &resp, false);
        }
        outcome
    }

    /// Update an existing silent Components V2 trace card (no `content` or `embeds`).
    pub fn trace_patch_v2(
        &self,
        channel: NonZeroU64,
        original: NonZeroU64,
        card: NonZeroU64,
        components: &Value,
    ) -> bool {
        matches!(
            self.trace_patch_v2_checked(channel, original, card, components),
            TracePatchOutcome::Ok
        )
    }

    /// Patch a silent Components V2 message and distinguish `404 Not Found`
    /// (deleted message requiring recreate) from transient failures.
    pub fn patch_v2_message_checked(
        &self,
        channel: NonZeroU64,
        msg_id: NonZeroU64,
        components: &Value,
    ) -> PatchV2Outcome {
        if msg_id <= channel || components.as_array().is_none_or(Vec::is_empty) {
            return PatchV2Outcome::Failed;
        }
        let path = format!("/channels/{channel}/messages/{msg_id}");
        let body = json!({
            "flags": crate::components_v2::FLAGS_V2_SILENT,
            "components": components,
            "allowed_mentions": {"parse": [], "replied_user": false}
        });
        let Ok(bytes) = serde_json::to_vec(&body) else {
            return PatchV2Outcome::Failed;
        };
        match self.guarded(|| self.http.send("PATCH", &path, bytes))["status"].as_u64() {
            Some(200) => PatchV2Outcome::Ok,
            Some(404) => PatchV2Outcome::NotFound,
            _ => PatchV2Outcome::Failed,
        }
    }

    /// Update an existing silent Components V2 trace card by `(channel, card)`,
    /// returning a classified `TracePatchOutcome`.
    pub fn trace_patch_v2_by_id_checked(
        &self,
        channel: NonZeroU64,
        card: NonZeroU64,
        components: &Value,
    ) -> TracePatchOutcome {
        if card <= channel || components.as_array().is_none_or(Vec::is_empty) {
            return TracePatchOutcome::Permanent {
                status: 400,
                discord_code: None,
            };
        }
        let path = format!("/channels/{channel}/messages/{card}");
        let body = json!({
            "flags": crate::components_v2::FLAGS_V2_SILENT,
            "components": components,
            "allowed_mentions": {"parse": [], "replied_user": false}
        });
        let Ok(bytes) = serde_json::to_vec(&body) else {
            return TracePatchOutcome::Permanent {
                status: 400,
                discord_code: None,
            };
        };
        let resp = self.guarded(|| self.http.send("PATCH", &path, bytes));
        let outcome = classify_trace_patch_outcome(&resp);
        let ok = outcome == TracePatchOutcome::Ok;
        crate::daemon::telemetry::record_trace_edit(ok);
        if !ok {
            emit_trace_op_failed("edit", channel, &resp, false);
        }
        outcome
    }

    /// Update an existing silent Components V2 trace card by `(channel, card)`.
    pub fn trace_patch_v2_by_id(
        &self,
        channel: NonZeroU64,
        card: NonZeroU64,
        components: &Value,
    ) -> bool {
        matches!(
            self.trace_patch_v2_by_id_checked(channel, card, components),
            TracePatchOutcome::Ok
        )
    }

    /// Collapse an existing Components V2 trace card to a bare single-line Text Display.
    pub fn trace_collapse_v2(
        &self,
        channel: NonZeroU64,
        original: NonZeroU64,
        card: NonZeroU64,
        summary: &str,
    ) -> bool {
        if summary.trim().is_empty()
            || summary.contains('\0')
            || summary.encode_utf16().count() > 1950
        {
            return false;
        }
        let ok = self.trace_patch_v2(
            channel,
            original,
            card,
            &crate::components_v2::collapsed_subtext(summary),
        );
        if ok {
            crate::daemon::trace_observer::unregister_global_trace(card.get());
        }
        ok
    }

    /// Collapse an existing Components V2 trace card to a single-line Text Display
    /// followed by interactive component rows (e.g. manual Resume button after a
    /// second restart interruption).
    pub fn trace_collapse_v2_with_components(
        &self,
        channel: NonZeroU64,
        original: NonZeroU64,
        card: NonZeroU64,
        summary: &str,
        rows: &Value,
    ) -> bool {
        if summary.trim().is_empty()
            || summary.contains('\0')
            || summary.encode_utf16().count() > 1950
        {
            return false;
        }
        let mut items = match crate::components_v2::collapsed_subtext(summary) {
            Value::Array(arr) => arr,
            other => vec![other],
        };
        if let Some(row_arr) = rows.as_array() {
            items.extend(row_arr.iter().cloned());
        }
        let ok = self.trace_patch_v2(channel, original, card, &Value::Array(items));
        if ok {
            crate::daemon::trace_observer::unregister_global_trace(card.get());
        }
        ok
    }

    /// Collapse an existing Components V2 trace card by `(channel, card)`.
    pub fn trace_collapse_v2_by_id(
        &self,
        channel: NonZeroU64,
        card: NonZeroU64,
        summary: &str,
    ) -> bool {
        if summary.trim().is_empty()
            || summary.contains('\0')
            || summary.encode_utf16().count() > 1950
        {
            return false;
        }
        let ok = self.trace_patch_v2_by_id(
            channel,
            card,
            &crate::components_v2::collapsed_subtext(summary),
        );
        if ok {
            crate::daemon::trace_observer::unregister_global_trace(card.get());
        }
        ok
    }

    /// Finalize a Components V2 trace card with an arbitrary V2 payload (e.g.
    /// a failure/stale diagnostic card containing a default-collapsed trace).
    pub fn trace_finalize_v2(
        &self,
        channel: NonZeroU64,
        original: NonZeroU64,
        card: NonZeroU64,
        components: &Value,
    ) -> bool {
        let ok = self.trace_patch_v2(channel, original, card, components);
        if ok {
            crate::daemon::trace_observer::unregister_global_trace(card.get());
        }
        ok
    }

    /// Finalize a Components V2 trace card by `(channel, card)` with a full V2 payload.
    pub fn trace_finalize_v2_by_id(
        &self,
        channel: NonZeroU64,
        card: NonZeroU64,
        components: &Value,
    ) -> bool {
        let ok = self.trace_patch_v2_by_id(channel, card, components);
        if ok {
            crate::daemon::trace_observer::unregister_global_trace(card.get());
        }
        ok
    }

    /// Delete a transient trace card cleanly; if DELETE fails, fall back to collapsing it.
    pub fn trace_delete_or_collapse_by_id(
        &self,
        channel: NonZeroU64,
        card: NonZeroU64,
        is_v2: bool,
        fallback_summary: &str,
    ) -> bool {
        let del_resp = self.delete_message_raw(channel, card);
        if matches!(del_resp["status"].as_u64(), Some(204 | 404)) {
            crate::daemon::telemetry::record_trace_delete(true);
            crate::daemon::trace_observer::unregister_global_trace(card.get());
            return true;
        }
        crate::daemon::telemetry::record_trace_delete(false);
        emit_trace_op_failed("delete", channel, &del_resp, true);
        if is_v2 {
            self.trace_collapse_v2_by_id(channel, card, fallback_summary)
        } else {
            self.trace_collapse_by_id(channel, card, fallback_summary)
        }
    }

    /// Delete a transient Components V2 trace card, falling back to a collapsed 1-line subtext.
    pub fn trace_delete_or_collapse_v2_by_id(
        &self,
        channel: NonZeroU64,
        card: NonZeroU64,
        fallback_summary: &str,
    ) -> bool {
        self.trace_delete_or_collapse_by_id(channel, card, true, fallback_summary)
    }
    pub fn trace_post_embed_with_components(
        &self,
        channel: NonZeroU64,
        original: NonZeroU64,
        content: &str,
        embed: &Value,
        components: Option<&Value>,
    ) -> Option<NonZeroU64> {
        if !embed.is_object() || content.contains('\0') || content.encode_utf16().count() > 1950 {
            return None;
        }
        let mut req = crate::discord_projection::post(channel.get(), original.get(), content, true);
        req["body"]["embeds"] = json!([embed]);
        req["body"]["nonce"] = json!(format!("bb:p:{original}"));
        req["body"]["enforce_nonce"] = json!(true);
        if let Some(comp) = components {
            req["body"]["components"] = comp.clone();
        }
        let path = req["path"].as_str()?.to_owned();
        let bytes = serde_json::to_vec(&req["body"]).ok()?;
        let resp = self.guarded(|| self.http.send("POST", &path, bytes));
        let res = success(&resp).and_then(|body| {
            body["id"]
                .as_str()?
                .parse::<NonZeroU64>()
                .ok()
                .filter(|id| *id > original && *id != channel)
        });
        crate::daemon::telemetry::record_trace_post(res.is_some());
        if res.is_none() {
            emit_trace_op_failed("post", channel, &resp, false);
        }
        res
    }

    /// Post a standalone silent Embed trace card into `channel` with optional components.
    pub fn trace_post_standalone_embed_with_components(
        &self,
        channel: NonZeroU64,
        original: NonZeroU64,
        content: &str,
        embed: &Value,
        components: Option<&Value>,
    ) -> Option<NonZeroU64> {
        if !embed.is_object() || content.contains('\0') || content.encode_utf16().count() > 1950 {
            return None;
        }
        let mut req = crate::discord_projection::post_followup_quiet(channel.get(), content, true);
        req["body"]["embeds"] = json!([embed]);
        req["body"]["nonce"] = json!(crate::discord_projection::home_trace_nonce(original.get()));
        req["body"]["enforce_nonce"] = json!(true);
        if let Some(comp) = components {
            req["body"]["components"] = comp.clone();
        }
        let path = req["path"].as_str()?.to_owned();
        let bytes = serde_json::to_vec(&req["body"]).ok()?;
        let resp = self.guarded(|| self.http.send("POST", &path, bytes));
        let body = success(&resp)?;
        body["id"]
            .as_str()?
            .parse::<NonZeroU64>()
            .ok()
            .filter(|id| *id > original && *id != channel)
    }

    /// Update an existing silent Embed trace card while running.
    pub fn trace_patch_embed(
        &self,
        channel: NonZeroU64,
        original: NonZeroU64,
        card: NonZeroU64,
        content: &str,
        embed: &Value,
    ) -> bool {
        if card <= original
            || card == channel
            || !embed.is_object()
            || content.contains('\0')
            || content.encode_utf16().count() > 1950
        {
            return false;
        }
        let path = format!("/channels/{channel}/messages/{card}");
        let body = json!({
            "content": content,
            "embeds": [embed],
            "allowed_mentions": {"parse": [], "replied_user": false}
        });
        let Ok(bytes) = serde_json::to_vec(&body) else {
            return false;
        };
        self.guarded(|| self.http.send("PATCH", &path, bytes))["status"] == 200
    }

    /// Post a single interactive collaboration message (e.g. escalation card with
    /// `继续 +10轮` / `结案` buttons). Never retries ambiguous POSTs.
    pub fn post_collab_interactive(
        &self,
        channel: NonZeroU64,
        anchor: NonZeroU64,
        text: &str,
        flags: u64,
        mention_bot: Option<u64>,
        components: &Value,
    ) -> Option<NonZeroU64> {
        if anchor <= channel
            || text.trim().is_empty()
            || text.contains('\0')
            || text.encode_utf16().count() > 2000
        {
            return None;
        }
        let mut req = crate::discord_projection::post_collab_with_flags(
            channel.get(),
            anchor.get(),
            text,
            flags,
            mention_bot,
        );
        req["body"]["nonce"] = json!(format!("bb:e:{:x}", anchor.get()));
        req["body"]["enforce_nonce"] = json!(true);
        req["body"]["components"] = components.clone();
        let raw = self.send_json_or_multipart(&req, &[])?;
        let ack = crate::turn_stream::decode_json(&raw).ok()?;
        ack["id"]
            .as_str()?
            .parse::<NonZeroU64>()
            .ok()
            .filter(|id| *id > anchor)
    }

    fn post_interaction_callback(&self, op: &str, path: &str, bytes: &[u8]) -> bool {
        let started = Instant::now();
        let attempts = std::cell::Cell::new(0u8);
        let resp = self.guarded(|| {
            let (res, used) = self.http.send_interaction_callback(path, bytes);
            attempts.set(used);
            res
        });
        let ok = resp["status"] == 204 || resp["status"] == 200;
        if !ok {
            emit_interaction_callback_failed(
                op,
                &resp,
                started.elapsed().as_millis(),
                attempts.get().max(1),
            );
        }
        ok
    }

    /// Respond to a Discord component interaction with `UPDATE_MESSAGE` (`type: 7`).
    pub fn respond_interaction_update(
        &self,
        interaction_id: &str,
        token: &str,
        content: Option<&str>,
        components: &Value,
    ) -> bool {
        if !valid_interaction_params(interaction_id, token) {
            return false;
        }
        let mut data = json!({
            "components": components,
            "allowed_mentions": {"parse": []}
        });
        if let Some(c) = content {
            data["content"] = json!(c);
        }
        let body = json!({"type": 7, "data": data});
        let Ok(bytes) = serde_json::to_vec(&body) else {
            return false;
        };
        let path = format!("/interactions/{interaction_id}/{token}/callback");
        self.post_interaction_callback("update", &path, &bytes)
    }

    /// Collapse an interactive Embed message back to plain 1-line subtext with
    /// `embeds: []` and `components: []` via `UPDATE_MESSAGE` (`type: 7`).
    pub fn respond_interaction_update_clear(
        &self,
        interaction_id: &str,
        token: &str,
        content: &str,
    ) -> bool {
        if !valid_interaction_params(interaction_id, token) {
            return false;
        }
        let body = json!({
            "type": 7,
            "data": {
                "content": content,
                "embeds": [],
                "components": [],
                "allowed_mentions": {"parse": []}
            }
        });
        let Ok(bytes) = serde_json::to_vec(&body) else {
            return false;
        };
        let path = format!("/interactions/{interaction_id}/{token}/callback");
        self.post_interaction_callback("update_clear", &path, &bytes)
    }

    /// Atomically bulk-overwrite all guild slash/context commands for this bot.
    /// Deletes any stale legacy commands missing from `commands` in a single call.
    pub fn sync_guild_commands(&self, guild: NonZeroU64, commands: &[Value]) -> bool {
        let Ok(bytes) = serde_json::to_vec(commands) else {
            return false;
        };
        let path = format!("/applications/{}/guilds/{guild}/commands", self.bot);
        self.guarded(|| self.http.send_with_post_agent("PUT", &path, bytes))["status"] == 200
    }

    /// Respond to an autocomplete interaction (`type: 8`), capped at 25 choices.
    pub fn respond_interaction_autocomplete(
        &self,
        interaction_id: &str,
        token: &str,
        choices: &[Value],
    ) -> bool {
        if !valid_interaction_params(interaction_id, token) {
            return false;
        }
        let capped: Vec<&Value> = choices.iter().take(25).collect();
        let body = json!({
            "type": 8,
            "data": { "choices": capped }
        });
        let Ok(bytes) = serde_json::to_vec(&body) else {
            return false;
        };
        let path = format!("/interactions/{interaction_id}/{token}/callback");
        self.post_interaction_callback("autocomplete", &path, &bytes)
    }

    /// Acknowledge a slash command with an ephemeral deferred response (`type: 5`, `flags: 64`).
    pub fn respond_interaction_deferred_ephemeral(
        &self,
        interaction_id: &str,
        token: &str,
    ) -> bool {
        if !valid_interaction_params(interaction_id, token) {
            return false;
        }
        let body = json!({
            "type": 5,
            "data": { "flags": 64 }
        });
        let Ok(bytes) = serde_json::to_vec(&body) else {
            return false;
        };
        let path = format!("/interactions/{interaction_id}/{token}/callback");
        self.post_interaction_callback("deferred_ephemeral", &path, &bytes)
    }

    /// Edit the original deferred interaction response via Discord webhook PATCH.
    pub fn patch_interaction_original(
        &self,
        application_id: &str,
        token: &str,
        text: &str,
    ) -> bool {
        if !valid_interaction_params(application_id, token) || text.trim().is_empty() {
            return false;
        }
        let body = json!({
            "content": text,
            "allowed_mentions": { "parse": [] }
        });
        let Ok(bytes) = serde_json::to_vec(&body) else {
            return false;
        };
        let path = format!("/webhooks/{application_id}/{token}/messages/@original");
        self.guarded(|| self.http.send_with_post_agent("PATCH", &path, bytes))["status"] == 200
    }

    /// Respond to a Discord interaction with an ephemeral message (`type: 4`, `flags: 64`).
    pub fn respond_interaction_ephemeral(
        &self,
        interaction_id: &str,
        token: &str,
        text: &str,
    ) -> bool {
        self.respond_interaction_ephemeral_with_components(interaction_id, token, text, &json!([]))
    }

    /// Respond to a Discord interaction with an ephemeral message and components (`type: 4`, `flags: 64`).
    pub fn respond_interaction_ephemeral_with_components(
        &self,
        interaction_id: &str,
        token: &str,
        text: &str,
        components: &Value,
    ) -> bool {
        if !valid_interaction_params(interaction_id, token) || text.trim().is_empty() {
            return false;
        }
        let body = json!({
            "type": 4,
            "data": {
                "content": text,
                "flags": 64,
                "components": components,
                "allowed_mentions": {"parse": []}
            }
        });
        let Ok(bytes) = serde_json::to_vec(&body) else {
            return false;
        };
        let path = format!("/interactions/{interaction_id}/{token}/callback");
        self.post_interaction_callback("ephemeral_with_components", &path, &bytes)
    }

    /// Acknowledge a component interaction silently (`DEFERRED_UPDATE_MESSAGE`, `type: 6`).
    pub fn respond_interaction_deferred_update(&self, interaction_id: &str, token: &str) -> bool {
        if !valid_interaction_params(interaction_id, token) {
            return false;
        }
        let body = json!({ "type": 6 });
        let Ok(bytes) = serde_json::to_vec(&body) else {
            return false;
        };
        let path = format!("/interactions/{interaction_id}/{token}/callback");
        self.post_interaction_callback("deferred_update", &path, &bytes)
    }

    /// Edit the original deferred interaction response with components via webhook PATCH.
    pub fn patch_interaction_original_with_components(
        &self,
        application_id: &str,
        token: &str,
        text: &str,
        components: &Value,
    ) -> bool {
        if !valid_interaction_params(application_id, token) || text.trim().is_empty() {
            return false;
        }
        let body = json!({
            "content": text,
            "components": components,
            "allowed_mentions": { "parse": [] }
        });
        let Ok(bytes) = serde_json::to_vec(&body) else {
            return false;
        };
        let path = format!("/webhooks/{application_id}/{token}/messages/@original");
        self.guarded(|| self.http.send_with_post_agent("PATCH", &path, bytes))["status"] == 200
    }

    /// Respond to a Discord interaction with ephemeral embeds and optional components (`type: 4`, `flags: 64`).
    pub fn respond_interaction_ephemeral_embed(
        &self,
        interaction_id: &str,
        token: &str,
        embeds: &[Value],
        components: &Value,
    ) -> bool {
        if !valid_interaction_params(interaction_id, token) || embeds.is_empty() {
            return false;
        }
        let body = json!({
            "type": 4,
            "data": {
                "flags": 64,
                "embeds": embeds,
                "components": components,
                "allowed_mentions": { "parse": [] }
            }
        });
        let Ok(bytes) = serde_json::to_vec(&body) else {
            return false;
        };
        let path = format!("/interactions/{interaction_id}/{token}/callback");
        self.post_interaction_callback("ephemeral_embed", &path, &bytes)
    }

    /// Update an existing interaction message in place with embeds and components (`type: 7`).
    pub fn respond_interaction_update_embed(
        &self,
        interaction_id: &str,
        token: &str,
        embeds: &[Value],
        components: &Value,
    ) -> bool {
        if !valid_interaction_params(interaction_id, token) || embeds.is_empty() {
            return false;
        }
        let body = json!({
            "type": 7,
            "data": {
                "content": "",
                "embeds": embeds,
                "components": components,
                "allowed_mentions": { "parse": [] }
            }
        });
        let Ok(bytes) = serde_json::to_vec(&body) else {
            return false;
        };
        let path = format!("/interactions/{interaction_id}/{token}/callback");
        self.post_interaction_callback("update_embed", &path, &bytes)
    }

    /// Edit the original deferred interaction response with embeds and components via webhook PATCH.
    pub fn patch_interaction_original_embed(
        &self,
        application_id: &str,
        token: &str,
        embeds: &[Value],
        components: &Value,
    ) -> bool {
        if !valid_interaction_params(application_id, token) || embeds.is_empty() {
            return false;
        }
        let body = json!({
            "content": "",
            "embeds": embeds,
            "components": components,
            "allowed_mentions": { "parse": [] }
        });
        let Ok(bytes) = serde_json::to_vec(&body) else {
            return false;
        };
        let path = format!("/webhooks/{application_id}/{token}/messages/@original");
        self.guarded(|| self.http.send_with_post_agent("PATCH", &path, bytes))["status"] == 200
    }

    /// Respond to a Discord interaction with an ephemeral Components V2 card (`type: 4`).
    /// Strictly omits `content` and `embeds`.
    pub fn respond_interaction_ephemeral_v2(
        &self,
        interaction_id: &str,
        token: &str,
        components: &Value,
    ) -> bool {
        if !valid_interaction_params(interaction_id, token)
            || components.as_array().is_none_or(Vec::is_empty)
        {
            return false;
        }
        let body = json!({
            "type": 4,
            "data": {
                "flags": crate::components_v2::FLAGS_V2_EPHEMERAL,
                "components": components,
                "allowed_mentions": { "parse": [] }
            }
        });
        let Ok(bytes) = serde_json::to_vec(&body) else {
            return false;
        };
        let path = format!("/interactions/{interaction_id}/{token}/callback");
        self.post_interaction_callback("ephemeral_v2", &path, &bytes)
    }

    /// Update an existing Components V2 message in place (`type: 7`).
    /// Strictly omits `content` and `embeds`.
    pub fn respond_interaction_update_v2(
        &self,
        interaction_id: &str,
        token: &str,
        flags: u64,
        components: &Value,
    ) -> bool {
        if !valid_interaction_params(interaction_id, token)
            || components.as_array().is_none_or(Vec::is_empty)
        {
            return false;
        }
        let body = json!({
            "type": 7,
            "data": {
                "flags": flags | crate::components_v2::FLAG_IS_COMPONENTS_V2,
                "components": components,
                "allowed_mentions": { "parse": [] }
            }
        });
        let Ok(bytes) = serde_json::to_vec(&body) else {
            return false;
        };
        let path = format!("/interactions/{interaction_id}/{token}/callback");
        self.post_interaction_callback("update_v2", &path, &bytes)
    }

    /// Post a standalone Components V2 message (for interactive prompts,
    /// approvals, or restrained clone-archive cards). Never includes `content`
    /// or `embeds`.
    pub fn send_standalone_v2(
        &self,
        channel: NonZeroU64,
        components: &Value,
        silent: bool,
    ) -> Option<NonZeroU64> {
        self.send_standalone_v2_with_mentions(channel, components, silent, &[])
    }

    /// Post a standalone Components V2 message allowing explicit user mentions
    /// (e.g. `<@owner>` on Clone Thread `ask` prompts so a left thread pops back
    /// into Discord's Joined sidebar). Never includes `content` or `embeds`.
    pub fn send_standalone_v2_with_mentions(
        &self,
        channel: NonZeroU64,
        components: &Value,
        silent: bool,
        allowed_users: &[NonZeroU64],
    ) -> Option<NonZeroU64> {
        if components.as_array().is_none_or(Vec::is_empty) {
            return None;
        }
        let flags = crate::components_v2::FLAG_IS_COMPONENTS_V2
            | if silent {
                crate::discord_projection::FLAG_SUPPRESS_NOTIFICATIONS
            } else {
                0
            };
        let allowed_mentions = if allowed_users.is_empty() {
            json!({"parse": [], "replied_user": false})
        } else {
            let users: Vec<String> = allowed_users.iter().map(|id| id.to_string()).collect();
            json!({"parse": [], "users": users, "replied_user": false})
        };
        let path = format!("/channels/{channel}/messages");
        let body = json!({
            "flags": flags,
            "components": components,
            "allowed_mentions": allowed_mentions
        });
        let bytes = serde_json::to_vec(&body).ok()?;
        let resp = self.guarded(|| self.http.send_post(&path, bytes));
        let status = resp["status"].as_u64()?;
        if !matches!(status, 200 | 201) {
            return None;
        }
        let raw = resp["body"].as_str()?;
        let parsed = crate::turn_stream::decode_json(raw.as_bytes()).ok()?;
        parsed["id"]
            .as_str()?
            .parse::<NonZeroU64>()
            .ok()
            .filter(|id| *id > channel)
    }

    /// Respond to a Discord component interaction with a native Modal (`type: 9`).
    /// Never sets `IS_COMPONENTS_V2`.
    pub fn respond_interaction_modal(
        &self,
        interaction_id: &str,
        token: &str,
        modal_data: &Value,
    ) -> bool {
        if !valid_interaction_params(interaction_id, token) || !modal_data.is_object() {
            return false;
        }
        let body = json!({
            "type": 9,
            "data": modal_data
        });
        let Ok(bytes) = serde_json::to_vec(&body) else {
            return false;
        };
        let path = format!("/interactions/{interaction_id}/{token}/callback");
        self.post_interaction_callback("modal", &path, &bytes)
    }

    /// Edit the original deferred interaction response with Components V2 (`PATCH @original`).
    /// Strictly omits `content` and `embeds`.
    pub fn patch_interaction_original_v2(
        &self,
        application_id: &str,
        token: &str,
        components: &Value,
    ) -> bool {
        if !valid_interaction_params(application_id, token)
            || components.as_array().is_none_or(Vec::is_empty)
        {
            return false;
        }
        let body = json!({
            "flags": crate::components_v2::FLAGS_V2_EPHEMERAL,
            "components": components,
            "allowed_mentions": { "parse": [] }
        });
        let Ok(bytes) = serde_json::to_vec(&body) else {
            return false;
        };
        let path = format!("/webhooks/{application_id}/{token}/messages/@original");
        let started = Instant::now();
        let resp = self.guarded(|| self.http.send_with_post_agent("PATCH", &path, bytes));
        let ok = resp["status"] == 200;
        if !ok {
            emit_interaction_callback_failed(
                "patch_original_v2",
                &resp,
                started.elapsed().as_millis(),
                1,
            );
        }
        ok
    }

    /// Fetch a message authoritatively over `scope_agent` (5s timeout, up to 3
    /// retries on transport/timeout/5xx/malformed-200, 1 retry on short 429).
    /// Never retries `4xx` denials or writes.
    pub(crate) fn fetch_message_resilient(
        &self,
        channel: NonZeroU64,
        id: NonZeroU64,
    ) -> std::result::Result<Value, ScopeFetchError> {
        if id.get() <= channel.get() {
            return Err(ScopeFetchError::InvalidInput);
        }
        let ch_str = channel.to_string();
        let id_str = id.to_string();
        let path = format!("/channels/{ch_str}/messages/{id_str}");
        for attempt in 0..=1 {
            if let Some(until) = self.blocked_until() {
                let delay = until.saturating_duration_since(Instant::now());
                if delay > Duration::from_secs(5) {
                    return Err(ScopeFetchError::RateLimited);
                }
                std::thread::sleep(delay);
            }
            match self.http.send_scope_get(&path, self.scope_retry_backoff) {
                ScopeGetOutcome::Ok(message) => {
                    return if message["channel_id"].as_str() == Some(ch_str.as_str())
                        && message["id"].as_str() == Some(id_str.as_str())
                    {
                        Ok(message)
                    } else {
                        Err(ScopeFetchError::Denied)
                    };
                }
                ScopeGetOutcome::RateLimited(resp) => {
                    if let Some(ms) = crate::discord_projection::retry_ms_from_response(&resp) {
                        self.hold_until(Instant::now() + Duration::from_millis(ms));
                        if attempt == 0 && (1..=5000).contains(&ms) {
                            continue;
                        }
                    }
                    return Err(ScopeFetchError::RateLimited);
                }
                ScopeGetOutcome::Denied => return Err(ScopeFetchError::Denied),
                ScopeGetOutcome::Transient => return Err(ScopeFetchError::Transient),
            }
        }
        Err(ScopeFetchError::RateLimited)
    }

    /// Best-effort single non-retried read of a Discord channel's display name
    /// (`GET /channels/{channel}`). Returns `None` on any error or rate limit.
    pub(crate) fn fetch_channel_name(&self, channel: NonZeroU64) -> Option<String> {
        let path = format!("/channels/{channel}");
        let resp = self.http.send_list_get(&path)?;
        if resp["status"].as_u64() != Some(200) {
            return None;
        }
        let body = resp["body"].as_str()?;
        let parsed = crate::turn_stream::decode_json(body.as_bytes()).ok()?;
        parsed["name"]
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    }

    /// Best-effort single non-retried read of a Discord user's display name and avatar URL
    /// (`GET /users/{user_id}`).
    pub(crate) fn fetch_user_profile(&self, user_id: NonZeroU64) -> Option<DiscordUserProfile> {
        let path = format!("/users/{user_id}");
        let resp = self.http.send_list_get(&path)?;
        if resp["status"].as_u64() != Some(200) {
            return None;
        }
        let body = resp["body"].as_str()?;
        let parsed = crate::turn_stream::decode_json(body.as_bytes()).ok()?;
        let display_name = parsed["global_name"]
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| {
                parsed["username"]
                    .as_str()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            })?
            .to_owned();
        let avatar_url = parsed["avatar"]
            .as_str()
            .map(str::trim)
            .filter(|h| {
                !h.is_empty()
                    && h.len() <= 128
                    && h.bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
            })
            .map(|h| format!("https://cdn.discordapp.com/avatars/{user_id}/{h}.png"));
        Some(DiscordUserProfile {
            display_name,
            avatar_url,
        })
    }

    /// Find an existing named channel webhook or create one (`GET/POST /channels/{ch}/webhooks`).
    /// Never logs webhook tokens.
    pub(crate) fn resolve_or_create_channel_webhook(
        &self,
        channel: NonZeroU64,
        name: &str,
    ) -> WebhookResolveOutcome {
        let path = format!("/channels/{channel}/webhooks");
        let Some(resp) = self.http.send_list_get(&path) else {
            return WebhookResolveOutcome::Transient;
        };
        let status = resp["status"].as_u64().unwrap_or(0);
        if matches!(status, 401 | 403) {
            return WebhookResolveOutcome::Forbidden;
        }
        if status != 200 {
            return WebhookResolveOutcome::Transient;
        }
        let Some(body) = resp["body"].as_str() else {
            return WebhookResolveOutcome::Transient;
        };
        let Ok(list) = crate::turn_stream::decode_json(body.as_bytes()) else {
            return WebhookResolveOutcome::Transient;
        };
        if let Some(arr) = list.as_array() {
            for item in arr {
                if item["name"].as_str() == Some(name)
                    && let (Some(id), Some(token)) = (
                        item["id"].as_str().filter(|s| valid_webhook_id(s)),
                        item["token"].as_str().filter(|s| valid_webhook_token(s)),
                    )
                {
                    return WebhookResolveOutcome::Ready(ChannelWebhookCreds {
                        id: id.to_owned(),
                        token: token.to_owned(),
                    });
                }
            }
        }
        let Ok(create_body) = serde_json::to_vec(&json!({"name": name})) else {
            return WebhookResolveOutcome::Transient;
        };
        let Some(created) = self.http.send_post(&path, create_body) else {
            return WebhookResolveOutcome::Transient;
        };
        let create_status = created["status"].as_u64().unwrap_or(0);
        if matches!(create_status, 401 | 403) {
            return WebhookResolveOutcome::Forbidden;
        }
        if !matches!(create_status, 200 | 201) {
            return WebhookResolveOutcome::Transient;
        }
        let Some(cbody) = created["body"].as_str() else {
            return WebhookResolveOutcome::Transient;
        };
        let Ok(obj) = crate::turn_stream::decode_json(cbody.as_bytes()) else {
            return WebhookResolveOutcome::Transient;
        };
        match (
            obj["id"].as_str().filter(|s| valid_webhook_id(s)),
            obj["token"].as_str().filter(|s| valid_webhook_token(s)),
        ) {
            (Some(id), Some(token)) => WebhookResolveOutcome::Ready(ChannelWebhookCreds {
                id: id.to_owned(),
                token: token.to_owned(),
            }),
            _ => WebhookResolveOutcome::Transient,
        }
    }

    /// Execute a Discord channel webhook message (`POST /webhooks/{id}/{token}?wait=true`)
    /// with L3 flags, disabled mentions, optional thread target, components, and attachments.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn send_webhook_message(
        &self,
        creds: &ChannelWebhookCreds,
        target_channel: NonZeroU64,
        thread_id: Option<NonZeroU64>,
        username: &str,
        avatar_url: Option<&str>,
        text: &str,
        flags: u64,
        components: &[Value],
        attachments: &[CodeAttachment],
    ) -> WebhookSendOutcome {
        if !valid_webhook_id(&creds.id)
            || !valid_webhook_token(&creds.token)
            || text.trim().is_empty()
            || text.encode_utf16().count() > 2000
            || text.contains('\0')
            || text.trim() == "NO_REPLY"
        {
            return WebhookSendOutcome::Failed;
        }
        let mut path = format!("/webhooks/{}/{}?wait=true", creds.id, creds.token);
        if let Some(tid) = thread_id {
            path.push_str(&format!("&thread_id={tid}"));
        }
        if !components.is_empty() {
            path.push_str("&with_components=true");
        }
        let mut payload = json!({
            "content": text,
            "username": sanitize_discord_webhook_username(username),
            "flags": flags,
            "allowed_mentions": { "parse": [] },
        });
        if let Some(url) = avatar_url.map(str::trim).filter(|s| !s.is_empty()) {
            payload["avatar_url"] = json!(url);
        }
        if !components.is_empty() {
            payload["components"] = Value::Array(components.to_vec());
        }
        let Ok(payload_bytes) = serde_json::to_vec(&payload) else {
            return WebhookSendOutcome::Failed;
        };
        let resp = if attachments.is_empty() {
            self.http
                .send_webhook_post(&path, "application/json", payload_bytes, false)
        } else {
            let total_file_bytes: usize = attachments.iter().map(|f| f.bytes.len()).sum();
            let Some((boundary, body)) = build_multipart_body(&payload_bytes, attachments) else {
                return WebhookSendOutcome::Failed;
            };
            let ct = format!("multipart/form-data; boundary={boundary}");
            self.http.send_webhook_post(
                &path,
                &ct,
                body,
                total_file_bytes > LARGE_UPLOAD_THRESHOLD_BYTES,
            )
        };
        let Some(resp) = resp else {
            return WebhookSendOutcome::Failed;
        };
        let status = resp["status"].as_u64().unwrap_or(0);
        if matches!(status, 401 | 404) {
            return WebhookSendOutcome::NotFoundOrInvalid;
        }
        if !matches!(status, 200 | 201) {
            return WebhookSendOutcome::Failed;
        }
        let Some(raw) = resp["body"].as_str() else {
            return WebhookSendOutcome::Failed;
        };
        let Ok(ack) = crate::turn_stream::decode_json(raw.as_bytes()) else {
            return WebhookSendOutcome::Failed;
        };
        match ack["id"]
            .as_str()
            .and_then(|s| s.parse::<NonZeroU64>().ok())
            .filter(|id| *id > target_channel)
        {
            Some(id) => WebhookSendOutcome::Sent(id),
            None => WebhookSendOutcome::Failed,
        }
    }

    /// Edit an existing webhook message in place (`PATCH /webhooks/{id}/{token}/messages/{msg}`),
    /// optionally upgrading it with components and newly uploaded attachments.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn edit_webhook_message(
        &self,
        creds: &ChannelWebhookCreds,
        message_id: NonZeroU64,
        thread_id: Option<NonZeroU64>,
        text: &str,
        components: &[Value],
        attachments: &[CodeAttachment],
    ) -> WebhookSendOutcome {
        if !valid_webhook_id(&creds.id)
            || !valid_webhook_token(&creds.token)
            || text.trim().is_empty()
            || text.encode_utf16().count() > 2000
            || text.contains('\0')
            || text.trim() == "NO_REPLY"
        {
            return WebhookSendOutcome::Failed;
        }
        let mut path = format!(
            "/webhooks/{}/{}/messages/{message_id}",
            creds.id, creds.token
        );
        let mut params = Vec::new();
        if let Some(tid) = thread_id {
            params.push(format!("thread_id={tid}"));
        }
        if !components.is_empty() {
            params.push("with_components=true".to_owned());
        }
        if !params.is_empty() {
            path.push('?');
            path.push_str(&params.join("&"));
        }
        let mut payload = json!({
            "content": text,
            "allowed_mentions": { "parse": [] },
        });
        if !components.is_empty() {
            payload["components"] = Value::Array(components.to_vec());
        }
        if !attachments.is_empty() {
            let meta: Vec<Value> = attachments
                .iter()
                .enumerate()
                .map(|(i, att)| json!({"id": i, "filename": att.filename}))
                .collect();
            payload["attachments"] = Value::Array(meta);
        }
        let Ok(payload_bytes) = serde_json::to_vec(&payload) else {
            return WebhookSendOutcome::Failed;
        };
        let resp = if attachments.is_empty() {
            self.send_webhook_request_patch_or_post(&path, "application/json", payload_bytes, false)
        } else {
            let total_file_bytes: usize = attachments.iter().map(|f| f.bytes.len()).sum();
            let Some((boundary, body)) = build_multipart_body(&payload_bytes, attachments) else {
                return WebhookSendOutcome::Failed;
            };
            let ct = format!("multipart/form-data; boundary={boundary}");
            self.send_webhook_request_patch_or_post(
                &path,
                &ct,
                body,
                total_file_bytes > LARGE_UPLOAD_THRESHOLD_BYTES,
            )
        };
        let Some(resp) = resp else {
            return WebhookSendOutcome::Failed;
        };
        let status = resp["status"].as_u64().unwrap_or(0);
        if matches!(status, 401 | 404) {
            return WebhookSendOutcome::NotFoundOrInvalid;
        }
        if !matches!(status, 200 | 201) {
            return WebhookSendOutcome::Failed;
        }
        if let Some(raw) = resp["body"].as_str()
            && let Ok(ack) = crate::turn_stream::decode_json(raw.as_bytes())
            && let Some(id) = ack["id"]
                .as_str()
                .and_then(|s| s.parse::<NonZeroU64>().ok())
        {
            return WebhookSendOutcome::Sent(id);
        }
        WebhookSendOutcome::Sent(message_id)
    }

    fn send_webhook_request_patch_or_post(
        &self,
        path: &str,
        content_type: &str,
        body: Vec<u8>,
        large_upload: bool,
    ) -> Option<Value> {
        self.http
            .send_webhook_request("PATCH", path, Some(content_type), body, large_upload)
    }

    /// Delete a previously posted webhook message (`DELETE /webhooks/{id}/{token}/messages/{msg}`).
    /// Swallows `404` as already gone.
    pub(crate) fn delete_webhook_message(
        &self,
        creds: &ChannelWebhookCreds,
        message_id: NonZeroU64,
        thread_id: Option<NonZeroU64>,
    ) -> bool {
        if !valid_webhook_id(&creds.id) || !valid_webhook_token(&creds.token) {
            return false;
        }
        let mut path = format!(
            "/webhooks/{}/{}/messages/{message_id}",
            creds.id, creds.token
        );
        if let Some(tid) = thread_id {
            path.push_str(&format!("?thread_id={tid}"));
        }
        let Some(resp) = self
            .http
            .send_webhook_request("DELETE", &path, None, Vec::new(), false)
        else {
            return false;
        };
        matches!(resp["status"].as_u64().unwrap_or(0), 200 | 204 | 404)
    }

    /// Fetch an owner message authoritatively with structured error reporting
    /// (plain or reply, with optional attachments).
    pub(crate) fn fetch_verified_message_diagnosed(
        &self,
        guild: NonZeroU64,
        channel: NonZeroU64,
        owner: NonZeroU64,
        original: NonZeroU64,
    ) -> std::result::Result<Value, ScopeFetchError> {
        let ids = [guild, channel, owner, original, self.bot];
        if ids.iter().enumerate().any(|(i, n)| ids[..i].contains(n)) {
            return Err(ScopeFetchError::InvalidInput);
        }
        let raw = self.fetch_message_resilient(channel, original)?;
        let expected_content = raw["content"].as_str().ok_or(ScopeFetchError::Denied)?;
        crate::private_root::shadow::owner_rich_matches(
            &raw,
            &guild.to_string(),
            &channel.to_string(),
            &owner.to_string(),
            &original.to_string(),
            expected_content,
        )
        .then_some(raw)
        .ok_or(ScopeFetchError::Denied)
    }

    /// Fetch an owner message authoritatively (plain or reply, with optional attachments).
    pub fn fetch_verified_message(
        &self,
        guild: NonZeroU64,
        channel: NonZeroU64,
        owner: NonZeroU64,
        original: NonZeroU64,
    ) -> Option<Value> {
        self.fetch_verified_message_diagnosed(guild, channel, owner, original)
            .ok()
    }

    /// Best-effort single message fetch for resolving a quote reference.
    pub fn fetch_message_optional(&self, channel: NonZeroU64, id: NonZeroU64) -> Option<Value> {
        self.incoming(
            channel.get(),
            id.get(),
            Instant::now() + Duration::from_secs(4),
            true,
        )
    }

    /// Verify an owner message (plain, reply, or with attachments) matches expected content.
    pub fn check_rich_input(
        &self,
        guild: NonZeroU64,
        channel: NonZeroU64,
        owner: NonZeroU64,
        original: NonZeroU64,
        expected_content: &str,
    ) -> bool {
        let Some(raw) = self.fetch_verified_message(guild, channel, owner, original) else {
            return false;
        };
        crate::private_root::shadow::owner_rich_matches(
            &raw,
            &guild.to_string(),
            &channel.to_string(),
            &owner.to_string(),
            &original.to_string(),
            expected_content,
        )
    }

    /// Fetch an authorized peer-bot message authoritatively with structured
    /// error reporting (plain or reply, with optional attachments).
    pub(crate) fn fetch_verified_peer_message_diagnosed(
        &self,
        guild: NonZeroU64,
        channel: NonZeroU64,
        peer_bot: NonZeroU64,
        original: NonZeroU64,
    ) -> std::result::Result<Value, ScopeFetchError> {
        let ids = [guild, channel, peer_bot, original, self.bot];
        if ids.iter().enumerate().any(|(i, n)| ids[..i].contains(n)) {
            return Err(ScopeFetchError::InvalidInput);
        }
        let raw = self.fetch_message_resilient(channel, original)?;
        let expected_content = raw["content"].as_str().ok_or(ScopeFetchError::Denied)?;
        crate::private_root::shadow::peer_bot_rich_matches(
            &raw,
            &guild.to_string(),
            &channel.to_string(),
            &peer_bot.to_string(),
            &original.to_string(),
            expected_content,
        )
        .then_some(raw)
        .ok_or(ScopeFetchError::Denied)
    }

    /// Fetch an authorized peer-bot message authoritatively (plain or reply,
    /// with optional attachments) requiring `author.bot == true`.
    pub fn fetch_verified_peer_message(
        &self,
        guild: NonZeroU64,
        channel: NonZeroU64,
        peer_bot: NonZeroU64,
        original: NonZeroU64,
    ) -> Option<Value> {
        self.fetch_verified_peer_message_diagnosed(guild, channel, peer_bot, original)
            .ok()
    }

    /// Verify a peer-bot message matches expected content authoritatively.
    pub fn check_peer_rich_input(
        &self,
        guild: NonZeroU64,
        channel: NonZeroU64,
        peer_bot: NonZeroU64,
        original: NonZeroU64,
        expected_content: &str,
    ) -> bool {
        let Some(raw) = self.fetch_verified_peer_message(guild, channel, peer_bot, original) else {
            return false;
        };
        crate::private_root::shadow::peer_bot_rich_matches(
            &raw,
            &guild.to_string(),
            &channel.to_string(),
            &peer_bot.to_string(),
            &original.to_string(),
            expected_content,
        )
    }

    pub(crate) fn gateway_scope_checked(
        &self,
        guild: u64,
        channel: u64,
        bot: u64,
    ) -> Result<[Value; 3], ScopeFetchError> {
        if self.bot.get() != bot {
            return Err(ScopeFetchError::InvalidInput);
        }
        if self.blocked_until().is_some() {
            return Err(ScopeFetchError::RateLimited);
        }
        let backoff = self.scope_retry_backoff;
        let replies = std::thread::scope(|scope| {
            let guild_req = std::thread::Builder::new()
                .spawn_scoped(scope, || {
                    self.http
                        .send_scope_get(&format!("/guilds/{guild}"), backoff)
                })
                .ok()?;
            let member_req = std::thread::Builder::new()
                .spawn_scoped(scope, || {
                    self.http
                        .send_scope_get(&format!("/guilds/{guild}/members/{bot}"), backoff)
                })
                .ok()?;
            let room = self
                .http
                .send_scope_get(&format!("/channels/{channel}"), backoff);
            Some([guild_req.join().ok()?, member_req.join().ok()?, room])
        })
        .ok_or(ScopeFetchError::Transient)?;

        let mut saw_denied = false;
        let mut saw_rate_limited = false;
        for reply in &replies {
            match reply {
                ScopeGetOutcome::RateLimited(body) => {
                    saw_rate_limited = true;
                    let now = Instant::now();
                    let until = crate::discord_projection::retry_ms_from_response(body)
                        .and_then(|delay| now.checked_add(Duration::from_millis(delay)))
                        .unwrap_or(now + Duration::from_secs(120));
                    self.hold_until(until);
                }
                ScopeGetOutcome::Denied => saw_denied = true,
                ScopeGetOutcome::Ok(_) | ScopeGetOutcome::Transient => {}
            }
        }
        let [g, m, c] = replies;
        match (g, m, c) {
            (ScopeGetOutcome::Ok(gv), ScopeGetOutcome::Ok(mv), ScopeGetOutcome::Ok(cv)) => {
                Ok([gv, mv, cv])
            }
            _ if saw_denied => Err(ScopeFetchError::Denied),
            _ if saw_rate_limited => Err(ScopeFetchError::RateLimited),
            _ => Err(ScopeFetchError::Transient),
        }
    }

    #[cfg(test)]
    #[expect(dead_code)]
    pub(crate) fn gateway_scope(&self, guild: u64, channel: u64, bot: u64) -> Option<[Value; 3]> {
        self.gateway_scope_checked(guild, channel, bot).ok()
    }

    /// Fetch a single Guild member's minimal display profile via REST
    /// (`GET /guilds/{guild}/members/{user_id}`, zero privileged intents required),
    /// cached in memory for 300s unless `force_refresh` is true.
    /// Returns `(profile, served_from_cache, fetched_at_epoch)`.
    pub(crate) fn fetch_guild_member_profile(
        &self,
        guild: u64,
        user_id: u64,
        force_refresh: bool,
    ) -> Result<(GuildMemberProfile, bool, i64), &'static str> {
        if guild == 0 || user_id == 0 {
            return Err("member_lookup_invalid");
        }
        let key = (guild, user_id);
        let now = Instant::now();
        if !force_refresh
            && let Ok(mut cache) = self.member_cache.lock()
            && let Some((expires_at, fetched_epoch, profile)) = cache.get(&key).cloned()
        {
            if expires_at > now {
                return Ok((profile, true, fetched_epoch));
            }
            cache.remove(&key);
        }
        if self.blocked_until().is_some() {
            return Err("member_lookup_rate_limited");
        }
        let clean_opt = |v: &Value| {
            v.as_str()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
        };
        let profile = match self.http.send_member_get(
            &format!("/guilds/{guild}/members/{user_id}"),
            self.scope_retry_backoff,
        ) {
            MemberGetOutcome::Ok(val) => {
                if val["user"]["id"].as_str() != Some(user_id.to_string().as_str()) {
                    return Err("member_lookup_invalid");
                }
                GuildMemberProfile {
                    user_id,
                    username: clean_opt(&val["user"]["username"]),
                    global_name: clean_opt(&val["user"]["global_name"]),
                    server_nick: clean_opt(&val["nick"]),
                    is_bot: val["user"]["bot"] == true,
                    in_guild: true,
                }
            }
            MemberGetOutcome::NotFound => GuildMemberProfile {
                user_id,
                username: None,
                global_name: None,
                server_nick: None,
                is_bot: false,
                in_guild: false,
            },
            MemberGetOutcome::Denied => return Err("member_lookup_denied"),
            MemberGetOutcome::RateLimited(body) => {
                let until = crate::discord_projection::retry_ms_from_response(&body)
                    .and_then(|delay| now.checked_add(Duration::from_millis(delay)))
                    .unwrap_or(now + Duration::from_secs(120));
                self.hold_until(until);
                return Err("member_lookup_rate_limited");
            }
            MemberGetOutcome::Transient => return Err("member_lookup_transient"),
        };
        let fetched_epoch = crate::live_trace::now_epoch_secs();
        if let Ok(mut cache) = self.member_cache.lock() {
            cache.retain(|_, (exp, _, _)| *exp > now);
            if cache.len() >= MAX_MEMBER_PROFILE_CACHE_ENTRIES
                && let Some(oldest) = cache
                    .iter()
                    .min_by_key(|(_, (exp, _, _))| *exp)
                    .map(|(k, _)| *k)
            {
                cache.remove(&oldest);
            }
            cache.insert(
                key,
                (
                    now + MEMBER_PROFILE_CACHE_TTL,
                    fetched_epoch,
                    profile.clone(),
                ),
            );
        }
        Ok((profile, false, fetched_epoch))
    }

    /// Verify via Discord REST that a configured `trusted_delegates` user is
    /// a non-bot member of `guild`.
    pub(crate) fn verify_human_guild_member(
        &self,
        guild: u64,
        user_id: u64,
    ) -> Result<(), &'static str> {
        if guild == 0 || user_id == 0 {
            return Err("delegate_member_invalid");
        }
        if self.blocked_until().is_some() {
            return Err("delegate_check_rate_limited");
        }
        match self.http.send_scope_get(
            &format!("/guilds/{guild}/members/{user_id}"),
            self.scope_retry_backoff,
        ) {
            ScopeGetOutcome::Ok(val) => {
                if val["user"]["id"].as_str() != Some(user_id.to_string().as_str()) {
                    return Err("delegate_member_invalid");
                }
                if val["user"]["bot"] == true {
                    return Err("delegate_is_bot");
                }
                Ok(())
            }
            ScopeGetOutcome::Denied => Err("delegate_not_in_guild"),
            ScopeGetOutcome::RateLimited(_) => Err("delegate_check_rate_limited"),
            ScopeGetOutcome::Transient => Err("delegate_check_transient"),
        }
    }

    /// Read-only permission check with a bounded safe TTL cache and single
    /// transient retry on read-only scope GETs. Any denial or audit mismatch
    /// clears cached entries for `(guild, channel)` and fails closed.
    pub fn check_gateway_scope(&self, guild: u64, channel: u64, owner: u64, bot: u64) -> bool {
        self.check_gateway_scope_with_guild_owner(guild, channel, owner, owner, bot)
    }

    pub fn check_gateway_scope_with_guild_owner(
        &self,
        guild: u64,
        channel: u64,
        owner: u64,
        guild_owner: u64,
        bot: u64,
    ) -> bool {
        self.check_gateway_scope_with_policy(
            guild,
            channel,
            owner,
            bot,
            crate::gateway::audience::AudiencePolicy::strict(guild_owner),
        )
        .is_ok()
    }

    pub(crate) fn check_gateway_scope_with_policy(
        &self,
        guild: u64,
        channel: u64,
        owner: u64,
        bot: u64,
        policy: crate::gateway::audience::AudiencePolicy<'_>,
    ) -> Result<(), ScopeCheckFailure> {
        if [guild, channel, owner, policy.guild_owner, bot].contains(&0) {
            return Err(ScopeCheckFailure::InvalidInput);
        }
        let key = ScopeCacheKey {
            guild,
            channel,
            owner,
            guild_owner: policy.guild_owner,
            bot,
            allowed_bots: Vec::new(),
            trusted_admin_bots: policy.trusted_admin_bots.iter().copied().collect(),
            allowed_delegates: policy.allowed_delegates.iter().copied().collect(),
        };
        if self.scope_cache_hit(&key) {
            return Ok(());
        }
        match self.gateway_scope_checked(guild, channel, bot) {
            Ok([server, member, room]) => {
                match crate::gateway::audience::channel_with_policy_diagnosed(
                    guild, channel, owner, bot, policy, &server, &member, &room,
                ) {
                    Ok(_) => {
                        self.scope_cache_store(key);
                        Ok(())
                    }
                    Err(reason) => {
                        self.invalidate_scope_channel(guild, channel);
                        Err(ScopeCheckFailure::Audience(reason))
                    }
                }
            }
            Err(err) => {
                self.invalidate_scope_channel(guild, channel);
                Err(ScopeCheckFailure::Fetch(err))
            }
        }
    }

    /// Read-only fail-closed check for a multi-bot private collaboration channel.
    /// Requires `owner` and every bot in `allowed_bots` (>= 2, containing `self_bot`)
    /// to match fresh guild/member/channel responses with zero extra grants.
    pub fn check_collab_scope(
        &self,
        guild: u64,
        channel: u64,
        owner: u64,
        self_bot: u64,
        allowed_bots: &std::collections::BTreeSet<u64>,
    ) -> bool {
        self.check_collab_scope_with_guild_owner(
            guild,
            channel,
            owner,
            owner,
            self_bot,
            allowed_bots,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn check_collab_scope_with_guild_owner(
        &self,
        guild: u64,
        channel: u64,
        owner: u64,
        guild_owner: u64,
        self_bot: u64,
        allowed_bots: &std::collections::BTreeSet<u64>,
    ) -> bool {
        self.check_collab_scope_with_policy(
            guild,
            channel,
            owner,
            self_bot,
            allowed_bots,
            crate::gateway::audience::AudiencePolicy::strict(guild_owner),
        )
        .is_ok()
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn check_collab_scope_with_policy(
        &self,
        guild: u64,
        channel: u64,
        owner: u64,
        self_bot: u64,
        allowed_bots: &std::collections::BTreeSet<u64>,
        policy: crate::gateway::audience::AudiencePolicy<'_>,
    ) -> Result<(), ScopeCheckFailure> {
        if [guild, channel, owner, policy.guild_owner, self_bot].contains(&0)
            || allowed_bots.len() < 2
            || !allowed_bots.contains(&self_bot)
        {
            return Err(ScopeCheckFailure::InvalidInput);
        }
        let key = ScopeCacheKey {
            guild,
            channel,
            owner,
            guild_owner: policy.guild_owner,
            bot: self_bot,
            allowed_bots: allowed_bots.iter().copied().collect(),
            trusted_admin_bots: policy.trusted_admin_bots.iter().copied().collect(),
            allowed_delegates: Vec::new(),
        };
        if self.scope_cache_hit(&key) {
            return Ok(());
        }
        match self.gateway_scope_checked(guild, channel, self_bot) {
            Ok([server, member, room]) => {
                match crate::gateway::audience::private_collab_channel_with_policy_diagnosed(
                    guild,
                    channel,
                    owner,
                    self_bot,
                    allowed_bots,
                    policy,
                    &server,
                    &member,
                    &room,
                ) {
                    Ok(_) => {
                        self.scope_cache_store(key);
                        Ok(())
                    }
                    Err(reason) => {
                        self.invalidate_scope_channel(guild, channel);
                        Err(ScopeCheckFailure::Audience(reason))
                    }
                }
            }
            Err(err) => {
                self.invalidate_scope_channel(guild, channel);
                Err(ScopeCheckFailure::Fetch(err))
            }
        }
    }

    /// The enclosing supervisor also supplies the shared bot cooldown from
    /// other REST routes. Never sleep in a worker read or shorten a hold.
    pub fn hold_until(&self, until: Instant) {
        if let Ok(mut gate) = self.cooldown.lock() {
            *gate = Some(gate.map_or(until, |prev| prev.max(until)));
        }
    }

    pub fn blocked_until(&self) -> Option<Instant> {
        self.cooldown
            .lock()
            .ok()
            .and_then(|gate| *gate)
            .filter(|end| *end > Instant::now())
    }

    /// An optional display must not abort a turn or wait behind a hold.
    /// Only a mandatory read may wait briefly and retry one explicit 429.
    /// Never retry an ambiguous transport failure or a write.
    pub(crate) fn incoming(
        &self,
        channel: u64,
        id: u64,
        deadline: Instant,
        optional: bool,
    ) -> Option<Value> {
        if channel == 0 || id <= channel {
            return None;
        }
        let path = format!("/channels/{channel}/messages/{id}");
        for attempt in 0..=1 {
            if let Some(until) = self.blocked_until() {
                let delay = until.saturating_duration_since(Instant::now());
                if optional
                    || delay > Duration::from_secs(5)
                    || deadline.saturating_duration_since(until) <= Duration::from_secs(3)
                {
                    return None;
                }
                std::thread::sleep(delay);
            }
            if deadline.saturating_duration_since(Instant::now()) <= Duration::from_secs(3) {
                return None;
            }
            let response = self.guarded(|| self.http.send("GET", &path, vec![]));
            if !optional
                && attempt == 0
                && response["status"] == 429
                && crate::discord_projection::retry_ms_from_response(&response)
                    .is_some_and(|n| (1..=5000).contains(&n))
            {
                continue;
            }
            let message = success(&response)?;
            return (message["channel_id"].as_str() == Some(channel.to_string().as_str())
                && message["id"].as_str() == Some(id.to_string().as_str()))
            .then_some(message);
        }
        None
    }

    /// One read-only probe against an independently supplied owner message.
    /// Does not create a lease, poll history, return content or authorize work.
    pub fn check_input(
        &self,
        guild: NonZeroU64,
        channel: NonZeroU64,
        owner: NonZeroU64,
        original: NonZeroU64,
        expected: &str,
    ) -> bool {
        let ids = [guild, channel, owner, original, self.bot];
        if ids.iter().enumerate().any(|(i, n)| ids[..i].contains(n)) {
            return false;
        }
        let Some(raw) = self.incoming(
            channel.get(),
            original.get(),
            Instant::now() + Duration::from_secs(4),
            true,
        ) else {
            return false;
        };
        crate::private_root::shadow::owner_text(
            raw,
            &guild.to_string(),
            &channel.to_string(),
            &owner.to_string(),
            &original.to_string(),
        )
        .as_deref()
            == Some(expected)
    }

    /// Single attempt for a reserved final outbox operation. Rebuild the
    /// full request independently, including mentions and replay protection.
    pub(crate) fn final_reply(&self, channel: u64, id: u64, request: &Value) -> Option<Vec<u8>> {
        self.final_reply_with_options(channel, id, 0, &[], request)
    }

    /// Single attempt for a reserved final reply with explicit Discord `flags`
    /// and optional native text attachments (`multipart/form-data`).
    pub(crate) fn final_reply_with_options(
        &self,
        channel: u64,
        id: u64,
        flags: u64,
        attachments: &[CodeAttachment],
        request: &Value,
    ) -> Option<Vec<u8>> {
        self.final_reply_with_ping(channel, id, flags, false, attachments, request)
    }

    /// Single attempt for a reserved final reply with explicit Discord `flags`,
    /// optional `replied_user` mention ping, and optional text attachments.
    pub(crate) fn final_reply_with_ping(
        &self,
        channel: u64,
        id: u64,
        flags: u64,
        notify_replied_user: bool,
        attachments: &[CodeAttachment],
        request: &Value,
    ) -> Option<Vec<u8>> {
        let answer = request["body"]["content"].as_str()?;
        if channel == 0
            || id <= channel
            || answer.trim().is_empty()
            || answer.encode_utf16().count() > 2000
            || answer.contains('\0')
            || answer.trim() == "NO_REPLY"
        {
            return None;
        }
        let mut expected = crate::discord_projection::post_with_options(
            channel,
            id,
            answer,
            flags,
            notify_replied_user,
        );
        expected["body"]["nonce"] = json!(format!("bb:r:{id}"));
        expected["body"]["enforce_nonce"] = json!(true);
        if *request != expected {
            return None;
        }
        self.send_json_or_multipart(&expected, attachments)
    }

    /// Single attempt for a reserved final reply with explicit Discord `flags`,
    /// deduplicated `allowed_mentions.users` (capped at 10, `parse: []`), optional
    /// `replied_user` ping, and optional text attachments.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn final_reply_with_mentions(
        &self,
        channel: u64,
        id: u64,
        flags: u64,
        mention_users: &[u64],
        notify_replied_user: bool,
        attachments: &[CodeAttachment],
        request: &Value,
    ) -> Option<Vec<u8>> {
        let answer = request["body"]["content"].as_str()?;
        if channel == 0
            || id <= channel
            || answer.trim().is_empty()
            || answer.encode_utf16().count() > 2000
            || answer.contains('\0')
            || answer.trim() == "NO_REPLY"
        {
            return None;
        }
        let mut expected = crate::discord_projection::post_reply_with_mentions(
            channel,
            id,
            answer,
            flags,
            mention_users,
            notify_replied_user,
        );
        expected["body"]["nonce"] = json!(format!("bb:r:{id}"));
        expected["body"]["enforce_nonce"] = json!(true);
        if *request != expected {
            return None;
        }
        self.send_json_or_multipart(&expected, attachments)
    }

    /// Single attempt for a follow-up segment (`part_index >= 1`) with explicit
    /// silent flag (`4096`).
    #[cfg(test)]
    pub(crate) fn final_followup_with_flags(
        &self,
        channel: u64,
        id: u64,
        part_index: usize,
        quiet: bool,
        request: &Value,
    ) -> Option<Vec<u8>> {
        let flags = if quiet {
            crate::discord_projection::FLAG_SUPPRESS_NOTIFICATIONS
        } else {
            0
        };
        self.final_followup_flags(channel, id, part_index, flags, request)
    }

    /// Single attempt for a follow-up segment (`part_index >= 1`) with arbitrary
    /// explicit Discord message `flags` (e.g. `4`, `4096`, `4100`).
    pub(crate) fn final_followup_flags(
        &self,
        channel: u64,
        id: u64,
        part_index: usize,
        flags: u64,
        request: &Value,
    ) -> Option<Vec<u8>> {
        let answer = request["body"]["content"].as_str()?;
        if channel == 0
            || id <= channel
            || part_index == 0
            || answer.trim().is_empty()
            || answer.encode_utf16().count() > 2000
            || answer.contains('\0')
            || answer.trim() == "NO_REPLY"
        {
            return None;
        }
        let mut expected =
            crate::discord_projection::post_followup_with_flags(channel, answer, flags);
        expected["body"]["nonce"] =
            json!(crate::discord_projection::followup_nonce(id, part_index));
        expected["body"]["enforce_nonce"] = json!(true);
        if *request != expected {
            return None;
        }
        self.send_json_or_multipart(&expected, &[])
    }

    /// Single attempt for a standalone home-channel segment with explicit
    /// Discord `flags` and optional native text attachments.
    pub(crate) fn final_home_segment_with_options(
        &self,
        channel: u64,
        original: u64,
        part_index: usize,
        flags: u64,
        attachments: &[CodeAttachment],
        request: &Value,
    ) -> Option<Vec<u8>> {
        let answer = request["body"]["content"].as_str()?;
        if channel == 0
            || original == 0
            || answer.trim().is_empty()
            || answer.encode_utf16().count() > 2000
            || answer.contains('\0')
            || answer.trim() == "NO_REPLY"
        {
            return None;
        }
        let mut expected =
            crate::discord_projection::post_followup_with_flags(channel, answer, flags);
        expected["body"]["nonce"] = json!(crate::discord_projection::home_segment_nonce(
            original, part_index
        ));
        expected["body"]["enforce_nonce"] = json!(true);
        if *request != expected {
            return None;
        }
        self.send_json_or_multipart(&expected, attachments)
    }

    fn send_json_or_multipart(
        &self,
        expected: &Value,
        attachments: &[CodeAttachment],
    ) -> Option<Vec<u8>> {
        let path = expected["path"].as_str()?;
        let reply = if attachments.is_empty() {
            let bytes = serde_json::to_vec(&expected["body"]).ok()?;
            self.guarded(|| self.http.send_post(path, bytes))
        } else {
            let mut body = expected["body"].clone();
            let meta: Vec<Value> = attachments
                .iter()
                .enumerate()
                .map(|(i, att)| json!({"id": i, "filename": att.filename}))
                .collect();
            body["attachments"] = Value::Array(meta);
            let payload_bytes = serde_json::to_vec(&body).ok()?;
            self.guarded(|| self.http.send_multipart(path, &payload_bytes, attachments))
        };
        // Preserve the exact bytes for the outbox's duplicate-key and
        // original/author/text checks. No parse-and-reserialize step.
        if reply["status"] != 200 {
            if let Some(ch_id) = parse_channel_id_from_path(path)
                && let Ok(mut errs) = self.last_post_errors.lock()
            {
                if errs.len() >= MAX_LAST_POST_ERRORS
                    && !errs.contains_key(&ch_id)
                    && let Some(oldest) = errs.keys().next().copied()
                {
                    errs.remove(&oldest);
                }
                errs.insert(ch_id, extract_http_error(&reply));
            }
            return None;
        }
        if let Some(ch_id) = parse_channel_id_from_path(path)
            && let Ok(mut errs) = self.last_post_errors.lock()
        {
            errs.remove(&ch_id);
        }
        Some(reply["body"].as_str()?.as_bytes().to_vec())
    }

    fn guarded_thread_patch(
        &self,
        bucket: ThreadPatchBucket,
        thread: NonZeroU64,
        request: impl FnOnce() -> Option<Value>,
    ) -> Value {
        if self.blocked_until().is_some() {
            return Value::Null;
        }
        let now = Instant::now();
        if let Ok(mut map) = self.thread_patch_cooldowns.lock() {
            map.retain(|_, until| *until > now);
            if map.get(&(bucket, thread)).is_some_and(|u| *u > now) {
                return json!({"status": 429, "local_cooldown": true});
            }
        }
        let result = request().unwrap_or(Value::Null);
        if result["status"] == 429 {
            let delay = crate::discord_projection::retry_ms_from_response(&result);
            let at = Instant::now();
            let until = delay
                .and_then(|ms| at.checked_add(Duration::from_millis(ms)))
                .unwrap_or(at + Duration::from_secs(120));
            if is_global_rate_limit(&result) {
                self.hold_until(until);
            } else if let Ok(mut map) = self.thread_patch_cooldowns.lock() {
                map.retain(|_, exp| *exp > at);
                map.insert((bucket, thread), until);
            }
        } else if result["status"].as_u64() == Some(401) {
            self.invalidate_all_scopes();
        }
        result
    }

    fn guarded(&self, request: impl FnOnce() -> Option<Value>) -> Value {
        if self.blocked_until().is_some() {
            return Value::Null;
        }
        let result = request().unwrap_or(Value::Null);
        if result["status"] == 429 {
            if is_global_rate_limit(&result) {
                let delay = crate::discord_projection::retry_ms_from_response(&result);
                let now = Instant::now();
                let until = delay
                    .and_then(|ms| now.checked_add(Duration::from_millis(ms)))
                    .unwrap_or(now + Duration::from_secs(120));
                self.hold_until(until);
            }
        } else if matches!(result["status"].as_u64(), Some(401 | 403)) {
            self.invalidate_all_scopes();
        }
        result
    }
}

fn contains_bytes(haystack: &[u8], needle: &[u8]) -> bool {
    !needle.is_empty() && haystack.windows(needle.len()).any(|w| w == needle)
}

fn build_multipart_body(
    payload_json: &[u8],
    files: &[CodeAttachment],
) -> Option<(String, Vec<u8>)> {
    if files.is_empty() {
        return None;
    }
    for file in files {
        let name = file.filename.as_str();
        if name.is_empty()
            || name.len() > 128
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
            || file.content_type.contains(['\r', '\n'])
        {
            return None;
        }
    }
    let mut suffix = 0u32;
    let boundary = loop {
        let cand = if suffix == 0 {
            "----BatonBirdBoundary7MA4YWxkTrZu0gW".to_owned()
        } else {
            format!("----BatonBirdBoundary7MA4YWxkTrZu0gW{suffix}")
        };
        let b = cand.as_bytes();
        if !contains_bytes(payload_json, b) && files.iter().all(|f| !contains_bytes(&f.bytes, b)) {
            break cand;
        }
        suffix = suffix.checked_add(1)?;
    };
    let mut body = Vec::with_capacity(
        payload_json.len() + files.iter().map(|f| f.bytes.len() + 160).sum::<usize>() + 160,
    );
    body.extend_from_slice(
        format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"payload_json\"\r\nContent-Type: application/json\r\n\r\n"
        )
        .as_bytes(),
    );
    body.extend_from_slice(payload_json);
    body.extend_from_slice(b"\r\n");
    for (i, file) in files.iter().enumerate() {
        body.extend_from_slice(
            format!(
                "--{boundary}\r\nContent-Disposition: form-data; name=\"files[{i}]\"; filename=\"{}\"\r\nContent-Type: {}\r\n\r\n",
                file.filename, file.content_type
            )
            .as_bytes(),
        );
        body.extend_from_slice(&file.bytes);
        body.extend_from_slice(b"\r\n");
    }
    body.extend_from_slice(format!("--{boundary}--\r\n").as_bytes());
    Some((boundary, body))
}

fn valid_interaction_params(interaction_id: &str, token: &str) -> bool {
    !interaction_id.is_empty()
        && interaction_id.len() <= 32
        && interaction_id.bytes().all(|b| b.is_ascii_digit())
        && !token.is_empty()
        && token.len() <= 512
        && token
            .bytes()
            .all(|b| b.is_ascii_graphic() && !matches!(b, b'/' | b'?' | b'#'))
}

fn success(response: &Value) -> Option<Value> {
    if response["status"] != 200 {
        return None;
    }
    crate::turn_stream::decode_json(response["body"].as_str()?.as_bytes()).ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        io::Read,
        sync::{Arc, Mutex},
    };
    use ureq::{
        Body, SendBody,
        http::Response,
        middleware::{Middleware, MiddlewareNext},
    };

    struct Route {
        requests: Arc<Mutex<Vec<String>>>,
        reject_once: bool,
    }
    impl Middleware for Route {
        fn handle(
            &self,
            request: Request<SendBody>,
            _: MiddlewareNext,
        ) -> Result<Response<Body>, ureq::Error> {
            let mut requests = self.requests.lock().unwrap();
            let path = request.uri().path().to_owned();
            requests.push(format!("{} {}", request.method(), path));
            if self.reject_once && requests.len() == 1 {
                return Ok(Response::builder()
                    .status(429)
                    .body(Body::builder().data(br#"{"retry_after":0.01}"#.to_vec()))?);
            }
            let data = match (request.method().as_str(), path.as_str()) {
                ("GET", "/api/v10/channels/22/messages/42") => json!({"id":"42","channel_id":"22"}),
                ("GET", "/api/v10/channels/22/messages/43") => json!({"id":"42","channel_id":"22"}),
                ("POST", "/api/v10/channels/22/messages") => json!({"id":"77"}),
                _ => panic!("unexpected target"),
            };
            Ok(Response::builder()
                .status(200)
                .body(Body::builder().data(data.to_string().into_bytes()))?)
        }
    }
    fn receiver(log: &Arc<Mutex<Vec<String>>>, reject_once: bool) -> DiscordPreview {
        DiscordPreview {
            http: PreviewHttp::fixture(Route {
                requests: log.clone(),
                reject_once,
            }),
            bot: NonZeroU64::new(11).unwrap(),
            cooldown: Mutex::new(None),
            thread_patch_cooldowns: Mutex::new(BTreeMap::new()),
            scope_cache: Mutex::new(BTreeMap::new()),
            member_cache: Mutex::new(BTreeMap::new()),
            last_post_errors: Mutex::new(BTreeMap::new()),
            scope_cache_ttl: DEFAULT_SCOPE_CACHE_TTL,
            scope_retry_backoff: DEFAULT_SCOPE_RETRY_BACKOFF,
            review: |_| false,
        }
    }

    #[test]
    fn mandatory_read_only_retries_a_short_explicit_limit_and_checks_the_anchor() {
        let log = Arc::default();
        let api = receiver(&log, true);
        let end = Instant::now() + Duration::from_secs(7);
        assert!(api.incoming(22, 42, end, false).is_some());
        assert_eq!(log.lock().unwrap().len(), 2);
        assert!(api.incoming(22, 43, end, false).is_none());
        api.hold_until(end);
        assert!(api.incoming(22, 42, end, false).is_none());
        assert_eq!(log.lock().unwrap().len(), 3);
    }

    #[test]
    fn optional_read_never_retries_or_outlives_its_budget() {
        let log = Arc::default();
        let api = receiver(&log, true);
        assert!(api.incoming(22, 42, Instant::now(), true).is_none());
        assert!(
            api.incoming(22, 42, Instant::now() + Duration::from_secs(10), true)
                .is_none()
        );
        assert_eq!(log.lock().unwrap().len(), 1);
    }

    #[test]
    fn final_target_mentions_and_nonce_are_checked_before_any_attempt() {
        let log = Arc::default();
        let mut request = crate::discord_projection::post(22, 42, "Ready", false);
        request["body"]["enforce_nonce"] = json!(true);
        request["body"]["nonce"] = json!("bb:r:42");
        for under_limit in [true, false] {
            let api = receiver(&log, under_limit);
            for (path, value) in [
                ("/path", json!("/channels/99/messages")),
                ("/body/nonce", json!("bb:p:42")),
                ("/body/enforce_nonce", json!(false)),
                ("/body/message_reference/message_id", json!("41")),
                ("/body/allowed_mentions/parse", json!(["everyone"])),
                ("/body/content", json!("NO_REPLY")),
            ] {
                let mut bad = request.clone();
                *bad.pointer_mut(path).unwrap() = value;
                assert!(api.final_reply(22, 42, &bad).is_none());
            }
            assert!(log.lock().unwrap().is_empty());
            assert_eq!(api.final_reply(22, 42, &request).is_none(), under_limit);
            assert_eq!(log.lock().unwrap().len(), 1);
            log.lock().unwrap().clear();
        }
    }

    struct RichRoute(Arc<Mutex<Vec<String>>>);
    impl Middleware for RichRoute {
        fn handle(
            &self,
            request: Request<SendBody>,
            _: MiddlewareNext,
        ) -> Result<Response<Body>, ureq::Error> {
            let method = request.method().to_string();
            let path = request.uri().path().to_string();
            self.0.lock().unwrap().push(format!("{method} {path}"));
            match (method.as_str(), path.as_str()) {
                ("POST", "/api/v10/channels/22/typing") => Ok(Response::builder()
                    .status(204)
                    .body(Body::builder().data(vec![]))?),
                ("DELETE", "/api/v10/channels/22/messages/102") => Ok(Response::builder()
                    .status(204)
                    .body(Body::builder().data(vec![]))?),
                ("POST", "/api/v10/channels/22/messages") => Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(br#"{"id":"102"}"#.to_vec()))?),
                ("PATCH", "/api/v10/channels/22/messages/102") => Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(br#"{"id":"102"}"#.to_vec()))?),
                ("GET", "/api/v10/channels/22/messages/42") => Ok(Response::builder().status(200).body(
                    Body::builder().data(
                        json!({
                            "id":"42","channel_id":"22","guild_id":"8","type":19,"content":"hi",
                            "author":{"id":"9"},"edited_timestamp":null,"tts":false,
                            "mention_everyone":false,"attachments":[{"id":"77","filename":"a.png"}],
                            "message_reference":{"channel_id":"22","message_id":"41"}
                        })
                        .to_string()
                        .into_bytes(),
                    ),
                )?),
                ("GET", "/api/v10/channels/22/messages") => Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(br#"[{"id":"88"}]"#.to_vec()))?),
                _ => panic!("unexpected {method} {path}"),
            }
        }
    }

    #[test]
    fn typing_progress_rich_fetch_and_followup_work_offline() {
        let log = Arc::default();
        let api = DiscordPreview {
            http: PreviewHttp::fixture(RichRoute(Arc::clone(&log))),
            bot: NonZeroU64::new(11).unwrap(),
            cooldown: Mutex::new(None),
            thread_patch_cooldowns: Mutex::new(BTreeMap::new()),
            scope_cache: Mutex::new(BTreeMap::new()),
            member_cache: Mutex::new(BTreeMap::new()),
            last_post_errors: Mutex::new(BTreeMap::new()),
            scope_cache_ttl: DEFAULT_SCOPE_CACHE_TTL,
            scope_retry_backoff: DEFAULT_SCOPE_RETRY_BACKOFF,
            review: |_| false,
        };
        let n = NonZeroU64::new;
        let (guild, ch, owner, orig) =
            (n(8).unwrap(), n(22).unwrap(), n(9).unwrap(), n(42).unwrap());
        assert!(api.trigger_typing(ch));
        assert!(api.check_rich_input(guild, ch, owner, orig, "hi"));
        assert!(!api.check_rich_input(guild, ch, owner, orig, "other"));
        assert_eq!(api.channel_head_id(ch), Some(88));
        let mut f = crate::discord_projection::post_followup(22, "part 2");
        assert!(
            api.final_followup_with_flags(22, 42, 0, false, &f)
                .is_none()
        );
        f["body"]["nonce"] = json!("bb:2a:1");
        f["body"]["enforce_nonce"] = json!(true);
        assert!(
            api.final_followup_with_flags(22, 42, 1, false, &f)
                .is_some()
        );
    }

    #[test]
    fn trace_post_and_patch_enforce_limits_and_silent_flags() {
        let log = Arc::default();
        let api = DiscordPreview {
            http: PreviewHttp::fixture(RichRoute(Arc::clone(&log))),
            bot: NonZeroU64::new(11).unwrap(),
            cooldown: Mutex::new(None),
            thread_patch_cooldowns: Mutex::new(BTreeMap::new()),
            scope_cache: Mutex::new(BTreeMap::new()),
            member_cache: Mutex::new(BTreeMap::new()),
            last_post_errors: Mutex::new(BTreeMap::new()),
            scope_cache_ttl: DEFAULT_SCOPE_CACHE_TTL,
            scope_retry_backoff: DEFAULT_SCOPE_RETRY_BACKOFF,
            review: |_| false,
        };
        let n = NonZeroU64::new;
        let (ch, orig) = (n(22).unwrap(), n(42).unwrap());
        assert!(api.trace_post(ch, orig, "").is_none());
        assert!(api.trace_post(ch, orig, &"x".repeat(1951)).is_none());
        let card = api.trace_post(ch, orig, "🔄 执行中 · 已耗时 5s").unwrap();
        assert_eq!(card.get(), 102);
        assert!(!api.trace_patch(ch, orig, orig, "bad"));
        assert!(!api.trace_patch(ch, orig, card, &"x".repeat(1951)));
        assert!(api.trace_patch(
            ch,
            orig,
            card,
            "✅ 已完成 · 12-25 13:00:00 → 13:00:05（5s）"
        ));
        let embed = json!({"title":"⚙️ 执行中","color":0x3498DB,"description":"▸ 准备中…"});
        let ecard = api
            .trace_post_embed_with_components(ch, orig, "", &embed, None)
            .unwrap();
        assert_eq!(ecard.get(), 102);
        assert!(api.trace_patch_embed(ch, orig, ecard, "-# 来自 主控助理", &embed));

        struct CapturePatch(Arc<Mutex<Vec<Value>>>);
        impl Middleware for CapturePatch {
            fn handle(
                &self,
                req: Request<SendBody>,
                _: MiddlewareNext,
            ) -> Result<Response<Body>, ureq::Error> {
                use std::io::Read;
                let method = req.method().to_string();
                let mut buf = Vec::new();
                let _ = req.into_body().into_reader().read_to_end(&mut buf);
                if method == "PATCH" {
                    let v: Value = serde_json::from_slice(&buf).unwrap();
                    self.0.lock().unwrap().push(v);
                }
                Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(br#"{"id":"102","channel_id":"22"}"#.to_vec()))?)
            }
        }
        let captured = Arc::new(Mutex::new(Vec::new()));
        let cap_api = DiscordPreview {
            http: PreviewHttp::fixture(CapturePatch(Arc::clone(&captured))),
            bot: NonZeroU64::new(11).unwrap(),
            cooldown: Mutex::new(None),
            thread_patch_cooldowns: Mutex::new(BTreeMap::new()),
            scope_cache: Mutex::new(BTreeMap::new()),
            member_cache: Mutex::new(BTreeMap::new()),
            last_post_errors: Mutex::new(BTreeMap::new()),
            scope_cache_ttl: DEFAULT_SCOPE_CACHE_TTL,
            scope_retry_backoff: DEFAULT_SCOPE_RETRY_BACKOFF,
            review: |_| false,
        };
        assert!(cap_api.trace_patch_with_components(
            ch,
            orig,
            ecard,
            "-# ✅ 已完成 · 耗时 5s",
            Some(&json!([]))
        ));
        {
            let patches = captured.lock().unwrap();
            let last_patch = patches.last().expect("collapse patch recorded");
            assert_eq!(last_patch["embeds"], json!([]));
            assert_eq!(last_patch["components"], json!([]));
        }

        let unanchored_id = cap_api
            .trace_post_standalone_embed_unanchored(ch, "", &embed)
            .unwrap();
        assert_eq!(unanchored_id.get(), 102);
        assert!(cap_api.trace_patch_embed_by_id(ch, unanchored_id, "-# 更新", &embed));
        assert!(cap_api.trace_collapse_by_id(ch, unanchored_id, "-# ✅ 已完成"));
        let patches = captured.lock().unwrap();
        let last = patches.last().unwrap();
        assert_eq!(last["embeds"], json!([]));
        assert_eq!(last["components"], json!([]));
    }

    #[test]
    fn add_reaction_and_send_standalone_segment_work_offline() {
        struct ReactionRoute(Arc<Mutex<Vec<(String, String, String)>>>);
        impl Middleware for ReactionRoute {
            fn handle(
                &self,
                request: Request<SendBody>,
                _: MiddlewareNext,
            ) -> Result<Response<Body>, ureq::Error> {
                let method = request.method().to_string();
                let path = request.uri().path().to_string();
                let ct = request
                    .headers()
                    .get("content-type")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("")
                    .to_owned();
                self.0
                    .lock()
                    .unwrap()
                    .push((method.clone(), path.clone(), ct));
                if method == "PUT" {
                    return Ok(Response::builder()
                        .status(204)
                        .body(Body::builder().data(Vec::<u8>::new()))?);
                }
                let body = json!({"id": "205", "channel_id": "22"}).to_string();
                Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(body.into_bytes()))?)
            }
        }
        let log = Arc::default();
        let api = DiscordPreview {
            http: PreviewHttp::fixture(ReactionRoute(Arc::clone(&log))),
            bot: NonZeroU64::new(11).unwrap(),
            cooldown: Mutex::new(None),
            thread_patch_cooldowns: Mutex::new(BTreeMap::new()),
            scope_cache: Mutex::new(BTreeMap::new()),
            member_cache: Mutex::new(BTreeMap::new()),
            last_post_errors: Mutex::new(BTreeMap::new()),
            scope_cache_ttl: DEFAULT_SCOPE_CACHE_TTL,
            scope_retry_backoff: DEFAULT_SCOPE_RETRY_BACKOFF,
            review: |_| false,
        };
        let n = NonZeroU64::new;
        let (ch, orig) = (n(22).unwrap(), n(42).unwrap());
        assert!(api.add_reaction(ch, orig, "✅"));
        assert!(!api.add_reaction(ch, orig, "bad/emoji"));
        assert!(!api.add_reaction(ch, orig, ""));
        let msg_id = api
            .send_standalone_segment(ch, "hello desktop", 4096, Some(77), &[])
            .unwrap();
        assert_eq!(msg_id.get(), 205);
        let file = CodeAttachment {
            filename: "out.json".to_owned(),
            content_type: "application/json; charset=utf-8",
            bytes: b"{}\n".to_vec(),
        };
        let msg_id2 = api
            .send_standalone_segment(ch, "with file", 0, None, &[file])
            .unwrap();
        assert_eq!(msg_id2.get(), 205);
        let calls = log.lock().unwrap().clone();
        assert_eq!(calls[0].0, "PUT");
        assert!(
            calls[0]
                .1
                .ends_with("/channels/22/messages/42/reactions/%E2%9C%85/@me")
        );
        assert!(calls[2].2.starts_with("multipart/form-data; boundary="));
        assert!(api.add_reaction(
            ch,
            orig,
            crate::daemon::persistent_watchdog::STEER_ACK_EMOJI
        ));
        let updated = log.lock().unwrap().clone();
        let steer_call = updated.last().unwrap();
        assert_eq!(steer_call.0, "PUT");
        assert!(
            steer_call
                .1
                .ends_with("/channels/22/messages/42/reactions/%E2%86%AA%EF%B8%8F/@me")
        );
    }

    #[test]
    fn interactive_components_and_callbacks_work_offline() {
        struct CompRoute(Arc<Mutex<Vec<(String, String, Value)>>>);
        impl Middleware for CompRoute {
            fn handle(
                &self,
                request: Request<SendBody>,
                _: MiddlewareNext,
            ) -> Result<Response<Body>, ureq::Error> {
                let method = request.method().to_string();
                let path = request.uri().path().to_string();
                let mut bytes = vec![];
                request.into_body().into_reader().read_to_end(&mut bytes)?;
                let body: Value = if bytes.is_empty() {
                    Value::Null
                } else {
                    serde_json::from_slice(&bytes).unwrap()
                };
                self.0.lock().unwrap().push((method, path.clone(), body));
                if path.ends_with("/callback") {
                    return Ok(Response::builder()
                        .status(204)
                        .body(Body::builder().data(Vec::<u8>::new()))?);
                }
                let ack = json!({"id": "300", "channel_id": "22"}).to_string();
                Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(ack.into_bytes()))?)
            }
        }
        let log = Arc::default();
        let api = DiscordPreview {
            http: PreviewHttp::fixture(CompRoute(Arc::clone(&log))),
            bot: NonZeroU64::new(11).unwrap(),
            cooldown: Mutex::new(None),
            thread_patch_cooldowns: Mutex::new(BTreeMap::new()),
            scope_cache: Mutex::new(BTreeMap::new()),
            member_cache: Mutex::new(BTreeMap::new()),
            last_post_errors: Mutex::new(BTreeMap::new()),
            scope_cache_ttl: DEFAULT_SCOPE_CACHE_TTL,
            scope_retry_backoff: DEFAULT_SCOPE_RETRY_BACKOFF,
            review: |_| false,
        };
        let n = NonZeroU64::new;
        let (ch, orig) = (n(22).unwrap(), n(42).unwrap());
        let comps = json!([{"type": 1, "components": [{"type": 2, "style": 4, "label": "stop", "custom_id": "bb:stop:l:42"}]}]);
        let card = api
            .trace_post_with_components(ch, orig, "running", Some(&comps))
            .unwrap();
        assert_eq!(card.get(), 300);
        assert!(api.trace_patch_with_components(ch, orig, card, "done", Some(&json!([]))));
        let esc = api
            .post_collab_interactive(ch, orig, "<@77> [升级人工]", 0, Some(77), &comps)
            .unwrap();
        assert_eq!(esc.get(), 300);
        assert!(api.respond_interaction_update(
            "999001",
            "tok_abc123",
            Some("updated"),
            &json!([])
        ));
        assert!(api.respond_interaction_ephemeral("999002", "tok_def456", "only owner"));
        assert!(!api.respond_interaction_ephemeral("bad-id", "tok", "no"));
        assert!(!api.respond_interaction_ephemeral("123", "bad/tok", "no"));

        let calls = log.lock().unwrap().clone();
        assert_eq!(calls[0].2["components"], comps);
        assert_eq!(calls[1].2["components"], json!([]));
        assert_eq!(calls[2].2["components"], comps);
        assert_eq!(calls[3].2["type"], 7);
        assert_eq!(calls[4].2["type"], 4);
        assert_eq!(calls[4].2["data"]["flags"], 64);

        let guild = n(55).unwrap();
        let defs = vec![json!({"name":"status","type":1})];
        assert!(api.sync_guild_commands(guild, &defs));
        let many: Vec<Value> = (0..30)
            .map(|i| json!({"name": format!("m{i}"), "value": format!("v{i}")}))
            .collect();
        assert!(api.respond_interaction_autocomplete("999003", "tok_auto", &many));
        assert!(api.respond_interaction_deferred_ephemeral("999004", "tok_def"));
        assert!(api.patch_interaction_original("11", "tok_def", "quota ok"));
        assert!(!api.respond_interaction_autocomplete("bad", "tok", &[]));
        assert!(!api.respond_interaction_deferred_ephemeral("123", "bad/tok"));
        assert!(!api.patch_interaction_original("bad", "tok", "x"));
        assert!(!api.patch_interaction_original("11", "tok", "   "));

        let calls = log.lock().unwrap().clone();
        assert_eq!(calls[5].0, "PUT");
        assert_eq!(calls[5].1, "/api/v10/applications/11/guilds/55/commands");
        assert_eq!(calls[5].2, json!(defs));
        assert_eq!(calls[6].2["type"], 8);
        assert_eq!(calls[6].2["data"]["choices"].as_array().unwrap().len(), 25);
        assert_eq!(calls[7].2["type"], 5);
        assert_eq!(calls[7].2["data"]["flags"], 64);
        assert_eq!(calls[8].0, "PATCH");
        assert_eq!(
            calls[8].1,
            "/api/v10/webhooks/11/tok_def/messages/@original"
        );
        assert_eq!(calls[8].2["content"], "quota ok");

        let btn = json!([{"type":1,"components":[{"type":2,"style":2,"label":"🔄 刷新","custom_id":"bb:quota_refresh"}]}]);
        assert!(
            api.respond_interaction_ephemeral_with_components("999005", "tok_ec", "card", &btn)
        );
        assert!(api.respond_interaction_deferred_update("999006", "tok_du"));
        assert!(api.patch_interaction_original_with_components("11", "tok_du", "fresh", &btn));
        assert!(!api.respond_interaction_deferred_update("bad", "tok"));

        let calls = log.lock().unwrap().clone();
        assert_eq!(calls[9].2["type"], 4);
        assert_eq!(calls[9].2["data"]["flags"], 64);
        assert_eq!(calls[9].2["data"]["components"], btn);
        assert_eq!(calls[10].2["type"], 6);
        assert_eq!(calls[11].0, "PATCH");
        assert_eq!(calls[11].2["components"], btn);

        let embeds = vec![json!({"title":"Status","color":0x2ECC71})];
        assert!(api.respond_interaction_ephemeral_embed("999007", "tok_ee", &embeds, &btn));
        assert!(api.respond_interaction_update_embed("999008", "tok_ue", &embeds, &btn));
        assert!(api.patch_interaction_original_embed("11", "tok_pe", &embeds, &btn));
        assert!(!api.respond_interaction_ephemeral_embed("999009", "tok_ee", &[], &btn));
        assert!(!api.respond_interaction_update_embed("bad", "tok", &embeds, &btn));
        assert!(!api.patch_interaction_original_embed("11", "tok_pe", &[], &btn));

        let calls = log.lock().unwrap().clone();
        assert_eq!(calls[12].2["type"], 4);
        assert_eq!(calls[12].2["data"]["flags"], 64);
        assert_eq!(calls[12].2["data"]["embeds"], json!(embeds));
        assert_eq!(calls[12].2["data"]["components"], btn);
        assert_eq!(calls[13].2["type"], 7);
        assert_eq!(calls[13].2["data"]["embeds"], json!(embeds));
        assert_eq!(calls[13].2["data"]["content"], "");
        assert_eq!(calls[14].0, "PATCH");
        assert_eq!(calls[14].2["embeds"], json!(embeds));
        assert_eq!(calls[14].2["components"], btn);
    }
}

#[cfg(test)]
mod scope_tests {
    use super::*;
    use std::{
        collections::BTreeSet,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
    };
    use ureq::{
        Body, SendBody,
        http::{Request, Response},
        middleware::{Middleware, MiddlewareNext},
    };

    struct ScopeFixture {
        extra_human: bool,
    }

    impl Middleware for ScopeFixture {
        fn handle(
            &self,
            req: Request<SendBody>,
            _: MiddlewareNext,
        ) -> Result<Response<Body>, ureq::Error> {
            let path = req.uri().path();
            let mut overwrites = vec![
                json!({"id":"3","type":0,"deny":"1024","allow":"0"}),
                json!({"id":"2","type":1,"deny":"0","allow":"68608"}),
                json!({"id":"70","type":1,"deny":"0","allow":"68608"}),
                json!({"id":"71","type":1,"deny":"0","allow":"68608"}),
            ];
            if self.extra_human {
                overwrites.push(json!({"id":"99","type":1,"deny":"0","allow":"1024"}));
            }
            let body = match path {
                "/api/v10/users/@me" => json!({"id":"2","bot":true}),
                "/api/v10/guilds/3" => {
                    json!({"id":"3","owner_id":"1","roles":[{"id":"3","permissions":"0"}]})
                }
                "/api/v10/guilds/3/members/2" => {
                    json!({"user":{"id":"2","bot":true},"roles":[],"communication_disabled_until":null})
                }
                "/api/v10/channels/50" => {
                    json!({"id":"50","guild_id":"3","type":0,"permission_overwrites":overwrites})
                }
                _ => panic!("unexpected path {path}"),
            };
            Ok(Response::builder()
                .status(200)
                .body(Body::builder().data(body.to_string().into_bytes()))?)
        }
    }

    #[test]
    fn check_collab_scope_fails_closed_on_extra_overwrite() {
        let allowed = BTreeSet::from([2, 70, 71]);
        let ok_api = DiscordPreview::connect(
            PreviewHttp::fixture(ScopeFixture { extra_human: false }),
            NonZeroU64::new(2).unwrap(),
            |_| false,
        )
        .unwrap();
        assert!(ok_api.check_collab_scope(3, 50, 1, 2, &allowed));

        let bad_api = DiscordPreview::connect(
            PreviewHttp::fixture(ScopeFixture { extra_human: true }),
            NonZeroU64::new(2).unwrap(),
            |_| false,
        )
        .unwrap();
        assert!(!bad_api.check_collab_scope(3, 50, 1, 2, &allowed));
        assert!(!ok_api.check_collab_scope(3, 50, 1, 2, &BTreeSet::from([2])));
    }

    struct DynamicScopeFixture {
        calls: Arc<Mutex<Vec<String>>>,
        channel_mode: Arc<AtomicUsize>,
        channel_hits: Arc<AtomicUsize>,
        delay: Duration,
    }

    impl Middleware for DynamicScopeFixture {
        fn handle(
            &self,
            req: Request<SendBody>,
            _: MiddlewareNext,
        ) -> Result<Response<Body>, ureq::Error> {
            let path = req.uri().path().to_owned();
            self.calls.lock().unwrap().push(path.clone());
            if !self.delay.is_zero() && path.starts_with("/api/v10/channels/") {
                std::thread::sleep(self.delay);
            }
            if path == "/api/v10/channels/50" {
                let hit = self.channel_hits.fetch_add(1, Ordering::AcqRel);
                match self.channel_mode.load(Ordering::Acquire) {
                    1 => {
                        let body = json!({
                            "id":"50","guild_id":"3","type":0,
                            "permission_overwrites":[
                                {"id":"3","type":0,"deny":"1024","allow":"0"},
                                {"id":"2","type":1,"deny":"0","allow":"68608"},
                                {"id":"99","type":1,"deny":"0","allow":"1024"}
                            ]
                        });
                        return Ok(Response::builder()
                            .status(200)
                            .body(Body::builder().data(body.to_string().into_bytes()))?);
                    }
                    2 => {
                        return Ok(Response::builder()
                            .status(403)
                            .body(Body::builder().data(b"{}".to_vec()))?);
                    }
                    3 if hit < 2 => {
                        return Ok(Response::builder()
                            .status(503)
                            .body(Body::builder().data(b"transient".to_vec()))?);
                    }
                    4 => {
                        return Ok(Response::builder()
                            .status(503)
                            .body(Body::builder().data(b"down".to_vec()))?);
                    }
                    _ => {}
                }
            }
            let body = match path.as_str() {
                "/api/v10/users/@me" => json!({"id":"2","bot":true}),
                "/api/v10/guilds/3" => {
                    json!({"id":"3","owner_id":"1","roles":[{"id":"3","permissions":"0"}]})
                }
                "/api/v10/guilds/3/members/2" => {
                    json!({"user":{"id":"2","bot":true},"roles":[],"communication_disabled_until":null})
                }
                "/api/v10/channels/50" => json!({
                    "id":"50","guild_id":"3","type":0,
                    "permission_overwrites":[
                        {"id":"3","type":0,"deny":"1024","allow":"0"},
                        {"id":"2","type":1,"deny":"0","allow":"68608"}
                    ]
                }),
                _ => panic!("unexpected path {path}"),
            };
            Ok(Response::builder()
                .status(200)
                .body(Body::builder().data(body.to_string().into_bytes()))?)
        }
    }

    #[test]
    fn scope_cache_hits_within_ttl_and_refreshes_after_expiry() {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let mode = Arc::new(AtomicUsize::new(0));
        let hits = Arc::new(AtomicUsize::new(0));
        let api = DiscordPreview::connect(
            PreviewHttp::fixture(DynamicScopeFixture {
                calls: Arc::clone(&calls),
                channel_mode: Arc::clone(&mode),
                channel_hits: Arc::clone(&hits),
                delay: Duration::ZERO,
            }),
            NonZeroU64::new(2).unwrap(),
            |_| false,
        )
        .unwrap()
        .with_scope_tuning(Duration::from_millis(60), Duration::ZERO);

        calls.lock().unwrap().clear();
        assert!(api.check_gateway_scope(3, 50, 1, 2));
        assert_eq!(calls.lock().unwrap().len(), 3);
        assert!(api.check_gateway_scope(3, 50, 1, 2));
        assert!(api.check_gateway_scope(3, 50, 1, 2));
        assert_eq!(calls.lock().unwrap().len(), 3);

        std::thread::sleep(Duration::from_millis(80));
        mode.store(1, Ordering::Release);
        assert!(!api.check_gateway_scope(3, 50, 1, 2));
        assert_eq!(calls.lock().unwrap().len(), 6);
    }

    #[test]
    fn scope_check_403_clears_cache_without_retry_and_fails_closed() {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let mode = Arc::new(AtomicUsize::new(0));
        let hits = Arc::new(AtomicUsize::new(0));
        let api = DiscordPreview::connect(
            PreviewHttp::fixture(DynamicScopeFixture {
                calls: Arc::clone(&calls),
                channel_mode: Arc::clone(&mode),
                channel_hits: Arc::clone(&hits),
                delay: Duration::ZERO,
            }),
            NonZeroU64::new(2).unwrap(),
            |_| false,
        )
        .unwrap()
        .with_scope_tuning(Duration::from_secs(60), Duration::ZERO);

        assert!(api.check_gateway_scope(3, 50, 1, 2));
        api.invalidate_all_scopes();
        calls.lock().unwrap().clear();
        hits.store(0, Ordering::Release);
        mode.store(2, Ordering::Release);

        assert!(!api.check_gateway_scope(3, 50, 1, 2));
        assert_eq!(hits.load(Ordering::Acquire), 1);
        assert_eq!(calls.lock().unwrap().len(), 3);
        assert!(!api.check_gateway_scope(3, 50, 1, 2));
        assert_eq!(hits.load(Ordering::Acquire), 2);
    }

    #[test]
    fn scope_check_retries_three_times_on_transient_failure_and_recovers() {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let mode = Arc::new(AtomicUsize::new(3));
        let hits = Arc::new(AtomicUsize::new(0));
        let api = DiscordPreview::connect(
            PreviewHttp::fixture(DynamicScopeFixture {
                calls: Arc::clone(&calls),
                channel_mode: Arc::clone(&mode),
                channel_hits: Arc::clone(&hits),
                delay: Duration::ZERO,
            }),
            NonZeroU64::new(2).unwrap(),
            |_| false,
        )
        .unwrap()
        .with_scope_tuning(Duration::from_secs(60), Duration::from_millis(5));

        // First 2 attempts return 503, 3rd attempt recovers with 200.
        assert!(api.check_gateway_scope(3, 50, 1, 2));
        assert_eq!(hits.load(Ordering::Acquire), 3);
        assert!(api.check_gateway_scope(3, 50, 1, 2));
        assert_eq!(hits.load(Ordering::Acquire), 3);

        let calls2 = Arc::new(Mutex::new(Vec::new()));
        let mode2 = Arc::new(AtomicUsize::new(4));
        let hits2 = Arc::new(AtomicUsize::new(0));
        let api2 = DiscordPreview::connect(
            PreviewHttp::fixture(DynamicScopeFixture {
                calls: calls2,
                channel_mode: mode2,
                channel_hits: Arc::clone(&hits2),
                delay: Duration::ZERO,
            }),
            NonZeroU64::new(2).unwrap(),
            |_| false,
        )
        .unwrap()
        .with_scope_tuning(Duration::from_secs(60), Duration::from_millis(5));

        // Sustained 503 exhausts all 4 attempts (initial + 3 retries).
        assert!(!api2.check_gateway_scope(3, 50, 1, 2));
        assert_eq!(hits2.load(Ordering::Acquire), 4);
    }

    #[test]
    fn fetch_message_resilient_retries_transient_5xx_and_fails_fast_on_4xx_and_anchor_mismatch() {
        struct MsgFixture {
            responses: Mutex<std::collections::VecDeque<(u16, String)>>,
            hits: Arc<AtomicUsize>,
        }
        impl Middleware for MsgFixture {
            fn handle(
                &self,
                _: Request<SendBody>,
                _: MiddlewareNext,
            ) -> Result<Response<Body>, ureq::Error> {
                self.hits.fetch_add(1, Ordering::AcqRel);
                let (status, body) = self
                    .responses
                    .lock()
                    .unwrap()
                    .pop_front()
                    .unwrap_or((503, "{}".to_owned()));
                Ok(Response::builder()
                    .status(status)
                    .body(Body::builder().data(body.into_bytes()))?)
            }
        }
        let make_api = |items: Vec<(u16, String)>, hits: Arc<AtomicUsize>| DiscordPreview {
            http: PreviewHttp::fixture(MsgFixture {
                responses: Mutex::new(items.into()),
                hits,
            }),
            bot: NonZeroU64::new(11).unwrap(),
            cooldown: Mutex::new(None),
            thread_patch_cooldowns: Mutex::new(BTreeMap::new()),
            scope_cache: Mutex::new(BTreeMap::new()),
            member_cache: Mutex::new(BTreeMap::new()),
            last_post_errors: Mutex::new(BTreeMap::new()),
            scope_cache_ttl: DEFAULT_SCOPE_CACHE_TTL,
            scope_retry_backoff: Duration::from_millis(1),
            review: |_| false,
        };
        let ch = NonZeroU64::new(22).unwrap();
        let id = NonZeroU64::new(42).unwrap();

        // 503 -> 502 -> 200 recovers on 3rd attempt.
        let hits1 = Arc::new(AtomicUsize::new(0));
        let api1 = make_api(
            vec![
                (503, "{}".to_owned()),
                (502, "{}".to_owned()),
                (200, json!({"id": "42", "channel_id": "22"}).to_string()),
            ],
            Arc::clone(&hits1),
        );
        assert!(api1.fetch_message_resilient(ch, id).is_ok());
        assert_eq!(hits1.load(Ordering::Acquire), 3);

        // 404 fails fast on attempt 1 with no retry.
        let hits2 = Arc::new(AtomicUsize::new(0));
        let api2 = make_api(vec![(404, "{}".to_owned())], Arc::clone(&hits2));
        assert_eq!(
            api2.fetch_message_resilient(ch, id),
            Err(ScopeFetchError::Denied)
        );
        assert_eq!(hits2.load(Ordering::Acquire), 1);

        // Anchor mismatch returns Denied without retry.
        let hits3 = Arc::new(AtomicUsize::new(0));
        let api3 = make_api(
            vec![(200, json!({"id": "99", "channel_id": "22"}).to_string())],
            Arc::clone(&hits3),
        );
        assert_eq!(
            api3.fetch_message_resilient(ch, id),
            Err(ScopeFetchError::Denied)
        );
        assert_eq!(hits3.load(Ordering::Acquire), 1);

        // Exhausted 503 returns Transient after 4 attempts.
        let hits4 = Arc::new(AtomicUsize::new(0));
        let api4 = make_api(
            vec![
                (503, "{}".to_owned()),
                (503, "{}".to_owned()),
                (503, "{}".to_owned()),
                (503, "{}".to_owned()),
            ],
            Arc::clone(&hits4),
        );
        assert_eq!(
            api4.fetch_message_resilient(ch, id),
            Err(ScopeFetchError::Transient)
        );
        assert_eq!(hits4.load(Ordering::Acquire), 4);
    }

    #[test]
    fn scope_check_concurrent_callers_do_not_falsely_fail() {
        let api = Arc::new(
            DiscordPreview::connect(
                PreviewHttp::fixture(DynamicScopeFixture {
                    calls: Arc::new(Mutex::new(Vec::new())),
                    channel_mode: Arc::new(AtomicUsize::new(0)),
                    channel_hits: Arc::new(AtomicUsize::new(0)),
                    delay: Duration::from_millis(30),
                }),
                NonZeroU64::new(2).unwrap(),
                |_| false,
            )
            .unwrap()
            .with_scope_tuning(Duration::from_secs(60), Duration::ZERO),
        );
        let a = Arc::clone(&api);
        let b = Arc::clone(&api);
        let t1 = std::thread::spawn(move || a.check_gateway_scope(3, 50, 1, 2));
        let t2 = std::thread::spawn(move || b.check_gateway_scope(3, 50, 1, 2));
        assert!(t1.join().unwrap());
        assert!(t2.join().unwrap());
    }

    #[test]
    fn scope_cache_separates_guild_owner_and_fails_closed_on_mismatch() {
        struct GuildOwnerFixture {
            guild_owner: &'static str,
            guild_hits: Arc<AtomicUsize>,
        }
        impl Middleware for GuildOwnerFixture {
            fn handle(
                &self,
                req: Request<SendBody>,
                _: MiddlewareNext,
            ) -> Result<Response<Body>, ureq::Error> {
                let path = req.uri().path().to_owned();
                let body = match path.as_str() {
                    "/api/v10/users/@me" => json!({"id":"2","bot":true}),
                    "/api/v10/guilds/3" => {
                        self.guild_hits.fetch_add(1, Ordering::AcqRel);
                        json!({"id":"3","owner_id":self.guild_owner,"roles":[{"id":"3","permissions":"0"}]})
                    }
                    "/api/v10/guilds/3/members/2" => {
                        json!({"user":{"id":"2","bot":true},"roles":[]})
                    }
                    "/api/v10/channels/50" => json!({
                        "id":"50",
                        "guild_id":"3",
                        "type":0,
                        "permission_overwrites":[
                            {"id":"3","type":0,"deny":"1024","allow":"0"},
                            {"id":"1","type":1,"allow":"1024","deny":"0"},
                            {"id":"2","type":1,"allow":"68608","deny":"0"}
                        ]
                    }),
                    _ => json!({}),
                };
                Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(body.to_string().into_bytes()))?)
            }
        }
        let hits = Arc::new(AtomicUsize::new(0));
        let api = DiscordPreview::connect(
            PreviewHttp::fixture(GuildOwnerFixture {
                guild_owner: "99",
                guild_hits: Arc::clone(&hits),
            }),
            NonZeroU64::new(2).unwrap(),
            |_| false,
        )
        .unwrap()
        .with_scope_tuning(Duration::from_secs(60), Duration::ZERO);

        // Matching guild_owner = 99 succeeds and caches.
        assert!(api.check_gateway_scope_with_guild_owner(3, 50, 1, 99, 2));
        assert_eq!(hits.load(Ordering::Acquire), 1);
        assert!(api.check_gateway_scope_with_guild_owner(3, 50, 1, 99, 2));
        assert_eq!(hits.load(Ordering::Acquire), 1);

        // Different guild_owner = 1 misses cache, fetches fresh guild, and fails closed.
        assert!(!api.check_gateway_scope_with_guild_owner(3, 50, 1, 1, 2));
        assert_eq!(hits.load(Ordering::Acquire), 2);
    }

    #[test]
    fn scope_cache_separates_trusted_admin_bots_and_invalidates_on_denial() {
        use crate::gateway::audience::{AudiencePolicy, ScopeDenyReason};
        use std::collections::BTreeSet;

        struct AdminBotFixture {
            guild_hits: Arc<AtomicUsize>,
        }
        impl Middleware for AdminBotFixture {
            fn handle(
                &self,
                req: Request<SendBody>,
                _: MiddlewareNext,
            ) -> Result<Response<Body>, ureq::Error> {
                let path = req.uri().path().to_owned();
                let body = match path.as_str() {
                    "/api/v10/users/@me" => json!({"id":"2","bot":true}),
                    "/api/v10/guilds/3" => {
                        self.guild_hits.fetch_add(1, Ordering::AcqRel);
                        json!({
                            "id": "3",
                            "owner_id": "1",
                            "roles": [
                                {"id": "3", "permissions": "0"},
                                {
                                    "id": "501",
                                    "permissions": "8",
                                    "managed": true,
                                    "tags": {"bot_id": "88"}
                                }
                            ]
                        })
                    }
                    "/api/v10/guilds/3/members/2" => {
                        json!({"user":{"id":"2","bot":true},"roles":[]})
                    }
                    "/api/v10/channels/50" => json!({
                        "id":"50",
                        "guild_id":"3",
                        "type":0,
                        "permission_overwrites":[
                            {"id":"3","type":0,"deny":"1024","allow":"0"},
                            {"id":"2","type":1,"allow":"68608","deny":"0"}
                        ]
                    }),
                    _ => json!({}),
                };
                Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(body.to_string().into_bytes()))?)
            }
        }

        let hits = Arc::new(AtomicUsize::new(0));
        let api = DiscordPreview::connect(
            PreviewHttp::fixture(AdminBotFixture {
                guild_hits: Arc::clone(&hits),
            }),
            NonZeroU64::new(2).unwrap(),
            |_| false,
        )
        .unwrap()
        .with_scope_tuning(Duration::from_secs(60), Duration::ZERO);

        let pinned_88 = BTreeSet::from([88]);
        let pinned_99 = BTreeSet::from([99]);
        let empty = BTreeSet::new();

        // Pinned {88} passes and caches.
        assert!(
            api.check_gateway_scope_with_policy(
                3,
                50,
                1,
                2,
                AudiencePolicy {
                    guild_owner: 1,
                    trusted_admin_bots: &pinned_88,
                    allowed_delegates: &empty,
                },
            )
            .is_ok()
        );
        assert_eq!(hits.load(Ordering::Acquire), 1);
        assert!(
            api.check_gateway_scope_with_policy(
                3,
                50,
                1,
                2,
                AudiencePolicy {
                    guild_owner: 1,
                    trusted_admin_bots: &pinned_88,
                    allowed_delegates: &empty,
                },
            )
            .is_ok()
        );
        assert_eq!(hits.load(Ordering::Acquire), 1);

        // Changing policy to empty set misses cache and fails closed with exact reason.
        assert_eq!(
            api.check_gateway_scope_with_policy(
                3,
                50,
                1,
                2,
                AudiencePolicy {
                    guild_owner: 1,
                    trusted_admin_bots: &empty,
                    allowed_delegates: &empty,
                },
            )
            .unwrap_err(),
            ScopeCheckFailure::Audience(ScopeDenyReason::UnpinnedAdminRole {
                role_id: 501,
                managed: true,
                bot_id: Some(88),
            })
        );
        assert_eq!(hits.load(Ordering::Acquire), 2);

        // Changing policy to {99} also fails closed and leaves no stale {88} cache entry.
        assert_eq!(
            api.check_gateway_scope_with_policy(
                3,
                50,
                1,
                2,
                AudiencePolicy {
                    guild_owner: 1,
                    trusted_admin_bots: &pinned_99,
                    allowed_delegates: &empty,
                },
            )
            .unwrap_err(),
            ScopeCheckFailure::Audience(ScopeDenyReason::UnpinnedAdminRole {
                role_id: 501,
                managed: true,
                bot_id: Some(88),
            })
        );
        assert_eq!(hits.load(Ordering::Acquire), 3);

        // Re-running {88} must re-fetch because prior denial invalidated the channel cache.
        assert!(
            api.check_gateway_scope_with_policy(
                3,
                50,
                1,
                2,
                AudiencePolicy {
                    guild_owner: 1,
                    trusted_admin_bots: &pinned_88,
                    allowed_delegates: &empty,
                },
            )
            .is_ok()
        );
        assert_eq!(hits.load(Ordering::Acquire), 4);

        // Changing allowed_delegates misses cache and re-fetches cleanly.
        let del_77 = BTreeSet::from([77]);
        assert!(
            api.check_gateway_scope_with_policy(
                3,
                50,
                1,
                2,
                AudiencePolicy {
                    guild_owner: 1,
                    trusted_admin_bots: &pinned_88,
                    allowed_delegates: &del_77,
                },
            )
            .is_ok()
        );
        assert_eq!(hits.load(Ordering::Acquire), 5);
    }

    #[test]
    fn verify_human_guild_member_accepts_human_and_rejects_bot_or_missing() {
        struct MemberMw;
        impl Middleware for MemberMw {
            fn handle(
                &self,
                req: Request<SendBody<'_>>,
                _: MiddlewareNext<'_>,
            ) -> std::result::Result<Response<Body>, ureq::Error> {
                let (st, body) = match req.uri().path() {
                    "/api/v10/users/@me" => (200, r#"{"id":"2","bot":true}"#),
                    "/api/v10/guilds/3/members/77" => (200, r#"{"user":{"id":"77","bot":false}}"#),
                    "/api/v10/guilds/3/members/88" => (200, r#"{"user":{"id":"88","bot":true}}"#),
                    _ => (404, r#"{"message":"Unknown Member"}"#),
                };
                Ok(Response::builder()
                    .status(st)
                    .body(Body::builder().data(body.as_bytes().to_vec()))
                    .unwrap())
            }
        }
        let api = DiscordPreview::connect(
            PreviewHttp::fixture(MemberMw),
            NonZeroU64::new(2).unwrap(),
            |_| false,
        )
        .unwrap()
        .with_scope_tuning(Duration::from_secs(60), Duration::ZERO);
        assert!(api.verify_human_guild_member(3, 77).is_ok());
        assert_eq!(api.verify_human_guild_member(3, 88), Err("delegate_is_bot"));
        assert_eq!(
            api.verify_human_guild_member(3, 99),
            Err("delegate_not_in_guild")
        );
    }

    #[test]
    fn concurrent_guarded_calls_do_not_falsely_return_null() {
        struct SlowWriteRoute;
        impl Middleware for SlowWriteRoute {
            fn handle(
                &self,
                req: Request<SendBody>,
                _: MiddlewareNext,
            ) -> Result<Response<Body>, ureq::Error> {
                let path = req.uri().path().to_owned();
                if path == "/api/v10/users/@me" {
                    let body = json!({"id":"11","bot":true}).to_string();
                    return Ok(Response::builder()
                        .status(200)
                        .body(Body::builder().data(body.into_bytes()))?);
                }
                std::thread::sleep(Duration::from_millis(50));
                let body = json!({"id":"205","channel_id":"22"}).to_string();
                Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(body.into_bytes()))?)
            }
        }
        let api = Arc::new(
            DiscordPreview::connect(
                PreviewHttp::fixture(SlowWriteRoute),
                NonZeroU64::new(11).unwrap(),
                |_| false,
            )
            .unwrap(),
        );
        let ch = NonZeroU64::new(22).unwrap();
        let orig = NonZeroU64::new(42).unwrap();
        let card = NonZeroU64::new(102).unwrap();
        let a = Arc::clone(&api);
        let b = Arc::clone(&api);
        let t1 = std::thread::spawn(move || a.trace_patch(ch, orig, card, "updating"));
        let t2 = std::thread::spawn(move || b.send_standalone_segment(ch, "hello", 0, None, &[]));
        assert!(t1.join().unwrap());
        assert_eq!(t2.join().unwrap().map(NonZeroU64::get), Some(205));
    }

    #[test]
    fn add_thread_member_accepts_204_200_and_reports_errors() {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let status = Arc::new(AtomicUsize::new(204));
        struct SharedMw(Arc<AtomicUsize>, Arc<Mutex<Vec<(String, String)>>>);
        impl Middleware for SharedMw {
            fn handle(
                &self,
                req: Request<SendBody>,
                _: MiddlewareNext,
            ) -> Result<Response<Body>, ureq::Error> {
                let method = req.method().as_str().to_owned();
                let path = req.uri().path().to_owned();
                if path == "/api/v10/users/@me" {
                    let body = json!({"id":"11","bot":true}).to_string();
                    return Ok(Response::builder()
                        .status(200)
                        .body(Body::builder().data(body.into_bytes()))?);
                }
                self.1.lock().unwrap().push((method, path));
                let code = self.0.load(Ordering::Acquire) as u16;
                Ok(Response::builder()
                    .status(code)
                    .body(Body::builder().data(b"{}".to_vec()))?)
            }
        }
        let api = DiscordPreview::connect(
            PreviewHttp::fixture(SharedMw(Arc::clone(&status), Arc::clone(&calls))),
            NonZeroU64::new(11).unwrap(),
            |_| false,
        )
        .unwrap();
        let tid = NonZeroU64::new(7777).unwrap();
        let uid = NonZeroU64::new(1).unwrap();
        assert_eq!(api.add_thread_member(tid, uid), Ok(()));
        status.store(200, Ordering::Release);
        assert_eq!(api.add_thread_member(tid, uid), Ok(()));
        status.store(403, Ordering::Release);
        assert_eq!(api.add_thread_member(tid, uid), Err("http_403".to_owned()));
        let seen = calls.lock().unwrap();
        assert_eq!(seen.len(), 3);
        for (m, p) in seen.iter() {
            assert_eq!(m, "PUT");
            assert_eq!(p, "/api/v10/channels/7777/thread-members/1");
        }
    }

    #[test]
    fn create_thread_handles_201_and_modify_thread_state_falls_back_on_403() {
        use std::io::Read;
        struct ThreadMw {
            patch_count: AtomicUsize,
            forbid_lock: bool,
            calls: Arc<Mutex<Vec<(String, String, Value)>>>,
        }
        impl Middleware for ThreadMw {
            fn handle(
                &self,
                req: Request<SendBody>,
                _: MiddlewareNext,
            ) -> Result<Response<Body>, ureq::Error> {
                let method = req.method().as_str().to_owned();
                let path = req.uri().path().to_owned();
                let mut buf = Vec::new();
                let _ = req.into_body().into_reader().read_to_end(&mut buf);
                if path == "/api/v10/users/@me" {
                    let body = json!({"id":"11","bot":true}).to_string();
                    return Ok(Response::builder()
                        .status(200)
                        .body(Body::builder().data(body.into_bytes()))?);
                }
                let payload: Value = serde_json::from_slice(&buf).unwrap_or(Value::Null);
                self.calls
                    .lock()
                    .unwrap()
                    .push((method.clone(), path.clone(), payload.clone()));
                if method == "POST" && path == "/api/v10/channels/22/threads" {
                    let body = json!({"id":"7777","type":11}).to_string();
                    return Ok(Response::builder()
                        .status(201)
                        .body(Body::builder().data(body.into_bytes()))?);
                }
                if method == "PATCH" && path == "/api/v10/channels/7777" {
                    let n = self.patch_count.fetch_add(1, Ordering::AcqRel);
                    if self.forbid_lock && n == 0 && payload.get("locked").is_some() {
                        return Ok(Response::builder()
                            .status(403)
                            .body(Body::builder().data(b"{}".to_vec()))?);
                    }
                    return Ok(Response::builder()
                        .status(200)
                        .body(Body::builder().data(b"{}".to_vec()))?);
                }
                Ok(Response::builder()
                    .status(404)
                    .body(Body::builder().data(b"{}".to_vec()))?)
            }
        }

        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = DiscordPreview::connect(
            PreviewHttp::fixture(ThreadMw {
                patch_count: AtomicUsize::new(0),
                forbid_lock: false,
                calls: Arc::clone(&calls),
            }),
            NonZeroU64::new(11).unwrap(),
            |_| false,
        )
        .unwrap();
        let tid = api
            .create_thread(NonZeroU64::new(22).unwrap(), "分身·测试", 1440)
            .unwrap();
        assert_eq!(tid.get(), 7777);
        assert!(
            api.create_thread(NonZeroU64::new(22).unwrap(), "   ", 1440)
                .is_none()
        );
        assert_eq!(api.modify_thread_state(tid, true, true), Some(true));
        assert_eq!(api.modify_thread_state(tid, false, false), Some(false));

        let fb_calls = Arc::new(Mutex::new(Vec::new()));
        let api_fb = DiscordPreview::connect(
            PreviewHttp::fixture(ThreadMw {
                patch_count: AtomicUsize::new(0),
                forbid_lock: true,
                calls: Arc::clone(&fb_calls),
            }),
            NonZeroU64::new(11).unwrap(),
            |_| false,
        )
        .unwrap();
        assert_eq!(api_fb.modify_thread_state(tid, true, true), Some(false));
        let recorded = fb_calls.lock().unwrap();
        assert_eq!(recorded.len(), 2);
        assert_eq!(recorded[0].2, json!({"archived": true, "locked": true}));
        assert_eq!(recorded[1].2, json!({"archived": true}));
    }

    #[test]
    fn components_v2_rest_payloads_omit_content_and_embeds_and_rename_thread() {
        use std::io::Read;
        struct CaptureMw(Arc<Mutex<Vec<(String, String, Value)>>>);
        impl Middleware for CaptureMw {
            fn handle(
                &self,
                req: Request<SendBody>,
                _: MiddlewareNext,
            ) -> Result<Response<Body>, ureq::Error> {
                let method = req.method().as_str().to_owned();
                let path = req.uri().path().to_owned();
                let mut buf = Vec::new();
                let _ = req.into_body().into_reader().read_to_end(&mut buf);
                if path == "/api/v10/users/@me" {
                    return Ok(Response::builder()
                        .status(200)
                        .body(Body::builder().data(br#"{"id":"11","bot":true}"#.to_vec()))?);
                }
                let payload: Value = serde_json::from_slice(&buf).unwrap_or(Value::Null);
                self.0.lock().unwrap().push((method, path, payload));
                Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(br#"{"id":"5001","channel_id":"22"}"#.to_vec()))?)
            }
        }
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = DiscordPreview::connect(
            PreviewHttp::fixture(CaptureMw(Arc::clone(&calls))),
            NonZeroU64::new(11).unwrap(),
            |_| false,
        )
        .unwrap();
        let ch = NonZeroU64::new(22).unwrap();
        let orig = NonZeroU64::new(100).unwrap();
        let card = crate::components_v2::card_container(
            0x3498DB,
            None,
            "Title",
            "Body",
            Some("Foot"),
            &[],
        );

        let posted = api.trace_post_v2_with_components(ch, orig, &card).unwrap();
        assert_eq!(posted.get(), 5001);
        assert!(api.trace_patch_v2(ch, orig, posted, &card));
        assert!(api.trace_collapse_v2(ch, orig, posted, "-# ✅ Done · 2s"));
        assert!(api.respond_interaction_ephemeral_v2("1234", "tok", &card));
        assert!(api.respond_interaction_update_v2(
            "1234",
            "tok",
            crate::components_v2::FLAG_EPHEMERAL,
            &card
        ));
        assert!(api.patch_interaction_original_v2("11", "tok", &card));
        assert!(api.rename_thread(NonZeroU64::new(7777).unwrap(), "New Title"));
        assert!(!api.rename_thread(NonZeroU64::new(7777).unwrap(), "   "));
        assert!(!api.rename_thread(NonZeroU64::new(7777).unwrap(), "bad\ntitle"));
        assert_eq!(
            api.send_standalone_v2(ch, &card, false)
                .map(NonZeroU64::get),
            Some(5001)
        );
        assert_eq!(
            api.send_standalone_v2(ch, &card, true).map(NonZeroU64::get),
            Some(5001)
        );
        let modal = json!({"custom_id": "bb:clone_submit:lead-main", "title": "Spawn Clone", "components": []});
        assert!(api.respond_interaction_modal("1234", "tok", &modal));
        let owner_uid = NonZeroU64::new(999).unwrap();
        assert_eq!(
            api.send_standalone_v2_with_mentions(ch, &card, false, &[owner_uid])
                .map(NonZeroU64::get),
            Some(5001)
        );
        assert!(api.update_thread_auto_archive(NonZeroU64::new(7777).unwrap(), 10080));
        assert!(!api.update_thread_auto_archive(NonZeroU64::new(7777).unwrap(), 120));

        let recorded = calls.lock().unwrap();
        assert_eq!(recorded.len(), 12);
        // Trace POST
        assert_eq!(
            recorded[0].2["flags"],
            crate::components_v2::FLAGS_V2_SILENT
        );
        assert!(recorded[0].2.get("content").is_none());
        assert!(recorded[0].2.get("embeds").is_none());
        // Trace PATCH
        assert_eq!(
            recorded[1].2["flags"],
            crate::components_v2::FLAGS_V2_SILENT
        );
        assert!(recorded[1].2.get("content").is_none());
        assert!(recorded[1].2.get("embeds").is_none());
        // Trace collapse
        assert_eq!(
            recorded[2].2["flags"],
            crate::components_v2::FLAGS_V2_SILENT
        );
        assert_eq!(recorded[2].2["components"][0]["type"], 10);
        assert!(recorded[2].2.get("content").is_none());
        assert!(recorded[2].2.get("embeds").is_none());
        // Ephemeral V2 callback
        assert_eq!(
            recorded[3].2["data"]["flags"],
            crate::components_v2::FLAGS_V2_EPHEMERAL
        );
        assert!(recorded[3].2["data"].get("content").is_none());
        assert!(recorded[3].2["data"].get("embeds").is_none());
        // Update V2 callback
        assert_eq!(
            recorded[4].2["data"]["flags"],
            crate::components_v2::FLAGS_V2_EPHEMERAL
        );
        assert!(recorded[4].2["data"].get("content").is_none());
        assert!(recorded[4].2["data"].get("embeds").is_none());
        // Patch @original V2
        assert_eq!(
            recorded[5].2["flags"],
            crate::components_v2::FLAGS_V2_EPHEMERAL
        );
        assert!(recorded[5].2.get("content").is_none());
        assert!(recorded[5].2.get("embeds").is_none());
        // Thread rename
        assert_eq!(recorded[6].0, "PATCH");
        assert_eq!(recorded[6].1, "/api/v10/channels/7777");
        assert_eq!(recorded[6].2, json!({"name": "New Title"}));
        // Standalone V2 (notify vs silent)
        assert_eq!(
            recorded[7].2["flags"],
            crate::components_v2::FLAG_IS_COMPONENTS_V2
        );
        assert!(recorded[7].2.get("content").is_none());
        assert!(recorded[7].2.get("embeds").is_none());
        assert_eq!(
            recorded[8].2["flags"],
            crate::components_v2::FLAGS_V2_SILENT
        );
        assert!(recorded[8].2.get("content").is_none());
        assert!(recorded[8].2.get("embeds").is_none());
        // Modal callback (type 9, no V2 flag)
        assert_eq!(recorded[9].2["type"], 9);
        assert_eq!(
            recorded[9].2["data"]["custom_id"],
            "bb:clone_submit:lead-main"
        );
        assert!(recorded[9].2["data"].get("flags").is_none());
        // Standalone V2 with explicit allowed_mentions.users
        assert_eq!(
            recorded[10].2["flags"],
            crate::components_v2::FLAG_IS_COMPONENTS_V2
        );
        assert_eq!(recorded[10].2["allowed_mentions"]["users"], json!(["999"]));
        assert!(recorded[10].2.get("content").is_none());
        assert!(recorded[10].2.get("embeds").is_none());
        // Update thread auto_archive_duration (invalid 120 rejected without HTTP call)
        assert_eq!(recorded[11].0, "PATCH");
        assert_eq!(recorded[11].1, "/api/v10/channels/7777");
        assert_eq!(recorded[11].2, json!({"auto_archive_duration": 10080}));
    }

    #[test]
    fn thread_rename_non_global_429_does_not_poison_global_cooldown_or_state() {
        struct RateLimitMw(Arc<Mutex<Vec<(String, String, Value)>>>, bool);
        impl Middleware for RateLimitMw {
            fn handle(
                &self,
                req: Request<SendBody>,
                _: MiddlewareNext,
            ) -> Result<Response<Body>, ureq::Error> {
                let method = req.method().as_str().to_owned();
                let path = req.uri().path().to_owned();
                let mut bytes = Vec::new();
                let _ = std::io::Read::read_to_end(&mut req.into_body().into_reader(), &mut bytes);
                let body: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
                self.0
                    .lock()
                    .unwrap()
                    .push((method.clone(), path.clone(), body.clone()));
                if method == "GET" && path == "/api/v10/users/@me" {
                    return Ok(Response::builder()
                        .status(200)
                        .body(Body::builder().data(br#"{"id":"11","bot":true}"#.to_vec()))?);
                }
                if method == "PATCH"
                    && path == "/api/v10/channels/7777"
                    && body.get("name").is_some()
                {
                    let payload = if self.1 {
                        br#"{"message":"You are being rate limited.","retry_after":1.0,"global":true}"#
                            .to_vec()
                    } else {
                        br#"{"message":"You are being rate limited.","retry_after":590.0,"global":false}"#
                            .to_vec()
                    };
                    return Ok(Response::builder()
                        .status(429)
                        .body(Body::builder().data(payload))?);
                }
                if method == "PATCH" && path == "/api/v10/channels/7777" {
                    return Ok(Response::builder()
                        .status(200)
                        .body(Body::builder().data(br#"{"id":"7777"}"#.to_vec()))?);
                }
                Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(br#"{"id":"5002","channel_id":"22"}"#.to_vec()))?)
            }
        }

        // 1. Non-global 429 on rename stays isolated in per-thread Rename bucket.
        let calls = Arc::new(Mutex::new(Vec::new()));
        let api = DiscordPreview::connect(
            PreviewHttp::fixture(RateLimitMw(Arc::clone(&calls), false)),
            NonZeroU64::new(11).unwrap(),
            |_| false,
        )
        .unwrap();
        let tid = NonZeroU64::new(7777).unwrap();
        let ch = NonZeroU64::new(22).unwrap();
        assert_eq!(
            api.rename_thread_ex(tid, "✅ Audit"),
            ThreadRenameOutcome::RateLimited
        );
        // Bot-wide cooldown MUST remain clear.
        assert!(api.blocked_until().is_none());
        // Second rename on the same thread hits local cooldown without sending HTTP.
        let before = calls.lock().unwrap().len();
        assert_eq!(
            api.rename_thread_ex(tid, "✅ Audit 2"),
            ThreadRenameOutcome::RateLimited
        );
        assert_eq!(calls.lock().unwrap().len(), before);
        // Thread state PATCH and posting to another channel MUST continue to work.
        assert_eq!(api.modify_thread_state(tid, true, true), Some(true));
        assert_eq!(
            api.send_standalone_segment(ch, "still healthy", 0, None, &[])
                .map(NonZeroU64::get),
            Some(5002)
        );
        assert!(api.blocked_until().is_none());

        // 2. Global 429 DOES set bot-wide cooldown.
        let g_calls = Arc::new(Mutex::new(Vec::new()));
        let g_api = DiscordPreview::connect(
            PreviewHttp::fixture(RateLimitMw(Arc::clone(&g_calls), true)),
            NonZeroU64::new(11).unwrap(),
            |_| false,
        )
        .unwrap();
        assert_eq!(
            g_api.rename_thread_ex(tid, "✅ Audit"),
            ThreadRenameOutcome::RateLimited
        );
        assert!(g_api.blocked_until().is_some());
    }

    #[test]
    fn fetch_messages_after_sorts_ascending_and_delete_handles_204_404() {
        use std::sync::{Arc, Mutex};
        use ureq::{
            Body, SendBody,
            http::{Request, Response},
            middleware::{Middleware, MiddlewareNext},
        };

        struct CatchupMw(Arc<Mutex<Vec<String>>>);
        impl Middleware for CatchupMw {
            fn handle(
                &self,
                req: Request<SendBody>,
                _: MiddlewareNext,
            ) -> Result<Response<Body>, ureq::Error> {
                let path = req.uri().path().to_owned();
                let query = req.uri().query().unwrap_or("");
                let method = req.method().as_str().to_owned();
                self.0
                    .lock()
                    .unwrap()
                    .push(format!("{method} {path}?{query}"));
                if method == "GET" && path == "/api/v10/users/@me" {
                    return Ok(Response::builder()
                        .status(200)
                        .body(Body::builder().data(r#"{"id":"11","bot":true}"#))
                        .unwrap());
                }
                if method == "GET" && path == "/api/v10/channels/22/messages" {
                    return Ok(Response::builder()
                        .status(200)
                        .body(Body::builder().data(
                            r#"[{"id":"300","content":"third"},{"id":"100","content":"old"},{"id":"200","content":"second"}]"#,
                        ))
                        .unwrap());
                }
                if method == "DELETE" && path == "/api/v10/channels/22/messages/500" {
                    return Ok(Response::builder()
                        .status(204)
                        .body(Body::builder().data(""))
                        .unwrap());
                }
                if method == "DELETE" && path == "/api/v10/channels/22/messages/501" {
                    return Ok(Response::builder()
                        .status(404)
                        .body(Body::builder().data(""))
                        .unwrap());
                }
                Ok(Response::builder()
                    .status(400)
                    .body(Body::builder().data(""))
                    .unwrap())
            }
        }

        let log = Arc::new(Mutex::new(Vec::new()));
        let api = DiscordPreview::connect(
            PreviewHttp::fixture(CatchupMw(Arc::clone(&log))),
            NonZeroU64::new(11).unwrap(),
            |_| false,
        )
        .unwrap();
        let ch = NonZeroU64::new(22).unwrap();
        let msgs = api.fetch_messages_after(ch, 150, 20).unwrap();
        let ids: Vec<&str> = msgs.iter().filter_map(|m| m["id"].as_str()).collect();
        assert_eq!(ids, vec!["200", "300"]);
        assert!(api.delete_message(ch, NonZeroU64::new(500).unwrap()));
        assert!(api.delete_message(ch, NonZeroU64::new(501).unwrap()));
        assert!(!api.delete_message(ch, NonZeroU64::new(10).unwrap()));
    }

    #[test]
    fn trace_delete_or_collapse_prefers_delete_and_falls_back_to_patch() {
        struct DelOrPatchMw(Arc<Mutex<Vec<(String, String)>>>);
        impl Middleware for DelOrPatchMw {
            fn handle(
                &self,
                req: Request<SendBody>,
                _: MiddlewareNext,
            ) -> Result<Response<Body>, ureq::Error> {
                let method = req.method().to_string();
                let path = req.uri().path().to_owned();
                self.0.lock().unwrap().push((method.clone(), path.clone()));
                if path == "/api/v10/users/@me" {
                    return Ok(Response::builder()
                        .status(200)
                        .body(Body::builder().data(r#"{"id":"11","bot":true}"#))
                        .unwrap());
                }
                if method == "DELETE" && path == "/api/v10/channels/22/messages/600" {
                    return Ok(Response::builder()
                        .status(204)
                        .body(Body::builder().data(""))
                        .unwrap());
                }
                if method == "DELETE" && path == "/api/v10/channels/22/messages/601" {
                    return Ok(Response::builder()
                        .status(500)
                        .body(Body::builder().data(""))
                        .unwrap());
                }
                if method == "PATCH" && path == "/api/v10/channels/22/messages/601" {
                    return Ok(Response::builder()
                        .status(200)
                        .body(Body::builder().data(r#"{"id":"601"}"#))
                        .unwrap());
                }
                Ok(Response::builder()
                    .status(400)
                    .body(Body::builder().data(""))
                    .unwrap())
            }
        }

        let log = Arc::new(Mutex::new(Vec::new()));
        let api = DiscordPreview::connect(
            PreviewHttp::fixture(DelOrPatchMw(Arc::clone(&log))),
            NonZeroU64::new(11).unwrap(),
            |_| false,
        )
        .unwrap();
        let ch = NonZeroU64::new(22).unwrap();
        assert!(api.trace_delete_or_collapse_v2_by_id(
            ch,
            NonZeroU64::new(600).unwrap(),
            "-# ✅ Done"
        ));
        assert!(api.trace_delete_or_collapse_v2_by_id(
            ch,
            NonZeroU64::new(601).unwrap(),
            "-# ✅ Done"
        ));
        let recorded = log.lock().unwrap();
        assert!(
            recorded
                .iter()
                .any(|(m, p)| m == "DELETE" && p.ends_with("/600"))
        );
        assert!(
            !recorded
                .iter()
                .any(|(m, p)| m == "PATCH" && p.ends_with("/600"))
        );
        assert!(
            recorded
                .iter()
                .any(|(m, p)| m == "DELETE" && p.ends_with("/601"))
        );
        assert!(
            recorded
                .iter()
                .any(|(m, p)| m == "PATCH" && p.ends_with("/601"))
        );
    }

    #[test]
    fn http_error_status_and_discord_code_are_preserved_and_classified() {
        struct ErrorFixtureMw;
        impl Middleware for ErrorFixtureMw {
            fn handle(
                &self,
                req: Request<SendBody<'_>>,
                _: MiddlewareNext<'_>,
            ) -> std::result::Result<Response<Body>, ureq::Error> {
                let path = req.uri().path();
                let method = req.method().as_str();
                if path == "/api/v10/users/@me" {
                    return Ok(Response::builder()
                        .status(200)
                        .body(Body::builder().data(r#"{"id":"11","bot":true}"#))
                        .unwrap());
                }
                if method == "PATCH" && path.ends_with("/701") {
                    return Ok(Response::builder()
                        .status(400)
                        .body(
                            Body::builder()
                                .data(r#"{"message":"Thread is archived","code":50083}"#),
                        )
                        .unwrap());
                }
                if method == "PATCH" && path.ends_with("/702") {
                    return Ok(Response::builder()
                        .status(503)
                        .body(Body::builder().data(r#"{"message":"upstream busy"}"#))
                        .unwrap());
                }
                if method == "PATCH" && path.ends_with("/703") {
                    return Ok(Response::builder()
                        .status(404)
                        .body(Body::builder().data(r#"{"code":10008}"#))
                        .unwrap());
                }
                if method == "POST" && path == "/api/v10/channels/22/messages" {
                    return Ok(Response::builder()
                        .status(403)
                        .body(Body::builder().data(r#"{"code":50001}"#))
                        .unwrap());
                }
                Ok(Response::builder()
                    .status(200)
                    .body(Body::builder().data(r#"{"id":"704"}"#))
                    .unwrap())
            }
        }

        let api = DiscordPreview::connect(
            PreviewHttp::fixture(ErrorFixtureMw),
            NonZeroU64::new(11).unwrap(),
            |_| false,
        )
        .unwrap();
        let ch = NonZeroU64::new(22).unwrap();
        let orig = NonZeroU64::new(100).unwrap();
        let comp = crate::components_v2::collapsed_subtext("-# working");

        assert_eq!(
            api.trace_patch_v2_checked(ch, orig, NonZeroU64::new(701).unwrap(), &comp),
            TracePatchOutcome::Permanent {
                status: 400,
                discord_code: Some(50083),
            }
        );
        assert_eq!(
            api.trace_patch_v2_by_id_checked(ch, NonZeroU64::new(702).unwrap(), &comp),
            TracePatchOutcome::Transient {
                status: Some(503),
                discord_code: None,
            }
        );
        assert_eq!(
            api.trace_patch_embed_by_id_checked(
                ch,
                NonZeroU64::new(703).unwrap(),
                "x",
                &json!({"description":"hi"}),
            ),
            TracePatchOutcome::Permanent {
                status: 404,
                discord_code: Some(10008),
            }
        );
        assert!(
            api.send_standalone_segment(ch, "hello", 0, None, &[])
                .is_none()
        );
        assert_eq!(
            api.last_channel_post_error(ch.get()),
            Some(DiscordHttpError {
                status: Some(403),
                discord_code: Some(50001),
            })
        );
    }

    #[test]
    fn interaction_callback_retries_once_on_transport_error_and_fails_fast_on_400() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        struct FlakyCallbackMw {
            calls: Arc<AtomicUsize>,
            fail_mode: &'static str,
        }
        impl ureq::middleware::Middleware for FlakyCallbackMw {
            fn handle(
                &self,
                req: ureq::http::Request<ureq::SendBody>,
                _: ureq::middleware::MiddlewareNext,
            ) -> std::result::Result<ureq::http::Response<ureq::Body>, ureq::Error> {
                if req.uri().path().ends_with("/users/@me") {
                    return Ok(ureq::http::Response::builder()
                        .status(200)
                        .body(ureq::Body::builder().data(br#"{"id":"11","bot":true}"#.to_vec()))
                        .unwrap());
                }
                let n = self.calls.fetch_add(1, Ordering::SeqCst);
                if self.fail_mode == "eof_then_ok" && n == 0 {
                    return Err(ureq::Error::Io(std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        "stale socket",
                    )));
                }
                if self.fail_mode == "http_400" {
                    return Ok(ureq::http::Response::builder()
                        .status(400)
                        .body(ureq::Body::builder().data(br#"{"code":50035}"#.to_vec()))
                        .unwrap());
                }
                Ok(ureq::http::Response::builder()
                    .status(204)
                    .body(ureq::Body::builder().data(Vec::<u8>::new()))
                    .unwrap())
            }
        }

        let card = crate::components_v2::collapsed_subtext("-# ok");
        let calls_ok = Arc::new(AtomicUsize::new(0));
        let api_ok = DiscordPreview::connect(
            PreviewHttp::fixture(FlakyCallbackMw {
                calls: Arc::clone(&calls_ok),
                fail_mode: "eof_then_ok",
            }),
            NonZeroU64::new(11).unwrap(),
            |_| false,
        )
        .unwrap();
        assert!(api_ok.respond_interaction_ephemeral_v2("1234", "tok", &card));
        assert_eq!(calls_ok.load(Ordering::SeqCst), 2);

        let calls_400 = Arc::new(AtomicUsize::new(0));
        let api_400 = DiscordPreview::connect(
            PreviewHttp::fixture(FlakyCallbackMw {
                calls: Arc::clone(&calls_400),
                fail_mode: "http_400",
            }),
            NonZeroU64::new(11).unwrap(),
            |_| false,
        )
        .unwrap();
        assert!(!api_400.respond_interaction_ephemeral_v2("1234", "tok", &card));
        assert_eq!(calls_400.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn fetch_guild_member_profile_caches_handles_404_and_403_and_precedence() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        struct MemberMw {
            calls: Arc<AtomicUsize>,
        }
        impl ureq::middleware::Middleware for MemberMw {
            fn handle(
                &self,
                req: ureq::http::Request<ureq::SendBody>,
                _: ureq::middleware::MiddlewareNext,
            ) -> std::result::Result<ureq::http::Response<ureq::Body>, ureq::Error> {
                let path = req.uri().path();
                if path.ends_with("/users/@me") {
                    return Ok(ureq::http::Response::builder()
                        .status(200)
                        .body(ureq::Body::builder().data(br#"{"id":"11","bot":true}"#.to_vec()))
                        .unwrap());
                }
                self.calls.fetch_add(1, Ordering::SeqCst);
                let (status, body) = match path {
                    "/api/v10/guilds/3/members/101" => (
                        200,
                        r#"{"nick":"Nick In Guild","user":{"id":"101","username":"uname","global_name":"GlobalName","bot":false}}"#,
                    ),
                    "/api/v10/guilds/3/members/102" => (
                        200,
                        r#"{"nick":null,"user":{"id":"102","username":"uname2","global_name":"Global2","bot":false}}"#,
                    ),
                    "/api/v10/guilds/3/members/103" => (404, r#"{"code":10007}"#),
                    "/api/v10/guilds/3/members/104" => (403, r#"{"code":50001}"#),
                    _ => (404, r#"{}"#),
                };
                Ok(ureq::http::Response::builder()
                    .status(status)
                    .body(ureq::Body::builder().data(body.as_bytes().to_vec()))
                    .unwrap())
            }
        }
        let calls = Arc::new(AtomicUsize::new(0));
        let api = DiscordPreview::connect(
            PreviewHttp::fixture(MemberMw {
                calls: Arc::clone(&calls),
            }),
            NonZeroU64::new(11).unwrap(),
            |_| false,
        )
        .unwrap()
        .with_scope_tuning(Duration::from_secs(60), Duration::ZERO);

        let (p1, cached1, _) = api.fetch_guild_member_profile(3, 101, false).unwrap();
        assert!(!cached1);
        assert!(p1.in_guild);
        assert_eq!(p1.display_name(), Some("Nick In Guild"));
        let (p1b, cached1b, _) = api.fetch_guild_member_profile(3, 101, false).unwrap();
        assert!(cached1b);
        assert_eq!(p1b, p1);
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        let (_, cached1c, _) = api.fetch_guild_member_profile(3, 101, true).unwrap();
        assert!(!cached1c);
        assert_eq!(calls.load(Ordering::SeqCst), 2);

        let (p2, _, _) = api.fetch_guild_member_profile(3, 102, false).unwrap();
        assert_eq!(p2.display_name(), Some("Global2"));

        let (p3, _, _) = api.fetch_guild_member_profile(3, 103, false).unwrap();
        assert!(!p3.in_guild);
        assert_eq!(p3.display_name(), None);

        assert_eq!(
            api.fetch_guild_member_profile(3, 104, false).unwrap_err(),
            "member_lookup_denied"
        );
    }
}

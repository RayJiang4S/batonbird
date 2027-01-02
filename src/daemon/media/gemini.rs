//! Gemini Interactions API (`gemini-3.5-transcribe`) inline audio STT provider.
use crate::daemon_config::GeminiTranscribeMode;
use serde_json::{Value, json};
use std::{path::Path, time::Duration};
use ureq::Agent;

pub const DEFAULT_GEMINI_BASE_URL: &str = "https://generativelanguage.googleapis.com";
pub const DEFAULT_GEMINI_TRANSCRIBE_MODEL: &str = "gemini-3.5-transcribe";

/// Map Discord attachment `content_type` (stripping `; codecs=opus`) or extension
/// to a Gemini-supported audio MIME type.
pub fn normalize_audio_mime(meta_ct: Option<&str>, path: &Path) -> &'static str {
    if let Some(raw) = meta_ct {
        let base = raw
            .split(';')
            .next()
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        match base.as_str() {
            "audio/ogg" | "audio/opus" | "application/ogg" => return "audio/ogg",
            "audio/mp3" | "audio/mpeg" => return "audio/mp3",
            "audio/wav" | "audio/x-wav" | "audio/wave" => return "audio/wav",
            "audio/m4a" | "audio/x-m4a" | "audio/mp4" => return "audio/m4a",
            "audio/aac" => return "audio/aac",
            "audio/flac" | "audio/x-flac" => return "audio/flac",
            "audio/webm" => return "audio/webm",
            "audio/aiff" | "audio/x-aiff" => return "audio/aiff",
            _ => {}
        }
    }
    let ext = path
        .extension()
        .and_then(|e| e.to_str())
        .map(|s| s.to_ascii_lowercase())
        .unwrap_or_default();
    match ext.as_str() {
        "ogg" | "opus" => "audio/ogg",
        "mp3" => "audio/mp3",
        "wav" => "audio/wav",
        "m4a" | "mp4" => "audio/m4a",
        "aac" => "audio/aac",
        "flac" => "audio/flac",
        "webm" => "audio/webm",
        "aiff" | "aif" => "audio/aiff",
        _ => "audio/ogg",
    }
}

#[allow(clippy::too_many_arguments)]
pub fn build_gemini_transcribe_payload(
    audio_bytes: &[u8],
    mime_type: &str,
    model: &str,
    mode: GeminiTranscribeMode,
    language_codes: &[String],
    custom_vocabulary: &[String],
    diarization: bool,
    word_timestamps: bool,
) -> Value {
    let encoded = super::base64_encode(audio_bytes);
    let mut tcfg = serde_json::Map::new();
    if !language_codes.is_empty() {
        tcfg.insert("language_codes".to_owned(), json!(language_codes));
    }
    if !custom_vocabulary.is_empty() {
        tcfg.insert("custom_vocabulary".to_owned(), json!(custom_vocabulary));
    }
    match mode {
        GeminiTranscribeMode::Smart => {
            tcfg.insert("mode".to_owned(), json!("smart"));
        }
        GeminiTranscribeMode::Verbatim => {
            if diarization || word_timestamps {
                let mut m = serde_json::Map::new();
                m.insert("type".to_owned(), json!("verbatim"));
                if diarization {
                    m.insert("diarization_mode".to_owned(), json!("speaker"));
                }
                if word_timestamps {
                    m.insert("timestamp_granularities".to_owned(), json!(["word"]));
                }
                tcfg.insert("mode".to_owned(), Value::Object(m));
            } else {
                tcfg.insert("mode".to_owned(), json!({"type": "verbatim"}));
            }
        }
    }
    json!({
        "model": model,
        "store": false,
        "input": [{
            "type": "audio",
            "data": encoded,
            "mime_type": mime_type,
        }],
        "generation_config": {
            "transcription_config": Value::Object(tcfg),
        }
    })
}

/// Extract transcript text from Gemini Interactions API REST responses across
/// `output_text`, `outputs[].text`, and `steps[].content[].text`.
pub fn extract_gemini_interaction_text(val: &Value) -> Option<String> {
    if let Some(s) = val.get("output_text").and_then(Value::as_str) {
        let t = s.trim();
        if !t.is_empty() {
            return Some(t.to_owned());
        }
    }
    let mut parts = Vec::new();
    if let Some(arr) = val.get("outputs").and_then(Value::as_array) {
        for item in arr {
            if item.get("type").and_then(Value::as_str) == Some("text")
                && let Some(t) = item.get("text").and_then(Value::as_str)
                && !t.trim().is_empty()
            {
                parts.push(t.trim());
            }
        }
    }
    if parts.is_empty()
        && let Some(steps) = val.get("steps").and_then(Value::as_array)
    {
        for step in steps {
            if let Some(contents) = step.get("content").and_then(Value::as_array) {
                for item in contents {
                    if item.get("type").and_then(Value::as_str) == Some("text")
                        && let Some(t) = item.get("text").and_then(Value::as_str)
                        && !t.trim().is_empty()
                    {
                        parts.push(t.trim());
                    }
                }
            }
        }
    }
    (!parts.is_empty()).then(|| parts.join("\n"))
}

fn send_gemini_transcribe_once(
    agent: &Agent,
    url: &str,
    api_key: &str,
    body_bytes: &[u8],
) -> std::result::Result<String, super::SttAttemptError> {
    let mut resp = agent
        .post(url)
        .header("x-goog-api-key", api_key)
        .header("content-type", "application/json")
        .send(body_bytes)
        .map_err(|_| super::SttAttemptError::new("network_error"))?;
    let status = resp.status().as_u16();
    if !(200..300).contains(&status) {
        let retry_after = super::parse_retry_after_seconds(
            resp.headers()
                .get("retry-after")
                .and_then(|v| v.to_str().ok()),
        );
        return Err(super::SttAttemptError::with_retry_after(
            format!("http_{status}"),
            retry_after,
        ));
    }
    let raw = resp
        .body_mut()
        .with_config()
        .limit(1024 * 1024)
        .read_to_vec()
        .map_err(|_| super::SttAttemptError::new("read_failed"))?;
    let val: Value =
        serde_json::from_slice(&raw).map_err(|_| super::SttAttemptError::new("invalid_json"))?;
    extract_gemini_interaction_text(&val)
        .ok_or_else(|| super::SttAttemptError::new("empty_transcript"))
}

#[allow(clippy::too_many_arguments)]
pub fn transcribe_gemini_with_agent(
    agent: &Agent,
    base_url: &str,
    api_key: &str,
    model: &str,
    audio_bytes: &[u8],
    mime_type: &str,
    mode: GeminiTranscribeMode,
    language_codes: &[String],
    custom_vocabulary: &[String],
    diarization: bool,
    word_timestamps: bool,
) -> std::result::Result<String, String> {
    let url = format!("{}/v1beta/interactions", base_url.trim_end_matches('/'));
    let payload = build_gemini_transcribe_payload(
        audio_bytes,
        mime_type,
        model,
        mode,
        language_codes,
        custom_vocabulary,
        diarization,
        word_timestamps,
    );
    let body_bytes = serde_json::to_vec(&payload).map_err(|_| "encode_failed".to_owned())?;
    send_gemini_transcribe_once(agent, &url, api_key, &body_bytes).map_err(|e| e.code)
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
fn transcribe_gemini_with_factory<F>(
    base_url: &str,
    api_key: &str,
    model: &str,
    audio_bytes: &[u8],
    mime_type: &str,
    mode: GeminiTranscribeMode,
    language_codes: &[String],
    custom_vocabulary: &[String],
    diarization: bool,
    word_timestamps: bool,
    timeout: Duration,
    backoffs: &[Duration],
    mut make_agent: F,
) -> std::result::Result<String, String>
where
    F: FnMut(Duration) -> Agent,
{
    let url = format!("{}/v1beta/interactions", base_url.trim_end_matches('/'));
    let payload = build_gemini_transcribe_payload(
        audio_bytes,
        mime_type,
        model,
        mode,
        language_codes,
        custom_vocabulary,
        diarization,
        word_timestamps,
    );
    let body_bytes = serde_json::to_vec(&payload).map_err(|_| "encode_failed".to_owned())?;
    super::retry_stt_with_deadline("gemini_interactions", timeout, backoffs, |rem| {
        let agent = make_agent(rem);
        send_gemini_transcribe_once(&agent, &url, api_key, &body_bytes)
    })
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn transcribe_gemini_with_opts(
    base_url: &str,
    api_key: &str,
    model: &str,
    audio_bytes: &[u8],
    mime_type: &str,
    mode: GeminiTranscribeMode,
    language_codes: &[String],
    custom_vocabulary: &[String],
    diarization: bool,
    word_timestamps: bool,
    timeout: Duration,
    retry_429_backoffs: Option<&[Duration]>,
    sem: Option<(&super::MediaSemaphore, usize, Duration)>,
    on_retry: Option<&mut dyn FnMut(&str)>,
) -> std::result::Result<String, String> {
    let url = format!("{}/v1beta/interactions", base_url.trim_end_matches('/'));
    let payload = build_gemini_transcribe_payload(
        audio_bytes,
        mime_type,
        model,
        mode,
        language_codes,
        custom_vocabulary,
        diarization,
        word_timestamps,
    );
    let body_bytes = serde_json::to_vec(&payload).map_err(|_| "encode_failed".to_owned())?;
    super::retry_stt_with_budget_and_hooks(
        "gemini_interactions",
        timeout,
        super::STT_RETRY_BACKOFFS,
        retry_429_backoffs,
        super::MAX_STT_RETRY_AFTER,
        super::MAX_STT_RETRY_BUDGET,
        sem,
        on_retry,
        |rem| {
            let agent = super::build_media_http_agent(base_url, rem);
            send_gemini_transcribe_once(&agent, &url, api_key, &body_bytes)
        },
    )
}

#[allow(clippy::too_many_arguments)]
pub fn transcribe_gemini(
    base_url: &str,
    api_key: &str,
    model: &str,
    audio_bytes: &[u8],
    mime_type: &str,
    mode: GeminiTranscribeMode,
    language_codes: &[String],
    custom_vocabulary: &[String],
    diarization: bool,
    word_timestamps: bool,
    timeout: Duration,
) -> std::result::Result<String, String> {
    transcribe_gemini_with_opts(
        base_url,
        api_key,
        model,
        audio_bytes,
        mime_type,
        mode,
        language_codes,
        custom_vocabulary,
        diarization,
        word_timestamps,
        timeout,
        None,
        None,
        None,
    )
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
        http::{Request, Response},
        middleware::{Middleware, MiddlewareNext},
    };

    type CapturedGeminiReq = (String, Option<String>, Value);

    struct MockGemini {
        status: u16,
        resp_body: String,
        captured: Arc<Mutex<Vec<CapturedGeminiReq>>>,
    }

    impl Middleware for MockGemini {
        fn handle(
            &self,
            req: Request<SendBody>,
            _: MiddlewareNext,
        ) -> std::result::Result<Response<Body>, ureq::Error> {
            let uri = req.uri().to_string();
            let key = req
                .headers()
                .get("x-goog-api-key")
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned);
            let mut buf = Vec::new();
            let _ = req.into_body().into_reader().read_to_end(&mut buf);
            let json_body: Value = serde_json::from_slice(&buf).unwrap_or(Value::Null);
            self.captured.lock().unwrap().push((uri, key, json_body));
            Ok(Response::builder()
                .status(self.status)
                .body(Body::builder().data(self.resp_body.clone().into_bytes()))?)
        }
    }

    #[test]
    fn normalize_audio_mime_strips_opus_params_and_falls_back_to_ext() {
        assert_eq!(
            normalize_audio_mime(Some("audio/ogg; codecs=opus"), Path::new("voice.ogg")),
            "audio/ogg"
        );
        assert_eq!(
            normalize_audio_mime(Some("audio/mpeg"), Path::new("a.bin")),
            "audio/mp3"
        );
        assert_eq!(
            normalize_audio_mime(None, Path::new("note.m4a")),
            "audio/m4a"
        );
        assert_eq!(
            normalize_audio_mime(Some("application/octet-stream"), Path::new("x.opus")),
            "audio/ogg"
        );
    }

    #[test]
    fn extracts_output_text_outputs_and_steps_shapes() {
        assert_eq!(
            extract_gemini_interaction_text(&json!({"output_text": "hello world"})).as_deref(),
            Some("hello world")
        );
        assert_eq!(
            extract_gemini_interaction_text(&json!({
                "outputs": [{"type": "text", "text": "part one"}, {"type": "text", "text": "part two"}]
            }))
            .as_deref(),
            Some("part one\npart two")
        );
        assert_eq!(
            extract_gemini_interaction_text(&json!({
                "steps": [{"content": [{"type": "text", "text": "step text"}]}]
            }))
            .as_deref(),
            Some("step text")
        );
        assert_eq!(extract_gemini_interaction_text(&json!({})), None);
    }

    #[test]
    fn gemini_provider_sends_inline_audio_with_vocab_and_handles_errors() {
        let cap = Arc::new(Mutex::new(Vec::new()));
        let agent: Agent = Agent::config_builder()
            .http_status_as_error(false)
            .middleware(MockGemini {
                status: 200,
                resp_body: json!({
                    "steps": [{"type": "model_output", "content": [{"type": "text", "text": "Check BatonBird status"}]}]
                })
                .to_string(),
                captured: Arc::clone(&cap),
            })
            .build()
            .into();
        let text = transcribe_gemini_with_agent(
            &agent,
            "https://example.invalid/",
            "test-secret-key",
            DEFAULT_GEMINI_TRANSCRIBE_MODEL,
            b"OggS",
            "audio/ogg",
            GeminiTranscribeMode::Smart,
            &["zh-CN".to_owned(), "en-US".to_owned()],
            &["BatonBird".to_owned(), "AGY".to_owned()],
            false,
            false,
        )
        .unwrap();
        assert_eq!(text, "Check BatonBird status");
        let calls = cap.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, "https://example.invalid/v1beta/interactions");
        assert_eq!(calls[0].1.as_deref(), Some("test-secret-key"));
        assert_eq!(calls[0].2["model"], "gemini-3.5-transcribe");
        assert_eq!(calls[0].2["store"], false);
        assert_eq!(calls[0].2["input"][0]["type"], "audio");
        assert_eq!(calls[0].2["input"][0]["mime_type"], "audio/ogg");
        assert_eq!(calls[0].2["input"][0]["data"], "T2dnUw==");
        assert_eq!(
            calls[0].2["generation_config"]["transcription_config"]["mode"],
            "smart"
        );
        assert_eq!(
            calls[0].2["generation_config"]["transcription_config"]["custom_vocabulary"],
            json!(["BatonBird", "AGY"])
        );

        let err_agent: Agent = Agent::config_builder()
            .http_status_as_error(false)
            .middleware(MockGemini {
                status: 429,
                resp_body: "rate limited test-secret-key".to_owned(),
                captured: Arc::new(Mutex::new(Vec::new())),
            })
            .build()
            .into();
        let err = transcribe_gemini_with_agent(
            &err_agent,
            "https://example.invalid",
            "test-secret-key",
            DEFAULT_GEMINI_TRANSCRIBE_MODEL,
            b"OggS",
            "audio/ogg",
            GeminiTranscribeMode::Verbatim,
            &[],
            &[],
            false,
            false,
        )
        .unwrap_err();
        assert_eq!(err, "http_429");
        assert!(!err.contains("test-secret-key"));
    }

    type MockOutcome = std::result::Result<(u16, String, Option<String>), ()>;
    type MockOutcomeQueue = Arc<Mutex<std::collections::VecDeque<MockOutcome>>>;

    struct ScriptedGemini {
        outcomes: MockOutcomeQueue,
    }

    impl Middleware for ScriptedGemini {
        fn handle(
            &self,
            _req: Request<SendBody>,
            _: MiddlewareNext,
        ) -> std::result::Result<Response<Body>, ureq::Error> {
            match self.outcomes.lock().unwrap().pop_front().unwrap() {
                Ok((status, body, retry_after)) => {
                    let mut b = Response::builder().status(status);
                    if let Some(ra) = retry_after {
                        b = b.header("retry-after", ra);
                    }
                    Ok(b.body(Body::builder().data(body.into_bytes()))?)
                }
                Err(()) => Err(ureq::Error::Io(std::io::Error::new(
                    std::io::ErrorKind::ConnectionReset,
                    "reset",
                ))),
            }
        }
    }

    #[test]
    fn gemini_retries_transient_errors_with_fresh_agents_and_skips_4xx() {
        let fast_backoffs = [
            Duration::from_millis(5),
            Duration::from_millis(10),
            Duration::from_millis(15),
        ];

        // 1. First `network_error`, second `200` -> succeeds on attempt 2 with 2 fresh agents.
        let outcomes = Arc::new(Mutex::new(std::collections::VecDeque::from([
            Err(()),
            Ok((200, json!({"output_text": "recovered"}).to_string(), None)),
        ])));
        let mut agents_built = 0usize;
        let ok = transcribe_gemini_with_factory(
            "https://example.invalid",
            "k",
            DEFAULT_GEMINI_TRANSCRIBE_MODEL,
            b"OggS",
            "audio/ogg",
            GeminiTranscribeMode::Smart,
            &[],
            &[],
            false,
            false,
            Duration::from_secs(5),
            &fast_backoffs,
            |_| {
                agents_built += 1;
                Agent::config_builder()
                    .http_status_as_error(false)
                    .middleware(ScriptedGemini {
                        outcomes: Arc::clone(&outcomes),
                    })
                    .build()
                    .into()
            },
        )
        .unwrap();
        assert_eq!(ok, "recovered");
        assert_eq!(agents_built, 2);

        // 2. `429` (+ Retry-After) -> `429` -> `503` -> `200` succeeds on 4th attempt.
        let outcomes = Arc::new(Mutex::new(std::collections::VecDeque::from([
            Ok((429, String::new(), Some("1".to_owned()))),
            Ok((429, String::new(), None)),
            Ok((503, String::new(), None)),
            Ok((200, json!({"output_text": "fourth-time"}).to_string(), None)),
        ])));
        let mut agents_built = 0usize;
        let started_4 = std::time::Instant::now();
        let ok4 = transcribe_gemini_with_factory(
            "https://example.invalid",
            "k",
            DEFAULT_GEMINI_TRANSCRIBE_MODEL,
            b"OggS",
            "audio/ogg",
            GeminiTranscribeMode::Smart,
            &[],
            &[],
            false,
            false,
            Duration::from_secs(5),
            &fast_backoffs,
            |_| {
                agents_built += 1;
                Agent::config_builder()
                    .http_status_as_error(false)
                    .middleware(ScriptedGemini {
                        outcomes: Arc::clone(&outcomes),
                    })
                    .build()
                    .into()
            },
        )
        .unwrap();
        assert_eq!(ok4, "fourth-time");
        assert_eq!(agents_built, 4);
        assert!(started_4.elapsed() >= Duration::from_millis(900));

        // 2b. All 4 attempts return `429` -> preserves exact `"http_429"`.
        let outcomes = Arc::new(Mutex::new(std::collections::VecDeque::from([
            Ok((429, String::new(), None)),
            Ok((429, String::new(), None)),
            Ok((429, String::new(), None)),
            Ok((429, String::new(), None)),
        ])));
        let mut agents_built = 0usize;
        let err_429 = transcribe_gemini_with_factory(
            "https://example.invalid",
            "k",
            DEFAULT_GEMINI_TRANSCRIBE_MODEL,
            b"OggS",
            "audio/ogg",
            GeminiTranscribeMode::Smart,
            &[],
            &[],
            false,
            false,
            Duration::from_secs(5),
            &fast_backoffs,
            |_| {
                agents_built += 1;
                Agent::config_builder()
                    .http_status_as_error(false)
                    .middleware(ScriptedGemini {
                        outcomes: Arc::clone(&outcomes),
                    })
                    .build()
                    .into()
            },
        )
        .unwrap_err();
        assert_eq!(err_429, "http_429");
        assert_eq!(agents_built, 4);

        // 3. Non-retryable client 4xx errors fail immediately with 0 retries.
        for status in [400u16, 401, 403, 404, 413, 415] {
            let outcomes = Arc::new(Mutex::new(std::collections::VecDeque::from([Ok((
                status,
                String::new(),
                None,
            ))])));
            let mut agents_built = 0usize;
            let err = transcribe_gemini_with_factory(
                "https://example.invalid",
                "k",
                DEFAULT_GEMINI_TRANSCRIBE_MODEL,
                b"OggS",
                "audio/ogg",
                GeminiTranscribeMode::Smart,
                &[],
                &[],
                false,
                false,
                Duration::from_secs(5),
                &fast_backoffs,
                |_| {
                    agents_built += 1;
                    Agent::config_builder()
                        .http_status_as_error(false)
                        .middleware(ScriptedGemini {
                            outcomes: Arc::clone(&outcomes),
                        })
                        .build()
                        .into()
                },
            )
            .unwrap_err();
            assert_eq!(err, format!("http_{status}"));
            assert_eq!(agents_built, 1, "must not retry status {status}");
        }

        // 4. Total timeout budget prevents sleeping past `timeout`.
        let outcomes = Arc::new(Mutex::new(std::collections::VecDeque::from([Err(())])));
        let mut agents_built = 0usize;
        let started = std::time::Instant::now();
        let err = transcribe_gemini_with_factory(
            "https://example.invalid",
            "k",
            DEFAULT_GEMINI_TRANSCRIBE_MODEL,
            b"OggS",
            "audio/ogg",
            GeminiTranscribeMode::Smart,
            &[],
            &[],
            false,
            false,
            Duration::from_millis(40),
            super::super::STT_RETRY_BACKOFFS,
            |_| {
                agents_built += 1;
                Agent::config_builder()
                    .http_status_as_error(false)
                    .middleware(ScriptedGemini {
                        outcomes: Arc::clone(&outcomes),
                    })
                    .build()
                    .into()
            },
        )
        .unwrap_err();
        assert_eq!(err, "network_error");
        assert_eq!(agents_built, 1);
        assert!(started.elapsed() < Duration::from_millis(250));
    }
}

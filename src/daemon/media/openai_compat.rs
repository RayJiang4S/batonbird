//! OpenAI-compatible `/audio/transcriptions` multipart STT provider.
use serde_json::Value;
use std::time::Duration;
use ureq::Agent;

pub const DEFAULT_OPENAI_BASE_URL: &str = "https://api.openai.com/v1";

fn contains_bytes(haystack: &[u8], needle: &[u8]) -> bool {
    !needle.is_empty() && haystack.windows(needle.len()).any(|w| w == needle)
}

fn sanitize_multipart_filename(raw: &str) -> String {
    let cleaned: String = raw
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
        .take(96)
        .collect();
    if cleaned.is_empty() {
        "voice.ogg".to_owned()
    } else {
        cleaned
    }
}

fn push_text_field(body: &mut Vec<u8>, boundary: &str, name: &str, value: &str) {
    body.extend_from_slice(
        format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"{name}\"\r\n\r\n{value}\r\n"
        )
        .as_bytes(),
    );
}

pub fn build_audio_multipart_body(
    filename: &str,
    mime_type: &str,
    audio_bytes: &[u8],
    model: &str,
    language: Option<&str>,
    prompt: Option<&str>,
) -> Option<(String, Vec<u8>)> {
    if mime_type.contains(['\r', '\n']) || model.contains(['\r', '\n']) {
        return None;
    }
    let safe_name = sanitize_multipart_filename(filename);
    let mut suffix = 0u32;
    let boundary = loop {
        let cand = if suffix == 0 {
            "----BatonBirdMediaBoundary9M4K2X".to_owned()
        } else {
            format!("----BatonBirdMediaBoundary9M4K2X{suffix}")
        };
        if !contains_bytes(audio_bytes, cand.as_bytes())
            && prompt.is_none_or(|p| !contains_bytes(p.as_bytes(), cand.as_bytes()))
        {
            break cand;
        }
        suffix = suffix.checked_add(1)?;
    };
    let mut body = Vec::with_capacity(audio_bytes.len() + 512);
    push_text_field(&mut body, &boundary, "model", model);
    if let Some(lang) = language.map(str::trim).filter(|s| !s.is_empty()) {
        push_text_field(&mut body, &boundary, "language", lang);
    }
    if let Some(p) = prompt.map(str::trim).filter(|s| !s.is_empty()) {
        push_text_field(&mut body, &boundary, "prompt", p);
    }
    body.extend_from_slice(
        format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"{safe_name}\"\r\nContent-Type: {mime_type}\r\n\r\n"
        )
        .as_bytes(),
    );
    body.extend_from_slice(audio_bytes);
    body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
    Some((boundary, body))
}

pub fn parse_openai_transcript_body(raw: &[u8]) -> Option<String> {
    let trimmed = std::str::from_utf8(raw).ok()?.trim();
    if trimmed.is_empty() {
        return None;
    }
    if trimmed.starts_with('{')
        && let Ok(val) = serde_json::from_str::<Value>(trimmed)
    {
        return val
            .get("text")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
    }
    Some(trimmed.to_owned())
}

fn send_openai_transcribe_once(
    agent: &Agent,
    url: &str,
    api_key: Option<&str>,
    content_type: &str,
    body: &[u8],
) -> std::result::Result<String, super::SttAttemptError> {
    let mut req = agent.post(url).header("content-type", content_type);
    if let Some(key) = api_key.map(str::trim).filter(|s| !s.is_empty()) {
        req = req.header("authorization", &format!("Bearer {key}"));
    }
    let mut resp = req
        .send(body)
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
    parse_openai_transcript_body(&raw)
        .ok_or_else(|| super::SttAttemptError::new("empty_transcript"))
}

#[allow(clippy::too_many_arguments)]
pub fn transcribe_openai_with_agent(
    agent: &Agent,
    base_url: &str,
    api_key: Option<&str>,
    model: &str,
    filename: &str,
    mime_type: &str,
    audio_bytes: &[u8],
    language: Option<&str>,
    prompt: Option<&str>,
) -> std::result::Result<String, String> {
    let (boundary, body) =
        build_audio_multipart_body(filename, mime_type, audio_bytes, model, language, prompt)
            .ok_or_else(|| "encode_failed".to_owned())?;
    let url = format!("{}/audio/transcriptions", base_url.trim_end_matches('/'));
    let ct = format!("multipart/form-data; boundary={boundary}");
    send_openai_transcribe_once(agent, &url, api_key, &ct, &body).map_err(|e| e.code)
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
fn transcribe_openai_with_factory<F>(
    base_url: &str,
    api_key: Option<&str>,
    model: &str,
    filename: &str,
    mime_type: &str,
    audio_bytes: &[u8],
    language: Option<&str>,
    prompt: Option<&str>,
    timeout: Duration,
    backoffs: &[Duration],
    mut make_agent: F,
) -> std::result::Result<String, String>
where
    F: FnMut(Duration) -> Agent,
{
    let (boundary, body) =
        build_audio_multipart_body(filename, mime_type, audio_bytes, model, language, prompt)
            .ok_or_else(|| "encode_failed".to_owned())?;
    let url = format!("{}/audio/transcriptions", base_url.trim_end_matches('/'));
    let ct = format!("multipart/form-data; boundary={boundary}");
    super::retry_stt_with_deadline("openai_compatible", timeout, backoffs, |rem| {
        let agent = make_agent(rem);
        send_openai_transcribe_once(&agent, &url, api_key, &ct, &body)
    })
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn transcribe_openai_with_opts(
    base_url: &str,
    api_key: Option<&str>,
    model: &str,
    filename: &str,
    mime_type: &str,
    audio_bytes: &[u8],
    language: Option<&str>,
    prompt: Option<&str>,
    timeout: Duration,
    retry_429_backoffs: Option<&[Duration]>,
    sem: Option<(&super::MediaSemaphore, usize, Duration)>,
    on_retry: Option<&mut dyn FnMut(&str)>,
) -> std::result::Result<String, String> {
    let (boundary, body) =
        build_audio_multipart_body(filename, mime_type, audio_bytes, model, language, prompt)
            .ok_or_else(|| "encode_failed".to_owned())?;
    let url = format!("{}/audio/transcriptions", base_url.trim_end_matches('/'));
    let ct = format!("multipart/form-data; boundary={boundary}");
    super::retry_stt_with_budget_and_hooks(
        "openai_compatible",
        timeout,
        super::STT_RETRY_BACKOFFS,
        retry_429_backoffs,
        super::MAX_STT_RETRY_AFTER,
        super::MAX_STT_RETRY_BUDGET,
        sem,
        on_retry,
        |rem| {
            let agent = super::build_media_http_agent(base_url, rem);
            send_openai_transcribe_once(&agent, &url, api_key, &ct, &body)
        },
    )
}

#[allow(clippy::too_many_arguments)]
pub fn transcribe_openai(
    base_url: &str,
    api_key: Option<&str>,
    model: &str,
    filename: &str,
    mime_type: &str,
    audio_bytes: &[u8],
    language: Option<&str>,
    prompt: Option<&str>,
    timeout: Duration,
) -> std::result::Result<String, String> {
    transcribe_openai_with_opts(
        base_url,
        api_key,
        model,
        filename,
        mime_type,
        audio_bytes,
        language,
        prompt,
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

    type CapturedOaiReq = (String, Option<String>, Option<String>, String);

    struct MockOpenAi {
        status: u16,
        body: String,
        captured: Arc<Mutex<Vec<CapturedOaiReq>>>,
    }

    impl Middleware for MockOpenAi {
        fn handle(
            &self,
            req: Request<SendBody>,
            _: MiddlewareNext,
        ) -> std::result::Result<Response<Body>, ureq::Error> {
            let uri = req.uri().to_string();
            let auth = req
                .headers()
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned);
            let ct = req
                .headers()
                .get("content-type")
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned);
            let mut buf = Vec::new();
            let _ = req.into_body().into_reader().read_to_end(&mut buf);
            self.captured.lock().unwrap().push((
                uri,
                auth,
                ct,
                String::from_utf8_lossy(&buf).into_owned(),
            ));
            Ok(Response::builder()
                .status(self.status)
                .body(Body::builder().data(self.body.clone().into_bytes()))?)
        }
    }

    #[test]
    fn openai_compat_sends_multipart_and_parses_json_or_plain_text() {
        let cap = Arc::new(Mutex::new(Vec::new()));
        let agent: Agent = Agent::config_builder()
            .http_status_as_error(false)
            .middleware(MockOpenAi {
                status: 200,
                body: r#"{"text":"Hello from Whisper"}"#.to_owned(),
                captured: Arc::clone(&cap),
            })
            .build()
            .into();
        let text = transcribe_openai_with_agent(
            &agent,
            "https://api.example.invalid/v1/",
            Some("sk-test"),
            "gpt-4o-transcribe",
            "voice message.ogg",
            "audio/ogg",
            b"OggS123",
            Some("zh"),
            Some("BatonBird, AGY"),
        )
        .unwrap();
        assert_eq!(text, "Hello from Whisper");
        let calls = cap.lock().unwrap();
        assert_eq!(
            calls[0].0,
            "https://api.example.invalid/v1/audio/transcriptions"
        );
        assert_eq!(calls[0].1.as_deref(), Some("Bearer sk-test"));
        assert!(
            calls[0]
                .2
                .as_deref()
                .unwrap()
                .starts_with("multipart/form-data; boundary=")
        );
        assert!(
            calls[0]
                .3
                .contains("name=\"model\"\r\n\r\ngpt-4o-transcribe")
        );
        assert!(calls[0].3.contains("name=\"language\"\r\n\r\nzh"));
        assert!(calls[0].3.contains("name=\"prompt\"\r\n\r\nBatonBird, AGY"));
        assert!(calls[0].3.contains("filename=\"voicemessage.ogg\""));

        let plain_agent: Agent = Agent::config_builder()
            .http_status_as_error(false)
            .middleware(MockOpenAi {
                status: 200,
                body: "plain text result\n".to_owned(),
                captured: Arc::new(Mutex::new(Vec::new())),
            })
            .build()
            .into();
        let plain = transcribe_openai_with_agent(
            &plain_agent,
            "http://127.0.0.1:8000/v1",
            None,
            "whisper-large-v3",
            "a.ogg",
            "audio/ogg",
            b"OggS",
            None,
            None,
        )
        .unwrap();
        assert_eq!(plain, "plain text result");

        let err_agent: Agent = Agent::config_builder()
            .http_status_as_error(false)
            .middleware(MockOpenAi {
                status: 503,
                body: "boom sk-test".to_owned(),
                captured: Arc::new(Mutex::new(Vec::new())),
            })
            .build()
            .into();
        let err = transcribe_openai_with_agent(
            &err_agent,
            "https://api.example.invalid/v1",
            Some("sk-test"),
            "gpt-4o-transcribe",
            "a.ogg",
            "audio/ogg",
            b"OggS",
            None,
            None,
        )
        .unwrap_err();
        assert_eq!(err, "http_503");
        assert!(!err.contains("sk-test"));
    }

    type MockOutcome = std::result::Result<(u16, String, Option<String>), ()>;
    type MockOutcomeQueue = Arc<Mutex<std::collections::VecDeque<MockOutcome>>>;

    struct ScriptedOpenAi {
        outcomes: MockOutcomeQueue,
    }

    impl Middleware for ScriptedOpenAi {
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
    fn openai_retries_transient_errors_with_fresh_agents_and_skips_401() {
        let fast_backoffs = [
            Duration::from_millis(5),
            Duration::from_millis(10),
            Duration::from_millis(15),
        ];

        // 1. First `network_error`, second `200` -> succeeds on attempt 2.
        let outcomes = Arc::new(Mutex::new(std::collections::VecDeque::from([
            Err(()),
            Ok((200, r#"{"text":"ok-after-net"}"#.to_owned(), None)),
        ])));
        let mut agents_built = 0usize;
        let ok = transcribe_openai_with_factory(
            "https://api.example.invalid/v1",
            Some("sk-test"),
            "gpt-4o-transcribe",
            "a.ogg",
            "audio/ogg",
            b"OggS",
            None,
            None,
            Duration::from_secs(5),
            &fast_backoffs,
            |_| {
                agents_built += 1;
                Agent::config_builder()
                    .http_status_as_error(false)
                    .middleware(ScriptedOpenAi {
                        outcomes: Arc::clone(&outcomes),
                    })
                    .build()
                    .into()
            },
        )
        .unwrap();
        assert_eq!(ok, "ok-after-net");
        assert_eq!(agents_built, 2);

        // 2. `401` fails immediately without retry.
        let outcomes = Arc::new(Mutex::new(std::collections::VecDeque::from([Ok((
            401,
            String::new(),
            None,
        ))])));
        let mut agents_built = 0usize;
        let err = transcribe_openai_with_factory(
            "https://api.example.invalid/v1",
            Some("sk-test"),
            "gpt-4o-transcribe",
            "a.ogg",
            "audio/ogg",
            b"OggS",
            None,
            None,
            Duration::from_secs(5),
            &fast_backoffs,
            |_| {
                agents_built += 1;
                Agent::config_builder()
                    .http_status_as_error(false)
                    .middleware(ScriptedOpenAi {
                        outcomes: Arc::clone(&outcomes),
                    })
                    .build()
                    .into()
            },
        )
        .unwrap_err();
        assert_eq!(err, "http_401");
        assert_eq!(agents_built, 1);

        // 3. `429` (+ Retry-After) -> `429` -> `502` -> `200` retries and succeeds on 4th attempt.
        let outcomes = Arc::new(Mutex::new(std::collections::VecDeque::from([
            Ok((429, String::new(), Some("1".to_owned()))),
            Ok((429, String::new(), None)),
            Ok((502, String::new(), None)),
            Ok((200, r#"{"text":"ok-4th"}"#.to_owned(), None)),
        ])));
        let mut agents_built = 0usize;
        let started_4 = std::time::Instant::now();
        let ok2 = transcribe_openai_with_factory(
            "https://api.example.invalid/v1",
            Some("sk-test"),
            "gpt-4o-transcribe",
            "a.ogg",
            "audio/ogg",
            b"OggS",
            None,
            None,
            Duration::from_secs(5),
            &fast_backoffs,
            |_| {
                agents_built += 1;
                Agent::config_builder()
                    .http_status_as_error(false)
                    .middleware(ScriptedOpenAi {
                        outcomes: Arc::clone(&outcomes),
                    })
                    .build()
                    .into()
            },
        )
        .unwrap();
        assert_eq!(ok2, "ok-4th");
        assert_eq!(agents_built, 4);
        assert!(started_4.elapsed() >= Duration::from_millis(900));

        // 4. All 4 attempts return `429` -> preserves exact `"http_429"`.
        let outcomes = Arc::new(Mutex::new(std::collections::VecDeque::from([
            Ok((429, String::new(), None)),
            Ok((429, String::new(), None)),
            Ok((429, String::new(), None)),
            Ok((429, String::new(), None)),
        ])));
        let mut agents_built = 0usize;
        let err_429 = transcribe_openai_with_factory(
            "https://api.example.invalid/v1",
            Some("sk-test"),
            "gpt-4o-transcribe",
            "a.ogg",
            "audio/ogg",
            b"OggS",
            None,
            None,
            Duration::from_secs(5),
            &fast_backoffs,
            |_| {
                agents_built += 1;
                Agent::config_builder()
                    .http_status_as_error(false)
                    .middleware(ScriptedOpenAi {
                        outcomes: Arc::clone(&outcomes),
                    })
                    .build()
                    .into()
            },
        )
        .unwrap_err();
        assert_eq!(err_429, "http_429");
        assert_eq!(agents_built, 4);
    }
}

use axum::http::{HeaderMap, HeaderValue};
use serde::de::IgnoredAny;
use serde::{Deserialize, Deserializer};
use sha2::{Digest, Sha256};
use uuid::Uuid;

pub const OPENCODE_SESSION_HEADER: &str = "x-opencode-session";
pub const QODER_SESSION_HEADER: &str = "session-id";
pub const DERIVED_SESSION_PREFIX: &str = "ses_qoder_";
pub const PROBE_SESSION_PREFIX: &str = "ses_qoro_probe_";

const MAX_OPENCODE_SESSION_LEN: usize = 160;
const MAX_NATIVE_SESSION_LEN: usize = 256;
const MAX_VALIDATION_PROBE_BYTES: usize = 16 * 1024;
const VALIDATION_MAX_TOKENS: u64 = 16;

pub const DIAGNOSTIC_CANDIDATES: [&str; 4] = [
    QODER_SESSION_HEADER,
    OPENCODE_SESSION_HEADER,
    "x-session-id",
    "x-qoder-session-id",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionSource {
    Caller,
    QoderDerived,
    ValidationProbe,
}

impl SessionSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Caller => "caller",
            Self::QoderDerived => "qoder_session_id",
            Self::ValidationProbe => "validation_probe",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedSession {
    pub id: String,
    pub source: SessionSource,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionError {
    Missing,
    Invalid,
}

pub fn resolve(headers: &HeaderMap) -> Result<ResolvedSession, SessionError> {
    if let Some(value) = single_header(headers, OPENCODE_SESSION_HEADER)? {
        let value = value.to_str().map_err(|_| SessionError::Invalid)?;
        if !is_valid_opencode_session(value) {
            return Err(SessionError::Invalid);
        }
        return Ok(ResolvedSession {
            id: value.to_owned(),
            source: SessionSource::Caller,
        });
    }

    if let Some(value) = single_header(headers, QODER_SESSION_HEADER)? {
        let value = value.to_str().map_err(|_| SessionError::Invalid)?;
        if !is_valid_native_session(value) {
            return Err(SessionError::Invalid);
        }
        return Ok(ResolvedSession {
            id: derive_qoder_session(value),
            source: SessionSource::QoderDerived,
        });
    }

    Err(SessionError::Missing)
}

fn single_header<'a>(
    headers: &'a HeaderMap,
    name: &str,
) -> Result<Option<&'a HeaderValue>, SessionError> {
    let mut values = headers.get_all(name).iter();
    let first = values.next();
    match (first, values.next()) {
        (None, _) => Ok(None),
        (Some(value), None) => Ok(Some(value)),
        (Some(_), Some(_)) => Err(SessionError::Invalid),
    }
}

fn is_valid_opencode_session(value: &str) -> bool {
    if value.len() <= 4 || value.len() > MAX_OPENCODE_SESSION_LEN {
        return false;
    }
    let Some(rest) = value.strip_prefix("ses_") else {
        return false;
    };
    rest.bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
}

fn is_valid_native_session(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_NATIVE_SESSION_LEN
        && value.bytes().all(|byte| (0x21..=0x7e).contains(&byte))
}

pub fn derive_qoder_session(native_id: &str) -> String {
    let digest = Sha256::digest(native_id.as_bytes());
    let mut derived = String::with_capacity(DERIVED_SESSION_PREFIX.len() + digest.len() * 2);
    derived.push_str(DERIVED_SESSION_PREFIX);
    const HEX: &[u8; 16] = b"0123456789abcdef";
    for byte in digest {
        derived.push(HEX[(byte >> 4) as usize] as char);
        derived.push(HEX[(byte & 0x0f) as usize] as char);
    }
    derived
}

pub fn validation_probe_session() -> ResolvedSession {
    ResolvedSession {
        id: format!("{PROBE_SESSION_PREFIX}{}", Uuid::new_v4().simple()),
        source: SessionSource::ValidationProbe,
    }
}

#[derive(Deserialize)]
struct ValidationProbe {
    model: String,
    stream: bool,
    stream_options: ValidationStreamOptions,
    max_tokens: u64,
    #[serde(default, deserialize_with = "deserialize_non_empty_tools")]
    tools: bool,
    #[serde(default, deserialize_with = "deserialize_present")]
    reasoning_effort: bool,
    messages: [ValidationMessage; 2],
}

#[derive(Deserialize)]
struct ValidationStreamOptions {
    include_usage: bool,
}

#[derive(Deserialize)]
struct ValidationMessage {
    role: String,
    content: String,
}

fn deserialize_non_empty_tools<'de, D>(deserializer: D) -> Result<bool, D::Error>
where
    D: Deserializer<'de>,
{
    let tools = Vec::<IgnoredAny>::deserialize(deserializer)?;
    Ok(!tools.is_empty())
}

fn deserialize_present<'de, D>(deserializer: D) -> Result<bool, D::Error>
where
    D: Deserializer<'de>,
{
    let _ = IgnoredAny::deserialize(deserializer)?;
    Ok(true)
}

// Qoder Desktop's BYOK check is a standalone inference request outside any
// Qoder conversation. Observed shape in Qoder 0.6.11 / qodercli 1.2.3:
// sessionless, streaming with usage, max_tokens 16, no tools or reasoning
// effort, and one text system message followed by one text user message.
// Compare request fields only; the prompt text isn't a validation signal.
pub fn is_validation_probe(body: &[u8]) -> bool {
    if body.len() > MAX_VALIDATION_PROBE_BYTES {
        return false;
    }
    let Ok(probe) = serde_json::from_slice::<ValidationProbe>(body) else {
        return false;
    };
    let _ = (&probe.messages[0].content, &probe.messages[1].content);
    !probe.model.is_empty()
        && probe.stream
        && probe.stream_options.include_usage
        && probe.max_tokens == VALIDATION_MAX_TOKENS
        && !probe.tools
        && !probe.reasoning_effort
        && probe.messages[0].role == "system"
        && probe.messages[1].role == "user"
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    #[test]
    fn derives_stable_distinct_namespaced_ids() {
        let one = derive_qoder_session("conversation-a");
        let two = derive_qoder_session("conversation-a");
        let other = derive_qoder_session("conversation-b");

        assert_eq!(one, two);
        assert_ne!(one, other);
        assert!(one.starts_with(DERIVED_SESSION_PREFIX));
        assert_eq!(one.len(), DERIVED_SESSION_PREFIX.len() + 64);
        assert!(
            one[DERIVED_SESSION_PREFIX.len()..]
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
        );
        assert!(!one.contains("conversation-a"));
    }

    #[test]
    fn resolves_existing_header_and_native_header() {
        let mut headers = HeaderMap::new();
        headers.insert(
            OPENCODE_SESSION_HEADER,
            HeaderValue::from_static("ses_existing_123"),
        );
        headers.insert(
            QODER_SESSION_HEADER,
            HeaderValue::from_static("native-chat-id"),
        );
        let resolved = resolve(&headers).expect("valid session");
        assert_eq!(resolved.source, SessionSource::Caller);
        assert_eq!(resolved.id, "ses_existing_123");

        headers.remove(OPENCODE_SESSION_HEADER);
        let resolved = resolve(&headers).expect("valid native session");
        assert_eq!(resolved.source, SessionSource::QoderDerived);
        assert_eq!(resolved.id, derive_qoder_session("native-chat-id"));
    }

    #[test]
    fn rejects_missing_or_malformed_sessions() {
        let headers = HeaderMap::new();
        assert_eq!(resolve(&headers), Err(SessionError::Missing));

        let mut headers = HeaderMap::new();
        headers.insert(
            OPENCODE_SESSION_HEADER,
            HeaderValue::from_static("not-ses-format"),
        );
        assert_eq!(resolve(&headers), Err(SessionError::Invalid));

        let mut headers = HeaderMap::new();
        headers.insert(QODER_SESSION_HEADER, HeaderValue::from_static("bad id"));
        assert_eq!(resolve(&headers), Err(SessionError::Invalid));

        let mut headers = HeaderMap::new();
        headers.append(QODER_SESSION_HEADER, HeaderValue::from_static("one"));
        headers.append(QODER_SESSION_HEADER, HeaderValue::from_static("two"));
        assert_eq!(resolve(&headers), Err(SessionError::Invalid));
    }

    #[test]
    fn recognizes_observed_qoder_validation_probe_shape() {
        let probe = br#"{"model":"deepseek-v4.1-flash","messages":[{"role":"system","content":"Reply with OK."},{"role":"user","content":"Connection check."}],"stream":true,"stream_options":{"include_usage":true},"max_tokens":16}"#;
        assert!(is_validation_probe(probe));

        let ordinary_chat = br#"{"model":"deepseek-v4.1-flash","messages":[{"role":"system","content":"Reply with OK."},{"role":"user","content":"hello"}],"stream":true,"max_tokens":64,"reasoning_effort":"high"}"#;
        assert!(!is_validation_probe(ordinary_chat));

        let probe_with_empty_tools = br#"{"model":"deepseek-v4.1-flash","messages":[{"role":"system","content":"Reply \"OK\"."},{"role":"user","content":"Check"}],"stream":true,"stream_options":{"include_usage":true},"max_tokens":16,"tools":[]}"#;
        assert!(is_validation_probe(probe_with_empty_tools));

        let with_tools = br#"{"model":"test","messages":[{"role":"system","content":"a"},{"role":"user","content":"b"}],"stream":true,"stream_options":{"include_usage":true},"max_tokens":16,"tools":[{}]}"#;
        assert!(!is_validation_probe(with_tools));

        let with_null_tools = br#"{"model":"test","messages":[{"role":"system","content":"a"},{"role":"user","content":"b"}],"stream":true,"stream_options":{"include_usage":true},"max_tokens":16,"tools":null}"#;
        assert!(!is_validation_probe(with_null_tools));

        let with_null_reasoning = br#"{"model":"test","messages":[{"role":"system","content":"a"},{"role":"user","content":"b"}],"stream":true,"stream_options":{"include_usage":true},"max_tokens":16,"reasoning_effort":null}"#;
        assert!(!is_validation_probe(with_null_reasoning));

        let oversized_content = "a".repeat(MAX_VALIDATION_PROBE_BYTES);
        let oversized = format!(
            r#"{{"model":"test","messages":[{{"role":"system","content":"{oversized_content}"}},{{"role":"user","content":"b"}}],"stream":true,"stream_options":{{"include_usage":true}},"max_tokens":16}}"#
        );
        assert!(!is_validation_probe(oversized.as_bytes()));

        let wrong_roles = br#"{"model":"test","messages":[{"role":"user","content":"a"},{"role":"user","content":"b"}],"stream":true,"stream_options":{"include_usage":true},"max_tokens":16}"#;
        assert!(!is_validation_probe(wrong_roles));

        assert!(!is_validation_probe(b"not json"));
    }

    #[test]
    fn validation_probe_ids_are_unique() {
        let one = validation_probe_session();
        let two = validation_probe_session();
        assert_eq!(one.source, SessionSource::ValidationProbe);
        assert_eq!(two.source, SessionSource::ValidationProbe);
        assert_ne!(one.id, two.id);
        assert!(one.id.starts_with(PROBE_SESSION_PREFIX));
        assert_eq!(one.id.len(), PROBE_SESSION_PREFIX.len() + 32);
        assert!(is_valid_opencode_session(&one.id));
    }
}

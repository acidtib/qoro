use axum::http::{HeaderMap, HeaderName, HeaderValue, header};

use crate::error::ProxyError;
use crate::session::{OPENCODE_SESSION_HEADER, ResolvedSession};

pub const USER_AGENT: &str = concat!(
    "qoro/",
    env!("CARGO_PKG_VERSION"),
    " (Qoder Desktop adapter)"
);

const MAX_BEARER_LEN: usize = 8192;

pub fn require_bearer(headers: &HeaderMap) -> Result<HeaderValue, ProxyError> {
    single_optional(headers, header::AUTHORIZATION)?
        .map(|value| parse_bearer(&value))
        .transpose()?
        .ok_or_else(ProxyError::unauthorized)
}

pub fn optional_bearer(headers: &HeaderMap) -> Result<Option<HeaderValue>, ProxyError> {
    single_optional(headers, header::AUTHORIZATION)?
        .map(|value| parse_bearer(&value))
        .transpose()
}

fn parse_bearer(value: &HeaderValue) -> Result<HeaderValue, ProxyError> {
    let raw = value.to_str().map_err(|_| ProxyError::unauthorized())?;
    let Some((scheme, rest)) = raw.split_once(' ') else {
        return Err(ProxyError::unauthorized());
    };
    if !scheme.eq_ignore_ascii_case("Bearer") {
        return Err(ProxyError::unauthorized());
    }
    let token = rest.trim_start_matches(' ');
    if token.is_empty()
        || token.len() > MAX_BEARER_LEN
        || !token.bytes().all(|byte| (0x21..=0x7e).contains(&byte))
    {
        return Err(ProxyError::unauthorized());
    }
    let mut normalized = String::with_capacity(7 + token.len());
    normalized.push_str("Bearer ");
    normalized.push_str(token);
    let mut header = HeaderValue::from_str(&normalized).map_err(|_| ProxyError::unauthorized())?;
    header.set_sensitive(true);
    Ok(header)
}

pub fn validate_chat_headers(incoming: &HeaderMap) -> Result<(), ProxyError> {
    let _ = single_optional(incoming, header::CONTENT_TYPE)?;
    Ok(())
}

pub fn chat_upstream_headers(
    incoming: &HeaderMap,
    session: &ResolvedSession,
    authorization: HeaderValue,
) -> Result<HeaderMap, ProxyError> {
    let mut headers = HeaderMap::new();
    headers.insert(header::AUTHORIZATION, authorization);
    copy_optional(incoming, &mut headers, header::CONTENT_TYPE)?;
    copy_accept(incoming, &mut headers);
    headers.insert(header::USER_AGENT, HeaderValue::from_static(USER_AGENT));
    headers.insert(
        header::ACCEPT_ENCODING,
        HeaderValue::from_static("identity"),
    );
    let mut session_value =
        HeaderValue::from_str(&session.id).map_err(|_| ProxyError::invalid_session())?;
    session_value.set_sensitive(true);
    headers.insert(
        HeaderName::from_static(OPENCODE_SESSION_HEADER),
        session_value,
    );
    Ok(headers)
}

pub fn models_upstream_headers(
    incoming: &HeaderMap,
    authorization: Option<HeaderValue>,
) -> HeaderMap {
    let mut headers = HeaderMap::new();
    if let Some(authorization) = authorization {
        headers.insert(header::AUTHORIZATION, authorization);
    }
    copy_accept(incoming, &mut headers);
    headers.insert(header::USER_AGENT, HeaderValue::from_static(USER_AGENT));
    headers.insert(
        header::ACCEPT_ENCODING,
        HeaderValue::from_static("identity"),
    );
    headers
}

fn copy_accept(incoming: &HeaderMap, target: &mut HeaderMap) {
    for value in incoming.get_all(header::ACCEPT) {
        target.append(header::ACCEPT, value.clone());
    }
}

fn copy_optional(
    incoming: &HeaderMap,
    target: &mut HeaderMap,
    name: HeaderName,
) -> Result<(), ProxyError> {
    if let Some(value) = single_optional(incoming, name.clone())? {
        target.insert(name, value);
    }
    Ok(())
}

fn single_optional(
    headers: &HeaderMap,
    name: impl AsRef<str>,
) -> Result<Option<HeaderValue>, ProxyError> {
    let mut values = headers.get_all(name.as_ref()).iter();
    let first = values.next();
    match (first, values.next()) {
        (None, _) => Ok(None),
        (Some(value), None) => Ok(Some(value.clone())),
        (Some(_), Some(_)) => Err(ProxyError::bad_request(
            "Duplicate request headers are not allowed.",
        )),
    }
}

pub fn filter_response_headers(upstream: &HeaderMap) -> HeaderMap {
    let mut nominated = Vec::new();
    for value in upstream.get_all(header::CONNECTION) {
        if let Ok(value) = value.to_str() {
            for token in value.split(',') {
                let token = token.trim().to_ascii_lowercase();
                if !token.is_empty() {
                    nominated.push(token);
                }
            }
        }
    }

    let mut filtered = HeaderMap::new();
    for (name, value) in upstream {
        let lower = name.as_str();
        if is_hop_by_hop(lower) || nominated.iter().any(|item| item == lower) {
            continue;
        }
        if !is_allowed_response_header(lower) {
            continue;
        }
        filtered.append(name.clone(), value.clone());
    }
    filtered
}

fn is_hop_by_hop(name: &str) -> bool {
    matches!(
        name,
        "connection"
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "proxy-connection"
            | "te"
            | "trailer"
            | "transfer-encoding"
            | "upgrade"
            | "content-length"
    )
}

fn is_allowed_response_header(name: &str) -> bool {
    matches!(
        name,
        "content-type"
            | "content-encoding"
            | "cache-control"
            | "etag"
            | "last-modified"
            | "expires"
            | "vary"
            | "pragma"
            | "retry-after"
            | "retry-after-ms"
            | "x-request-id"
            | "request-id"
            | "x-qoder-request-id"
    ) || name.starts_with("x-ratelimit-")
        || name.starts_with("x-rate-limit-")
        || name.starts_with("ratelimit-")
        || name.starts_with("rate-limit-")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session::SessionSource;

    #[test]
    fn bearer_is_validated_and_normalized() {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("bearer abc_123"),
        );
        let parsed = require_bearer(&headers).expect("valid");
        assert_eq!(parsed, HeaderValue::from_static("Bearer abc_123"));
        assert!(parsed.is_sensitive());

        headers.insert(header::AUTHORIZATION, HeaderValue::from_static("Basic abc"));
        assert!(require_bearer(&headers).is_err());

        headers.insert(header::AUTHORIZATION, HeaderValue::from_static("Bearer "));
        assert!(require_bearer(&headers).is_err());
    }

    #[test]
    fn duplicate_content_type_is_rejected() {
        let mut headers = HeaderMap::new();
        headers.append(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        assert!(validate_chat_headers(&headers).is_ok());

        headers.append(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        assert!(validate_chat_headers(&headers).is_err());
    }

    #[test]
    fn filters_response_headers() {
        let mut upstream = HeaderMap::new();
        upstream.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/event-stream"),
        );
        upstream.insert(
            header::CONNECTION,
            HeaderValue::from_static("keep-alive, x-hop"),
        );
        upstream.insert("x-hop", HeaderValue::from_static("secret"));
        upstream.insert(header::SET_COOKIE, HeaderValue::from_static("a=b"));
        upstream.insert(header::CONTENT_LENGTH, HeaderValue::from_static("123"));
        upstream.insert(header::RETRY_AFTER, HeaderValue::from_static("5"));
        upstream.insert("x-ratelimit-remaining", HeaderValue::from_static("9"));
        upstream.insert("x-request-id", HeaderValue::from_static("req-1"));

        let filtered = filter_response_headers(&upstream);
        assert_eq!(
            filtered
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("text/event-stream")
        );
        assert_eq!(
            filtered
                .get(header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok()),
            Some("5")
        );
        assert_eq!(
            filtered
                .get("x-ratelimit-remaining")
                .and_then(|v| v.to_str().ok()),
            Some("9")
        );
        assert_eq!(
            filtered.get("x-request-id").and_then(|v| v.to_str().ok()),
            Some("req-1")
        );
        assert!(filtered.get("x-hop").is_none());
        assert!(filtered.get(header::SET_COOKIE).is_none());
        assert!(filtered.get(header::CONTENT_LENGTH).is_none());
    }

    #[test]
    fn session_header_is_constructed_from_resolved_session() {
        let incoming = HeaderMap::new();
        let session = ResolvedSession {
            id: "ses_qoder_test".to_owned(),
            source: SessionSource::QoderDerived,
        };
        let headers =
            chat_upstream_headers(&incoming, &session, HeaderValue::from_static("Bearer test"))
                .expect("headers");
        let session_header = headers
            .get(OPENCODE_SESSION_HEADER)
            .expect("session header");
        assert_eq!(session_header.to_str().ok(), Some("ses_qoder_test"));
        assert!(session_header.is_sensitive());
        assert_eq!(
            headers
                .get(header::USER_AGENT)
                .and_then(|v| v.to_str().ok()),
            Some(USER_AGENT)
        );
    }
}

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll};
use std::time::Instant;

use axum::Router;
use axum::body::{Body, Bytes, to_bytes};
use axum::extract::{Request, State};
use axum::http::{HeaderMap, HeaderName, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use futures_core::Stream;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::config::Config;
use crate::error::ProxyError;
use crate::headers;
use crate::session::{self, SessionError};

pub const UPSTREAM_BASE: &str = "https://opencode.ai/inference/go";
const CHAT_PATH: &str = "/openai/v1/chat/completions";
const MODELS_PATH: &str = "/v1/models";

const ROUTE_HEALTH: &str = "/healthz";
const ROUTE_MODELS: &str = "/v1/models";
const ROUTE_CHAT: &str = "/v1/chat/completions";

#[derive(Clone)]
pub struct AppState {
    config: Arc<Config>,
    client: reqwest::Client,
    chat_url: String,
    models_url: String,
    request_counter: Arc<AtomicU64>,
    pub(crate) stats: Arc<RequestStats>,
    diagnostics_key: Option<[u8; 32]>,
}

#[derive(Default)]
pub struct RequestStats {
    chat_requests: AtomicU64,
    model_lookups: AtomicU64,
    rejected_requests: AtomicU64,
    upstream_errors: AtomicU64,
    stream_errors: AtomicU64,
}

impl RequestStats {
    /// Report and reset the counters. Successful health checks do not count as activity.
    pub fn log_summary(&self) {
        let chat_requests = self.chat_requests.swap(0, Ordering::Relaxed);
        let model_lookups = self.model_lookups.swap(0, Ordering::Relaxed);
        let rejected_requests = self.rejected_requests.swap(0, Ordering::Relaxed);
        let upstream_errors = self.upstream_errors.swap(0, Ordering::Relaxed);
        let stream_errors = self.stream_errors.swap(0, Ordering::Relaxed);
        if [
            chat_requests,
            model_lookups,
            rejected_requests,
            upstream_errors,
            stream_errors,
        ] != [0; 5]
        {
            tracing::info!(
                chat_requests,
                model_lookups,
                rejected_requests,
                upstream_errors,
                stream_errors,
                "request summary"
            );
        }
    }
}

#[derive(Clone, Copy)]
struct RequestMeta {
    id: u64,
    started: Instant,
}

impl AppState {
    pub(crate) fn new(config: Config, upstream_base: &str) -> Result<Self, String> {
        config.validate().map_err(|error| error.to_string())?;
        let base = upstream_base.trim_end_matches('/');
        if base.is_empty() {
            return Err("upstream base URL must not be empty".to_owned());
        }
        let parsed = reqwest::Url::parse(base)
            .map_err(|_| "upstream base URL must be an absolute http or https URL".to_owned())?;
        if parsed.scheme() != "https" && parsed.scheme() != "http" {
            return Err("upstream base URL must be an absolute http or https URL".to_owned());
        }

        let client = reqwest::Client::builder()
            .connect_timeout(config.connect_timeout)
            .read_timeout(config.read_timeout)
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .retry(reqwest::retry::never())
            .build()
            .map_err(|error| format!("failed to build upstream HTTP client: {error}"))?;

        let diagnostics_key = config.diagnostics.then(build_diagnostics_key);

        Ok(Self {
            config: Arc::new(config),
            client,
            chat_url: format!("{base}{CHAT_PATH}"),
            models_url: format!("{base}{MODELS_PATH}"),
            request_counter: Arc::new(AtomicU64::new(0)),
            stats: Arc::new(RequestStats::default()),
            diagnostics_key,
        })
    }
}

pub(crate) fn router(state: AppState) -> Router {
    Router::new()
        .route(ROUTE_HEALTH, get(health).head(method_not_allowed))
        .route(ROUTE_MODELS, get(models).head(method_not_allowed))
        .route(ROUTE_CHAT, post(chat))
        .fallback(not_found)
        .method_not_allowed_fallback(method_not_allowed)
        .layer(middleware::from_fn_with_state(
            state.clone(),
            validate_local_request,
        ))
        .with_state(state)
}

async fn validate_local_request(
    State(state): State<AppState>,
    mut request: Request,
    next: Next,
) -> Response {
    let meta = RequestMeta {
        id: state.request_counter.fetch_add(1, Ordering::Relaxed) + 1,
        started: Instant::now(),
    };
    request.extensions_mut().insert(meta);

    if state.config.diagnostics {
        log_diagnostics(&state, request.headers(), meta);
    }

    let response = if let Err(error) = validate_target(&state, &request) {
        log_local_error(
            meta,
            request.method().as_str(),
            route_label(request.uri().path()),
            error,
        );
        error.into_response()
    } else {
        next.run(request).await
    };

    let status = response.status();
    if status.is_client_error() && response.extensions().get::<ProxyError>().is_some() {
        state
            .stats
            .rejected_requests
            .fetch_add(1, Ordering::Relaxed);
    } else if status.is_client_error() || status.is_server_error() {
        state.stats.upstream_errors.fetch_add(1, Ordering::Relaxed);
    }

    response
}

fn validate_target(state: &AppState, request: &Request) -> Result<(), ProxyError> {
    if request.uri().scheme().is_some() || request.uri().authority().is_some() {
        return Err(ProxyError::bad_request(
            "Absolute request targets are not supported.",
        ));
    }

    let mut hosts = request.headers().get_all(header::HOST).iter();
    let host = hosts.next().ok_or_else(ProxyError::forbidden_host)?;
    if hosts.next().is_some() {
        return Err(ProxyError::forbidden_host());
    }
    let host = host.to_str().map_err(|_| ProxyError::forbidden_host())?;
    if !host_allowed(host, state.config.port) {
        return Err(ProxyError::forbidden_host());
    }

    if request.headers().contains_key(header::ORIGIN) {
        return Err(ProxyError::forbidden_origin());
    }

    Ok(())
}

fn host_allowed(host: &str, port: u16) -> bool {
    if host
        .chars()
        .any(|character| matches!(character, '/' | ' ' | '\t' | '@' | '['))
    {
        return false;
    }
    let (name, host_port) = match host.rsplit_once(':') {
        Some((name, value)) => (name, Some(value)),
        None => (host, None),
    };
    if !name.eq_ignore_ascii_case("127.0.0.1") && !name.eq_ignore_ascii_case("localhost") {
        return false;
    }
    match host_port {
        Some(value) => {
            !value.is_empty()
                && !value.starts_with('0')
                && value.bytes().all(|byte| byte.is_ascii_digit())
                && value.parse::<u16>().ok() == Some(port)
        }
        None => port == 80,
    }
}

async fn health(request: Request) -> Response {
    let meta = meta_from(&request);
    let body = serde_json::json!({
        "status": "ok",
        "service": "qoro",
        "version": env!("CARGO_PKG_VERSION"),
    });
    let payload = serde_json::to_vec(&body).unwrap_or_else(|_| b"{\"status\":\"ok\"}".to_vec());
    let status = StatusCode::OK;
    tracing::debug!(
        request_id = meta.id,
        method = %"GET",
        route = %ROUTE_HEALTH,
        status = status.as_u16(),
        elapsed_ms = elapsed_ms(meta),
        "local response"
    );
    (
        status,
        [(header::CONTENT_TYPE, "application/json")],
        payload,
    )
        .into_response()
}

async fn models(State(state): State<AppState>, request: Request) -> Response {
    state.stats.model_lookups.fetch_add(1, Ordering::Relaxed);
    let meta = meta_from(&request);
    let (parts, _body) = request.into_parts();

    let authorization = match headers::optional_bearer(&parts.headers) {
        Ok(value) => value,
        Err(error) => {
            log_local_error(meta, "GET", ROUTE_MODELS, error);
            return error.into_response();
        }
    };
    let upstream_headers = headers::models_upstream_headers(&parts.headers, authorization);
    let url = with_query(&state.models_url, parts.uri.query());

    let upstream =
        match send_upstream(&state, reqwest::Method::GET, &url, upstream_headers, None).await {
            Ok(response) => response,
            Err(error) => {
                log_upstream_error(meta, "GET", ROUTE_MODELS, error);
                return error.proxy.into_response();
            }
        };

    let upstream_status = upstream.status().as_u16();
    let response = upstream_to_local(upstream, meta.id, state.stats);
    tracing::debug!(
        request_id = meta.id,
        method = %"GET",
        route = %ROUTE_MODELS,
        upstream_status,
        elapsed_ms = elapsed_ms(meta),
        "request forwarded"
    );
    response
}

async fn chat(State(state): State<AppState>, request: Request) -> Response {
    state.stats.chat_requests.fetch_add(1, Ordering::Relaxed);
    let meta = meta_from(&request);
    let (parts, body) = request.into_parts();

    let authorization = match headers::require_bearer(&parts.headers) {
        Ok(value) => value,
        Err(error) => {
            log_local_error(meta, "POST", ROUTE_CHAT, error);
            return error.into_response();
        }
    };

    let header_session = match session::resolve(&parts.headers) {
        Ok(session) => Some(session),
        Err(SessionError::Missing) => None,
        Err(SessionError::Invalid) => {
            let error = ProxyError::invalid_session();
            log_local_error(meta, "POST", ROUTE_CHAT, error);
            return error.into_response();
        }
    };

    if let Err(error) = headers::validate_chat_headers(&parts.headers) {
        log_local_error(meta, "POST", ROUTE_CHAT, error);
        return error.into_response();
    }

    let read_body = to_bytes(body, state.config.max_body_bytes);
    let bytes = match tokio::time::timeout(state.config.body_timeout, read_body).await {
        Ok(Ok(bytes)) => bytes,
        result => {
            let error = match result {
                Err(_) => ProxyError::body_timeout(),
                Ok(Err(error)) if is_body_length_limit(&error) => ProxyError::payload_too_large(),
                _ => ProxyError::bad_request("Request body could not be read."),
            };
            log_local_error(meta, "POST", ROUTE_CHAT, error);
            return error.into_response();
        }
    };

    let session = match header_session {
        Some(session) => session,
        None if session::is_validation_probe(&bytes) => session::validation_probe_session(),
        None => {
            let error = ProxyError::missing_session();
            log_local_error(meta, "POST", ROUTE_CHAT, error);
            return error.into_response();
        }
    };

    let upstream_headers =
        match headers::chat_upstream_headers(&parts.headers, &session, authorization) {
            Ok(value) => value,
            Err(error) => {
                log_local_error(meta, "POST", ROUTE_CHAT, error);
                return error.into_response();
            }
        };
    let url = with_query(&state.chat_url, parts.uri.query());

    let upstream = match send_upstream(
        &state,
        reqwest::Method::POST,
        &url,
        upstream_headers,
        Some(bytes),
    )
    .await
    {
        Ok(response) => response,
        Err(error) => {
            log_upstream_error(meta, "POST", ROUTE_CHAT, error);
            return error.proxy.into_response();
        }
    };

    let upstream_status = upstream.status().as_u16();
    let response = upstream_to_local(upstream, meta.id, state.stats);
    tracing::debug!(
        request_id = meta.id,
        method = %"POST",
        route = %ROUTE_CHAT,
        upstream_status,
        elapsed_ms = elapsed_ms(meta),
        session_source = %session.source.as_str(),
        "request forwarded"
    );
    response
}

async fn not_found(request: Request) -> Response {
    let meta = meta_from(&request);
    let method = request.method().as_str().to_owned();
    let route = route_label(request.uri().path());
    let error = ProxyError::not_found();
    log_local_error(meta, &method, route, error);
    error.into_response()
}

async fn method_not_allowed(request: Request) -> Response {
    let meta = meta_from(&request);
    let method = request.method().as_str().to_owned();
    let route = route_label(request.uri().path());
    let error = ProxyError::method_not_allowed();
    log_local_error(meta, &method, route, error);
    let allowed = match route {
        ROUTE_CHAT => "POST",
        _ => "GET",
    };
    ([(header::ALLOW, allowed)], error).into_response()
}

#[derive(Clone, Copy)]
struct UpstreamError {
    proxy: ProxyError,
    kind: &'static str,
}

async fn send_upstream(
    state: &AppState,
    method: reqwest::Method,
    url: &str,
    headers: HeaderMap,
    body: Option<Bytes>,
) -> Result<reqwest::Response, UpstreamError> {
    let mut builder = state.client.request(method, url).headers(headers);
    if let Some(body) = body {
        builder = builder.body(body);
    }
    let upstream = builder.send().await.map_err(|error| {
        let kind = reqwest_error_kind(&error);
        // Connect failures include connect timeouts. Both happen before response
        // headers and are unreachable; only read timeouts are 504.
        let proxy = if error.is_timeout() && !error.is_connect() {
            ProxyError::upstream_timeout()
        } else {
            ProxyError::upstream_unreachable()
        };
        UpstreamError { proxy, kind }
    })?;
    if is_redirect(upstream.status()) {
        return Err(UpstreamError {
            proxy: ProxyError::upstream_redirect(),
            kind: "redirect",
        });
    }
    Ok(upstream)
}

fn is_redirect(status: StatusCode) -> bool {
    status.is_redirection() && status != StatusCode::NOT_MODIFIED
}

fn upstream_to_local(
    upstream: reqwest::Response,
    request_id: u64,
    stats: Arc<RequestStats>,
) -> Response {
    let status =
        StatusCode::from_u16(upstream.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
    let headers = headers::filter_response_headers(upstream.headers());
    let stream = LoggingStream {
        inner: Box::pin(upstream.bytes_stream()),
        request_id,
        stats,
    };
    let mut response = Response::new(Body::from_stream(stream));
    *response.status_mut() = status;
    *response.headers_mut() = headers;
    response
}

struct LoggingStream<S> {
    inner: Pin<Box<S>>,
    request_id: u64,
    stats: Arc<RequestStats>,
}

impl<S> Stream for LoggingStream<S>
where
    S: Stream<Item = Result<Bytes, reqwest::Error>>,
{
    type Item = Result<Bytes, reqwest::Error>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        match this.inner.as_mut().poll_next(cx) {
            Poll::Ready(Some(Err(error))) => {
                this.stats.stream_errors.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(
                    request_id = this.request_id,
                    error_kind = %reqwest_error_kind(&error),
                    "upstream response stream ended with an error"
                );
                Poll::Ready(Some(Err(error)))
            }
            other => other,
        }
    }
}

fn reqwest_error_kind(error: &reqwest::Error) -> &'static str {
    if error.is_connect() && error.is_timeout() {
        "connect_timeout"
    } else if error.is_timeout() {
        "timeout"
    } else if error.is_connect() {
        "connect"
    } else if error.is_body() {
        "body"
    } else if error.is_request() {
        "request"
    } else {
        "other"
    }
}

fn with_query(base: &str, query: Option<&str>) -> String {
    match query {
        Some(query) if !query.is_empty() => format!("{base}?{query}"),
        _ => base.to_owned(),
    }
}

fn meta_from(request: &Request) -> RequestMeta {
    request
        .extensions()
        .get::<RequestMeta>()
        .copied()
        .unwrap_or(RequestMeta {
            id: 0,
            started: Instant::now(),
        })
}

fn elapsed_ms(meta: RequestMeta) -> u64 {
    meta.started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64
}

fn route_label(path: &str) -> &'static str {
    match path {
        ROUTE_HEALTH => ROUTE_HEALTH,
        ROUTE_MODELS => ROUTE_MODELS,
        ROUTE_CHAT => ROUTE_CHAT,
        _ => "unknown",
    }
}

fn log_local_error(meta: RequestMeta, method: &str, route: &str, error: ProxyError) {
    tracing::debug!(
        request_id = meta.id,
        method = %method,
        route = %route,
        status = error.status().as_u16(),
        error_code = %error.code(),
        elapsed_ms = elapsed_ms(meta),
        "local error response"
    );
}

fn log_upstream_error(meta: RequestMeta, method: &str, route: &str, error: UpstreamError) {
    tracing::warn!(
        request_id = meta.id,
        method = %method,
        route = %route,
        status = error.proxy.status().as_u16(),
        error_code = %error.proxy.code(),
        error_kind = %error.kind,
        elapsed_ms = elapsed_ms(meta),
        "upstream error response"
    );
}

fn log_diagnostics(state: &AppState, headers: &HeaderMap, meta: RequestMeta) {
    let Some(key) = state.diagnostics_key.as_ref() else {
        return;
    };

    let mut names: Vec<&str> = headers.keys().map(HeaderName::as_str).collect();
    names.sort_unstable();
    names.dedup();
    tracing::info!(
        request_id = meta.id,
        header_names = ?names,
        "diagnostics header names"
    );

    for candidate in session::DIAGNOSTIC_CANDIDATES {
        let values: Vec<_> = headers.get_all(candidate).iter().collect();
        if values.is_empty() {
            tracing::info!(
                request_id = meta.id,
                candidate = %candidate,
                present = false,
                "diagnostics session candidate"
            );
            continue;
        }
        for (index, value) in values.iter().enumerate() {
            let bytes = value.as_bytes();
            tracing::info!(
                request_id = meta.id,
                candidate = %candidate,
                index,
                present = true,
                length = bytes.len(),
                fingerprint = %keyed_fingerprint(key, bytes),
                "diagnostics session candidate"
            );
        }
    }
}

fn is_body_length_limit(error: &(dyn std::error::Error + 'static)) -> bool {
    let mut current = Some(error);
    while let Some(error) = current {
        if error.is::<http_body_util::LengthLimitError>() {
            return true;
        }
        current = error.source();
    }
    false
}

fn build_diagnostics_key() -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(Uuid::new_v4().as_bytes());
    hasher.update(Uuid::new_v4().as_bytes());
    hasher.finalize().into()
}

fn keyed_fingerprint(key: &[u8; 32], value: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(key);
    hasher.update([0_u8]);
    hasher.update(value);
    let digest = hasher.finalize();
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(16);
    for byte in digest.iter().take(8) {
        output.push(HEX[(byte >> 4) as usize] as char);
        output.push(HEX[(byte & 0x0f) as usize] as char);
    }
    output
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn summary_counts_proxy_activity_without_counting_health_checks() {
        let upstream_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_url = format!("http://{}", upstream_listener.local_addr().unwrap());
        let upstream = tokio::spawn(async move {
            let app = Router::new().fallback(|| async { StatusCode::TOO_MANY_REQUESTS });
            axum::serve(upstream_listener, app).await.unwrap();
        });

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let config = Config {
            port: address.port(),
            max_body_bytes: 1024,
            body_timeout: Duration::from_secs(2),
            connect_timeout: Duration::from_secs(2),
            read_timeout: Duration::from_secs(2),
            diagnostics: false,
        };
        let state = AppState::new(config, &upstream_url).unwrap();
        let stats = Arc::clone(&state.stats);
        let proxy = tokio::spawn(async move {
            axum::serve(listener, router(state)).await.unwrap();
        });

        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let url = format!("http://{address}");
        for (request, expected) in [
            (client.get(format!("{url}{ROUTE_HEALTH}")), StatusCode::OK),
            (
                client.post(format!("{url}{ROUTE_CHAT}")),
                StatusCode::UNAUTHORIZED,
            ),
            (
                client.get(format!("{url}{ROUTE_MODELS}")),
                StatusCode::TOO_MANY_REQUESTS,
            ),
        ] {
            assert_eq!(request.send().await.unwrap().status(), expected);
        }

        assert_eq!(stats.chat_requests.load(Ordering::Relaxed), 1);
        assert_eq!(stats.model_lookups.load(Ordering::Relaxed), 1);
        assert_eq!(stats.rejected_requests.load(Ordering::Relaxed), 1);
        assert_eq!(stats.upstream_errors.load(Ordering::Relaxed), 1);
        assert_eq!(stats.stream_errors.load(Ordering::Relaxed), 0);
        stats.log_summary();
        assert_eq!(stats.chat_requests.load(Ordering::Relaxed), 0);
        assert_eq!(stats.model_lookups.load(Ordering::Relaxed), 0);
        assert_eq!(stats.rejected_requests.load(Ordering::Relaxed), 0);
        assert_eq!(stats.upstream_errors.load(Ordering::Relaxed), 0);

        proxy.abort();
        upstream.abort();
    }

    #[test]
    fn host_validation_accepts_loopback_and_port() {
        assert!(host_allowed("127.0.0.1:8787", 8787));
        assert!(host_allowed("localhost:8787", 8787));
        assert!(!host_allowed("127.0.0.1:9999", 8787));
        assert!(!host_allowed("127.0.0.1:+8787", 8787));
        assert!(!host_allowed("127.0.0.1:08787", 8787));
        assert!(!host_allowed("example.com:8787", 8787));
        assert!(!host_allowed("[::1]:8787", 8787));
        assert!(!host_allowed("127.0.0.1:8787/path", 8787));
    }

    #[test]
    fn query_string_is_preserved() {
        assert_eq!(
            with_query("https://example.test/v1", None),
            "https://example.test/v1"
        );
        assert_eq!(
            with_query("https://example.test/v1", Some("a=1&b=2")),
            "https://example.test/v1?a=1&b=2"
        );
    }
}

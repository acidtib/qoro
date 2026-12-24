use std::collections::VecDeque;
use std::future::Future;
use std::io::{self, Write};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::{Body, Bytes, to_bytes};
use axum::extract::Request;
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header};
use axum::response::Response;
use futures_util::{StreamExt, stream};
use qoro::Config;
use qoro::config::{
    DEFAULT_BODY_TIMEOUT_SECS, DEFAULT_CONNECT_TIMEOUT_SECS, DEFAULT_MAX_BODY_BYTES,
    DEFAULT_READ_TIMEOUT_SECS,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tracing_subscriber::fmt::MakeWriter;

const SYNTHETIC_TOKEN: &str = "synthetic-secret-token-qoro-test";

#[derive(Clone)]
struct CapturedRequest {
    method: String,
    target: String,
    headers: HeaderMap,
    body: Bytes,
}

struct MockUpstream {
    base: String,
    requests: Arc<Mutex<Vec<CapturedRequest>>>,
    handle: JoinHandle<()>,
}

impl MockUpstream {
    fn captured(&self) -> Vec<CapturedRequest> {
        self.requests.lock().unwrap().clone()
    }

    fn count(&self) -> usize {
        self.requests.lock().unwrap().len()
    }
}

impl Drop for MockUpstream {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

async fn spawn_mock<F, Fut>(handler: F) -> MockUpstream
where
    F: Fn(CapturedRequest) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Response> + Send + 'static,
{
    let requests = Arc::new(Mutex::new(Vec::new()));
    let handler = Arc::new(handler);
    let app = Router::new().fallback({
        let requests = requests.clone();
        move |request: Request| {
            let requests = requests.clone();
            let handler = handler.clone();
            async move {
                let (parts, body) = request.into_parts();
                let body = to_bytes(body, usize::MAX).await.unwrap_or_default();
                let captured = CapturedRequest {
                    method: parts.method.as_str().to_owned(),
                    target: parts
                        .uri
                        .path_and_query()
                        .map(|value| value.as_str().to_owned())
                        .unwrap_or_else(|| "/".to_owned()),
                    headers: parts.headers,
                    body,
                };
                requests.lock().unwrap().push(captured.clone());
                handler(captured).await
            }
        }
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    MockUpstream {
        base: format!("http://{address}"),
        requests,
        handle,
    }
}

struct TestProxy {
    base: String,
    port: u16,
    handle: JoinHandle<()>,
}

impl TestProxy {
    fn url(&self, path: &str) -> String {
        format!("{}{path}", self.base)
    }
}

impl Drop for TestProxy {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

async fn spawn_proxy<F>(upstream_base: &str, customize: F) -> TestProxy
where
    F: FnOnce(&mut Config),
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let mut config = Config {
        port,
        max_body_bytes: DEFAULT_MAX_BODY_BYTES,
        body_timeout: Duration::from_secs(DEFAULT_BODY_TIMEOUT_SECS),
        connect_timeout: Duration::from_secs(DEFAULT_CONNECT_TIMEOUT_SECS),
        read_timeout: Duration::from_secs(DEFAULT_READ_TIMEOUT_SECS),
        diagnostics: false,
    };
    customize(&mut config);
    let app = qoro::app_with_upstream(config, upstream_base).expect("build qoro app");
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    TestProxy {
        base: format!("http://127.0.0.1:{port}"),
        port,
        handle,
    }
}

fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("test HTTP client")
}

fn respond(status: u16, headers: &[(&str, &str)], body: impl Into<Body>) -> Response {
    let mut response = Response::new(body.into());
    *response.status_mut() = StatusCode::from_u16(status).unwrap();
    for (name, value) in headers {
        response.headers_mut().append(
            HeaderName::from_bytes(name.as_bytes()).unwrap(),
            HeaderValue::from_str(value).unwrap(),
        );
    }
    response
}

fn json_response(status: u16, body: impl Into<Bytes>) -> Response {
    respond(status, &[("content-type", "application/json")], body.into())
}

fn chat_headers(session: Option<&str>) -> Vec<(&'static str, String)> {
    let mut headers = vec![
        ("authorization", format!("Bearer {SYNTHETIC_TOKEN}")),
        ("content-type", "application/json".to_owned()),
        ("accept", "text/event-stream".to_owned()),
    ];
    if let Some(session) = session {
        headers.push(("session-id", session.to_owned()));
    }
    headers
}

async fn post_chat(
    client: &reqwest::Client,
    proxy: &TestProxy,
    session: Option<&str>,
    body: impl Into<Bytes>,
) -> reqwest::Response {
    let mut request = client
        .post(proxy.url("/v1/chat/completions"))
        .body(body.into());
    for (name, value) in chat_headers(session) {
        request = request.header(name, value);
    }
    request.send().await.expect("send chat request")
}

async fn body_bytes(response: reqwest::Response) -> Bytes {
    http_body_bytes(response).await
}

async fn http_body_bytes(response: reqwest::Response) -> Bytes {
    let mut stream = response.bytes_stream();
    let mut output = Vec::new();
    while let Some(chunk) = stream.next().await {
        output.extend_from_slice(&chunk.expect("response chunk"));
    }
    Bytes::from(output)
}

async fn response_json(response: reqwest::Response) -> serde_json::Value {
    let bytes = body_bytes(response).await;
    serde_json::from_slice(&bytes).expect("json response")
}

fn chunk_stream(chunks: Vec<(u64, &'static [u8])>) -> Body {
    let items: Vec<(u64, Bytes)> = chunks
        .into_iter()
        .map(|(delay_ms, data)| (delay_ms, Bytes::from_static(data)))
        .collect();
    let stream = stream::unfold(items.into_iter(), |mut items| async move {
        let (delay_ms, bytes) = items.next()?;
        if delay_ms > 0 {
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        }
        Some((Ok::<Bytes, io::Error>(bytes), items))
    });
    Body::from_stream(stream)
}

struct DropSignal(Option<oneshot::Sender<()>>);

impl Drop for DropSignal {
    fn drop(&mut self) {
        if let Some(sender) = self.0.take() {
            let _ = sender.send(());
        }
    }
}

struct PendingStreamState {
    _guard: DropSignal,
    first: Option<Bytes>,
    sent_first: bool,
}

fn pending_stream(first: &'static [u8], signal: Option<oneshot::Sender<()>>) -> Body {
    let initial = PendingStreamState {
        _guard: DropSignal(signal),
        first: Some(Bytes::from_static(first)),
        sent_first: false,
    };
    let stream = stream::unfold(initial, |mut state| async move {
        if !state.sent_first {
            state.sent_first = true;
            let bytes = state.first.take()?;
            return Some((Ok::<Bytes, io::Error>(bytes), state));
        }
        std::future::pending::<Option<(Result<Bytes, io::Error>, PendingStreamState)>>().await
    });
    Body::from_stream(stream)
}

async fn raw_http(port: u16, request: &[u8]) -> String {
    let mut stream = TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("connect raw");
    let _ = stream.write_all(request).await;
    let mut response = Vec::new();
    let _ = timeout(Duration::from_secs(2), stream.read_to_end(&mut response)).await;
    String::from_utf8_lossy(&response).into_owned()
}

async fn raw_http_half_close(port: u16, request: &[u8]) -> String {
    let mut stream = TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("connect raw");
    let _ = stream.write_all(request).await;
    let _ = stream.shutdown().await;
    let mut response = Vec::new();
    let _ = timeout(Duration::from_secs(2), stream.read_to_end(&mut response)).await;
    String::from_utf8_lossy(&response).into_owned()
}

#[tokio::test]
async fn health_works_without_upstream() {
    let unused = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let unused_address = unused.local_addr().unwrap();
    drop(unused);
    let proxy = spawn_proxy(&format!("http://{unused_address}"), |_| {}).await;
    let client = client();

    let response = client
        .get(proxy.url("/healthz"))
        .send()
        .await
        .expect("health request");
    assert_eq!(response.status(), StatusCode::OK);
    let body = response_json(response).await;
    assert_eq!(body["status"], "ok");
    assert_eq!(body["service"], "qoro");
}

#[tokio::test]
async fn routing_and_header_policy() {
    let mock = spawn_mock(|request| async move {
        if request.target.starts_with("/inference/go/v1/models") {
            return json_response(200, r#"{"object":"list","data":[]}"#);
        }
        json_response(200, r#"{"ok":true}"#)
    })
    .await;
    let proxy = spawn_proxy(&format!("{}/inference/go", mock.base), |_| {}).await;
    let client = client();

    let response = client
        .get(proxy.url("/v1/models"))
        .header("authorization", format!("Bearer {SYNTHETIC_TOKEN}"))
        .header("accept", "application/json")
        .header("accept", "application/*;q=0.5")
        .header("cookie", "session=secret")
        .header("user-agent", "evil-agent/1.0")
        .header("x-forwarded-host", "evil.example")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.bytes().await.unwrap(),
        Bytes::from_static(br#"{"object":"list","data":[]}"#)
    );

    let captured = mock.captured();
    assert_eq!(captured.len(), 1);
    assert_eq!(captured[0].method, "GET");
    assert_eq!(captured[0].target, "/inference/go/v1/models");
    assert_eq!(
        captured[0]
            .headers
            .get(header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok()),
        Some("Bearer synthetic-secret-token-qoro-test")
    );
    assert_eq!(
        captured[0]
            .headers
            .get(header::USER_AGENT)
            .and_then(|value| value.to_str().ok()),
        Some(concat!(
            "qoro/",
            env!("CARGO_PKG_VERSION"),
            " (Qoder Desktop adapter)"
        ))
    );
    assert!(captured[0].headers.get("cookie").is_none());
    assert!(captured[0].headers.get("x-forwarded-host").is_none());
    assert!(captured[0].headers.get("x-opencode-session").is_none());
    assert_eq!(
        captured[0]
            .headers
            .get_all(header::ACCEPT)
            .iter()
            .collect::<Vec<_>>(),
        ["application/json", "application/*;q=0.5"],
    );

    let response = client
        .post(proxy.url("/v1/chat/completions?foo=bar"))
        .header("authorization", format!("Bearer {SYNTHETIC_TOKEN}"))
        .header("session-id", "routing-conversation")
        .header("content-type", "application/json")
        .header("accept", "text/event-stream")
        .header("accept", "application/json")
        .header("connection", "keep-alive, x-hop")
        .header("x-hop", "secret")
        .header("x-opencode-session", "ses_caller_existing")
        .body("{\"model\":\"test\"}")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.bytes().await.unwrap(),
        Bytes::from_static(br#"{"ok":true}"#)
    );

    let captured = mock.captured();
    assert_eq!(captured.len(), 2);
    let chat = &captured[1];
    assert_eq!(chat.method, "POST");
    assert_eq!(
        chat.target,
        "/inference/go/openai/v1/chat/completions?foo=bar"
    );
    assert_eq!(chat.body, Bytes::from_static(b"{\"model\":\"test\"}"));
    assert_eq!(
        chat.headers
            .get("x-opencode-session")
            .and_then(|value| value.to_str().ok()),
        Some("ses_caller_existing")
    );
    assert!(chat.headers.get("session-id").is_none());
    assert!(chat.headers.get("x-hop").is_none());
    assert!(chat.headers.get(header::COOKIE).is_none());
    assert_eq!(
        chat.headers
            .get_all(header::ACCEPT)
            .iter()
            .collect::<Vec<_>>(),
        ["text/event-stream", "application/json"],
    );
    assert_eq!(
        chat.headers
            .get(header::ACCEPT_ENCODING)
            .and_then(|value| value.to_str().ok()),
        Some("identity")
    );

    let response = client
        .get(proxy.url("/v1/not-a-route"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    let error = response_json(response).await;
    assert_eq!(error["error"]["type"], "proxy_error");
    assert_eq!(error["error"]["code"], "not_found");

    let response = client.post(proxy.url("/healthz")).send().await.unwrap();
    assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED);
    let error = response_json(response).await;
    assert_eq!(error["error"]["code"], "method_not_allowed");

    for path in ["/healthz", "/v1/models"] {
        let response = client
            .head(proxy.url(path))
            .header("authorization", format!("Bearer {SYNTHETIC_TOKEN}"))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED);
        assert_eq!(response.headers().get(header::ALLOW).unwrap(), "GET");
        assert!(response.bytes().await.unwrap().is_empty());
    }
    assert_eq!(mock.count(), 2);
}

#[tokio::test]
async fn auth_validation_and_error_envelope() {
    let mock = spawn_mock(|_request| async move { json_response(200, r#"{"ok":true}"#) }).await;
    let proxy = spawn_proxy(&format!("{}/inference/go", mock.base), |_| {}).await;
    let client = client();

    let response = client
        .post(proxy.url("/v1/chat/completions"))
        .header("session-id", "auth-conversation")
        .header("content-type", "application/json")
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let error = response_json(response).await;
    assert_eq!(error["error"]["type"], "proxy_error");
    assert_eq!(error["error"]["code"], "unauthorized");

    let response = client
        .post(proxy.url("/v1/chat/completions"))
        .header("authorization", "Basic dXNlcjpwYXNz")
        .header("session-id", "auth-conversation")
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

    let response = client
        .post(proxy.url("/v1/chat/completions"))
        .header("authorization", "Bearer ")
        .header("session-id", "auth-conversation")
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

    let response = client
        .get(proxy.url("/v1/models"))
        .header("authorization", "Bearer invalid token")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(mock.count(), 0);
}

#[tokio::test]
async fn session_mapping_preserves_stability_and_isolation() {
    let mock = spawn_mock(|_request| async move { json_response(200, "{}") }).await;
    let proxy = spawn_proxy(&format!("{}/inference/go", mock.base), |_| {}).await;
    let client = client();

    for _ in 0..2 {
        let response = post_chat(
            &client,
            &proxy,
            Some("conversation-a"),
            "{\"model\":\"test\"}",
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let _ = response.bytes().await.unwrap();
    }
    let response = post_chat(
        &client,
        &proxy,
        Some("conversation-b"),
        "{\"model\":\"test\"}",
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let _ = response.bytes().await.unwrap();

    let response = client
        .post(proxy.url("/v1/chat/completions"))
        .header("authorization", format!("Bearer {SYNTHETIC_TOKEN}"))
        .header("session-id", "conversation-a")
        .header("x-opencode-session", "ses_explicit_123")
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let _ = response.bytes().await.unwrap();

    let captured = mock.captured();
    assert_eq!(captured.len(), 4);
    let session_a = captured[0]
        .headers
        .get("x-opencode-session")
        .and_then(|value| value.to_str().ok())
        .unwrap()
        .to_owned();
    let session_a_again = captured[1]
        .headers
        .get("x-opencode-session")
        .and_then(|value| value.to_str().ok())
        .unwrap()
        .to_owned();
    let session_b = captured[2]
        .headers
        .get("x-opencode-session")
        .and_then(|value| value.to_str().ok())
        .unwrap()
        .to_owned();
    let explicit = captured[3]
        .headers
        .get("x-opencode-session")
        .and_then(|value| value.to_str().ok())
        .unwrap()
        .to_owned();

    assert_eq!(session_a, session_a_again);
    assert_ne!(session_a, session_b);
    assert!(session_a.starts_with("ses_qoder_"));
    assert_eq!(session_a.len(), "ses_qoder_".len() + 64);
    assert!(
        session_a["ses_qoder_".len()..]
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
    );
    assert!(!session_a.contains("conversation-a"));
    assert_eq!(explicit, "ses_explicit_123");

    let response = client
        .post(proxy.url("/v1/chat/completions"))
        .header("authorization", format!("Bearer {SYNTHETIC_TOKEN}"))
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let error = response_json(response).await;
    assert_eq!(error["error"]["code"], "missing_session");

    let response = client
        .post(proxy.url("/v1/chat/completions"))
        .header("authorization", format!("Bearer {SYNTHETIC_TOKEN}"))
        .header("x-opencode-session", "malformed")
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let error = response_json(response).await;
    assert_eq!(error["error"]["code"], "invalid_session");

    let response = client
        .post(proxy.url("/v1/chat/completions"))
        .header("authorization", format!("Bearer {SYNTHETIC_TOKEN}"))
        .header("session-id", "one")
        .header("session-id", "two")
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(mock.count(), 4);
}

#[tokio::test]
async fn qoder_validation_probes_work_on_normal_startup_and_get_unique_sessions() {
    let mock = spawn_mock(|_request| async move { json_response(200, "{}") }).await;
    let proxy = spawn_proxy(&format!("{}/inference/go", mock.base), |_| {}).await;
    let client = client();

    let probe_body = concat!(
        r#"{"model":"deepseek-v4.1-flash","messages":[{"role":"system","content":"Reply with OK."},"#,
        r#"{"role":"user","content":"Connection check."}],"stream":true,"#,
        r#""stream_options":{"include_usage":true},"max_tokens":16}"#
    );
    for _ in 0..2 {
        let response = client
            .post(proxy.url("/v1/chat/completions"))
            .header("authorization", format!("Bearer {SYNTHETIC_TOKEN}"))
            .header("content-type", "application/json")
            .header("accept", "text/event-stream")
            .body(probe_body)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let _ = response.bytes().await.unwrap();
    }

    let ordinary_sessionless = concat!(
        r#"{"model":"deepseek-v4.1-flash","messages":[{"role":"system","content":"You are helpful."},"#,
        r#"{"role":"user","content":"hello"}],"stream":true,"max_tokens":16}"#
    );
    let response = client
        .post(proxy.url("/v1/chat/completions"))
        .header("authorization", format!("Bearer {SYNTHETIC_TOKEN}"))
        .header("content-type", "application/json")
        .body(ordinary_sessionless)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let error = response_json(response).await;
    assert_eq!(error["error"]["code"], "missing_session");

    let captured = mock.captured();
    assert_eq!(captured.len(), 2);
    assert!(captured.iter().all(|request| request.body == probe_body));
    let sessions: std::collections::HashSet<String> = captured
        .iter()
        .map(|request| {
            request
                .headers
                .get("x-opencode-session")
                .and_then(|value| value.to_str().ok())
                .expect("probe session header")
                .to_owned()
        })
        .collect();
    assert_eq!(sessions.len(), 2);
    assert!(sessions.iter().all(|session| {
        session.starts_with("ses_qoro_probe_") && session.len() == "ses_qoro_probe_".len() + 32
    }));

    let response = post_chat(&client, &proxy, Some("ordinary-conversation"), probe_body).await;
    assert_eq!(response.status(), StatusCode::OK);
    let captured = mock.captured();
    assert_eq!(
        captured[2].headers.get("x-opencode-session").unwrap(),
        &qoro::session::derive_qoder_session("ordinary-conversation"),
    );
}

#[tokio::test]
async fn chat_body_is_preserved_byte_for_byte_and_response_is_transparent() {
    let provider_body = Bytes::from_static(
        br#"{"id":"chatcmpl-test","choices":[{"message":{"role":"assistant","content":"ok"}}],"custom":true}"#,
    );
    let provider_body_clone = provider_body.clone();
    let mock = spawn_mock(move |_request| {
        let body = provider_body_clone.clone();
        async move {
            respond(
                200,
                &[
                    ("content-type", "application/json"),
                    ("cache-control", "no-store"),
                    ("retry-after", "3"),
                    ("x-request-id", "provider-request-1"),
                    ("x-ratelimit-remaining", "42"),
                    ("connection", "keep-alive, x-hop"),
                    ("x-hop", "should-not-leak"),
                    ("set-cookie", "upstream=secret"),
                    ("location", "https://evil.example/redirect"),
                ],
                body,
            )
        }
    })
    .await;
    let proxy = spawn_proxy(&format!("{}/inference/go", mock.base), |_| {}).await;
    let client = client();

    let raw_body = concat!(
        "{ \"model\": \"kimi-k3\", \"stream\": false, \"tools\": [{\"type\": \"function\", \"function\": {\"name\": \"read_file\", \"parameters\": {\"type\": \"object\"}}}], ",
        "\"tool_choice\": \"auto\", \"reasoning\": {\"effort\": \"high\"}, \"stream_options\": {\"include_usage\": true}, ",
        "\"unfamiliar_field\": {\"keep\": [1, 2, 3]}, \"messages\": [{\"role\": \"user\", \"content\": \"hello \\n world\"}] }\n"
    );
    let response = post_chat(&client, &proxy, Some("body-conversation"), raw_body).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok()),
        Some("application/json")
    );
    assert_eq!(
        response
            .headers()
            .get(header::CACHE_CONTROL)
            .and_then(|value| value.to_str().ok()),
        Some("no-store")
    );
    assert_eq!(
        response
            .headers()
            .get(header::RETRY_AFTER)
            .and_then(|value| value.to_str().ok()),
        Some("3")
    );
    assert_eq!(
        response
            .headers()
            .get("x-request-id")
            .and_then(|value| value.to_str().ok()),
        Some("provider-request-1")
    );
    assert_eq!(
        response
            .headers()
            .get("x-ratelimit-remaining")
            .and_then(|value| value.to_str().ok()),
        Some("42")
    );
    assert!(response.headers().get("x-hop").is_none());
    assert!(response.headers().get("set-cookie").is_none());
    assert!(response.headers().get("location").is_none());
    assert_eq!(body_bytes(response).await, provider_body);

    let captured = mock.captured();
    assert_eq!(captured.len(), 1);
    assert_eq!(captured[0].body, Bytes::from_static(raw_body.as_bytes()));
}

#[tokio::test]
async fn provider_http_errors_are_preserved() {
    let responses = Arc::new(Mutex::new(VecDeque::from([
        (
            401_u16,
            Bytes::from_static(br#"{"error":{"message":"bad key"}}"#),
            None,
        ),
        (
            403_u16,
            Bytes::from_static(br#"{"error":{"message":"forbidden"}}"#),
            None,
        ),
        (
            429_u16,
            Bytes::from_static(br#"{"error":{"message":"rate limited"}}"#),
            Some(("retry-after", "17")),
        ),
        (
            500_u16,
            Bytes::from_static(br#"{"error":{"message":"provider down"}}"#),
            None,
        ),
    ])));
    let mock = spawn_mock(move |_request| {
        let next = responses.lock().unwrap().pop_front().unwrap_or((
            500,
            Bytes::from_static(b"unexpected"),
            None,
        ));
        async move {
            match next.2 {
                Some((name, value)) => respond(
                    next.0,
                    &[("content-type", "application/json"), (name, value)],
                    next.1,
                ),
                None => json_response(next.0, next.1),
            }
        }
    })
    .await;
    let proxy = spawn_proxy(&format!("{}/inference/go", mock.base), |_| {}).await;
    let client = client();

    for expected in [
        (
            401_u16,
            br#"{"error":{"message":"bad key"}}"#.as_slice(),
            None,
        ),
        (
            403_u16,
            br#"{"error":{"message":"forbidden"}}"#.as_slice(),
            None,
        ),
        (
            429_u16,
            br#"{"error":{"message":"rate limited"}}"#.as_slice(),
            Some("17"),
        ),
        (
            500_u16,
            br#"{"error":{"message":"provider down"}}"#.as_slice(),
            None,
        ),
    ] {
        let response = post_chat(&client, &proxy, Some("error-conversation"), "{}").await;
        assert_eq!(response.status().as_u16(), expected.0);
        if let Some(retry_after) = expected.2 {
            assert_eq!(
                response
                    .headers()
                    .get(header::RETRY_AFTER)
                    .and_then(|value| value.to_str().ok()),
                Some(retry_after)
            );
        }
        assert_eq!(body_bytes(response).await, Bytes::from_static(expected.1));
    }
    assert_eq!(mock.count(), 4);
}

#[tokio::test]
async fn sse_streams_first_event_before_completion_and_preserves_bytes() {
    let chunks: Vec<(u64, &'static [u8])> = vec![
        (
            0,
            b"data: {\"id\":\"1\",\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"Hel\"}}]}\n\n",
        ),
        (
            400,
            b"data: {\"id\":\"1\",\"choices\":[{\"delta\":{\"content\":\"lo\"}}]}\n\n",
        ),
        (
            0,
            b"data: {\"id\":\"1\",\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_1\",\"type\":\"function\",\"function\":{\"name\":\"read\",\"arguments\":\"{\\\"path\\\":\"}}]}}]}\n\n",
        ),
        (
            0,
            b"data: {\"id\":\"1\",\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"\\\"a.txt\\\"}\"}}]}}]}\n\n",
        ),
        (
            0,
            b"data: {\"id\":\"1\",\"choices\":[{\"delta\":{},\"finish_reason\":\"tool_calls\"}],\"usage\":{\"prompt_tokens\":1}}\n\ndata: [DONE]\n\n",
        ),
    ];
    let mut expected = Vec::new();
    for (_, chunk) in &chunks {
        expected.extend_from_slice(chunk);
    }
    let expected = Bytes::from(expected);

    let mock = spawn_mock(move |_request| async move {
        let body = chunk_stream(vec![
            (0, b"data: {\"id\":\"1\",\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"Hel\"}}]}\n\n"),
            (400, b"data: {\"id\":\"1\",\"choices\":[{\"delta\":{\"content\":\"lo\"}}]}\n\n"),
            (0, b"data: {\"id\":\"1\",\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_1\",\"type\":\"function\",\"function\":{\"name\":\"read\",\"arguments\":\"{\\\"path\\\":\"}}]}}]}\n\n"),
            (0, b"data: {\"id\":\"1\",\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"\\\"a.txt\\\"}\"}}]}}]}\n\n"),
            (0, b"data: {\"id\":\"1\",\"choices\":[{\"delta\":{},\"finish_reason\":\"tool_calls\"}],\"usage\":{\"prompt_tokens\":1}}\n\ndata: [DONE]\n\n"),
        ]);
        respond(200, &[("content-type", "text/event-stream"), ("cache-control", "no-cache")], body)
    })
    .await;
    let proxy = spawn_proxy(&format!("{}/inference/go", mock.base), |_| {}).await;
    let client = client();

    let started = Instant::now();
    let response = post_chat(
        &client,
        &proxy,
        Some("sse-conversation"),
        "{\"stream\":true}",
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut stream = response.bytes_stream();
    let first = timeout(Duration::from_secs(1), stream.next())
        .await
        .expect("first event timeout")
        .expect("first event present")
        .expect("first event ok");
    let first_elapsed = started.elapsed();
    assert!(
        first_elapsed < Duration::from_millis(300),
        "first SSE bytes were delayed: {first_elapsed:?}"
    );
    assert!(first.starts_with(b"data: "));
    let mut received = first.to_vec();
    while let Some(chunk) = stream.next().await {
        received.extend_from_slice(&chunk.expect("stream chunk"));
    }
    assert_eq!(Bytes::from(received), expected);
    assert!(started.elapsed() >= Duration::from_millis(350));
    let captured = mock.captured();
    assert_eq!(captured.len(), 1);
    assert_eq!(
        captured[0]
            .headers
            .get(header::ACCEPT)
            .and_then(|value| value.to_str().ok()),
        Some("text/event-stream")
    );
}

#[tokio::test]
async fn concurrent_chats_have_distinct_sessions_and_independent_streams() {
    let mock = spawn_mock(|request| async move {
        let body_text = String::from_utf8_lossy(&request.body);
        let slow = body_text.contains("slow");
        let delay = if slow { 300 } else { 0 };
        let body = chunk_stream(vec![
            (
                delay,
                if slow {
                    b"slow-first\n" as &'static [u8]
                } else {
                    b"fast-first\n"
                },
            ),
            (
                0,
                if slow {
                    b"slow-final\n"
                } else {
                    b"fast-final\n"
                },
            ),
        ]);
        respond(200, &[("content-type", "text/event-stream")], body)
    })
    .await;
    let proxy = spawn_proxy(&format!("{}/inference/go", mock.base), |_| {}).await;

    let client_one = client();
    let client_two = client();
    let proxy_two = &proxy;
    let fast = async {
        let started = Instant::now();
        let response = post_chat(
            &client_one,
            proxy_two,
            Some("fast-conversation"),
            "{\"which\":\"fast\"}",
        )
        .await;
        let body = body_bytes(response).await;
        (started.elapsed(), body)
    };
    let slow = async {
        let started = Instant::now();
        let response = post_chat(
            &client_two,
            proxy_two,
            Some("slow-conversation"),
            "{\"which\":\"slow\"}",
        )
        .await;
        let body = body_bytes(response).await;
        (started.elapsed(), body)
    };
    let ((fast_time, fast_body), (slow_time, slow_body)) = tokio::join!(fast, slow);
    assert_eq!(fast_body, Bytes::from_static(b"fast-first\nfast-final\n"));
    assert_eq!(slow_body, Bytes::from_static(b"slow-first\nslow-final\n"));
    assert!(
        fast_time < Duration::from_millis(250),
        "fast request was blocked: {fast_time:?}"
    );
    assert!(
        slow_time >= Duration::from_millis(280),
        "slow request completed early: {slow_time:?}"
    );

    let captured = mock.captured();
    assert_eq!(captured.len(), 2);
    let sessions: std::collections::HashSet<String> = captured
        .iter()
        .map(|request| {
            request
                .headers
                .get("x-opencode-session")
                .and_then(|value| value.to_str().ok())
                .unwrap()
                .to_owned()
        })
        .collect();
    assert_eq!(sessions.len(), 2);
    assert!(
        sessions
            .iter()
            .all(|session| session.starts_with("ses_qoder_"))
    );
}

#[tokio::test]
async fn client_cancellation_drops_upstream_stream_promptly() {
    let (drop_sender, drop_receiver) = oneshot::channel();
    let drop_sender = Arc::new(Mutex::new(Some(drop_sender)));
    let mock = spawn_mock(move |_request| {
        let signal = drop_sender.lock().unwrap().take();
        async move {
            let body = pending_stream(b"data: first\n\n", signal);
            respond(200, &[("content-type", "text/event-stream")], body)
        }
    })
    .await;
    let proxy = spawn_proxy(&format!("{}/inference/go", mock.base), |_| {}).await;
    let client = client();

    let response = post_chat(
        &client,
        &proxy,
        Some("cancel-conversation"),
        "{\"stream\":true}",
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut stream = response.bytes_stream();
    let first = timeout(Duration::from_secs(1), stream.next())
        .await
        .expect("first chunk timeout")
        .expect("first chunk present")
        .expect("first chunk ok");
    assert_eq!(first, Bytes::from_static(b"data: first\n\n"));
    drop(stream);

    timeout(Duration::from_secs(2), drop_receiver)
        .await
        .expect("upstream close timed out")
        .expect("upstream stream was not dropped cleanly");
}

#[tokio::test]
async fn transport_errors_redirects_and_timeouts_map_to_local_errors() {
    let unused = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let unused_address = unused.local_addr().unwrap();
    drop(unused);
    let offline_proxy = spawn_proxy(&format!("http://{unused_address}"), |_| {}).await;
    let client = client();

    let response = post_chat(&client, &offline_proxy, Some("offline"), "{}").await;
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    let error = response_json(response).await;
    assert_eq!(error["error"]["code"], "upstream_unreachable");

    let response = client
        .get(offline_proxy.url("/v1/models"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    let error = response_json(response).await;
    assert_eq!(error["error"]["code"], "upstream_unreachable");

    let redirect_mock = spawn_mock(|_request| async move {
        respond(
            302,
            &[
                ("location", "https://evil.example/redirect"),
                ("content-type", "text/plain"),
            ],
            "redirecting",
        )
    })
    .await;
    let redirect_proxy = spawn_proxy(&format!("{}/inference/go", redirect_mock.base), |_| {}).await;
    let response = post_chat(&client, &redirect_proxy, Some("redirect"), "{}").await;
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    assert!(response.headers().get(header::LOCATION).is_none());
    let error = response_json(response).await;
    assert_eq!(error["error"]["code"], "upstream_redirect");
    assert_eq!(redirect_mock.count(), 1);

    let timeout_mock = spawn_mock(|_request| async move {
        tokio::time::sleep(Duration::from_millis(500)).await;
        json_response(200, "{}")
    })
    .await;
    let timeout_proxy = spawn_proxy(&format!("{}/inference/go", timeout_mock.base), |config| {
        config.read_timeout = Duration::from_millis(100);
    })
    .await;
    let started = Instant::now();
    let response = post_chat(&client, &timeout_proxy, Some("timeout"), "{}").await;
    assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
    assert!(started.elapsed() < Duration::from_millis(400));
    let error = response_json(response).await;
    assert_eq!(error["error"]["code"], "upstream_timeout");

    let started = Instant::now();
    let response = client
        .get(timeout_proxy.url("/v1/models"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
    assert!(started.elapsed() < Duration::from_millis(400));
    let error = response_json(response).await;
    assert_eq!(error["error"]["code"], "upstream_timeout");

    let idle_mock = spawn_mock(|_request| async move {
        let body = chunk_stream(vec![(0, b"first"), (500, b"second")]);
        respond(200, &[("content-type", "text/event-stream")], body)
    })
    .await;
    let idle_proxy = spawn_proxy(&format!("{}/inference/go", idle_mock.base), |config| {
        config.read_timeout = Duration::from_millis(100);
    })
    .await;
    let started = Instant::now();
    let response = post_chat(&client, &idle_proxy, Some("idle"), "{}").await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut stream = response.bytes_stream();
    let first = timeout(Duration::from_secs(1), stream.next())
        .await
        .expect("first chunk timeout")
        .expect("first chunk present")
        .expect("first chunk ok");
    assert_eq!(first, Bytes::from_static(b"first"));
    let next = timeout(Duration::from_secs(1), stream.next())
        .await
        .expect("idle timeout did not terminate stream");
    match next {
        Some(Err(_)) | None => {}
        Some(Ok(chunk)) => panic!("unexpected chunk after idle timeout: {chunk:?}"),
    }
    assert!(started.elapsed() < Duration::from_millis(450));
}

#[tokio::test]
async fn connect_timeout_maps_to_upstream_unreachable() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_port = listener.local_addr().unwrap().port();
    let hold_connections = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((socket, _)) = listener.accept().await {
            held.push(socket);
        }
    });

    let proxy = spawn_proxy(
        &format!("https://127.0.0.1:{upstream_port}/inference/go"),
        |config| {
            config.connect_timeout = Duration::from_millis(100);
            config.read_timeout = Duration::from_secs(10);
        },
    )
    .await;
    let client = client();

    let started = Instant::now();
    let response = post_chat(&client, &proxy, Some("connect-timeout"), "{}").await;
    let elapsed = started.elapsed();
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    let error = response_json(response).await;
    assert_eq!(error["error"]["code"], "upstream_unreachable");
    assert!(
        elapsed >= Duration::from_millis(80) && elapsed < Duration::from_secs(5),
        "unexpected connect timeout duration: {elapsed:?}"
    );

    let started = Instant::now();
    let response = client.get(proxy.url("/v1/models")).send().await.unwrap();
    let elapsed = started.elapsed();
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    let error = response_json(response).await;
    assert_eq!(error["error"]["code"], "upstream_unreachable");
    assert!(
        elapsed >= Duration::from_millis(80) && elapsed < Duration::from_secs(5),
        "unexpected connect timeout duration: {elapsed:?}"
    );

    hold_connections.abort();
}

#[tokio::test]
async fn safety_rejects_bad_hosts_origins_oversized_bodies_and_redirects() {
    let mock = spawn_mock(|_request| async move { json_response(200, "{}") }).await;
    let proxy = spawn_proxy(&format!("{}/inference/go", mock.base), |config| {
        config.max_body_bytes = 32;
    })
    .await;
    let client = client();

    let response = client
        .get(proxy.url("/healthz"))
        .header(header::HOST, "evil.example:8787")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    let error = response_json(response).await;
    assert_eq!(error["error"]["code"], "forbidden_host");

    let response = client
        .get(format!("http://localhost:{}/healthz", proxy.port))
        .header(header::ORIGIN, "https://evil.example")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    let error = response_json(response).await;
    assert_eq!(error["error"]["code"], "forbidden_origin");

    let response = post_chat(&client, &proxy, Some("oversized"), vec![b'a'; 33]).await;
    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    let error = response_json(response).await;
    assert_eq!(error["error"]["code"], "payload_too_large");
    assert_eq!(mock.count(), 0);

    let response = post_chat(&client, &proxy, Some("exact-limit"), vec![b'a'; 32]).await;
    assert_eq!(response.status(), StatusCode::OK);
    let _ = response.bytes().await.unwrap();
    assert_eq!(mock.count(), 1);

    let chunked_body = format!(
        concat!(
            "POST /v1/chat/completions HTTP/1.1\r\n",
            "Host: 127.0.0.1:{}\r\n",
            "Authorization: Bearer {}\r\n",
            "Session-Id: chunked-conversation\r\n",
            "Content-Type: application/json\r\n",
            "Transfer-Encoding: chunked\r\n",
            "Connection: close\r\n",
            "\r\n",
            "14\r\n01234567890123456789\r\n",
            "14\r\n01234567890123456789\r\n",
            "0\r\n\r\n"
        ),
        proxy.port, SYNTHETIC_TOKEN
    );
    let raw = raw_http(proxy.port, chunked_body.as_bytes()).await;
    assert!(
        raw.starts_with("HTTP/1.1 413"),
        "unexpected raw response: {raw}"
    );
    assert!(
        raw.contains("payload_too_large"),
        "missing error code: {raw}"
    );
    assert_eq!(mock.count(), 1);

    let wrong_host_chat = format!(
        concat!(
            "POST /v1/chat/completions HTTP/1.1\r\n",
            "Host: evil.example:{}\r\n",
            "Authorization: Bearer {}\r\n",
            "Session-Id: host-conversation\r\n",
            "Content-Type: application/json\r\n",
            "Content-Length: 2\r\n",
            "Connection: close\r\n",
            "\r\n",
            "{{}}"
        ),
        proxy.port, SYNTHETIC_TOKEN
    );
    let raw = raw_http(proxy.port, wrong_host_chat.as_bytes()).await;
    assert!(
        raw.starts_with("HTTP/1.1 403"),
        "unexpected raw response: {raw}"
    );

    let absolute_target = format!(
        concat!(
            "GET http://evil.example/v1/models HTTP/1.1\r\n",
            "Host: 127.0.0.1:{}\r\n",
            "Connection: close\r\n",
            "\r\n"
        ),
        proxy.port
    );
    let raw = raw_http(proxy.port, absolute_target.as_bytes()).await;
    assert!(
        raw.starts_with("HTTP/1.1 400"),
        "unexpected absolute target response: {raw}"
    );
    assert!(raw.contains("bad_request"), "missing error code: {raw}");

    let connect_request = format!(
        concat!(
            "CONNECT opencode.ai:443 HTTP/1.1\r\n",
            "Host: 127.0.0.1:{}\r\n",
            "Connection: close\r\n",
            "\r\n"
        ),
        proxy.port
    );
    let raw = raw_http(proxy.port, connect_request.as_bytes()).await;
    assert!(
        raw.starts_with("HTTP/1.1 400"),
        "unexpected CONNECT response: {raw}"
    );
    assert!(raw.contains("bad_request"), "missing error code: {raw}");

    let traversal = format!(
        concat!(
            "GET /v1/../healthz HTTP/1.1\r\n",
            "Host: 127.0.0.1:{}\r\n",
            "Connection: close\r\n",
            "\r\n"
        ),
        proxy.port
    );
    let raw = raw_http(proxy.port, traversal.as_bytes()).await;
    assert!(
        raw.starts_with("HTTP/1.1 404"),
        "unexpected traversal response: {raw}"
    );
    assert!(raw.contains("not_found"), "missing error code: {raw}");

    let response = client
        .post(proxy.url("/v1/chat/completions"))
        .header("authorization", format!("Bearer {SYNTHETIC_TOKEN}"))
        .header("authorization", format!("Bearer {SYNTHETIC_TOKEN}"))
        .header("session-id", "dup-auth")
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let error = response_json(response).await;
    assert_eq!(error["error"]["code"], "bad_request");

    let response = client
        .post(proxy.url("/v1/chat/completions"))
        .header("authorization", format!("Bearer {SYNTHETIC_TOKEN}"))
        .header("session-id", "dup-ct")
        .header("content-type", "application/json")
        .header("content-type", "application/json")
        .body(vec![b'a'; 33])
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let error = response_json(response).await;
    assert_eq!(error["error"]["code"], "bad_request");

    let response = client
        .post(proxy.url("/v1/chat/completions"))
        .header("authorization", format!("Bearer {SYNTHETIC_TOKEN}"))
        .header("x-opencode-session", "malformed")
        .body(vec![b'a'; 33])
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let error = response_json(response).await;
    assert_eq!(error["error"]["code"], "invalid_session");

    assert_eq!(mock.count(), 1);
}

#[tokio::test]
async fn large_sessionless_chat_payload_is_rejected_without_probe_match() {
    let mock = spawn_mock(|_request| async move { json_response(200, "{}") }).await;
    let proxy = spawn_proxy(&format!("{}/inference/go", mock.base), |_| {}).await;
    let client = client();

    let large_content = "x".repeat(20 * 1024);
    let body = format!(
        r#"{{"model":"deepseek-v4.1-flash","messages":[{{"role":"system","content":"{large_content}"}},{{"role":"user","content":"Connection check."}}],"stream":true,"stream_options":{{"include_usage":true}},"max_tokens":16}}"#
    );
    let response = client
        .post(proxy.url("/v1/chat/completions"))
        .header("authorization", format!("Bearer {SYNTHETIC_TOKEN}"))
        .header("content-type", "application/json")
        .body(body)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let error = response_json(response).await;
    assert_eq!(error["error"]["code"], "missing_session");
    assert_eq!(mock.count(), 0);
}

#[tokio::test]
async fn stalled_chat_upload_times_out_without_forwarding() {
    let mock = spawn_mock(|_request| async move { json_response(200, "{}") }).await;
    let proxy = spawn_proxy(&format!("{}/inference/go", mock.base), |config| {
        config.body_timeout = Duration::from_millis(100);
    })
    .await;

    let partial = format!(
        concat!(
            "POST /v1/chat/completions HTTP/1.1\r\n",
            "Host: 127.0.0.1:{}\r\n",
            "Authorization: Bearer {}\r\n",
            "Session-Id: stalled-upload\r\n",
            "Content-Length: 2\r\n",
            "Connection: close\r\n",
            "\r\n",
            "{{"
        ),
        proxy.port, SYNTHETIC_TOKEN
    );
    let raw = raw_http(proxy.port, partial.as_bytes()).await;
    assert!(
        raw.starts_with("HTTP/1.1 408"),
        "unexpected response: {raw}"
    );
    assert!(
        raw.contains("request_body_timeout"),
        "missing error code: {raw}"
    );
    assert_eq!(mock.count(), 0);
}

#[tokio::test]
async fn malformed_and_truncated_chunked_bodies_return_bad_request() {
    let mock = spawn_mock(|_request| async move { json_response(200, "{}") }).await;
    let proxy = spawn_proxy(&format!("{}/inference/go", mock.base), |config| {
        config.max_body_bytes = 32;
    })
    .await;

    let malformed = format!(
        concat!(
            "POST /v1/chat/completions HTTP/1.1\r\n",
            "Host: 127.0.0.1:{}\r\n",
            "Authorization: Bearer {}\r\n",
            "Session-Id: malformed-chunk\r\n",
            "Content-Type: application/json\r\n",
            "Transfer-Encoding: chunked\r\n",
            "Connection: close\r\n",
            "\r\n",
            "ZZ\r\nnot-a-chunk\r\n0\r\n\r\n"
        ),
        proxy.port, SYNTHETIC_TOKEN
    );
    let raw = raw_http(proxy.port, malformed.as_bytes()).await;
    assert!(
        raw.starts_with("HTTP/1.1 400"),
        "unexpected raw response: {raw}"
    );
    assert!(raw.contains("bad_request"), "missing error code: {raw}");
    assert!(
        !raw.contains("payload_too_large"),
        "wrong error code: {raw}"
    );
    assert_eq!(mock.count(), 0);

    let truncated = format!(
        concat!(
            "POST /v1/chat/completions HTTP/1.1\r\n",
            "Host: 127.0.0.1:{}\r\n",
            "Authorization: Bearer {}\r\n",
            "Session-Id: truncated-chunk\r\n",
            "Content-Type: application/json\r\n",
            "Transfer-Encoding: chunked\r\n",
            "Connection: close\r\n",
            "\r\n",
            "20\r\npartial"
        ),
        proxy.port, SYNTHETIC_TOKEN
    );
    let raw = raw_http_half_close(proxy.port, truncated.as_bytes()).await;
    assert!(
        raw.starts_with("HTTP/1.1 400"),
        "unexpected raw response: {raw}"
    );
    assert!(raw.contains("bad_request"), "missing error code: {raw}");
    assert!(
        !raw.contains("payload_too_large"),
        "wrong error code: {raw}"
    );
    assert_eq!(mock.count(), 0);
}

#[tokio::test]
async fn model_catalog_is_forwarded_dynamically() {
    let catalog = Arc::new(Mutex::new(Bytes::from_static(
        br#"{"object":"list","data":[{"id":"first-dynamic-model"}]}"#,
    )));
    let catalog_for_mock = catalog.clone();
    let mock = spawn_mock(move |_request| {
        let body = catalog_for_mock.lock().unwrap().clone();
        async move { json_response(200, body) }
    })
    .await;
    let proxy = spawn_proxy(&format!("{}/inference/go", mock.base), |_| {}).await;
    let client = client();

    let response = client.get(proxy.url("/v1/models")).send().await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let first_body = body_bytes(response).await;
    assert!(String::from_utf8_lossy(&first_body).contains("first-dynamic-model"));

    *catalog.lock().unwrap() =
        Bytes::from_static(br#"{"object":"list","data":[{"id":"second-dynamic-model"}]}"#);
    let response = client.get(proxy.url("/v1/models")).send().await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let second_body = body_bytes(response).await;
    assert!(String::from_utf8_lossy(&second_body).contains("second-dynamic-model"));
    assert_eq!(mock.count(), 2);
    for request in mock.captured() {
        assert_eq!(request.method, "GET");
        assert_eq!(request.target, "/inference/go/v1/models");
        assert!(request.headers.get("x-opencode-session").is_none());
    }
}

#[derive(Clone)]
struct CaptureWriter {
    buffer: Arc<Mutex<Vec<u8>>>,
}

struct CaptureGuard {
    buffer: Arc<Mutex<Vec<u8>>>,
}

impl Write for CaptureGuard {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.buffer.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl<'a> MakeWriter<'a> for CaptureWriter {
    type Writer = CaptureGuard;

    fn make_writer(&'a self) -> Self::Writer {
        CaptureGuard {
            buffer: self.buffer.clone(),
        }
    }
}

static LOG_BUFFER: std::sync::OnceLock<Arc<Mutex<Vec<u8>>>> = std::sync::OnceLock::new();
static LOG_INIT: std::sync::Once = std::sync::Once::new();

fn install_log_capture() -> Arc<Mutex<Vec<u8>>> {
    let buffer = LOG_BUFFER
        .get_or_init(|| Arc::new(Mutex::new(Vec::new())))
        .clone();
    LOG_INIT.call_once(|| {
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::DEBUG)
            .with_writer(CaptureWriter {
                buffer: buffer.clone(),
            })
            .with_ansi(false)
            .with_target(false)
            .finish();
        let _ = tracing::subscriber::set_global_default(subscriber);
    });
    buffer
}

#[tokio::test(flavor = "current_thread")]
async fn logs_never_contain_credentials_sessions_or_bodies() {
    let logs = install_log_capture();
    logs.lock().unwrap().clear();

    let mock =
        spawn_mock(|_request| async move { json_response(200, "PROVIDER_RESPONSE_BODY_SECRET") })
            .await;
    let proxy = spawn_proxy(&format!("{}/inference/go", mock.base), |config| {
        config.diagnostics = true;
    })
    .await;
    let client = client();

    let native_session = "NATIVE_CONVERSATION_SECRET_ID";
    let request_body = "REQUEST_BODY_PROMPT_SECRET";
    let response = post_chat(&client, &proxy, Some(native_session), request_body).await;
    let body = body_bytes(response).await;
    assert_eq!(body, Bytes::from_static(b"PROVIDER_RESPONSE_BODY_SECRET"));

    let text = String::from_utf8(logs.lock().unwrap().clone()).unwrap();
    assert!(
        text.lines()
            .any(|line| line.contains("DEBUG") && line.contains("request forwarded")),
        "missing debug request log: {text}"
    );
    assert!(text.contains("request_id="), "missing request id: {text}");
    assert!(
        text.contains("route=/v1/chat/completions"),
        "missing route: {text}"
    );
    assert!(
        text.contains("upstream_status=200"),
        "missing upstream status: {text}"
    );
    assert!(
        text.contains("session_source=qoder_session_id"),
        "missing session source: {text}"
    );
    assert!(
        text.contains("diagnostics session candidate"),
        "missing diagnostics: {text}"
    );
    assert!(
        text.contains("candidate=session-id"),
        "missing candidate name: {text}"
    );
    for secret in [
        SYNTHETIC_TOKEN,
        native_session,
        request_body,
        "PROVIDER_RESPONSE_BODY_SECRET",
    ] {
        assert!(!text.contains(secret), "log leaked secret: {secret}");
    }
}

#[tokio::test]
async fn upstream_connection_is_pooled_and_reused() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let accepts = Arc::new(AtomicUsize::new(0));
    let accepts_for_task = accepts.clone();
    let server = tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            accepts_for_task.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                let mut buffer = Vec::new();
                let mut temporary = [0_u8; 1024];
                loop {
                    let header_end = loop {
                        if let Some(position) =
                            buffer.windows(4).position(|window| window == b"\r\n\r\n")
                        {
                            break position;
                        }
                        match socket.read(&mut temporary).await {
                            Ok(0) | Err(_) => return,
                            Ok(read) => buffer.extend_from_slice(&temporary[..read]),
                        }
                    };
                    buffer.drain(..header_end + 4);
                    let response = concat!(
                        "HTTP/1.1 200 OK\r\n",
                        "Content-Type: application/json\r\n",
                        "Content-Length: 2\r\n",
                        "Connection: keep-alive\r\n",
                        "\r\n",
                        "{}"
                    );
                    if socket.write_all(response.as_bytes()).await.is_err() {
                        return;
                    }
                }
            });
        }
    });

    let proxy = spawn_proxy(&format!("http://{address}/inference/go"), |_| {}).await;
    let client = client();
    for _ in 0..2 {
        let response = client.get(proxy.url("/v1/models")).send().await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.bytes().await.unwrap(), Bytes::from_static(b"{}"));
    }
    assert_eq!(accepts.load(Ordering::SeqCst), 1);
    server.abort();
}

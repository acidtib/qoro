use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde::Serialize;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProxyError {
    status: StatusCode,
    code: &'static str,
    message: &'static str,
}

impl ProxyError {
    pub fn new(status: StatusCode, code: &'static str, message: &'static str) -> Self {
        Self {
            status,
            code,
            message,
        }
    }

    pub fn status(self) -> StatusCode {
        self.status
    }

    pub fn code(self) -> &'static str {
        self.code
    }

    pub fn bad_request(message: &'static str) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "bad_request", message)
    }

    pub fn unauthorized() -> Self {
        Self::new(
            StatusCode::UNAUTHORIZED,
            "unauthorized",
            "Missing or invalid Bearer authorization header.",
        )
    }

    pub fn forbidden_host() -> Self {
        Self::new(
            StatusCode::FORBIDDEN,
            "forbidden_host",
            "Request Host is not the configured loopback address.",
        )
    }

    pub fn forbidden_origin() -> Self {
        Self::new(
            StatusCode::FORBIDDEN,
            "forbidden_origin",
            "Browser Origin requests are not accepted by this local proxy.",
        )
    }

    pub fn payload_too_large() -> Self {
        Self::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            "payload_too_large",
            "Request body exceeds the configured maximum size.",
        )
    }

    pub fn body_timeout() -> Self {
        Self::new(
            StatusCode::REQUEST_TIMEOUT,
            "request_body_timeout",
            "Timed out reading the request body.",
        )
    }

    pub fn missing_session() -> Self {
        Self::new(
            StatusCode::BAD_REQUEST,
            "missing_session",
            "Missing Qoder conversation session header (Session-Id). Configure Qoder to use Qoro as its custom OpenAI-compatible provider.",
        )
    }

    pub fn invalid_session() -> Self {
        Self::new(
            StatusCode::BAD_REQUEST,
            "invalid_session",
            "Invalid or ambiguous session identifier header.",
        )
    }

    pub fn not_found() -> Self {
        Self::new(StatusCode::NOT_FOUND, "not_found", "Unknown route.")
    }

    pub fn method_not_allowed() -> Self {
        Self::new(
            StatusCode::METHOD_NOT_ALLOWED,
            "method_not_allowed",
            "Method is not allowed for this route.",
        )
    }

    pub fn upstream_unreachable() -> Self {
        Self::new(
            StatusCode::BAD_GATEWAY,
            "upstream_unreachable",
            "Upstream provider request failed.",
        )
    }

    pub fn upstream_timeout() -> Self {
        Self::new(
            StatusCode::GATEWAY_TIMEOUT,
            "upstream_timeout",
            "Upstream provider request timed out.",
        )
    }

    pub fn upstream_redirect() -> Self {
        Self::new(
            StatusCode::BAD_GATEWAY,
            "upstream_redirect",
            "Upstream provider returned a redirect, which is not allowed.",
        )
    }

    pub fn internal() -> Self {
        Self::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal_error",
            "Internal proxy error.",
        )
    }
}

#[derive(Serialize)]
struct ErrorEnvelope<'a> {
    error: ErrorBody<'a>,
}

#[derive(Serialize)]
struct ErrorBody<'a> {
    message: &'a str,
    #[serde(rename = "type")]
    kind: &'a str,
    code: &'a str,
}

impl IntoResponse for ProxyError {
    fn into_response(self) -> Response {
        let envelope = ErrorEnvelope {
            error: ErrorBody {
                message: self.message,
                kind: "proxy_error",
                code: self.code,
            },
        };
        let payload = serde_json::to_vec(&envelope).unwrap_or_else(|_| {
            b"{\"error\":{\"message\":\"Internal proxy error.\",\"type\":\"proxy_error\",\"code\":\"internal_error\"}}"
                .to_vec()
        });
        let mut response = (
            self.status,
            [(header::CONTENT_TYPE, "application/json")],
            payload,
        )
            .into_response();
        response.extensions_mut().insert(self);
        response
    }
}

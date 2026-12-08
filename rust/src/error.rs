//! Error types. Every API failure maps to one [`Error`] variant by HTTP status
//! and the server's error `code`; the parsed body is always available in
//! [`ApiErrorBody::detail`], and the answer itself in [`ApiErrorBody::headers`] and
//! [`ApiErrorBody::body`].
//!
//! Redaction covers everything an error exposes. Whatever of a response an error carries —
//! its `Display` and `Debug` text, `message`, `code`, `detail` (every string value in it;
//! object keys are left alone), `body` and the values of `headers` — went through the SDK's
//! redaction when the error was built: an API key (a `gsk-…` token) reads `gsk-REDACTED`,
//! and any other credential the request itself carried — an API key that is not of that
//! form, the OIDC token of a keyless exchange — reads `[redacted]` (looked for as a literal
//! only when it is 8 characters or longer, so that it cannot rewrite ordinary text). Nothing
//! else is changed: an answer that echoes no credential is carried byte for byte.

use std::fmt;
use std::time::Duration;

use reqwest::header::{HeaderMap, HeaderValue, RETRY_AFTER};
use serde_json::Value;

/// Result alias used across the crate.
pub type Result<T> = std::result::Result<T, Error>;

/// Shared payload carried by every API-originated error variant.
#[derive(Debug, Clone, Default)]
pub struct ApiErrorBody {
    /// HTTP status code.
    pub status: u16,
    /// Machine-readable error code (`sb_box_plan_required`, `memory_expired`, …), if any.
    pub code: Option<String>,
    /// Human-readable message.
    pub message: String,
    /// The parsed JSON body (or `{"raw": "<text>"}` when the body was not JSON), with
    /// credentials redacted in every string value.
    pub detail: Value,
    /// `Retry-After` header, when present.
    pub retry_after: Option<Duration>,
    /// `x-request-id` header, when present.
    pub request_id: Option<String>,
    /// All headers of the response this error was returned for (lookups ignore case:
    /// `headers.get("location")`), with credentials redacted in their values. Empty when
    /// the error was not made from an HTTP response. Not part of the error's `Display`.
    pub headers: HeaderMap,
    /// The response body as text (empty when there was none), whether or not it was JSON;
    /// [`detail`](Self::detail) stays the parsed form. It is the body as received — byte
    /// for byte when it echoes no credential — with credentials redacted (see the module
    /// documentation). Not part of the error's `Display`.
    pub body: String,
}

impl fmt::Display for ApiErrorBody {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "HTTP {}", self.status)?;
        if let Some(code) = &self.code {
            write!(f, " [{code}]")?;
        }
        if !self.message.is_empty() {
            write!(f, ": {}", redact(&self.message))?;
        }
        if let Some(id) = &self.request_id {
            write!(f, " (request {id})")?;
        }
        Ok(())
    }
}

/// Details of a plan-limit rejection ([`Error::Limit`]).
#[derive(Debug, Clone, Default)]
pub struct LimitInfo {
    /// `sb_box_concurrency_limit`, `sb_box_spec_limit` or `sb_box_build_concurrency_limit`.
    pub code: String,
    pub plan: Option<String>,
    pub limit: Option<Value>,
    pub current: Option<Value>,
    pub requested: Option<Value>,
}

/// All errors produced by this crate.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// 400 / 422 — the request was rejected as invalid. `errors` lists field problems on 422.
    #[error("invalid request: {body}")]
    Validation {
        body: Box<ApiErrorBody>,
        errors: Vec<Value>,
    },
    /// 401 — missing or invalid API key.
    #[error("authentication failed: {body}")]
    Authentication { body: Box<ApiErrorBody> },
    /// 402 — the account has no credits left.
    #[error("insufficient credits: {body}")]
    InsufficientCredits {
        body: Box<ApiErrorBody>,
        balance: Option<f64>,
    },
    /// 403 with `sb_box_plan_required` — the feature needs a higher plan.
    #[error("plan required: {body}")]
    PlanRequired {
        body: Box<ApiErrorBody>,
        plan: Option<String>,
        upgrade: Option<String>,
    },
    /// 403 — permission denied for another reason.
    #[error("forbidden: {body}")]
    Forbidden { body: Box<ApiErrorBody> },
    /// 404 — unknown (or killed) sandbox / template / file.
    #[error("not found: {body}")]
    NotFound { body: Box<ApiErrorBody> },
    /// 404 with `sb_box_region_retired` — the record lives in a region that is no longer served.
    #[error("region retired: {body}")]
    RegionRetired {
        body: Box<ApiErrorBody>,
        region: Option<String>,
    },
    /// 408 — `exec` hit its timeout; `killed` says whether the process was terminated.
    #[error("command timed out: {body}")]
    CommandTimeout {
        body: Box<ApiErrorBody>,
        killed: bool,
    },
    /// 409 with a `*_limit` code — a plan limit was reached; see [`LimitInfo`].
    #[error("limit reached: {body}")]
    Limit {
        body: Box<ApiErrorBody>,
        info: Box<LimitInfo>,
    },
    /// 409 with `sb_box_interpreter_unavailable` — `run_code` is not available on this template.
    #[error("interpreter unavailable: {body}")]
    InterpreterUnavailable { body: Box<ApiErrorBody> },
    /// 409 — the operation conflicts with the sandbox's current state.
    #[error("conflict: {body}")]
    Conflict { body: Box<ApiErrorBody> },
    /// 410 — the sandbox's disk is gone. `recovery` lists the accepted next steps
    /// (`rollback` when the sandbox has save points); otherwise create a new sandbox.
    #[error("disk lost: {body}")]
    DiskLost {
        body: Box<ApiErrorBody>,
        recovery: Vec<String>,
    },
    /// 428 — the memory snapshot expired; `recovery` lists the accepted next steps (e.g. `reset`).
    #[error("memory expired: {body}")]
    MemoryExpired {
        body: Box<ApiErrorBody>,
        recovery: Vec<String>,
    },
    /// 499 — the server saw the client disconnect.
    #[error("client disconnected: {body}")]
    ClientDisconnected { body: Box<ApiErrorBody> },
    /// 502 with `sb_box_interpreter_start_failed`.
    #[error("interpreter failed to start: {body}")]
    InterpreterStartFailed { body: Box<ApiErrorBody> },
    /// Any other 5xx.
    #[error("server error: {body}")]
    Server { body: Box<ApiErrorBody> },
    /// The general API error: an answer that is neither a result nor one of the errors
    /// above. That is any `4xx` without a variant of its own (`405`, `418`, `429` — with
    /// [`Error::retry_after`] when the server sent `Retry-After`) and any `3xx`: the SDK's
    /// own HTTP clients do not follow redirects (the API key never travels to another
    /// origin), so the redirect comes back here with its `Location` in
    /// [`ApiErrorBody::headers`]. Never retried.
    #[error("api error: {body}")]
    Api { body: Box<ApiErrorBody> },
    /// Transport-level failure (DNS, TLS, timeout, connection reset) or a malformed response.
    #[error("transport error: {0}")]
    Transport(String),
    /// No free connection became available within the client's `pool_timeout`; nothing was
    /// sent. The client is doing more at once than its pool allows: raise
    /// `ClientBuilder::limits` / `long_limits`, or lower the concurrency. Never retried.
    /// Counts as a transport error ([`Error::is_transport`]).
    #[error("pool timeout: {0}")]
    PoolTimeout(String),
    /// The connection failed after the request was sent, so the outcome is not known.
    /// Returned by calls that are never retried because they have side effects (`exec`,
    /// `exec_stream`, `exec_with`, `run_code`): the command may or may not have run. Check the
    /// sandbox before repeating it. Counts as a transport error ([`Error::is_transport`]).
    #[error("result unknown: {0}")]
    ResultUnknown(String),
    /// A file write stored a different number of bytes than were sent.
    #[error("write to {path}: sent {expected} bytes, the sandbox stored {written}")]
    IncompleteWrite {
        path: String,
        expected: u64,
        written: u64,
    },
    /// A local file could not be read or written (`files().upload` / `download`).
    #[error("local i/o error: {0}")]
    Io(#[from] std::io::Error),
    /// A streamed command (`exec_with`) reported a failure other than a timeout through an
    /// `error` event; `stage` names where it happened.
    #[error("command failed: {message}")]
    Command {
        message: String,
        stage: Option<String>,
    },
    /// A template build finished with status `error`.
    #[error("template build failed: {build_error}")]
    TemplateBuild {
        template_id: String,
        build_error: String,
    },
    /// A `wait`-style call exceeded its deadline.
    #[error("timed out waiting for {what}")]
    WaitTimeout { what: String },
    /// Keyless access: the OIDC token could not be obtained, or no key can be had for it
    /// (see [`crate::Client::from_oidc`]).
    #[error("oidc: {0}")]
    Oidc(String),
    /// Client-side configuration problem (missing key, bad URL, non-string metadata…).
    #[error("configuration error: {0}")]
    Config(String),
}

impl Error {
    /// Append `hint` to the message of an API-originated error.
    pub(crate) fn with_hint(mut self, hint: &str) -> Self {
        if let Some(body) = self.body_mut() {
            body.message = format!("{} ({hint})", body.message);
        }
        self
    }

    fn body_mut(&mut self) -> Option<&mut ApiErrorBody> {
        match self {
            Error::Validation { body, .. }
            | Error::Authentication { body }
            | Error::InsufficientCredits { body, .. }
            | Error::PlanRequired { body, .. }
            | Error::Forbidden { body }
            | Error::NotFound { body }
            | Error::RegionRetired { body, .. }
            | Error::CommandTimeout { body, .. }
            | Error::Limit { body, .. }
            | Error::InterpreterUnavailable { body }
            | Error::Conflict { body }
            | Error::DiskLost { body, .. }
            | Error::MemoryExpired { body, .. }
            | Error::ClientDisconnected { body }
            | Error::InterpreterStartFailed { body }
            | Error::Server { body }
            | Error::Api { body } => Some(body.as_mut()),
            _ => None,
        }
    }

    /// The API body for API-originated variants.
    pub fn body(&self) -> Option<&ApiErrorBody> {
        match self {
            Error::Validation { body, .. }
            | Error::Authentication { body }
            | Error::InsufficientCredits { body, .. }
            | Error::PlanRequired { body, .. }
            | Error::Forbidden { body }
            | Error::NotFound { body }
            | Error::RegionRetired { body, .. }
            | Error::CommandTimeout { body, .. }
            | Error::Limit { body, .. }
            | Error::InterpreterUnavailable { body }
            | Error::Conflict { body }
            | Error::DiskLost { body, .. }
            | Error::MemoryExpired { body, .. }
            | Error::ClientDisconnected { body }
            | Error::InterpreterStartFailed { body }
            | Error::Server { body }
            | Error::Api { body } => Some(body.as_ref()),
            _ => None,
        }
    }

    /// HTTP status, when the error came from the API.
    pub fn status(&self) -> Option<u16> {
        self.body().map(|b| b.status)
    }

    /// Server error code, when present.
    pub fn code(&self) -> Option<&str> {
        self.body().and_then(|b| b.code.as_deref())
    }

    /// `Retry-After` hint, when the server sent one.
    pub fn retry_after(&self) -> Option<Duration> {
        self.body().and_then(|b| b.retry_after)
    }

    /// The headers of the response, when the error came from the API.
    pub fn headers(&self) -> Option<&HeaderMap> {
        self.body().map(|b| &b.headers)
    }

    /// True for 404 (including [`Error::RegionRetired`]).
    pub fn is_not_found(&self) -> bool {
        matches!(self, Error::NotFound { .. } | Error::RegionRetired { .. })
    }

    /// True for failures that produced no HTTP response: [`Error::Transport`],
    /// [`Error::PoolTimeout`] and [`Error::ResultUnknown`].
    pub fn is_transport(&self) -> bool {
        matches!(
            self,
            Error::Transport(_) | Error::PoolTimeout(_) | Error::ResultUnknown(_)
        )
    }

    pub(crate) fn transport(e: impl fmt::Display) -> Self {
        Error::Transport(redact(&e.to_string()))
    }

    /// [`Error::Transport`] becomes [`Error::ResultUnknown`]; everything else is unchanged.
    pub(crate) fn into_result_unknown(self) -> Self {
        match self {
            Error::Transport(m) => Error::ResultUnknown(m),
            other => other,
        }
    }

    /// The error for an HTTP response: `headers` and `body_text` are kept on it, redacted
    /// first — as is everything else the error takes from the response.
    pub(crate) fn from_http(
        status: u16,
        mut headers: HeaderMap,
        body_text: &str,
        secrets: Secrets<'_>,
    ) -> Self {
        for value in headers.values_mut() {
            // Bytes that are not text are left alone.
            let Ok(text) = std::str::from_utf8(value.as_bytes()) else {
                continue;
            };
            let clean = secrets.scrub(text);
            if clean != text {
                *value = HeaderValue::from_bytes(clean.as_bytes())
                    .unwrap_or_else(|_| HeaderValue::from_static(REDACTED));
            }
        }
        let retry_after = retry_after_of(&headers);
        let request_id = headers
            .get("x-request-id")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        let text = secrets.scrub(body_text);
        // Parsed as received, then redacted string by string: an escape inside a JSON
        // string cannot hide part of a credential.
        let detail = match serde_json::from_str::<Value>(body_text) {
            Ok(mut parsed) => {
                secrets.scrub_value(&mut parsed);
                parsed
            }
            Err(_) => serde_json::json!({ "raw": text }),
        };
        let mut e = Self::from_parts(status, detail, &text, retry_after, request_id);
        if let Some(body) = e.body_mut() {
            body.headers = headers;
            body.body = text;
        }
        e
    }

    /// A `404` made on the client: nothing was received, so it has no headers and no body.
    pub(crate) fn not_found(message: String) -> Self {
        Error::NotFound {
            body: Box::new(ApiErrorBody {
                status: 404,
                message: redact(&message),
                ..Default::default()
            }),
        }
    }

    /// Build the right variant from a status and a body text (no response headers or raw
    /// body are recorded: see [`from_http`](Self::from_http)).
    pub(crate) fn from_response(
        status: u16,
        body_text: &str,
        retry_after: Option<Duration>,
        request_id: Option<String>,
    ) -> Self {
        let secrets = Secrets::default();
        let text = secrets.scrub(body_text);
        let detail = match serde_json::from_str::<Value>(body_text) {
            Ok(mut parsed) => {
                secrets.scrub_value(&mut parsed);
                parsed
            }
            Err(_) => serde_json::json!({ "raw": text }),
        };
        Self::from_parts(status, detail, &text, retry_after, request_id)
    }

    /// The variant for `status` from a parsed body; `detail` and `body_text` are already
    /// redacted, so every field taken from them is.
    fn from_parts(
        status: u16,
        detail: Value,
        body_text: &str,
        retry_after: Option<Duration>,
        request_id: Option<String>,
    ) -> Self {
        // `{"detail": {...}}`, `{"detail": "..."}`, `{"error": "..."}`, or a flat object.
        let inner: &Value = match detail.get("detail") {
            Some(d @ Value::Object(_)) => d,
            _ => &detail,
        };
        let code = inner
            .get("code")
            .or_else(|| detail.get("code"))
            .or_else(|| detail.get("reason"))
            .and_then(Value::as_str)
            .map(str::to_owned);
        let message = [
            inner.get("message"),
            detail.get("detail").filter(|v| v.is_string()),
            detail.get("error"),
            detail.get("message"),
            detail.get("raw"),
        ]
        .into_iter()
        .flatten()
        .find_map(|v| v.as_str().map(str::to_owned))
        .unwrap_or_else(|| body_text.chars().take(200).collect());
        let body = Box::new(ApiErrorBody {
            status,
            code: code.clone(),
            message: redact(&message),
            detail: detail.clone(),
            retry_after,
            request_id,
            headers: HeaderMap::new(),
            body: String::new(),
        });
        let s = |k: &str| inner.get(k).and_then(Value::as_str).map(str::to_owned);
        let v = |k: &str| inner.get(k).cloned();
        let code_str = code.as_deref().unwrap_or("");
        match status {
            400 => Error::Validation {
                body,
                errors: vec![],
            },
            401 => Error::Authentication { body },
            402 => Error::InsufficientCredits {
                balance: inner.get("balance").and_then(Value::as_f64),
                body,
            },
            403 if code_str == "sb_box_plan_required" => Error::PlanRequired {
                plan: s("plan"),
                upgrade: s("upgrade"),
                body,
            },
            403 => Error::Forbidden { body },
            404 if code_str == "sb_box_region_retired" => Error::RegionRetired {
                region: s("region"),
                body,
            },
            404 => Error::NotFound { body },
            408 => Error::CommandTimeout {
                killed: detail
                    .get("killed")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
                body,
            },
            409 if code_str.ends_with("_limit") => Error::Limit {
                info: Box::new(LimitInfo {
                    code: code_str.to_owned(),
                    plan: s("plan"),
                    limit: v("limit"),
                    current: v("current"),
                    requested: v("requested"),
                }),
                body,
            },
            409 if code_str == "sb_box_interpreter_unavailable" => {
                Error::InterpreterUnavailable { body }
            }
            409 => Error::Conflict { body },
            410 => Error::DiskLost {
                recovery: string_list(detail.get("recovery")),
                body,
            },
            422 => Error::Validation {
                errors: detail
                    .get("errors")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default(),
                body,
            },
            428 => Error::MemoryExpired {
                recovery: string_list(detail.get("recovery")),
                body,
            },
            499 => Error::ClientDisconnected { body },
            502 if code_str == "sb_box_interpreter_start_failed" => {
                Error::InterpreterStartFailed { body }
            }
            // A redirect is not followed and is not a result; a 4xx with no variant of its
            // own is a client error, not a server error.
            300..=499 => Error::Api { body },
            _ => Error::Server { body },
        }
    }
}

/// The `Retry-After` header as a duration (seconds, fractions allowed).
pub(crate) fn retry_after_of(headers: &HeaderMap) -> Option<Duration> {
    headers
        .get(RETRY_AFTER)?
        .to_str()
        .ok()?
        .trim()
        .parse::<f64>()
        .ok()
        .and_then(|s| Duration::try_from_secs_f64(s).ok())
}

/// What a credential the request carried reads as in an error, when it is not a `gsk-…`
/// key (those read `gsk-REDACTED`).
pub(crate) const REDACTED: &str = "[redacted]";

/// The credentials of one request, replaced wherever the answer echoes them.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Secrets<'a> {
    /// The API key the request carried.
    pub key: Option<&'a str>,
    /// The OIDC token a keyless exchange sent.
    pub token: Option<&'a str>,
}

impl Secrets<'_> {
    /// A credential shorter than this is not searched for as a literal: replacing it would
    /// rewrite ordinary text. (A `gsk-…` key is recognised by its form whatever its length.)
    const MIN_LITERAL: usize = 8;

    /// `s` with every credential replaced, unchanged otherwise: the token and a key that
    /// is not of the `gsk-…` form read [`REDACTED`], any `gsk-…` key reads `gsk-REDACTED`.
    pub(crate) fn scrub(&self, s: &str) -> String {
        let mut out = s.to_owned();
        // A key of the `gsk-…` form is left to the pattern; anything else the request
        // carried is looked for as it is.
        let literals = [self.token, self.key.filter(|k| !k.starts_with("gsk-"))];
        for secret in literals.into_iter().flatten() {
            if secret.len() >= Self::MIN_LITERAL && out.contains(secret) {
                out = out.replace(secret, REDACTED);
            }
        }
        redact(&out)
    }

    /// Every string value in `v`, at any depth; keys are left alone.
    pub(crate) fn scrub_value(&self, v: &mut Value) {
        match v {
            Value::String(s) => {
                let clean = self.scrub(s);
                if clean != *s {
                    *s = clean;
                }
            }
            Value::Array(items) => items.iter_mut().for_each(|i| self.scrub_value(i)),
            Value::Object(fields) => fields.values_mut().for_each(|f| self.scrub_value(f)),
            _ => {}
        }
    }
}

/// Replace any `gsk-…` key material in `s` with `gsk-REDACTED`.
pub fn redact(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(i) = rest.find("gsk-") {
        out.push_str(&rest[..i]);
        out.push_str("gsk-REDACTED");
        let tail = &rest[i + 4..];
        let n = tail
            .char_indices()
            .find(|(_, c)| !(c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-')))
            .map(|(j, _)| j)
            .unwrap_or(tail.len());
        rest = &tail[n..];
    }
    out.push_str(rest);
    out
}

fn string_list(v: Option<&Value>) -> Vec<String> {
    v.and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(|x| x.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redacts_keys() {
        assert_eq!(redact("key gsk-abc.DEF_9 here"), "key gsk-REDACTED here");
        assert_eq!(redact("none"), "none");
        assert_eq!(redact("gsk-x"), "gsk-REDACTED");
    }

    #[test]
    fn scrubs_the_credentials_of_the_request() {
        let scrub = |key, token, s: &str| Secrets { key, token }.scrub(s);
        // A `gsk-…` key, the client's own or not, is recognised by its form.
        assert_eq!(
            scrub(Some("gsk-own.KEY"), None, "a gsk-own.KEY b gsk-other c"),
            "a gsk-REDACTED b gsk-REDACTED c"
        );
        // Any other credential the request carried is looked for as it is …
        assert_eq!(
            scrub(
                Some("customkey-01"),
                Some("eyJ.token.sig"),
                "k customkey-01 t eyJ.token.sig"
            ),
            "k [redacted] t [redacted]"
        );
        // … unless it is so short that it would rewrite ordinary text.
        assert_eq!(
            scrub(Some("key"), Some("tok-1"), "a key, tok-1"),
            "a key, tok-1"
        );
        assert_eq!(scrub(None, None, "nothing here"), "nothing here");
    }

    #[test]
    fn error_stays_small() {
        // Users return `sbbox::Result<()>` from `main`; keep under clippy's 128-byte threshold.
        assert!(
            std::mem::size_of::<Error>() <= 128,
            "{}",
            std::mem::size_of::<Error>()
        );
    }

    #[test]
    fn maps_limit() {
        let e = Error::from_response(
            409,
            r#"{"detail":{"code":"sb_box_concurrency_limit","limit":2,"current":2,"plan":"free","message":"too many"}}"#,
            None,
            None,
        );
        match e {
            Error::Limit { info, .. } => {
                assert_eq!(info.code, "sb_box_concurrency_limit");
                assert_eq!(info.limit, Some(serde_json::json!(2)));
            }
            other => panic!("{other:?}"),
        }
    }
}

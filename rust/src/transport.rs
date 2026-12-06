//! HTTP plumbing: auth, user agent, timeouts, retries, connection pools, error mapping.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures_util::{Stream, StreamExt};
use rand::Rng;
use reqwest::header::{HeaderMap, HeaderValue, RETRY_AFTER};
use reqwest::{Method, RequestBuilder, Response, StatusCode};
use serde::de::DeserializeOwned;
use serde::Serialize;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::error::{redact, Error, Result};
use crate::oidc::OidcAuth;

pub(crate) const DEFAULT_BASE_URL: &str = "https://www.genspark.ai/api/sb-box/v1";
pub(crate) const USER_AGENT: &str = concat!(
    "sbbox-rust-sdk/",
    env!("CARGO_PKG_VERSION"),
    " (+https://www.genspark.ai/sb-box/docs)"
);
/// Request timeout of the calls that boot a sandbox (create, resume, rollback, clone, reset,
/// migrate) unless overridden per call.
pub(crate) const BOOT_TIMEOUT: Duration = Duration::from_secs(120);
/// Timeout of calls that block for as long as the server does (wait / connect streams).
pub(crate) const NO_DEADLINE: Duration = Duration::from_secs(24 * 3600);

/// Retry behaviour of one request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Retry {
    /// Never retried (create, exec, writes …).
    Never,
    /// Up to `retries` attempts on connection errors and 502/503/504 with jittered backoff.
    Idempotent,
    /// 503 honours `Retry-After` (default 2 s) until the call deadline.
    HonourRetryAfter,
}

/// How one call is carried: which pool, its timeout and its failure semantics.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Call {
    pub retry: Retry,
    /// Per-request timeout.
    pub timeout: Duration,
    /// How long `Retry::HonourRetryAfter` keeps waiting on 503.
    pub deadline: Duration,
    /// Rides the pool of long-running calls.
    pub long: bool,
    /// A failure after the request was sent is [`Error::ResultUnknown`].
    pub unknown: bool,
    /// The body can be sent only once (a stream): the request is not sent again with a new
    /// key after a `401`.
    pub once: bool,
}

impl Call {
    /// A short call (lifecycle, lists, small JSON).
    pub fn short(retry: Retry, timeout: Duration) -> Self {
        Self {
            retry,
            timeout,
            deadline: timeout,
            long: false,
            unknown: false,
            once: false,
        }
    }
    /// A long-running call (exec, streams, file transfer, wait).
    pub fn long(retry: Retry, timeout: Duration) -> Self {
        Self {
            long: true,
            ..Self::short(retry, timeout)
        }
    }
    pub fn result_unknown(mut self) -> Self {
        self.unknown = true;
        self
    }
    pub fn once(mut self) -> Self {
        self.once = true;
        self
    }
    pub fn deadline(mut self, deadline: Duration) -> Self {
        self.deadline = deadline;
        self
    }
}

/// Hook run on every request just before it is sent.
pub(crate) type HookFn = dyn Fn(&mut reqwest::Request) -> Result<()> + Send + Sync;

#[derive(Clone)]
pub(crate) struct RequestHook(pub Arc<HookFn>);

impl fmt::Debug for RequestHook {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("RequestHook(..)")
    }
}

/// Where the API key of a request comes from.
pub(crate) enum Auth {
    /// A key the caller holds.
    Key(String),
    /// A short-lived key obtained for an OIDC token.
    Oidc(OidcAuth),
}

impl fmt::Debug for Auth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Auth::Key(_) => f.write_str("Key(<hidden>)"),
            Auth::Oidc(o) => o.fmt(f),
        }
    }
}

impl Auth {
    /// The key to put on a request; a keyless client exchanges or renews first when needed.
    pub async fn key(&self) -> Result<String> {
        match self {
            Auth::Key(k) => Ok(k.clone()),
            Auth::Oidc(o) => o.key(None).await,
        }
    }

    /// Whether a key that was answered `401` can be replaced by a new one.
    pub fn renewable(&self) -> bool {
        matches!(self, Auth::Oidc(o) if o.renewable())
    }

    /// Replace the key `refused` (unless another request already did).
    pub async fn renew(&self, refused: &str) -> Result<()> {
        match self {
            Auth::Key(_) => Ok(()),
            Auth::Oidc(o) => o.key(Some(refused)).await.map(|_| ()),
        }
    }
}

/// One connection pool and the gate that bounds how many requests use it at once.
#[derive(Debug)]
pub(crate) struct Pool {
    pub http: reqwest::Client,
    pub gate: Arc<Semaphore>,
}

impl Pool {
    pub fn new(http: reqwest::Client, max_connections: usize) -> Self {
        Self {
            http,
            gate: Arc::new(Semaphore::new(max_connections)),
        }
    }
}

#[derive(Debug)]
pub(crate) struct Transport {
    /// Short calls.
    pub short: Pool,
    /// Long-running calls: exec, streams, run-code, file transfer, wait / connect.
    pub long: Pool,
    /// Budget for getting a free slot in a pool.
    pub pool_timeout: Duration,
    /// Caller-supplied headers added to every request.
    pub headers: HeaderMap,
    pub hook: Option<RequestHook>,
    pub base_url: String,
    pub auth: Auth,
    pub timeout: Duration,
    pub retries: u32,
    pub user_agent: String,
}

/// A successful response together with its slot in the pool: the slot is released when the
/// body has been read (or the stream made from it is dropped).
pub(crate) struct Prepared {
    pub status: StatusCode,
    response: Response,
    permit: OwnedSemaphorePermit,
}

impl Prepared {
    /// The whole body.
    pub async fn bytes(self) -> std::result::Result<Bytes, reqwest::Error> {
        let _permit = self.permit;
        self.response.bytes().await
    }

    /// The body in chunks; the pool slot lives as long as the stream.
    pub fn bytes_stream(
        self,
    ) -> impl Stream<Item = std::result::Result<Bytes, reqwest::Error>> + Send {
        let permit = self.permit;
        self.response.bytes_stream().map(move |chunk| {
            let _held = &permit;
            chunk
        })
    }

    /// The body parsed as JSON.
    pub async fn json<T: DeserializeOwned>(self) -> Result<T> {
        parse(&self.bytes().await.map_err(Error::transport)?)
    }
}

impl Transport {
    pub fn url(&self, path: &str) -> String {
        format!(
            "{}/{}",
            self.base_url.trim_end_matches('/'),
            path.trim_start_matches('/')
        )
    }

    /// Wait for a slot in `pool`; the wait has its own budget and its own error.
    async fn acquire(
        &self,
        pool: &Pool,
        method: &Method,
        path: &str,
    ) -> Result<OwnedSemaphorePermit> {
        match tokio::time::timeout(self.pool_timeout, pool.gate.clone().acquire_owned()).await {
            Ok(Ok(permit)) => Ok(permit),
            _ => Err(Error::PoolTimeout(redact(&format!(
                "{method} {path}: no free connection in the pool within {:?}",
                self.pool_timeout
            )))),
        }
    }

    /// Finish a request: default headers (never over a header the call set), then the hook.
    fn finish(&self, rb: RequestBuilder) -> Result<reqwest::Request> {
        let mut req = rb.build().map_err(Error::transport)?;
        for (name, value) in &self.headers {
            if !req.headers().contains_key(name) {
                req.headers_mut().insert(name.clone(), value.clone());
            }
        }
        if let Some(hook) = &self.hook {
            (hook.0)(&mut req)?;
        }
        Ok(req)
    }

    /// Execute with the retry policy; `decorate` adds the body and headers of each attempt.
    pub async fn execute<F>(
        &self,
        call: Call,
        method: Method,
        path: &str,
        mut decorate: F,
    ) -> Result<Prepared>
    where
        F: FnMut(RequestBuilder) -> RequestBuilder,
    {
        let pool = if call.long { &self.long } else { &self.short };
        let retry = call.retry;
        let start = tokio::time::Instant::now();
        let mut attempt: u32 = 0;
        let mut renewed = false;
        loop {
            attempt += 1;
            // Before taking a pool slot: a keyless client may have to exchange first.
            let key = self.auth.key().await?;
            let permit = self.acquire(pool, &method, path).await?;
            let rb = pool
                .http
                .request(method.clone(), self.url(path))
                .header("X-Api-Key", &key)
                .header(reqwest::header::USER_AGENT, &self.user_agent)
                .timeout(call.timeout);
            let req = self.finish(decorate(rb))?;
            let sent = pool.http.execute(req).await;
            match sent {
                Ok(resp) => {
                    let status = resp.status();
                    let retry_after = parse_retry_after(resp.headers().get(RETRY_AFTER));
                    let request_id = resp
                        .headers()
                        .get("x-request-id")
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_owned);
                    if status.as_u16() == 401 && !renewed && self.auth.renewable() {
                        // A keyless client's key was revoked or expired early: one fresh
                        // exchange, one more try (a `401` means the request was not acted
                        // on). A body that cannot be sent again fails this call, but the
                        // next one has the new key.
                        renewed = true;
                        if !call.once {
                            attempt -= 1;
                            drop(resp);
                            drop(permit);
                            self.auth.renew(&key).await?;
                            continue;
                        }
                        // The 401 is what the caller needs to see, whatever the exchange says.
                        let _ = self.auth.renew(&key).await;
                    }
                    let transient = matches!(status.as_u16(), 502..=504);
                    let again = match retry {
                        Retry::Never => false,
                        Retry::Idempotent => transient && attempt <= self.retries,
                        Retry::HonourRetryAfter => {
                            status.as_u16() == 503 && start.elapsed() < call.deadline
                        }
                    };
                    if again {
                        let wait = match retry {
                            Retry::HonourRetryAfter => {
                                retry_after.unwrap_or(Duration::from_secs(2))
                            }
                            _ => backoff(attempt),
                        };
                        drop(resp);
                        drop(permit);
                        tokio::time::sleep(wait).await;
                        continue;
                    }
                    if status.is_success() {
                        return Ok(Prepared {
                            status,
                            response: resp,
                            permit,
                        });
                    }
                    let text = resp.text().await.unwrap_or_default();
                    return Err(Error::from_response(
                        status.as_u16(),
                        &text,
                        retry_after,
                        request_id,
                    ));
                }
                Err(e) => {
                    drop(permit);
                    let connection = e.is_connect() || e.is_timeout() || e.is_request();
                    let again =
                        matches!(retry, Retry::Idempotent) && connection && attempt <= self.retries;
                    if again {
                        tokio::time::sleep(backoff(attempt)).await;
                        continue;
                    }
                    // The connection was made, so the server may have acted on the request.
                    if call.unknown && !e.is_connect() && !e.is_builder() {
                        return Err(Error::ResultUnknown(redact(&e.to_string())));
                    }
                    return Err(Error::Transport(redact(&e.to_string())));
                }
            }
        }
    }

    /// A JSON call described by `call`.
    pub async fn json_with<T: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        body: Option<&impl Serialize>,
        call: Call,
    ) -> Result<T> {
        let body = match body {
            Some(b) => Some(serde_json::to_vec(b).map_err(Error::transport)?),
            None => None,
        };
        let prepared = self
            .execute(call, method, path, |mut rb| {
                if let Some(b) = &body {
                    rb = rb
                        .header(reqwest::header::CONTENT_TYPE, "application/json")
                        .body(b.clone());
                }
                rb
            })
            .await?;
        let bytes = prepared.bytes().await.map_err(|e| {
            let e = Error::transport(e);
            if call.unknown {
                e.into_result_unknown()
            } else {
                e
            }
        })?;
        parse(&bytes)
    }

    /// A short JSON call.
    pub async fn json<T: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        body: Option<&impl Serialize>,
        retry: Retry,
        timeout: Duration,
    ) -> Result<T> {
        self.json_with(method, path, body, Call::short(retry, timeout))
            .await
    }

    pub async fn get<T: DeserializeOwned>(&self, path: &str) -> Result<T> {
        self.json::<T>(
            Method::GET,
            path,
            None::<&()>,
            Retry::Idempotent,
            self.timeout,
        )
        .await
    }

    pub async fn post<T: DeserializeOwned>(
        &self,
        path: &str,
        body: &impl Serialize,
        retry: Retry,
        timeout: Duration,
    ) -> Result<T> {
        self.json(Method::POST, path, Some(body), retry, timeout)
            .await
    }

    pub async fn delete<T: DeserializeOwned>(&self, path: &str) -> Result<T> {
        self.json::<T>(
            Method::DELETE,
            path,
            None::<&()>,
            Retry::Idempotent,
            self.timeout,
        )
        .await
    }
}

fn parse<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    if bytes.is_empty() {
        // Allow unit-ish responses (`()` / Value::Null).
        return serde_json::from_slice(b"null").map_err(Error::transport);
    }
    serde_json::from_slice(bytes).map_err(|e| {
        Error::Transport(format!(
            "malformed response: {e} (body: {})",
            redact(&String::from_utf8_lossy(&bytes[..bytes.len().min(200)]))
        ))
    })
}

fn backoff(attempt: u32) -> Duration {
    let base_ms: u64 = match attempt {
        1 => 500,
        2 => 1000,
        _ => 2000,
    };
    let jitter = rand::thread_rng().gen_range(0..=base_ms / 4);
    Duration::from_millis(base_ms + jitter)
}

fn parse_retry_after(v: Option<&HeaderValue>) -> Option<Duration> {
    v?.to_str()
        .ok()?
        .trim()
        .parse::<f64>()
        .ok()
        .map(Duration::from_secs_f64)
}

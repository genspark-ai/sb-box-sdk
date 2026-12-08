//! HTTP plumbing: auth, user agent, timeouts, retries, connection pools, error mapping.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures_util::{Stream, StreamExt};
use rand::Rng;
use reqwest::header::HeaderMap;
use reqwest::{Method, RequestBuilder, Response, StatusCode};
use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::Value;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::error::{redact, retry_after_of, Error, Result, Secrets};
use crate::oidc::OidcAuth;

pub(crate) const DEFAULT_BASE_URL: &str = "https://www.genspark.ai/api/sb-box/v1";
pub(crate) const USER_AGENT: &str = concat!(
    "sbbox-rust-sdk/",
    env!("CARGO_PKG_VERSION"),
    " (+https://www.genspark.ai/sb-box/docs)"
);
/// Request timeout of the calls that boot a sandbox (create, resume, rollback, clone, reset,
/// migrate) or start a process in one (commands start, pty open) unless overridden per call.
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
    /// 503 honours `Retry-After` (default 2 s) until the call deadline — unless the client
    /// was built with `retries(0)`, which repeats nothing.
    HonourRetryAfter,
}

/// What a caller set for one call through the `with_*` methods of [`crate::Sandboxes`],
/// [`crate::Sandbox`] and [`crate::Templates`].
#[derive(Debug, Clone, Default)]
pub(crate) struct CallOpts {
    /// Replaces the request timeout of the calls that take one.
    pub request_timeout: Option<Duration>,
    /// `with_wait_on_busy(false)`: a `503` of clone / reset / migrate is returned at once.
    pub no_wait_on_busy: bool,
    /// Top-level JSON fields merged over the body the SDK builds.
    pub extra_body: Option<Value>,
    /// Query parameters merged over the ones the SDK sets.
    pub extra_query: Vec<(String, String)>,
    /// A lifetime in seconds, sent as given.
    pub lifetime: Option<f64>,
}

impl CallOpts {
    /// What a handle made by a service keeps: the request timeout, nothing else.
    pub fn inherited(&self) -> Self {
        Self {
            request_timeout: self.request_timeout,
            ..Self::default()
        }
    }

    /// The request timeout of a call whose default is `default`.
    pub fn timeout(&self, default: Duration) -> Duration {
        self.request_timeout.unwrap_or(default)
    }

    /// The retry class of clone / reset / migrate.
    pub fn busy(&self) -> Retry {
        if self.no_wait_on_busy {
            Retry::Never
        } else {
            Retry::HonourRetryAfter
        }
    }

    /// The lifetime to send, when one was set; `NaN` and infinities are refused.
    pub fn lifetime(&self) -> Result<Option<f64>> {
        match self.lifetime {
            Some(s) if !s.is_finite() => Err(Error::Config(format!(
                "a lifetime must be a finite number of seconds, not {s}"
            ))),
            other => Ok(other),
        }
    }

    /// The caller's extra fields, when there are any.
    fn extra(&self) -> Result<Option<&serde_json::Map<String, Value>>> {
        match &self.extra_body {
            None | Some(Value::Null) => Ok(None),
            Some(Value::Object(o)) if o.is_empty() => Ok(None),
            Some(Value::Object(o)) => Ok(Some(o)),
            Some(_) => Err(Error::Config(
                "extra_body must be a JSON object of top-level fields".into(),
            )),
        }
    }

    /// The JSON body of a call: what the SDK built with the caller's extra fields merged
    /// over it (a shallow merge of top-level keys; the caller's value wins). Without extra
    /// fields the bytes are exactly what the SDK builds.
    pub fn body(&self, built: &impl Serialize) -> Result<Vec<u8>> {
        let Some(extra) = self.extra()? else {
            return serde_json::to_vec(built).map_err(Error::transport);
        };
        let mut body = match serde_json::to_value(built).map_err(Error::transport)? {
            Value::Object(o) => o,
            _ => Default::default(),
        };
        for (k, v) in extra {
            body.insert(k.clone(), v.clone());
        }
        serde_json::to_vec(&body).map_err(Error::transport)
    }

    /// The body of a call that sends none: still none without extra fields.
    pub fn body_or_none(&self) -> Result<Option<Vec<u8>>> {
        match self.extra()? {
            Some(extra) => serde_json::to_vec(extra)
                .map(Some)
                .map_err(Error::transport),
            None => Ok(None),
        }
    }

    /// `path` with the caller's extra query parameters merged in: a parameter the SDK set
    /// under the same name is replaced. Without extra parameters the path is unchanged.
    pub fn path(&self, path: &str) -> String {
        if self.extra_query.is_empty() {
            return path.to_owned();
        }
        let (base, query) = path.split_once('?').unwrap_or((path, ""));
        let replaced = |raw: &str| {
            let name = raw.split('=').next().unwrap_or(raw);
            let name: String = url::form_urlencoded::parse(name.as_bytes())
                .next()
                .map(|(k, _)| k.into_owned())
                .unwrap_or_default();
            self.extra_query.iter().any(|(k, _)| *k == name)
        };
        let mut parts: Vec<String> = query
            .split('&')
            .filter(|raw| !raw.is_empty() && !replaced(raw))
            .map(str::to_owned)
            .collect();
        let enc =
            |s: &str| -> String { url::form_urlencoded::byte_serialize(s.as_bytes()).collect() };
        parts.extend(
            self.extra_query
                .iter()
                .map(|(k, v)| format!("{}={}", enc(k), enc(v))),
        );
        format!("{base}?{}", parts.join("&"))
    }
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

/// The per-call option methods shared by [`crate::Sandboxes`], [`crate::Sandbox`] and
/// [`crate::Templates`] (each keeps its options in a field `o`).
macro_rules! call_options {
    (common) => {
        /// The same value with `timeout` as the request timeout of the calls that take a
        /// per-call budget, instead of their defaults: `create`, `freeze` (the request,
        /// not the wait for `frozen`), `resume`, `rollback`, `clone_sandbox`, `reset`,
        /// `migrate`, `grow_disk`, `commands().start`, `pty().open` and
        /// `templates().build` (120 s); `exec`, `exec_stream`, `exec_with` and `run_code`
        /// (the command's timeout + 30 s). Other calls ignore it.
        ///
        /// It replaces that number and nothing else: it is applied per attempt, is never
        /// sent to the server (a command's own `timeout` is unchanged) and never raises
        /// the connect timeout. A sandbox handle returned by a call keeps it.
        ///
        /// ```no_run
        /// # async fn demo(client: sbbox::Client) -> sbbox::Result<()> {
        /// use std::time::Duration;
        /// let sb = client
        ///     .sandboxes()
        ///     .with_request_timeout(Duration::from_secs(300))
        ///     .create(&sbbox::CreateSandboxRequest::base())
        ///     .await?;
        /// # Ok(()) }
        /// ```
        pub fn with_request_timeout(mut self, timeout: std::time::Duration) -> Self {
            self.o.request_timeout = Some(timeout);
            self
        }

        /// The same value with `fields` — a JSON object — merged into the JSON body of
        /// the calls that take extra fields: `create`, `freeze`, `resume`, `rollback`,
        /// `clone_sandbox`, `reset`, `migrate`, `grow_disk`, `set_timeout`, `exec`,
        /// `exec_stream`, `exec_with`, `run_code`, `commands().start`, `pty().open`,
        /// `templates().build` and `grant`. For what the SDK does not model yet.
        ///
        /// A shallow merge of top-level keys: on a key the SDK also sets, yours wins (the
        /// whole value), and a `null` is sent as `null`. Nothing is validated, renamed or
        /// dropped. A call that sends no body (`freeze`) still sends none when `fields` is
        /// empty. Anything but an object (or `null`) fails the call with
        /// [`Error::Config`](crate::Error::Config). A second call replaces the first; the
        /// handles a call returns do not keep it.
        ///
        /// ```no_run
        /// # async fn demo(sb: sbbox::Sandbox) -> sbbox::Result<()> {
        /// let out = sb
        ///     .clone()
        ///     .with_extra_body(serde_json::json!({"newField": true}))
        ///     .exec("make", &sbbox::ExecOptions::default())
        ///     .await?;
        /// # Ok(()) }
        /// ```
        pub fn with_extra_body(mut self, fields: serde_json::Value) -> Self {
            self.o.extra_body = Some(fields);
            self
        }

        /// The same value with `query` added to the URL of the calls that take extra
        /// fields (see [`with_extra_body`](Self::with_extra_body)) and of `list` /
        /// `list_page`. A parameter the SDK sets under the same name (`state` on a
        /// listing) is replaced by yours. Values are sent as text (`true` / `false` for
        /// booleans). A second call replaces the first; the handles a call returns do not
        /// keep it.
        pub fn with_extra_query<I, K, V>(mut self, query: I) -> Self
        where
            I: IntoIterator<Item = (K, V)>,
            K: Into<String>,
            V: ToString,
        {
            self.o.extra_query = query
                .into_iter()
                .map(|(k, v)| (k.into(), v.to_string()))
                .collect();
            self
        }
    };
    (lifecycle) => {
        /// The same value with the wait on a busy answer turned on (the default) or off
        /// for `clone_sandbox`, `reset` and `migrate`. Those calls wait out a `503` +
        /// `Retry-After` and send the request again for up to 120 s; with `false` the
        /// first `503` is returned at once as [`Error::Server`](crate::Error::Server)
        /// with `retry_after` set, after exactly one request. (A client built with
        /// `retries(0)` never waits.)
        pub fn with_wait_on_busy(mut self, wait: bool) -> Self {
            self.o.no_wait_on_busy = !wait;
            self
        }

        /// The same value with `seconds` as the lifetime sent by `set_timeout`, `resume`,
        /// `rollback` and `create`, instead of their whole-second argument (which is then
        /// ignored). The number goes on the wire as given — `1.5` as `1.5`, `300.0` as
        /// `300.0` — never rounded. `NaN` and infinities fail the call with
        /// [`Error::Config`](crate::Error::Config).
        ///
        /// ```no_run
        /// # async fn demo(sb: sbbox::Sandbox) -> sbbox::Result<()> {
        /// sb.clone().with_lifetime(1.5).set_timeout(0).await?; // sends {"timeout":1.5}
        /// # Ok(()) }
        /// ```
        pub fn with_lifetime(mut self, seconds: f64) -> Self {
            self.o.lifetime = Some(seconds);
            self
        }
    };
}
pub(crate) use call_options;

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
    /// The key the request carried: never shown in an error made from the answer.
    key: String,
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
        let key = self.key.clone();
        parse(&self.bytes().await.map_err(Error::transport)?, &key)
    }
}

impl Transport {
    /// `text` taken from an answer, safe to put in an error: the client's key and any
    /// `gsk-…` key are replaced.
    pub async fn scrub(&self, text: &str) -> String {
        let key = match &self.auth {
            Auth::Key(k) => Some(k.clone()),
            // Never an exchange for this: the key in use is the one the SDK holds, if any.
            Auth::Oidc(_) => None,
        };
        Secrets {
            key: key.as_deref(),
            token: None,
        }
        .scrub(text)
    }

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
                    let retry_after = retry_after_of(resp.headers());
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
                        // `retries(0)` repeats nothing: no wait on a busy answer either.
                        Retry::HonourRetryAfter => {
                            status.as_u16() == 503
                                && self.retries > 0
                                && start.elapsed() < call.deadline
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
                            key,
                        });
                    }
                    // Only 2xx is a result: a redirect that reaches the SDK is an error like
                    // any other answer, with the response's headers and raw body on it.
                    let headers = resp.headers().clone();
                    let text = resp.text().await.unwrap_or_default();
                    let secrets = Secrets {
                        key: Some(&key),
                        token: None,
                    };
                    return Err(Error::from_http(status.as_u16(), headers, &text, secrets));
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
        self.send(method, path, body, call).await
    }

    /// A JSON call whose body is already serialised.
    pub async fn send<T: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        body: Option<Vec<u8>>,
        call: Call,
    ) -> Result<T> {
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
        let key = prepared.key.clone();
        let bytes = prepared.bytes().await.map_err(|e| {
            let e = Error::transport(e);
            if call.unknown {
                e.into_result_unknown()
            } else {
                e
            }
        })?;
        parse(&bytes, &key)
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

fn parse<T: DeserializeOwned>(bytes: &[u8], key: &str) -> Result<T> {
    if bytes.is_empty() {
        // Allow unit-ish responses (`()` / Value::Null).
        return serde_json::from_slice(b"null").map_err(Error::transport);
    }
    // The parser's message can quote the body: all of it is redacted.
    serde_json::from_slice(bytes).map_err(|e| {
        let secrets = Secrets {
            key: Some(key),
            token: None,
        };
        Error::Transport(secrets.scrub(&format!(
            "malformed response: {e} (body: {})",
            String::from_utf8_lossy(&bytes[..bytes.len().min(200)])
        )))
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

#[cfg(test)]
mod tests {
    use super::*;

    fn opts(query: &[(&str, &str)]) -> CallOpts {
        CallOpts {
            extra_query: query
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect(),
            ..CallOpts::default()
        }
    }

    #[test]
    fn extra_query_is_merged_and_the_callers_key_wins() {
        assert_eq!(opts(&[]).path("a?state=x,y"), "a?state=x,y");
        assert_eq!(opts(&[("k", "v w")]).path("a"), "a?k=v+w");
        assert_eq!(
            opts(&[("state", "frozen"), ("n", "1")]).path("a?state=x,y&path=%2Ff"),
            "a?path=%2Ff&state=frozen&n=1"
        );
    }

    #[test]
    fn extra_body_is_a_shallow_merge() {
        let o = CallOpts {
            extra_body: Some(serde_json::json!({"a": {"x": 1}, "n": null})),
            ..CallOpts::default()
        };
        let got: Value =
            serde_json::from_slice(&o.body(&serde_json::json!({"a": {"y": 2}, "b": 1})).unwrap())
                .unwrap();
        assert_eq!(got, serde_json::json!({"a": {"x": 1}, "b": 1, "n": null}));
        assert!(CallOpts::default().body_or_none().unwrap().is_none());
        let empty = CallOpts {
            extra_body: Some(serde_json::json!({})),
            ..CallOpts::default()
        };
        assert!(empty.body_or_none().unwrap().is_none());
        assert_eq!(
            empty.body(&serde_json::json!({"b": 1})).unwrap(),
            b"{\"b\":1}"
        );
        let bad = CallOpts {
            extra_body: Some(serde_json::json!([1])),
            ..CallOpts::default()
        };
        assert!(matches!(bad.body(&()), Err(Error::Config(_))));
    }
}

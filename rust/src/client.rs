//! The entry point: [`Client`] and [`ClientBuilder`].

use std::sync::Arc;
use std::time::Duration;

use crate::error::{Error, Result};
use crate::oidc::{exchange_url, OidcAuth, OidcToken};
use crate::sandboxes::Sandboxes;
use crate::templates::Templates;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};

use crate::transport::{Auth, Pool, RequestHook, Transport, DEFAULT_BASE_URL, USER_AGENT};
use crate::types::{Limits, Regions, Usage};

/// Size of one connection pool (see [`ClientBuilder::limits`] / [`ClientBuilder::long_limits`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct PoolLimits {
    /// Requests that may be in flight on the pool at once. A long-running call holds its
    /// slot until its response body or stream is finished or dropped.
    pub max_connections: usize,
    /// Idle keep-alive connections kept per host (ignored when you supply the
    /// `reqwest::Client` yourself).
    pub max_idle_per_host: usize,
}

impl PoolLimits {
    /// `max_connections` concurrent requests, 20 idle keep-alive connections.
    pub fn new(max_connections: usize) -> Self {
        Self {
            max_connections,
            max_idle_per_host: 20,
        }
    }
    /// Idle keep-alive connections kept per host.
    pub fn max_idle_per_host(mut self, n: usize) -> Self {
        self.max_idle_per_host = n;
        self
    }
}

const DEFAULT_LIMITS: PoolLimits = PoolLimits {
    max_connections: 100,
    max_idle_per_host: 20,
};
const DEFAULT_LONG_LIMITS: PoolLimits = PoolLimits {
    max_connections: 200,
    max_idle_per_host: 20,
};
const DEFAULT_POOL_TIMEOUT: Duration = Duration::from_secs(15);
const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Headers a caller may not set through `default_header(s)`: the SDK owns them.
const RESERVED_HEADERS: [&str; 2] = ["x-api-key", "user-agent"];

/// Async SB-Box client. Cheap to clone (clones share the connection pools); use one per
/// process.
#[derive(Debug, Clone)]
pub struct Client {
    pub(crate) t: Arc<Transport>,
}

/// Builder for [`Client`].
#[derive(Debug, Default)]
pub struct ClientBuilder {
    api_key: Option<String>,
    oidc: Option<OidcToken>,
    base_url: Option<String>,
    timeout: Option<Duration>,
    retries: Option<u32>,
    user_agent_suffix: Option<String>,
    http: Option<reqwest::Client>,
    long_http: Option<reqwest::Client>,
    limits: Option<PoolLimits>,
    long_limits: Option<PoolLimits>,
    pool_timeout: Option<Duration>,
    connect_timeout: Option<Duration>,
    headers: Vec<(String, String)>,
    hook: Option<RequestHook>,
}

impl ClientBuilder {
    /// API key (`gsk-…`). Falls back to `SBBOX_API_KEY`, then `GSK_API_KEY`.
    pub fn api_key(mut self, key: impl Into<String>) -> Self {
        self.api_key = Some(key.into());
        self
    }
    /// Keyless access: instead of an API key, exchange the workload's OIDC token for a
    /// short-lived key (see [`Client::from_oidc`]). `source` is an [`OidcToken`] or a plain
    /// token (`&str` / `String`). No API key is needed, and none is read from the
    /// environment; setting both this and [`api_key`](Self::api_key) is rejected by
    /// [`build`](Self::build).
    pub fn oidc_token(mut self, source: impl Into<OidcToken>) -> Self {
        self.oidc = Some(source.into());
        self
    }
    /// Base URL. Falls back to `SBBOX_BASE_URL`, then `https://www.genspark.ai/api/sb-box/v1`.
    pub fn base_url(mut self, url: impl Into<String>) -> Self {
        self.base_url = Some(url.into());
        self
    }
    /// Default per-request timeout (60 s).
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }
    /// Retry attempts for idempotent calls (3). `0` means no automatic repetition of any
    /// kind: no retry of reads and idempotent calls, and no wait on the `503` +
    /// `Retry-After` answer of `clone_sandbox` / `reset` / `migrate` either — every call
    /// sends exactly one request. (Polling you ask for — `freeze(wait)`, `wait_ready` — and
    /// the keyless re-exchange after a `401` are not retries.)
    pub fn retries(mut self, retries: u32) -> Self {
        self.retries = Some(retries);
        self
    }
    /// Appended to the `User-Agent`, e.g. your app name/version.
    pub fn user_agent_suffix(mut self, suffix: impl Into<String>) -> Self {
        self.user_agent_suffix = Some(suffix.into());
        self
    }
    /// Bring your own `reqwest::Client` (proxies, TLS roots …). Without
    /// [`long_http_client`](Self::long_http_client) it carries the long-running calls too.
    ///
    /// Its connect timeout and redirect policy are yours: the SDK sets
    /// [`connect_timeout`](Self::connect_timeout) and "follow no redirect" only on the
    /// clients it builds. Give it `reqwest::redirect::Policy::none()` so the API key never
    /// follows a redirect; a `3xx` that reaches the SDK is [`Error::Api`] either way.
    pub fn http_client(mut self, http: reqwest::Client) -> Self {
        self.http = Some(http);
        self
    }
    /// Bring your own `reqwest::Client` for the long-running calls (`exec`, `exec_stream`,
    /// `run_code`, file transfer, `commands` wait / connect, `pty` connect).
    pub fn long_http_client(mut self, http: reqwest::Client) -> Self {
        self.long_http = Some(http);
        self
    }
    /// Size of the pool for short calls (default: 100 concurrent requests, 20 idle
    /// connections).
    pub fn limits(mut self, limits: PoolLimits) -> Self {
        self.limits = Some(limits);
        self
    }
    /// Size of the pool for long-running calls (default: 200 concurrent requests, 20 idle
    /// connections). A long-running call holds its slot for as long as the command or stream
    /// lasts, so this is how many commands, streams and transfers can be in flight at once.
    pub fn long_limits(mut self, limits: PoolLimits) -> Self {
        self.long_limits = Some(limits);
        self
    }
    /// How long a request may wait for a free slot in its pool (15 s) before it fails with
    /// [`Error::PoolTimeout`]. Nothing has been sent at that point.
    pub fn pool_timeout(mut self, timeout: Duration) -> Self {
        self.pool_timeout = Some(timeout);
        self
    }
    /// How long connecting may take (10 s), on the HTTP clients the SDK builds. It applies
    /// to every call, including the ones without a deadline (`wait`, the `connect`
    /// streams), and no budget raises it: not a per-call `with_request_timeout`, not
    /// [`timeout`](Self::timeout), not a command timeout. A budget shorter than it bounds
    /// the whole call, connecting included.
    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = Some(timeout);
        self
    }
    /// Add a header to every request. `X-Api-Key` and `User-Agent` belong to the SDK and are
    /// rejected by [`build`](Self::build); a header a call sets itself (`Content-Type`,
    /// `Accept`) wins over a default.
    pub fn default_header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }
    /// Add several headers to every request (see [`default_header`](Self::default_header)).
    pub fn default_headers<I, K, V>(mut self, headers: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        self.headers
            .extend(headers.into_iter().map(|(k, v)| (k.into(), v.into())));
        self
    }
    /// Run `hook` on every request just before it is sent (every attempt of a retried call),
    /// e.g. to stamp a short-lived credential or a trace header. An error from the hook fails
    /// the call without sending anything.
    pub fn request_hook<F>(mut self, hook: F) -> Self
    where
        F: Fn(&mut reqwest::Request) -> Result<()> + Send + Sync + 'static,
    {
        self.hook = Some(RequestHook(Arc::new(hook)));
        self
    }

    pub fn build(self) -> Result<Client> {
        let api_key = match (&self.oidc, self.api_key) {
            (Some(_), Some(_)) => {
                return Err(Error::Config(
                    "both api_key and oidc_token are set: use one of them".into(),
                ))
            }
            (Some(_), None) => None,
            (None, key) => Some(
                key.or_else(|| std::env::var("SBBOX_API_KEY").ok())
                    .or_else(|| std::env::var("GSK_API_KEY").ok())
                    .map(|k| k.trim().to_owned())
                    .filter(|k| !k.is_empty())
                    .ok_or_else(|| {
                        Error::Config(
                            "no API key: pass ClientBuilder::api_key or set SBBOX_API_KEY (or GSK_API_KEY)"
                                .into(),
                        )
                    })?,
            ),
        };
        let base_url = resolve_base_url(self.base_url);
        let parsed = url::Url::parse(&base_url)
            .map_err(|e| Error::Config(format!("invalid base_url {base_url:?}: {e}")))?;
        if !matches!(parsed.scheme(), "http" | "https") {
            return Err(Error::Config(format!(
                "base_url must be http(s): {base_url:?}"
            )));
        }
        let user_agent = match self.user_agent_suffix {
            Some(s) if !s.trim().is_empty() => format!("{USER_AGENT} {}", s.trim()),
            _ => USER_AGENT.to_owned(),
        };
        let mut headers = HeaderMap::new();
        for (name, value) in &self.headers {
            if RESERVED_HEADERS.contains(&name.to_ascii_lowercase().as_str()) {
                return Err(Error::Config(format!(
                    "default_headers may not set {name:?}; use api_key / user_agent_suffix"
                )));
            }
            let n = HeaderName::from_bytes(name.as_bytes())
                .map_err(|e| Error::Config(format!("default header name {name:?}: {e}")))?;
            let v = HeaderValue::from_str(value)
                .map_err(|e| Error::Config(format!("default header {name:?}: {e}")))?;
            headers.insert(n, v);
        }
        // A pool the caller supplies is the caller's to size: the SDK bounds it only when a
        // limit was set explicitly. A supplied client without a long one carries both kinds.
        let short_owned = self.http.is_some();
        let long_owned = self.long_http.is_some() || self.http.is_some();
        let limits = self.limits.unwrap_or(DEFAULT_LIMITS);
        let long_limits = self.long_limits.unwrap_or(DEFAULT_LONG_LIMITS);
        if limits.max_connections == 0 || long_limits.max_connections == 0 {
            return Err(Error::Config(
                "pool limits: max_connections must be at least 1".into(),
            ));
        }
        let bound = |owned: bool, explicit: Option<PoolLimits>, default: PoolLimits| match explicit
        {
            Some(l) => l.max_connections,
            None if owned => tokio::sync::Semaphore::MAX_PERMITS,
            None => default.max_connections,
        };
        let short_max = bound(short_owned, self.limits, DEFAULT_LIMITS);
        let long_max = bound(long_owned, self.long_limits, DEFAULT_LONG_LIMITS);
        let connect_timeout = self.connect_timeout.unwrap_or(DEFAULT_CONNECT_TIMEOUT);
        let make = |l: PoolLimits| {
            reqwest::Client::builder()
                .pool_max_idle_per_host(l.max_idle_per_host)
                .connect_timeout(connect_timeout)
                // Only 2xx is a result, and the API key never travels to another origin.
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .map_err(|e| Error::Config(format!("http client: {e}")))
        };
        let (http, long_http) = match (self.http, self.long_http) {
            (Some(h), Some(l)) => (h, l),
            (Some(h), None) => (h.clone(), h),
            (None, Some(l)) => (make(limits)?, l),
            (None, None) => (make(limits)?, make(long_limits)?),
        };
        let auth = match (api_key, self.oidc) {
            (Some(key), _) => Auth::Key(key),
            (None, Some(token)) => Auth::Oidc(OidcAuth::new(
                token,
                exchange_url(&base_url)?,
                http.clone(),
                user_agent.clone(),
            )),
            (None, None) => return Err(Error::Config("no API key".into())),
        };
        Ok(Client {
            t: Arc::new(Transport {
                short: Pool::new(http, short_max),
                long: Pool::new(long_http, long_max),
                pool_timeout: self.pool_timeout.unwrap_or(DEFAULT_POOL_TIMEOUT),
                headers,
                hook: self.hook,
                base_url: base_url.trim_end_matches('/').to_owned(),
                auth,
                timeout: self.timeout.unwrap_or(Duration::from_secs(60)),
                retries: self.retries.unwrap_or(3),
                user_agent,
            }),
        })
    }
}

/// The base URL in use: the explicit one, else `SBBOX_BASE_URL`, else the default.
pub(crate) fn resolve_base_url(explicit: Option<String>) -> String {
    explicit
        .or_else(|| std::env::var("SBBOX_BASE_URL").ok())
        .filter(|u| !u.trim().is_empty())
        .unwrap_or_else(|| DEFAULT_BASE_URL.to_owned())
}

impl Client {
    /// Start configuring a client.
    pub fn builder() -> ClientBuilder {
        ClientBuilder::default()
    }

    /// Client from the environment (`SBBOX_API_KEY` / `GSK_API_KEY`, `SBBOX_BASE_URL`).
    pub fn from_env() -> Result<Self> {
        Self::builder().build()
    }

    /// Client with an explicit key and default settings.
    pub fn new(api_key: impl Into<String>) -> Result<Self> {
        Self::builder().api_key(api_key).build()
    }

    /// A client that needs no stored key: it exchanges an OIDC token for a short-lived one.
    ///
    /// `source` is the OIDC token of the workload (a CI job, a Kubernetes service account)
    /// or, better, an [`OidcToken`] that returns a fresh one each time — for example
    /// [`OidcToken::github_actions`]. The token's audience must be the audience of a trust
    /// rule of the account. Nothing is sent here: the key is obtained on the first request,
    /// renewed shortly before it expires, and replaced once when a request is answered `401`.
    /// For other settings use [`ClientBuilder::oidc_token`].
    ///
    /// ```no_run
    /// # fn demo() -> sbbox::Result<()> {
    /// use sbbox::{Client, OidcToken};
    /// let client = Client::from_oidc(OidcToken::github_actions("gsk/tr-..."))?;
    /// # Ok(()) }
    /// ```
    pub fn from_oidc(source: impl Into<OidcToken>) -> Result<Self> {
        Self::builder().oidc_token(source).build()
    }

    /// The base URL in use.
    pub fn base_url(&self) -> &str {
        &self.t.base_url
    }

    /// Template operations.
    pub fn templates(&self) -> Templates {
        Templates::new(self.t.clone())
    }

    /// Sandbox operations.
    pub fn sandboxes(&self) -> Sandboxes {
        Sandboxes::new(self.t.clone())
    }

    /// `GET /regions`.
    pub async fn regions(&self) -> Result<Regions> {
        self.t.get("regions").await
    }

    /// `GET /limits`.
    pub async fn limits(&self) -> Result<Limits> {
        self.t.get("limits").await
    }

    /// `GET /usage?days=` (1–366).
    pub async fn usage(&self, days: u32) -> Result<Usage> {
        self.t.get(&format!("usage?days={days}")).await
    }
}

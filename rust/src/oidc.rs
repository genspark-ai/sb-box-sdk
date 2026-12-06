//! Keyless access: exchange a workload's OIDC token for a short-lived API key.
//!
//! A CI job or a Kubernetes workload proves who it is with the OIDC token its own platform
//! signs for it, and gets an API key that expires — nothing has to be stored in the
//! pipeline. The account's owner first declares which identities are trusted (a *trust
//! rule*, made in the API keys settings); the rule's `audience` is what the workload asks
//! its platform to put in the token.
//!
//! ```no_run
//! # fn demo() -> sbbox::Result<()> {
//! use sbbox::{Client, OidcToken};
//! let client = Client::from_oidc(OidcToken::github_actions("gsk/tr-..."))?;
//! # Ok(()) }
//! ```
//!
//! The client exchanges the token on its first request and again shortly before the key
//! expires. Give it a source that can return a fresh token for each exchange
//! ([`OidcToken::provider`], [`OidcToken::provider_sync`], [`OidcToken::github_actions`]);
//! a fixed token ([`OidcToken::fixed`]) works for a single short job.

use std::fmt;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use futures_util::future::BoxFuture;
use reqwest::header::{AUTHORIZATION, RETRY_AFTER, USER_AGENT as USER_AGENT_HEADER};
use serde_json::Value;
use tokio::sync::Mutex;
use tokio::time::Instant;

use crate::client::resolve_base_url;
use crate::error::{redact, Error, Result};
use crate::transport::USER_AGENT;

/// Where tokens are exchanged, on the API's origin.
pub const EXCHANGE_PATH: &str = "/api/oidc/exchange";
/// Renew this long before the key expires (or a tenth of its lifetime, if that is less), so
/// a request does not start with a key that runs out while it is on the wire.
const RENEW_MARGIN: Duration = Duration::from_secs(60);
const EXCHANGE_TIMEOUT: Duration = Duration::from_secs(30);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Lifetime assumed when the exchange does not say.
const DEFAULT_EXPIRES_IN: Duration = Duration::from_secs(3600);

type Provider = dyn Fn() -> BoxFuture<'static, Result<String>> + Send + Sync;

/// Where a keyless client gets the workload's OIDC token.
///
/// `&str` and `String` convert into a fixed token, so `Client::from_oidc("eyJ…")` works.
/// `Debug` never shows the token.
#[derive(Clone)]
pub struct OidcToken(Source);

#[derive(Clone)]
enum Source {
    Fixed(String),
    Provider(Arc<Provider>),
}

impl OidcToken {
    /// One token, as is. The key it buys cannot be renewed: once that key has expired,
    /// requests fail with [`Error::Oidc`]. Enough for a single short job.
    pub fn fixed(token: impl Into<String>) -> Self {
        Self(Source::Fixed(token.into()))
    }

    /// An async function that returns a fresh token. It is called for every exchange: on
    /// the first request, shortly before the key expires, and when a key is answered `401`.
    pub fn provider<F, Fut>(f: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<String>> + Send + 'static,
    {
        Self(Source::Provider(Arc::new(move || Box::pin(f()))))
    }

    /// A plain function that returns a fresh token (see [`provider`](Self::provider)), e.g.
    /// one that reads a projected service-account token file. It runs on the async runtime,
    /// so it should not block for long.
    pub fn provider_sync<F>(f: F) -> Self
    where
        F: Fn() -> Result<String> + Send + Sync + 'static,
    {
        Self(Source::Provider(Arc::new(move || {
            let token = f();
            Box::pin(async move { token })
        })))
    }

    /// The token of the running GitHub Actions job for `audience` (the trust rule's
    /// audience), requested anew for every exchange: see [`github_actions_token`].
    pub fn github_actions(audience: impl Into<String>) -> Self {
        let audience: String = audience.into();
        Self::provider(move || {
            let audience = audience.clone();
            async move { github_actions_token(&audience).await }
        })
    }

    fn renewable(&self) -> bool {
        matches!(self.0, Source::Provider(_))
    }

    async fn get(&self) -> Result<String> {
        let token = match &self.0 {
            Source::Fixed(t) => t.clone(),
            Source::Provider(f) => f().await?,
        };
        let token = token.trim();
        if token.is_empty() {
            return Err(Error::Oidc("the token source returned no token".into()));
        }
        Ok(token.to_owned())
    }
}

impl fmt::Debug for OidcToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self.0 {
            Source::Fixed(_) => "OidcToken::fixed(<hidden>)",
            Source::Provider(_) => "OidcToken::provider(..)",
        })
    }
}

impl From<String> for OidcToken {
    fn from(token: String) -> Self {
        Self::fixed(token)
    }
}

impl From<&str> for OidcToken {
    fn from(token: &str) -> Self {
        Self::fixed(token)
    }
}

/// The key an OIDC token bought. `Debug` never shows the key.
#[derive(Clone)]
#[non_exhaustive]
pub struct ExchangedKey {
    /// The API key; used like any other.
    pub api_key: String,
    /// The key's id.
    pub key_id: Option<String>,
    /// How long the key lives from the moment it was issued.
    pub expires_in: Duration,
    /// What the key may do.
    pub scopes: Vec<String>,
    /// The trust rule that granted it.
    pub rule: Option<String>,
    /// The `data` object of the exchange response, without the key.
    pub raw: Value,
}

impl fmt::Debug for ExchangedKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ExchangedKey")
            .field("api_key", &"<hidden>")
            .field("key_id", &self.key_id)
            .field("expires_in", &self.expires_in)
            .field("scopes", &self.scopes)
            .field("rule", &self.rule)
            .field("raw", &self.raw)
            .finish()
    }
}

impl ExchangedKey {
    fn from_response(bytes: &[u8]) -> Result<Self> {
        // Never quote the body in an error: it holds the key.
        let no_key = || Error::Oidc("the exchange answered without a key".into());
        let body: Value = serde_json::from_slice(bytes).map_err(|_| no_key())?;
        let mut data = match body {
            Value::Object(mut o) => match o.remove("data") {
                Some(Value::Object(d)) => d,
                _ => return Err(no_key()),
            },
            _ => return Err(no_key()),
        };
        let api_key = match data.remove("api_key") {
            Some(Value::String(k)) if !k.trim().is_empty() => k.trim().to_owned(),
            _ => return Err(no_key()),
        };
        let text = |k: &str| data.get(k).and_then(Value::as_str).map(str::to_owned);
        let expires_in = data
            .get("expires_in")
            .and_then(Value::as_f64)
            .filter(|s| s.is_finite() && *s > 0.0)
            .and_then(|s| Duration::try_from_secs_f64(s).ok())
            .unwrap_or(DEFAULT_EXPIRES_IN);
        let scopes = data
            .get("scopes")
            .and_then(Value::as_array)
            .map(|a| {
                a.iter()
                    .filter_map(|s| s.as_str().map(str::to_owned))
                    .collect()
            })
            .unwrap_or_default();
        Ok(Self {
            api_key,
            key_id: text("key_id"),
            expires_in,
            scopes,
            rule: text("rule"),
            raw: Value::Object(data),
        })
    }
}

/// Where tokens are exchanged for the API at `base_url`: the same origin,
/// `/api/oidc/exchange`. [`Error::Config`] when `base_url` is not an absolute http(s) URL.
pub fn exchange_url(base_url: &str) -> Result<String> {
    let bad = || {
        Error::Config(format!(
            "base_url is not an absolute http(s) URL: {base_url:?}"
        ))
    };
    let parsed = url::Url::parse(base_url.trim()).map_err(|_| bad())?;
    if !matches!(parsed.scheme(), "http" | "https") || parsed.host_str().is_none() {
        return Err(bad());
    }
    Ok(format!(
        "{}{EXCHANGE_PATH}",
        parsed.origin().ascii_serialization()
    ))
}

fn retry_after(resp: &reqwest::Response) -> Option<Duration> {
    resp.headers()
        .get(RETRY_AFTER)?
        .to_str()
        .ok()?
        .trim()
        .parse::<f64>()
        .ok()
        .and_then(|s| Duration::try_from_secs_f64(s).ok())
}

/// One exchange of `token` at `url`.
async fn exchange_at(
    http: &reqwest::Client,
    url: &str,
    token: &str,
    user_agent: &str,
) -> Result<ExchangedKey> {
    let transport = |e: reqwest::Error| {
        Error::Transport(redact(&format!(
            "POST {EXCHANGE_PATH}: {}",
            e.without_url()
        )))
    };
    let resp = http
        .post(url)
        .header(AUTHORIZATION, format!("Bearer {token}"))
        .header(USER_AGENT_HEADER, user_agent)
        .timeout(EXCHANGE_TIMEOUT)
        .send()
        .await
        .map_err(transport)?;
    let status = resp.status().as_u16();
    if status == 200 || status == 201 {
        return ExchangedKey::from_response(&resp.bytes().await.map_err(transport)?);
    }
    let retry_after = retry_after(&resp);
    let request_id = resp
        .headers()
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    // The token must not come back in an error, whatever the server echoes.
    let text = resp
        .text()
        .await
        .unwrap_or_default()
        .replace(token, "<token>");
    let err = Error::from_response(status, &text, retry_after, request_id);
    Err(match status {
        401 => err.with_hint(
            "the OIDC token was refused: check the trust rule's issuer and subjects against the \
             token, and that the token's audience is the rule's",
        ),
        404 => err.with_hint("keyless access is not available for this token: check its audience"),
        _ => err,
    })
}

/// Exchange `token` once and return the key. Most callers want
/// [`Client::from_oidc`](crate::Client::from_oidc) instead, which also renews the key.
///
/// `base_url` is the API's base URL (default: `SBBOX_BASE_URL`, then the public API); the
/// exchange happens on its origin. A refused token is [`Error::Authentication`]; `429` /
/// `503` carry [`Error::retry_after`].
pub async fn exchange_oidc_token(token: &str, base_url: Option<&str>) -> Result<ExchangedKey> {
    let url = exchange_url(&resolve_base_url(base_url.map(str::to_owned)))?;
    let token = token.trim();
    if token.is_empty() {
        return Err(Error::Oidc("no OIDC token to exchange".into()));
    }
    exchange_at(&plain_http()?, &url, token, USER_AGENT).await
}

fn plain_http() -> Result<reqwest::Client> {
    reqwest::Client::builder()
        .connect_timeout(CONNECT_TIMEOUT)
        .build()
        .map_err(|e| Error::Config(format!("http client: {e}")))
}

/// The OIDC token of the running GitHub Actions job, for `audience`.
///
/// The job needs `permissions: id-token: write`. `audience` is the trust rule's audience
/// (`gsk/tr-…`). Call it each time a token is needed — a token lives a few minutes — or let
/// [`OidcToken::github_actions`] do so.
pub async fn github_actions_token(audience: &str) -> Result<String> {
    let var = |name: &str| std::env::var(name).ok().filter(|v| !v.trim().is_empty());
    let (Some(url), Some(request_token)) = (
        var("ACTIONS_ID_TOKEN_REQUEST_URL"),
        var("ACTIONS_ID_TOKEN_REQUEST_TOKEN"),
    ) else {
        return Err(Error::Oidc(
            "not in a GitHub Actions job that may request an OIDC token: add \
             `permissions: id-token: write` to the job"
                .into(),
        ));
    };
    let url = url.trim();
    let sep = if url.contains('?') { '&' } else { '?' };
    let transport = |e: reqwest::Error| {
        Error::Transport(format!("GitHub OIDC token request: {}", e.without_url()))
    };
    let resp = plain_http()?
        .get(format!("{url}{sep}audience={}", percent_encode(audience)))
        .header(AUTHORIZATION, format!("Bearer {}", request_token.trim()))
        .timeout(EXCHANGE_TIMEOUT)
        .send()
        .await
        .map_err(transport)?;
    let status = resp.status().as_u16();
    if status != 200 {
        return Err(Error::Oidc(format!(
            "GitHub refused the OIDC token request (HTTP {status})"
        )));
    }
    let body: Value =
        serde_json::from_slice(&resp.bytes().await.map_err(transport)?).unwrap_or(Value::Null);
    match body.get("value").and_then(Value::as_str) {
        Some(token) if !token.is_empty() => Ok(token.to_owned()),
        _ => Err(Error::Oidc(
            "GitHub answered the OIDC token request without a token".into(),
        )),
    }
}

/// Percent-encode everything but the RFC 3986 unreserved characters.
fn percent_encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// A key in use and when it was obtained.
struct Held {
    api_key: String,
    obtained: Instant,
    expires_in: Duration,
}

impl Held {
    fn expires_soon(&self) -> bool {
        let margin = RENEW_MARGIN.min(self.expires_in / 10);
        Instant::now() >= self.obtained + self.expires_in.saturating_sub(margin)
    }
}

/// The key of a keyless client: obtained on first use, renewed before it expires.
pub(crate) struct OidcAuth {
    token: OidcToken,
    url: String,
    http: reqwest::Client,
    user_agent: String,
    /// Held across an exchange, so concurrent requests share one.
    held: Mutex<Option<Held>>,
}

impl fmt::Debug for OidcAuth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Oidc")
            .field("token", &self.token)
            .field("exchange_url", &self.url)
            .finish_non_exhaustive()
    }
}

impl OidcAuth {
    pub fn new(token: OidcToken, url: String, http: reqwest::Client, user_agent: String) -> Self {
        Self {
            token,
            url,
            http,
            user_agent,
            held: Mutex::new(None),
        }
    }

    /// Whether a new key can be had once one has been obtained.
    pub fn renewable(&self) -> bool {
        self.token.renewable()
    }

    /// The key to use. Exchanges when there is none yet, when the one held is about to
    /// expire, or when the one held is `refused` (a key that was just answered `401`; if
    /// another request has replaced it meanwhile, the replacement is returned as is).
    pub async fn key(&self, refused: Option<&str>) -> Result<String> {
        let mut held = self.held.lock().await;
        if let Some(h) = held.as_ref() {
            if !h.expires_soon() && refused != Some(h.api_key.as_str()) {
                return Ok(h.api_key.clone());
            }
            if !self.token.renewable() {
                return Err(Error::Oidc(
                    "the key obtained for the OIDC token has expired and cannot be renewed: \
                     supply a provider that returns a fresh token (OidcToken::provider) instead \
                     of a fixed token"
                        .into(),
                ));
            }
        }
        let token = self.token.get().await?;
        let key = exchange_at(&self.http, &self.url, &token, &self.user_agent).await?;
        let api_key = key.api_key;
        *held = Some(Held {
            api_key: api_key.clone(),
            obtained: Instant::now(),
            expires_in: key.expires_in,
        });
        Ok(api_key)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percent_encodes_the_audience() {
        assert_eq!(percent_encode("gsk/tr-abc"), "gsk%2Ftr-abc");
        assert_eq!(percent_encode("a b&c=d~e_f.g"), "a%20b%26c%3Dd~e_f.g");
    }

    #[test]
    fn renews_within_the_margin() {
        let held = |expires_in: u64, age: u64| Held {
            api_key: String::new(),
            obtained: Instant::now() - Duration::from_secs(age),
            expires_in: Duration::from_secs(expires_in),
        };
        // 6 h key: the margin is 60 s.
        assert!(!held(21600, 21600 - 61).expires_soon());
        assert!(held(21600, 21600 - 59).expires_soon());
        // 100 s key: the margin is a tenth of it.
        assert!(!held(100, 89).expires_soon());
        assert!(held(100, 91).expires_soon());
    }
}

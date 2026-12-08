/**
 * Keyless access: exchange a workload's OIDC token for a short-lived API key.
 *
 * A CI job or a Kubernetes workload proves who it is with the OIDC token its own platform signs
 * for it, and gets an API key that expires — nothing has to be stored in the pipeline. The
 * account's owner first declares which identities are trusted (a *trust rule*, made in the API
 * keys settings); the rule's `audience` is what the workload asks its platform to put in the
 * token.
 *
 *     const sbbox = SbBox.fromOidc(() => githubActionsToken(AUDIENCE))
 *
 * The client exchanges the token on first use and again shortly before the key expires. Pass a
 * function so a fresh token can be obtained for each exchange; a plain string works for a single
 * short job.
 */
import { errorFromResponse, redact, SbBoxConnectionError, SbBoxError, type SbBoxErrorInit } from './errors.js'
import { env, resolveBaseUrl, userAgent } from './http.js'

export const OIDC_EXCHANGE_PATH = '/api/oidc/exchange'
/** Renew this long before the key expires, so a request never starts with a key that runs out on the wire. */
const RENEW_MARGIN_S = 60
const EXCHANGE_TIMEOUT_S = 30
/** Lifetime assumed when the exchange does not say. */
const DEFAULT_EXPIRES_IN_S = 3600

/** The OIDC token itself, or a function returning a fresh one (sync or async). */
export type OidcTokenSource = string | (() => string | Promise<string>)

/** The OIDC token could not be obtained, or no key can be had for it. */
export class OidcError extends SbBoxError {
  constructor(message: string, init: Partial<Omit<SbBoxErrorInit, 'message'>> = {}) {
    super({ status: 0, ...init, message })
  }
}

/** The key an OIDC token bought. `JSON.stringify` and `util.inspect` never show the key. */
export class ExchangedKey {
  readonly #apiKey: string
  readonly keyId?: string
  /** Seconds the key lives, counted from the exchange. */
  readonly expiresIn: number
  readonly scopes: string[]
  /** Name of the trust rule that granted the key. */
  readonly rule?: string
  /** The `data` object of the exchange response, without the key. */
  readonly raw: Record<string, unknown>

  constructor(init: { apiKey: string; keyId?: string; expiresIn: number; scopes: string[]; rule?: string; raw: Record<string, unknown> }) {
    this.#apiKey = init.apiKey
    this.keyId = init.keyId
    this.expiresIn = init.expiresIn
    this.scopes = init.scopes
    this.rule = init.rule
    this.raw = init.raw
  }

  /** The API key. Kept out of the object's own properties so it is not printed or serialized by accident. */
  get apiKey(): string { return this.#apiKey }

  /** Build from the body of a successful exchange (`{"status":"ok","data":{…}}`). */
  static fromResponse(body: unknown): ExchangedKey {
    const data = body && typeof body === 'object' ? (body as { data?: unknown }).data : undefined
    const d = data && typeof data === 'object' ? (data as Record<string, unknown>) : undefined
    if (!d || typeof d.api_key !== 'string' || !d.api_key) throw new OidcError('the exchange answered without a key')
    const { api_key: apiKey, ...shown } = d
    const expiresIn = Number(d.expires_in)
    return new ExchangedKey({
      apiKey,
      keyId: typeof d.key_id === 'string' ? d.key_id : undefined,
      expiresIn: Number.isFinite(expiresIn) && expiresIn > 0 ? expiresIn : DEFAULT_EXPIRES_IN_S,
      scopes: Array.isArray(d.scopes) ? d.scopes.map(String) : [],
      rule: typeof d.rule === 'string' ? d.rule : undefined,
      raw: shown,
    })
  }
}

/** Where tokens are exchanged for the API at `baseUrl`: the same origin, `/api/oidc/exchange`. */
export function oidcExchangeUrl(baseUrl: string): string {
  let u: URL | undefined
  try { u = new URL(baseUrl) } catch { u = undefined }
  if (!u || (u.protocol !== 'http:' && u.protocol !== 'https:') || !u.host) {
    throw new TypeError(`baseUrl is not an absolute http(s) URL: ${JSON.stringify(baseUrl)}`)
  }
  return `${u.protocol}//${u.host}${OIDC_EXCHANGE_PATH}`
}

/** Text that is safe to put in an error: no API key, and not the token that was being used. */
function scrub(text: string, secret: string): string {
  return redact(secret ? text.split(secret).join('[redacted]') : text)
}

const EXCHANGE_HINTS: Record<number, string> = {
  401: "the OIDC token was refused: check the trust rule's issuer and subjects against the token, and that the token's audience is the rule's",
  404: 'keyless access is not available for this token: check its audience',
}

function parseText(text: string): unknown {
  if (!text) return undefined
  try { return JSON.parse(text) } catch { return text }
}

async function readBody(res: Response): Promise<unknown> {
  return parseText(await res.text())
}

export interface ExchangeOidcTokenOptions {
  /** The API's base URL; the exchange is on its origin. Falls back to `SBBOX_BASE_URL`, then the production API. */
  baseUrl?: string
  /** Custom fetch (tests, proxies). */
  fetch?: typeof fetch
  /** Seconds (30). */
  timeout?: number
}

/** Exchange `token` once. Most callers want `SbBox.fromOidc` instead. */
export function exchangeOidcToken(token: string, opts: ExchangeOidcTokenOptions = {}): Promise<ExchangedKey> {
  return exchange(token, { ...opts, userAgent: userAgent() })
}

async function exchange(token: string, opts: ExchangeOidcTokenOptions & { userAgent: string }): Promise<ExchangedKey> {
  if (typeof token !== 'string' || !token) throw new OidcError('the OIDC token is empty')
  const url = oidcExchangeUrl(resolveBaseUrl(opts.baseUrl))
  const doFetch = opts.fetch ?? globalThis.fetch
  if (typeof doFetch !== 'function') throw new OidcError('global fetch is not available: use Node 18+ or pass { fetch }')
  const timeoutS = opts.timeout ?? EXCHANGE_TIMEOUT_S
  const ac = new AbortController()
  const timer = setTimeout(() => ac.abort(new Error(`request timed out after ${timeoutS}s`)), timeoutS * 1000)
  let res: Response
  let body: unknown
  let text = ''
  try {
    res = await doFetch(url, {
      method: 'POST',
      headers: { Authorization: `Bearer ${token}`, 'User-Agent': opts.userAgent, Accept: 'application/json' },
      signal: ac.signal,
      redirect: 'manual', // the token stays on the API's origin; a 3xx is an error
    })
    text = await res.text()
    body = parseText(text)
  } catch (e) {
    const msg = e instanceof Error ? e.message : String(e)
    throw new SbBoxConnectionError(`POST ${OIDC_EXCHANGE_PATH}: ${scrub(msg, token)}`, e, [token])
  } finally {
    clearTimeout(timer)
  }
  if (res.status !== 201 && res.status !== 200) {
    // Everything the error carries of the answer is redacted: API keys, and the token just sent.
    const err = errorFromResponse(res.status, body, res.headers, text, [token])
    const hint = EXCHANGE_HINTS[res.status]
    err.message = scrub(hint ? `${err.message} (${hint})` : err.message, token)
    throw err
  }
  return ExchangedKey.fromResponse(body)
}

export interface GithubActionsTokenOptions {
  /** Seconds (30). */
  timeout?: number
  /** Custom fetch (tests, proxies). */
  fetch?: typeof fetch
}

/**
 * The OIDC token of the running GitHub Actions job, for `audience`.
 *
 * The job needs `permissions: id-token: write`. `audience` is the trust rule's audience. Call it
 * each time a token is needed — a token lives a few minutes.
 */
export async function githubActionsToken(audience: string, opts: GithubActionsTokenOptions = {}): Promise<string> {
  const url = env('ACTIONS_ID_TOKEN_REQUEST_URL')
  const requestToken = env('ACTIONS_ID_TOKEN_REQUEST_TOKEN')
  if (!url || !requestToken) {
    throw new OidcError('not in a GitHub Actions job that may request an OIDC token: add `permissions: id-token: write` to the job')
  }
  const doFetch = opts.fetch ?? globalThis.fetch
  if (typeof doFetch !== 'function') throw new OidcError('global fetch is not available: use Node 18+ or pass { fetch }')
  const timeoutS = opts.timeout ?? 30
  const ac = new AbortController()
  const timer = setTimeout(() => ac.abort(new Error(`request timed out after ${timeoutS}s`)), timeoutS * 1000)
  let status: number
  let body: unknown
  try {
    const res = await doFetch(`${url}${url.includes('?') ? '&' : '?'}audience=${encodeURIComponent(audience)}`, {
      headers: { Authorization: `Bearer ${requestToken}`, Accept: 'application/json' },
      signal: ac.signal,
    })
    status = res.status
    body = await readBody(res)
  } catch (e) {
    // The runtime's message is left out on purpose: the request URL and token are the runner's secrets.
    throw new SbBoxConnectionError(`GitHub OIDC token request: ${ac.signal.aborted ? `timed out after ${timeoutS}s` : 'connection failed'}`, e, [requestToken, url])
  } finally {
    clearTimeout(timer)
  }
  if (status !== 200) throw new OidcError(`GitHub refused the OIDC token request (HTTP ${status})`, { status })
  const value = body && typeof body === 'object' ? (body as { value?: unknown }).value : undefined
  if (typeof value !== 'string' || !value) throw new OidcError('GitHub answered the OIDC token request without a token')
  return value
}

function monotonicMs(): number {
  const p = (globalThis as { performance?: { now?: () => number } }).performance
  return typeof p?.now === 'function' ? p.now() : Date.now()
}

/**
 * Holds the key obtained for an OIDC token and renews it before it expires. One exchange is in
 * flight at a time: requests that need a key while it runs wait for the same one.
 *
 * With a plain string token the key cannot be renewed: once it has expired, requests fail with
 * `OidcError`.
 */
export class OidcAuth {
  private current?: { key: ExchangedKey; renewAtMs: number }
  private inflight?: Promise<string>

  constructor(
    private readonly token: OidcTokenSource,
    private readonly opts: { baseUrl?: string; fetch?: typeof fetch; userAgent: string },
  ) {
    if (typeof token !== 'function' && (typeof token !== 'string' || !token)) {
      throw new OidcError('fromOidc needs an OIDC token, or a function that returns one')
    }
  }

  /** True when a fresh token can be had for another exchange (the token source is a function). */
  get renewable(): boolean { return typeof this.token === 'function' }

  /** The key in use, if one has been obtained. */
  get key(): ExchangedKey | undefined { return this.current?.key }

  /**
   * The API key to send. Exchanges first when there is none yet or it is about to expire.
   * `refused` is a key the API just answered `401`: it is replaced unless it already has been.
   */
  apiKey(refused?: string): Promise<string> {
    const cur = this.current
    if (cur && monotonicMs() < cur.renewAtMs && cur.key.apiKey !== refused) return Promise.resolve(cur.key.apiKey)
    if (this.inflight) return this.inflight
    if (cur && !this.renewable) {
      return Promise.reject(new OidcError(
        'the key obtained for the OIDC token has expired and cannot be renewed: pass a function that returns a fresh token instead of a string',
      ))
    }
    const p = this.renew().finally(() => { if (this.inflight === p) this.inflight = undefined })
    this.inflight = p
    return p
  }

  private async renew(): Promise<string> {
    const token = typeof this.token === 'function' ? await this.token() : this.token
    if (typeof token !== 'string' || !token) throw new OidcError('the OIDC token source returned no token')
    const key = await exchange(token, this.opts)
    const margin = Math.min(RENEW_MARGIN_S, key.expiresIn / 10)
    this.current = { key, renewAtMs: monotonicMs() + (key.expiresIn - margin) * 1000 }
    return key.apiKey
  }
}

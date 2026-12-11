import { errorFromResponse, PoolTimeoutError, redact, ResultUnknownError, SbBoxConnectionError, SbBoxError } from './errors.js'

export const SDK_VERSION = '0.3.2'
export const DEFAULT_BASE_URL = 'https://www.genspark.ai/api/sb-box/v1'
/** Seconds a request may wait for a free connection slot. */
export const DEFAULT_POOL_TIMEOUT = 15
/** Calls in flight at once: short calls / long-running calls. */
export const DEFAULT_MAX_CONNECTIONS = 100
export const DEFAULT_LONG_MAX_CONNECTIONS = 200

export function env(name: string): string | undefined {
  const p = (globalThis as { process?: { env?: Record<string, string | undefined> } }).process
  return p?.env?.[name]
}

/** The API base URL: the argument, then `SBBOX_BASE_URL`, then the production API; no trailing slash. */
export function resolveBaseUrl(baseUrl?: string): string {
  return (baseUrl ?? env('SBBOX_BASE_URL') ?? DEFAULT_BASE_URL).replace(/\/+$/, '')
}

export function userAgent(suffix?: string): string {
  return `sbbox-typescript-sdk/${SDK_VERSION} (+https://www.genspark.ai/sb-box/docs)` + (suffix ? ` ${suffix}` : '')
}

/**
 * A key that is obtained and renewed at run time (keyless access) instead of the fixed `apiKey`.
 * `apiKey(refused)` resolves to the key to send; `refused` is a key the API just answered `401`.
 */
export interface KeySource {
  readonly renewable: boolean
  apiKey(refused?: string): Promise<string>
}

/** Headers a caller may not replace through `defaultHeaders` (the SDK owns them). */
const RESERVED_HEADERS = ['x-api-key', 'user-agent']

/** Size of one of the client's two connection budgets. */
export interface PoolLimits {
  /** Requests in flight at once; `Infinity` removes the bound. */
  maxConnections?: number
}

/** What the `onRequest` hook sees just before a request (or a retry of it) is sent. */
export interface OutgoingRequest {
  readonly method: string
  readonly url: string
  /** Mutable: add or replace headers here (for example a signature or a fresh credential). */
  headers: Record<string, string>
}

export interface HttpOptions {
  /** The fixed API key; ignored when `auth` is set. */
  apiKey: string
  /** Supplies the key for every request instead of `apiKey`. */
  auth?: KeySource
  baseUrl: string
  /** Default per-request timeout in seconds. */
  timeout: number
  /** Retries after the first attempt for retryable calls (0 = no retry). */
  retries: number
  userAgent: string
  fetch: typeof fetch
  /** `fetch` for the long-running calls; defaults to `fetch`. */
  longFetch?: typeof fetch
  /** The caller supplied `fetch` / `longFetch`: that budget is unbounded unless a limit is set. */
  ownFetch?: boolean
  ownLongFetch?: boolean
  defaultHeaders?: Record<string, string>
  onRequest?: (req: OutgoingRequest) => void | Promise<void>
  limits?: PoolLimits
  longLimits?: PoolLimits
  /** Seconds to wait for a free slot; `null` waits without limit. */
  poolTimeout?: number | null
}

export interface RequestOptions {
  method?: 'GET' | 'POST' | 'PUT' | 'PATCH' | 'DELETE'
  query?: Record<string, string | number | undefined>
  /** The caller's `extraQuery`: set after `query`, its keys win; `null` / `undefined` leaves the parameter out. */
  extraQuery?: Record<string, string | number | boolean | null | undefined>
  json?: unknown
  /** The caller's `extraBody`: merged over `json` (shallow, its keys win); empty or absent changes nothing. */
  extraBody?: Record<string, unknown>
  /** A `ReadableStream` is sent as it is produced (`duplex: 'half'`). */
  body?: Uint8Array | string | Blob | ReadableStream<Uint8Array>
  /** `Content-Length` of a streamed body, when the caller knows it. */
  contentLength?: number
  contentType?: string
  headers?: Record<string, string>
  /** Seconds; overrides the client default. */
  timeout?: number
  /** Retry on connection errors and 502/503/504 (default false). */
  retry?: boolean
  /** Honour `Retry-After` on 503 until `deadlineMs`. Ignored by a client made with `retries: 0`. */
  retryOn503Until?: number
  /** Return the raw Response (streams, bytes). */
  raw?: boolean
  /**
   * Raw responses only: when false, the timeout covers just the headers and the
   * caller owns the body for as long as it likes (unbounded server streams such
   * as `connect`). Default true: the timeout bounds the whole body; past it the
   * stream fails with `SbBoxConnectionError`.
   */
  bodyDeadline?: boolean
  /**
   * Raw responses only: a silence bound in seconds, instead of `timeout`. It bounds the wait
   * for the response headers and then every wait for the next chunk of the body — never the
   * life of the stream. Past it the stream fails with `SbBoxConnectionError` and is closed.
   */
  idleTimeout?: number
  /** A long-running call (exec, streams, file transfer, wait): uses the long budget and `longFetch`. */
  long?: boolean
  /**
   * A call with side effects that is never retried (exec, run-code): a failure after the
   * request was sent surfaces as `ResultUnknownError` instead of a plain connection error.
   */
  sent?: boolean
  signal?: AbortSignal
}

const BACKOFF_MS = [500, 1000, 2000]

function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    const t = setTimeout(resolve, ms)
    signal?.addEventListener('abort', () => { clearTimeout(t); reject(signal.reason) }, { once: true })
  })
}

/**
 * Bounds the number of requests in flight. `fetch` has no per-client connection pool in the
 * standard API, so the client keeps the same contract itself: a request takes a slot before
 * anything is sent and gives it back when its response has been read to the end (for a stream:
 * when the stream ends or is cancelled). Waiters are served in order.
 */
class Gate {
  private active = 0
  private readonly waiters: Array<() => void> = []

  constructor(private readonly max: number) {}

  acquire(timeoutMs: number | null, what: string): Promise<() => void> {
    if (this.active < this.max) {
      this.active++
      return Promise.resolve(this.releaser())
    }
    return new Promise((resolve, reject) => {
      let timer: ReturnType<typeof setTimeout> | undefined
      const grant = () => {
        if (timer !== undefined) clearTimeout(timer)
        resolve(this.releaser())
      }
      if (timeoutMs !== null) {
        timer = setTimeout(() => {
          const i = this.waiters.indexOf(grant)
          if (i >= 0) this.waiters.splice(i, 1)
          reject(new PoolTimeoutError(`${what}: no free connection within ${timeoutMs / 1000}s (${this.max} in use)`))
        }, timeoutMs)
      }
      this.waiters.push(grant)
    })
  }

  private releaser(): () => void {
    let released = false
    return () => {
      if (released) return
      released = true
      const next = this.waiters.shift()
      if (next) next() // the slot goes straight to the next waiter
      else this.active--
    }
  }
}

function maxConnections(name: string, limits: PoolLimits | undefined, fallback: number): number {
  const n = limits?.maxConnections ?? fallback
  if (typeof n !== 'number' || Number.isNaN(n) || n < 1) throw new TypeError(`${name}.maxConnections must be a number >= 1`)
  return n
}

/**
 * Failures that happen before a connection exists, so the request cannot have reached the
 * server. `fetch` reports every network failure as a `TypeError` and only its `cause` (and, for
 * a multi-address connect, the causes inside it) says what went wrong, so the rule is: one of
 * these codes → the request was never sent (plain `SbBoxConnectionError`); anything else —
 * a reset, a closed socket, a timeout, an error without a code — may have happened after the
 * request went out, and a call marked `sent` reports it as `ResultUnknownError`.
 */
const CONNECT_FAILURE_CODES = new Set(['ECONNREFUSED', 'ENOTFOUND', 'EAI_AGAIN', 'UND_ERR_CONNECT_TIMEOUT'])

function errorCode(e: unknown): string | undefined {
  const c = e && typeof e === 'object' ? (e as { code?: unknown }).code : undefined
  return typeof c === 'string' ? c : undefined
}

function neverSent(e: unknown): boolean {
  const cause = e && typeof e === 'object' ? (e as { cause?: unknown }).cause : undefined
  const inner = cause && typeof cause === 'object' ? (cause as { errors?: unknown }).errors : undefined
  const codes = [errorCode(e), errorCode(cause), ...(Array.isArray(inner) ? inner.map(errorCode) : [])]
  return codes.some((c) => c !== undefined && CONNECT_FAILURE_CODES.has(c))
}

/** The SDK error for a request (or response body) that failed without an HTTP status. */
function transportError(message: string, e: unknown, sent: boolean | undefined, secrets?: readonly (string | undefined)[]): SbBoxConnectionError {
  if (sent && !neverSent(e)) return new ResultUnknownError(message, e, secrets)
  return new SbBoxConnectionError(message, e, secrets)
}

/**
 * The JSON body of a call with the caller's `extraBody` merged in: a shallow merge of top-level
 * keys in which the caller's value wins. A call that sends no body stays without one unless
 * `extraBody` has keys.
 */
export function mergeBody(json: unknown, extra: Record<string, unknown> | undefined): unknown {
  if (!extra || typeof extra !== 'object' || Object.keys(extra).length === 0) return json
  const base = json && typeof json === 'object' && !Array.isArray(json) ? (json as Record<string, unknown>) : {}
  return { ...base, ...extra }
}

function setHeader(headers: Record<string, string>, name: string, value: string): void {
  const lower = name.toLowerCase()
  for (const k of Object.keys(headers)) if (k.toLowerCase() === lower) delete headers[k]
  headers[name] = value
}

export class Http {
  readonly opts: HttpOptions
  private readonly gate: Gate
  private readonly longGate: Gate
  private readonly poolTimeoutMs: number | null

  constructor(opts: HttpOptions) {
    for (const k of Object.keys(opts.defaultHeaders ?? {})) {
      if (RESERVED_HEADERS.includes(k.toLowerCase())) {
        throw new TypeError(`defaultHeaders may not set ${k}; use apiKey / userAgentSuffix`)
      }
    }
    this.opts = opts
    // A caller that supplies its own fetch owns pooling for it: no bound unless one is set.
    this.gate = new Gate(maxConnections('limits', opts.limits, opts.ownFetch ? Infinity : DEFAULT_MAX_CONNECTIONS))
    this.longGate = new Gate(maxConnections('longLimits', opts.longLimits, opts.ownLongFetch ? Infinity : DEFAULT_LONG_MAX_CONNECTIONS))
    const pt = opts.poolTimeout === undefined ? DEFAULT_POOL_TIMEOUT : opts.poolTimeout
    if (pt !== null && (typeof pt !== 'number' || Number.isNaN(pt) || pt < 0)) throw new TypeError('poolTimeout must be a number of seconds >= 0, or null')
    this.poolTimeoutMs = pt === null || !Number.isFinite(pt) ? null : pt * 1000
  }

  private lastKey?: string

  /** The credentials this client sends: replaced in everything an error exposes. */
  secrets(): Array<string | undefined> {
    return [this.opts.apiKey || undefined, this.lastKey]
  }

  /** The API key to send now (for transports that do not go through `request`, e.g. a WebSocket). */
  apiKey(): Promise<string> {
    return this.opts.auth ? this.opts.auth.apiKey() : Promise.resolve(this.opts.apiKey)
  }

  url(path: string, query?: RequestOptions['query'], extraQuery?: RequestOptions['extraQuery']): string {
    const u = new URL(this.opts.baseUrl.replace(/\/+$/, '') + path)
    if (query) {
      for (const [k, v] of Object.entries(query)) {
        if (v !== undefined && v !== null && v !== '') u.searchParams.set(k, String(v))
      }
    }
    if (extraQuery) {
      // The caller's key wins over one the SDK sets; a null value leaves the parameter out.
      for (const [k, v] of Object.entries(extraQuery)) {
        if (v === undefined || v === null) u.searchParams.delete(k)
        else u.searchParams.set(k, String(v))
      }
    }
    return u.toString()
  }

  async request<T = unknown>(path: string, opts: RequestOptions = {}): Promise<T> {
    const res = await this.send(path, { ...opts, raw: false })
    return res as T
  }

  async raw(path: string, opts: RequestOptions = {}): Promise<Response> {
    return (await this.send(path, { ...opts, raw: true })) as Response
  }

  private async send(path: string, opts: RequestOptions): Promise<unknown> {
    const method = opts.method ?? 'GET'
    const headers: Record<string, string> = { ...this.opts.defaultHeaders }
    setHeader(headers, 'X-Api-Key', this.opts.apiKey)
    setHeader(headers, 'User-Agent', this.opts.userAgent)
    setHeader(headers, 'Accept', opts.raw ? '*/*' : 'application/json')
    for (const [k, v] of Object.entries(opts.headers ?? {})) setHeader(headers, k, v)
    let body: BodyInit | undefined
    let streamed = false
    const json = mergeBody(opts.json, opts.extraBody)
    if (json !== undefined) {
      setHeader(headers, 'Content-Type', 'application/json')
      body = JSON.stringify(json)
    } else if (opts.body !== undefined) {
      setHeader(headers, 'Content-Type', opts.contentType ?? 'application/octet-stream')
      body = opts.body as BodyInit
      streamed = typeof opts.body === 'object' && typeof (opts.body as ReadableStream).getReader === 'function'
      if (streamed && opts.contentLength !== undefined) setHeader(headers, 'Content-Length', String(opts.contentLength))
    }
    const url = this.url(path, opts.query, opts.extraQuery)
    const idleMs = opts.idleTimeout !== undefined ? opts.idleTimeout * 1000 : undefined
    const timeoutMs = idleMs ?? (opts.timeout ?? this.opts.timeout) * 1000
    const maxAttempts = opts.retry ? 1 + Math.max(0, this.opts.retries) : 1
    const gate = opts.long ? this.longGate : this.gate
    const doFetch = (opts.long ? this.opts.longFetch : undefined) ?? this.opts.fetch

    const auth = this.opts.auth
    /** A key the API answered 401, to be replaced before the one extra try. */
    let refusedKey: string | undefined
    let reauthed = false
    let attempt = 0
    while (true) {
      attempt++
      // Keyless access: the key is obtained (or renewed) before a slot is taken.
      const key = auth ? await auth.apiKey(refusedKey) : undefined
      if (key !== undefined) this.lastKey = key
      const secrets = [this.opts.apiKey || undefined, key]
      // Waiting for a slot has its own budget and its own error; it is never retried.
      const releaseSlot = await gate.acquire(this.poolTimeoutMs, `${method} ${path}`)
      const req: OutgoingRequest = { method, url, headers: { ...headers } }
      if (key !== undefined) setHeader(req.headers, 'X-Api-Key', key)
      if (this.opts.onRequest) {
        try {
          await this.opts.onRequest(req)
        } catch (e) {
          releaseSlot()
          throw e
        }
      }
      const ac = new AbortController()
      const onAbort = () => ac.abort(opts.signal?.reason)
      opts.signal?.addEventListener('abort', onAbort, { once: true })
      let timedOut = false
      const timer = setTimeout(() => { timedOut = true; ac.abort(new Error(`request timed out after ${timeoutMs / 1000}s`)) }, timeoutMs)
      const disarm = () => {
        clearTimeout(timer)
        opts.signal?.removeEventListener('abort', onAbort)
      }
      // Redirects are never followed: the API key stays on the API's origin, and only 2xx is a
      // result. A 3xx comes back as it is and is raised below as the base `SbBoxError`. A
      // `fetch` the caller supplied gets the same instruction; whatever 3xx it hands back is
      // raised the same way.
      const init: RequestInit & { duplex?: 'half' } = { method, headers: req.headers, body, signal: ac.signal, redirect: 'manual' }
      if (streamed) init.duplex = 'half'
      let res: Response
      try {
        res = await doFetch(url, init)
      } catch (e) {
        disarm()
        releaseSlot()
        if (opts.signal?.aborted) throw e
        if (opts.retry && attempt < maxAttempts) {
          await sleep(jitter(BACKOFF_MS[Math.min(attempt - 1, BACKOFF_MS.length - 1)]))
          continue
        }
        const msg = e instanceof Error ? e.message : String(e)
        throw transportError(`${method} ${path}: ${redact(msg)}`, e, opts.sent, secrets)
      }
      if (opts.raw && res.ok) {
        if (!res.body) {
          disarm()
          releaseSlot()
          return res
        }
        // The slot is held until the body ends or is cancelled, whoever owns its deadline.
        const bounded = idleMs === undefined && opts.bodyDeadline !== false
        // Without a body deadline only the timer goes: the caller's signal stays connected
        // until the body ends, so that closing the stream aborts a read that is waiting.
        if (!bounded) clearTimeout(timer)
        const release = () => {
          disarm()
          releaseSlot()
        }
        return guardBody(res, ac, release, `${method} ${path}`, () => (timedOut ? `stream timed out after ${timeoutMs / 1000}s` : undefined), opts.sent, secrets, idleMs)
      }
      if (res.ok) {
        try {
          return (await this.parseBody(res)).parsed
        } catch (e) {
          if (opts.signal?.aborted) throw e
          const msg = e instanceof Error ? e.message : String(e)
          throw transportError(`${method} ${path}: ${redact(msg)}`, e, opts.sent, secrets)
        } finally {
          disarm()
          releaseSlot()
        }
      }

      let parsed: unknown
      let text = ''
      try {
        ({ parsed, text } = await this.parseBody(res))
      } catch {
        parsed = undefined
      } finally {
        disarm()
        releaseSlot()
      }
      const err = res.status === 0 && res.type === 'opaqueredirect'
        // A browser hides a redirect it was told not to follow: no status, no headers.
        ? new SbBoxError({ status: 0, message: `${method} ${path}: the API answered with a redirect, which is not followed` })
        : errorFromResponse(res.status, parsed, res.headers, text, secrets)

      // The key was revoked or expired early: one fresh exchange, one more try. A 401 means the
      // request was not carried out, so this is safe for calls that are otherwise never retried;
      // a streamed body cannot be sent twice.
      if (res.status === 401 && auth?.renewable && key !== undefined && !reauthed && !streamed) {
        reauthed = true
        refusedKey = key
        attempt--
        continue
      }
      // `retries: 0` means no automatic repetition of any kind, this wait included.
      if (res.status === 503 && opts.retryOn503Until !== undefined && this.opts.retries > 0) {
        const waitMs = (err.retryAfter ?? 2) * 1000
        if (Date.now() + waitMs <= opts.retryOn503Until) {
          await sleep(waitMs, opts.signal)
          continue
        }
      }
      if (opts.retry && attempt < maxAttempts && [502, 503, 504].includes(res.status)) {
        await sleep(jitter(BACKOFF_MS[Math.min(attempt - 1, BACKOFF_MS.length - 1)]), opts.signal)
        continue
      }
      throw err
    }
  }

  /** The body as received (`text`) and decoded (`parsed`: JSON when it is JSON, else the text). */
  private async parseBody(res: Response): Promise<{ parsed: unknown; text: string }> {
    const text = await res.text()
    if (!text) return { parsed: undefined, text }
    try { return { parsed: JSON.parse(text), text } } catch { return { parsed: text, text } }
  }
}

/**
 * Re-wrap a streaming response so the SDK sees its end: `release` runs once the body ends
 * (normally, with an error, or cancelled by the reader), a failure surfaces to the reader as
 * `SbBoxConnectionError` (`ResultUnknownError` for a `sent` call), and an abort of the
 * request by its body deadline as a timeout. With `idleMs`, every wait for the next chunk is
 * bounded: past it the request is aborted (the connection is closed) and the reader gets a
 * timeout.
 */
function guardBody(
  res: Response, ac: AbortController, release: () => void, what: string, deadlineMsg: () => string | undefined,
  sent?: boolean, secrets?: readonly (string | undefined)[], idleMs?: number,
): Response {
  const reader = res.body!.getReader()
  const body = new ReadableStream<Uint8Array>({
    async pull(controller) {
      let chunk: ReadableStreamReadResult<Uint8Array>
      let silent = false
      const idle = idleMs === undefined ? undefined : setTimeout(() => {
        silent = true
        ac.abort(new Error(`no data for ${idleMs / 1000}s`))
      }, idleMs)
      try {
        chunk = await reader.read()
      } catch (e) {
        release()
        const msg = silent ? `stream timed out: no data for ${idleMs! / 1000}s` : deadlineMsg() ?? (e instanceof Error ? e.message : String(e))
        controller.error(transportError(`${what}: ${redact(msg)}`, e, sent, secrets))
        return
      } finally {
        if (idle !== undefined) clearTimeout(idle)
      }
      if (chunk.done) {
        release()
        controller.close()
        return
      }
      controller.enqueue(chunk.value)
    },
    async cancel(reason) {
      release()
      await reader.cancel(reason).catch(() => undefined)
    },
  })
  return new Response(body, { status: res.status, statusText: res.statusText, headers: res.headers })
}

function jitter(ms: number): number {
  return ms * (0.75 + Math.random() * 0.5)
}

export function ensureStringMap(name: string, m?: Record<string, unknown>): Record<string, string> | undefined {
  if (m === undefined) return undefined
  for (const [k, v] of Object.entries(m)) {
    if (typeof v !== 'string') {
      throw new SbBoxError({ status: 0, message: `${name}.${k} must be a string (got ${typeof v})` })
    }
  }
  return m as Record<string, string>
}

/** A lifetime in seconds as it goes on the wire: the caller's number, unchanged; `NaN` and infinities are refused. */
export function lifetime(name: string, seconds: number): number {
  if (typeof seconds === 'number' && !Number.isFinite(seconds)) throw new RangeError(`${name} must be a finite number of seconds`)
  return seconds
}

/** The id a handle is made from: refused client-side when empty. */
export function needId(name: string, value: string): string {
  if (typeof value !== 'string' || !value.trim()) throw new TypeError(`${name} must be a non-empty string`)
  return value
}

/** `rows` (copied) with the answer's envelope attached as non-enumerable `hasMore` and `raw`. */
export function listResult<T>(rows: T[] | undefined | null, hasMore: boolean, raw: unknown): T[] & { readonly hasMore: boolean; readonly raw: unknown } {
  const out = Array.isArray(rows) ? [...rows] : []
  Object.defineProperties(out, {
    hasMore: { value: hasMore, enumerable: false, writable: false, configurable: true },
    raw: { value: raw, enumerable: false, writable: false, configurable: true },
  })
  return out as T[] & { readonly hasMore: boolean; readonly raw: unknown }
}

/** The rows and envelope of a listing answered as `{ [key]: rows, hasMore? }` or as a bare array. */
export function listOf<T>(data: unknown, key: string): T[] & { readonly hasMore: boolean; readonly raw: unknown } {
  if (Array.isArray(data)) return listResult<T>(data as T[], false, data)
  const o = data && typeof data === 'object' ? (data as Record<string, unknown>) : {}
  return listResult<T>(o[key] as T[] | undefined, Boolean(o.hasMore), data)
}

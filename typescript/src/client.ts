import { SbBoxError } from './errors.js'
import { ensureStringMap, env, Http, lifetime, listOf, needId, resolveBaseUrl, userAgent, type OutgoingRequest, type PoolLimits } from './http.js'
import { OidcAuth, type OidcTokenSource } from './oidc.js'
import { Sandbox } from './sandbox.js'
import { Templates } from './templates.js'
import type {
  CloneOptions, CreateSandboxOptions, FreezeOptions, Grant, GrantOptions, GrowDiskOptions, Limits, ListOptions, ListResult,
  ListState, MetricPoint, MigrateOptions, Migration, PassThroughOptions, Regions, ResetOptions, ResourceUpdate,
  ResumeOptions, RollbackOptions, SandboxInfo, SandboxSummary, Usage,
} from './types.js'

export interface SbBoxOptions {
  /** API key. Falls back to `SBBOX_API_KEY`, then `GSK_API_KEY`. */
  apiKey?: string
  /** Falls back to `SBBOX_BASE_URL`, then the production API. */
  baseUrl?: string
  /** Default request timeout in seconds (60). */
  timeout?: number
  /**
   * Retries after the first attempt for reads and idempotent lifecycle calls (3). `0` means no
   * automatic repetition of any kind: no retry, and no wait on `503` + `Retry-After` in
   * `clone` / `reset` / `migrate` — every call sends exactly one request.
   */
  retries?: number
  /** Appended to the User-Agent, e.g. your app name. */
  userAgentSuffix?: string
  /** Custom fetch (tests, proxies). */
  fetch?: typeof fetch
  /**
   * Custom fetch for the long-running calls (`exec`, `execStream`, `runCode`, file transfer,
   * background-command `wait` / `connect`, `pty` `connect`). Defaults to `fetch`.
   */
  longFetch?: typeof fetch
  /** Added to every request. May not set `X-Api-Key` or `User-Agent`. */
  defaultHeaders?: Record<string, string>
  /**
   * Called before every request, and before each retry of it, with the method, the URL and the
   * headers about to be sent; change `req.headers` to sign the request or refresh a credential.
   * May be async. An error thrown here fails the call as it is.
   */
  onRequest?: (req: OutgoingRequest) => void | Promise<void>
  /** Short calls in flight at once (`maxConnections`, default 100). */
  limits?: PoolLimits
  /** Long-running calls in flight at once (`maxConnections`, default 200). */
  longLimits?: PoolLimits
  /**
   * Seconds a request may wait for a free slot before it fails with `PoolTimeoutError`
   * (default 15); `null` waits without limit.
   */
  poolTimeout?: number | null
}

/** Options of `SbBox.fromOidc`: everything but `apiKey` (the key comes from the exchange). */
export type SbBoxOidcOptions = Omit<SbBoxOptions, 'apiKey'>

/** How `fromOidc` hands its key source to the constructor; not part of the public options. */
const KEYLESS = Symbol('sbbox.keyless')

export class Sandboxes {
  constructor(private readonly http: Http) {}

  async create(opts: CreateSandboxOptions = {}): Promise<Sandbox> {
    const json: Record<string, unknown> = {}
    if (opts.templateId) json.templateId = opts.templateId
    else json.templateName = opts.template ?? 'base'
    if (opts.timeout !== undefined) json.timeout = lifetime('timeout', opts.timeout)
    if (opts.onTimeout) json.lifecycle = { onTimeout: opts.onTimeout }
    const md = ensureStringMap('metadata', opts.metadata)
    if (md) json.metadata = md
    const ev = ensureStringMap('envVars', opts.envVars)
    if (ev) json.envVars = ev
    if (opts.network) json.network = opts.network
    if (opts.region) json.region = opts.region
    const info = await this.http.request<SandboxInfo>('/sandboxes', {
      method: 'POST', json, timeout: opts.requestTimeout ?? 120, extraBody: opts.extraBody, extraQuery: opts.extraQuery,
    })
    return new Sandbox(this.http, info)
  }

  /**
   * Compact rows. `state` filters (one or many); omitted = every live state. The array also
   * carries the answer's envelope: `hasMore` and `raw` (non-enumerable).
   */
  async list(state?: ListState | ListState[], opts: ListOptions = {}): Promise<ListResult<SandboxSummary>> {
    const s = state === undefined ? undefined : Array.isArray(state) ? state.join(',') : state
    const r = await this.http.request<unknown>('/sandboxes', { query: { state: s }, extraQuery: opts.extraQuery, retry: true })
    return listOf<SandboxSummary>(r, 'sandboxes')
  }

  async shared(): Promise<Sandbox[]> {
    const rows = await this.http.request<SandboxInfo[]>('/sandboxes/shared', { retry: true })
    return rows.map((r) => new Sandbox(this.http, r))
  }

  async get(sandboxId: string): Promise<Sandbox> {
    const info = await this.http.request<SandboxInfo>(`/sandboxes/${encodeURIComponent(sandboxId)}`, { retry: true })
    return new Sandbox(this.http, info)
  }

  /** Alias of `get()`. */
  connect(sandboxId: string): Promise<Sandbox> { return this.get(sandboxId) }

  /**
   * A handle for a sandbox whose id you already hold. Synchronous: no request is made.
   *
   * It is the handle `get()` returns, minus the record: `id` is set, `state` is `'unknown'`,
   * every other record field is `undefined` (`versions` / `metadata` empty, `portUrl()` throws)
   * until `refresh()` — or a lifecycle call that answers the record (`freeze`, `resume`,
   * `rollback`, `reset`, `growDisk`, `migrate`) — fills them in. Everything else works at once:
   * `exec`, `execStream`, `runCode`, `files`, `commands`, `pty`, the lifecycle calls, metrics,
   * grants, `kill`. The id is not checked: an unknown or killed sandbox shows as `NotFoundError`
   * on the first call that reaches the API. Nothing but the id is needed to address a sandbox,
   * whatever its region.
   */
  ref(sandboxId: string): Sandbox {
    return new Sandbox(this.http, { id: needId('sandboxId', sandboxId), state: 'unknown' })
  }

  // By-id forms: each takes every option of the handle method of the same name.
  async kill(sandboxId: string): Promise<void> { return this.ref(sandboxId).kill() }
  async freeze(sandboxId: string, opts: FreezeOptions = {}): Promise<Sandbox> { return this.ref(sandboxId).freeze(opts) }
  async resume(sandboxId: string, opts: ResumeOptions = {}): Promise<Sandbox> { return this.ref(sandboxId).resume(opts) }
  async rollback(sandboxId: string, opts: RollbackOptions = {}): Promise<Sandbox> { return this.ref(sandboxId).rollback(opts) }
  async clone(sandboxId: string, opts: CloneOptions = {}): Promise<Sandbox> { return this.ref(sandboxId).clone(opts) }
  async setTimeout(sandboxId: string, seconds: number, opts: PassThroughOptions = {}): Promise<void> { return this.ref(sandboxId).setTimeout(seconds, opts) }
  async reset(sandboxId: string, opts: ResetOptions = {}): Promise<Sandbox> { return this.ref(sandboxId).reset(opts) }
  async growDisk(sandboxId: string, diskSizeGB: number, opts: GrowDiskOptions = {}): Promise<ResourceUpdate> { return this.ref(sandboxId).growDisk(diskSizeGB, opts) }
  async migrate(sandboxId: string, opts: MigrateOptions): Promise<Migration> { return this.ref(sandboxId).migrate(opts) }
  async metrics(sandboxId: string, opts: { start?: number; end?: number } = {}): Promise<ListResult<MetricPoint>> { return this.ref(sandboxId).metrics(opts) }
  async grant(sandboxId: string, userId: string, opts: GrantOptions = {}): Promise<Grant> { return this.ref(sandboxId).grant(userId, opts) }
  async grants(sandboxId: string): Promise<Grant[]> { return this.ref(sandboxId).grants() }
  async revoke(sandboxId: string, userId: string): Promise<void> { return this.ref(sandboxId).revoke(userId) }
}

/** Entry point: `const sbbox = new SbBox({ apiKey })`. */
export class SbBox {
  readonly templates: Templates
  readonly sandboxes: Sandboxes
  readonly baseUrl: string
  private readonly http: Http

  constructor(opts: SbBoxOptions = {}) {
    const keyless = (opts as { [KEYLESS]?: OidcTokenSource })[KEYLESS]
    const apiKey = keyless !== undefined ? '' : opts.apiKey ?? env('SBBOX_API_KEY') ?? env('GSK_API_KEY')
    if (keyless === undefined && !apiKey) {
      throw new SbBoxError({ status: 0, message: 'SB-Box API key missing: pass { apiKey } or set SBBOX_API_KEY (or GSK_API_KEY)' })
    }
    const f = opts.fetch ?? globalThis.fetch
    if (typeof f !== 'function') {
      throw new SbBoxError({ status: 0, message: 'global fetch is not available: use Node 18+ or pass { fetch }' })
    }
    this.baseUrl = resolveBaseUrl(opts.baseUrl)
    const ua = userAgent(opts.userAgentSuffix)
    const auth = keyless !== undefined ? new OidcAuth(keyless, { baseUrl: this.baseUrl, fetch: f, userAgent: ua }) : undefined
    this.http = new Http({
      apiKey: apiKey ?? '', auth, baseUrl: this.baseUrl, timeout: opts.timeout ?? 60, retries: opts.retries ?? 3, userAgent: ua, fetch: f,
      ownFetch: opts.fetch !== undefined, ownLongFetch: opts.longFetch !== undefined || opts.fetch !== undefined,
      longFetch: opts.longFetch, defaultHeaders: opts.defaultHeaders, onRequest: opts.onRequest,
      limits: opts.limits, longLimits: opts.longLimits, poolTimeout: opts.poolTimeout,
    })
    this.templates = new Templates(this.http)
    this.sandboxes = new Sandboxes(this.http)
  }

  /**
   * A client that needs no stored key: it trades an OIDC token for a short-lived one.
   *
   * `token` is the OIDC token of the workload (a CI job, a Kubernetes service account) or,
   * better, a function that returns a fresh one — for example
   * `() => githubActionsToken(audience)`. The token's audience must be the audience of a trust
   * rule of the account. The key is obtained on first use, renewed shortly before it expires,
   * and — with a function — replaced once when a request is answered `401`. With a plain string
   * an expired key cannot be renewed: requests then fail with `OidcError`.
   */
  static fromOidc(token: OidcTokenSource, options: SbBoxOidcOptions = {}): SbBox {
    if ((options as SbBoxOptions).apiKey !== undefined) {
      throw new TypeError('fromOidc takes no apiKey: the key comes from the exchange (use new SbBox({ apiKey }) for a stored key)')
    }
    return new SbBox({ ...options, [KEYLESS]: token } as SbBoxOptions)
  }

  regions(): Promise<Regions> {
    return this.http.request<Regions>('/regions', { retry: true })
  }

  limits(): Promise<Limits> {
    return this.http.request<Limits>('/limits', { retry: true })
  }

  usage(days = 30): Promise<Usage> {
    return this.http.request<Usage>('/usage', { query: { days }, retry: true })
  }
}

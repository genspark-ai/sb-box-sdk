export type SandboxState =
  | 'starting' | 'running' | 'freezing' | 'frozen' | 'exited' | 'failed' | 'unknown'

export type ListState = SandboxState | 'all'

export interface Regions {
  regions: string[]
  default: string
}

export interface Limits {
  plan: string
  planRequired?: boolean
  limits: {
    maxConcurrentSandboxes: number
    maxCpu: number
    maxMemoryMB: number
    maxDiskGB: number
    maxConcurrentBuilds: number
    [k: string]: unknown
  }
  usage: { runningSandboxes: number; buildingTemplates: number; [k: string]: unknown }
  [k: string]: unknown
}

export interface UsageTotals {
  runSec?: number
  cpuCoreSec?: number
  memGBSec?: number
  diskGBSec?: number
  credits?: number
  [k: string]: unknown
}

export interface Usage {
  days: number
  from: string
  to: string
  rateCard?: Record<string, unknown>
  direct?: UsageTotals
  daily?: Array<{ day: string; direct?: Record<string, unknown>; [k: string]: unknown }>
  [k: string]: unknown
}

export type TemplateStatus = 'building' | 'ready' | 'error'

export interface Template {
  id: string
  name: string
  description?: string
  namespace: 'public' | 'private'
  base_image?: string
  status: TemplateStatus
  buildError?: string
  region?: string
  is_owner?: boolean
  can_create?: boolean
  cogen_id?: string
  created_at?: string
  updated_at?: string
  cpuCount?: number
  memoryMB?: number
  diskSizeGB?: number
  startCmd?: string
  readyCmd?: string
  [k: string]: unknown
}

/** Top-level JSON fields added to a request body the SDK builds (0.3). */
export type ExtraBody = Record<string, unknown>

/** Query parameters added to a request (0.3). Values are sent as text; `null` / `undefined` leaves the parameter out. */
export type ExtraQuery = Record<string, string | number | boolean | null | undefined>

/**
 * Pass-through for what the SDK does not model yet. Neither changes the request budget, the
 * retries of the call, or how the answer is read.
 */
export interface PassThroughOptions {
  /**
   * Extra top-level fields for the JSON body. A shallow merge: on a key the SDK also sets, your
   * value wins (the whole value). Nothing in it is validated, renamed or dropped; `null` is
   * sent as JSON `null`. A call that sends no body still sends none when this is absent or empty.
   */
  extraBody?: ExtraBody
  /**
   * Extra query parameters; your key wins over one the SDK sets. Numbers and strings are sent
   * as text, booleans as `true` / `false`; `null` / `undefined` leaves the parameter out.
   */
  extraQuery?: ExtraQuery
}

/** `extraQuery` on the two `list()` calls. */
export interface ListOptions {
  extraQuery?: ExtraQuery
}

/**
 * What `sandboxes.list()`, `templates.list()` and `metrics()` return: the array of rows — length,
 * indexing, iteration, `JSON.stringify` and equality are those of a plain array — that also
 * carries the answer's envelope as two non-enumerable properties.
 */
export type ListResult<T> = T[] & {
  /** The answer's `hasMore`; `false` when the answer has none. */
  readonly hasMore: boolean
  /** The decoded answer exactly as received (the whole object, or the array for a bare one). */
  readonly raw: unknown
}

export interface TemplateBuildOptions extends PassThroughOptions {
  name?: string
  image?: string
  dockerfile?: string
  cpuCount?: number
  memoryMB?: number
  diskSizeGB?: number
  startCmd?: string
  readyCmd?: string
  region?: string
  logPaths?: string[]
  description?: string
  /** Seconds the build request may take (default 120). Not sent to the server. */
  requestTimeout?: number
}

export interface TemplateBuild {
  templateId: string
  status: string
  region?: string
  owner?: string
  [k: string]: unknown
}

export type Permission = 'read' | 'write'

export interface Grant {
  grantee_id: string
  permission: Permission
  granted_at?: string
  expires_at?: string | null
  template_id?: string
  sandbox_id?: string
  [k: string]: unknown
}

export interface GrantOptions extends PassThroughOptions {
  perm?: Permission
  expiresAt?: string
  reason?: string
}

export interface NetworkOptions {
  allowInternetAccess?: boolean
  allowOut?: string[]
  denyOut?: string[]
  allowPublicTraffic?: boolean
  maskRequestHost?: boolean
}

export interface CreateSandboxOptions extends PassThroughOptions {
  /** Template name; defaults to `"base"` when neither name nor id is given. */
  template?: string
  templateId?: string
  /** Lifetime in seconds, sent as given (fractions allowed). 0 / omitted = no deadline. */
  timeout?: number
  onTimeout?: 'freeze' | 'kill'
  metadata?: Record<string, string>
  envVars?: Record<string, string>
  network?: NetworkOptions
  /** Region where a template name is looked up (default: the account's default region). */
  region?: string
  /** Seconds this call may take (default 120). */
  requestTimeout?: number
}

/** `requestTimeout` on the calls that start or restart a sandbox. */
export interface RequestTimeoutOption {
  /** Seconds each request of this call may take (default 120). Never sent to the server. */
  requestTimeout?: number
}

/** `waitOnBusy` on `clone`, `reset` and `migrate`. */
export interface WaitOnBusyOption {
  /**
   * Wait out a `503` + `Retry-After` answer and repeat the request (default `true`). `false`:
   * the first `503` is thrown at once as `ServerError` with `retryAfter`, after exactly one
   * request. A client made with `retries: 0` never waits either.
   */
  waitOnBusy?: boolean
}

/** Options of `freeze`: `timeout` / `interval` bound the wait for `frozen`; `requestTimeout` the freeze request itself (default 120 s). */
export interface FreezeOptions extends WaitOptions, RequestTimeoutOption, PassThroughOptions {
  /** Poll until the sandbox is `frozen` (default `true`). */
  wait?: boolean
}

export interface ResumeOptions extends RequestTimeoutOption, PassThroughOptions {
  /** The sandbox's new lifetime in seconds, sent as given (fractions allowed). */
  timeout?: number
}

export interface RollbackOptions extends RequestTimeoutOption, PassThroughOptions {
  /** Save point to restore; 0 (default) = the newest. */
  version?: number
  /** The sandbox's new lifetime in seconds, sent as given (fractions allowed). */
  timeout?: number
}

export interface CloneOptions extends RequestTimeoutOption, WaitOnBusyOption, PassThroughOptions {
  version?: number
  metadata?: Record<string, string>
  /** Seconds to keep retrying while the server answers 503 + Retry-After (default 120). */
  timeout?: number
}

export interface ResetOptions extends RequestTimeoutOption, WaitOnBusyOption, PassThroughOptions {
  /** Seconds to keep retrying while the server answers 503 + Retry-After (default 120). */
  timeout?: number
}

export interface GrowDiskOptions extends RequestTimeoutOption, PassThroughOptions {
  apply?: 'now' | 'later'
}

/**
 * Answer of `growDisk`: `applied` says what took effect (`diskSizeGB`: `host+guest` / `host` /
 * `recorded`), `pending` what is still to come (`guest-resize` / `next-resume`; empty when
 * done). `sandbox` is the updated record.
 */
export interface ResourceUpdate {
  applied: Record<string, unknown>
  pending: Record<string, unknown>
  /** True when nothing is pending. */
  done: boolean
  sandbox?: SandboxInfo
  raw: Record<string, unknown>
}

/**
 * Answer of `migrate`: the templates involved and `changed`, the list of what differed. An
 * empty list means nothing differed and the sandbox was not restarted.
 */
export interface Migration {
  fromTemplateId?: string
  toTemplateId?: string
  changed: string[]
  sandbox?: SandboxInfo
  raw: Record<string, unknown>
}

/** Target of `migrate`: the template's id or its name, exactly one. */
export interface MigrateOptions extends RequestTimeoutOption, WaitOnBusyOption, PassThroughOptions {
  templateId?: string
  /** Template name. */
  template?: string
  /** Seconds to keep retrying while the server answers 503 + Retry-After (default 120). */
  timeout?: number
}

export interface SandboxVersion {
  version: number
  frozenAt?: string
  label?: string
  [k: string]: unknown
}

/** Full sandbox record as returned by create / get / freeze / resume / rollback / clone / reset. */
export interface SandboxInfo {
  id: string
  templateId?: string
  template_id?: string
  state: SandboxState
  region?: string
  portUrl?: string
  domain?: string
  createdAt?: string
  startedAt?: string
  frozenAt?: string
  timeoutAt?: string
  cpuCount?: number
  memoryMB?: number
  diskSizeGB?: number
  idleTimeout?: number
  versions?: SandboxVersion[]
  metadata?: Record<string, string>
  trafficAccessToken?: string
  is_owner?: boolean
  has_write?: boolean
  cogen_id?: string
  created_at?: string
  updated_at?: string
  [k: string]: unknown
}

/** Compact row from `GET /sandboxes`. */
export interface SandboxSummary {
  id: string
  template_id?: string
  state: SandboxState
  region?: string
  portUrl?: string
  domain?: string
  cogen_id?: string
  created_at?: string
  updated_at?: string
  [k: string]: unknown
}

export interface MetricPoint {
  timestamp: string
  timestampUnix: number
  cpuCount: number
  cpuUsedPct: number
  memUsed: number
  memTotal: number
  memCache?: number
  diskUsed: number
  diskTotal: number
  [k: string]: unknown
}

export interface ExecOptions extends PassThroughOptions {
  cwd?: string
  envVars?: Record<string, string>
  user?: string
  /** Seconds, default 60, max 600. */
  timeout?: number
  /**
   * Seconds the request may take (default: `timeout` + 30). Never sent to the server; when it
   * is shorter than `timeout` the request ends first, with `ResultUnknownError`.
   */
  requestTimeout?: number
}

/** Receives one output chunk; may return a promise, which is awaited before the next chunk. */
export type OutputCallback = (data: string) => void | Promise<void>

export interface OutputHandlers {
  onStdout?: OutputCallback
  onStderr?: OutputCallback
}

export interface CommandResult {
  stdout: string
  stderr: string
  exitCode: number
}

export interface ExecEvent {
  /**
   * `execStream` yields stdout / stderr then `exit` (or `error`). A background command's
   * `connect()` yields stdout / stderr, `gap` when the server evicted unread output, `error`,
   * and ends with `done` instead of `exit`.
   */
  kind: 'stdout' | 'stderr' | 'exit' | 'error' | 'gap' | 'done'
  /** Output chunk for stdout/stderr, error message for error/gap, status for done. */
  data?: string
  exitCode?: number
  execId?: string
  stage?: string
  /** Server sequence id of an output chunk (`connect()` only) — pass as `fromSeq` to re-attach. */
  seq?: number
}

export interface ConnectOptions {
  /**
   * Re-attach after this sequence id (the last `seq` you processed). `0` is a position too: from
   * the first event. Omit it to send no position.
   */
  fromSeq?: number
  /**
   * A silence bound in seconds: the longest the stream may go without receiving a byte (the
   * wait for the response included) — not the life of the stream. Past it the call throws
   * `SbBoxConnectionError` and the stream is closed. Not given: no bound. Never sent to the server.
   */
  requestTimeout?: number
}

/** Options of a terminal's `connect()`. */
export interface PtyConnectOptions {
  /** A silence bound in seconds, as on a command's `connect()`. Not given: no bound. */
  requestTimeout?: number
}

export interface RunCodeOptions extends PassThroughOptions {
  language?: string
  contextId?: string
  envVars?: Record<string, string>
  /** Seconds, default 60, max 540. */
  timeout?: number
  images?: 'base64' | 'omit'
  /** Seconds the request may take (default: `timeout` + 30). Never sent to the server. */
  requestTimeout?: number
}

export interface CodeError {
  name: string
  value: string
  traceback: string | string[]
}

export interface CodeResult {
  stdout: string
  stderr: string
  executionCount?: number
  complete?: boolean
  error: CodeError | null
  results: Array<Record<string, unknown>>
  [k: string]: unknown
}

export interface StartCommandOptions extends PassThroughOptions {
  cwd?: string
  envVars?: Record<string, string>
  user?: string
  /** Seconds the start request may take (default 120). Never sent to the server. */
  requestTimeout?: number
}

export interface ProcessInfo {
  execId: string
  pid: number
  sandboxId?: string
  [k: string]: unknown
}

/**
 * What `files.write` accepts. A string is UTF-8 encoded; a `Blob`, a web `ReadableStream`, a
 * Node `Readable` (it is an async iterable of `Buffer`s) and any (async) iterable of byte
 * chunks are streamed, never loaded whole.
 */
export type WriteData =
  | Uint8Array | string | Blob | ReadableStream<Uint8Array> | AsyncIterable<Uint8Array> | Iterable<Uint8Array>

export interface WriteOptions {
  user?: string
  /** Byte count of a streamed source, when you know it: sent as `Content-Length` and checked against what was stored. */
  size?: number
  /** Seconds the transfer may take (default 600). */
  timeout?: number
}

export interface ReadStreamOptions {
  user?: string
  /** Seconds the transfer may take (default 600). */
  timeout?: number
}

export interface WriteManyOptions {
  user?: string
  /** Writes in flight at once (default 4). */
  concurrency?: number
}

/** A Node `Writable` (or anything shaped like one), as accepted by `files.download`. */
export interface WritableLike {
  write(chunk: Uint8Array): boolean
  once(event: string, listener: (...args: any[]) => void): unknown // eslint-disable-line @typescript-eslint/no-explicit-any
  removeListener(event: string, listener: (...args: any[]) => void): unknown // eslint-disable-line @typescript-eslint/no-explicit-any
}

export interface FileEntry {
  name: string
  path: string
  isDir: boolean
  size: number
}

export interface PtyOptions {
  command?: string[]
  rows?: number
  cols?: number
  cwd?: string
  envVars?: Record<string, string>
}

/** Options of `pty.open`: the terminal, plus the request budget (default 120 s) and pass-through fields. */
export interface PtyOpenOptions extends PtyOptions, RequestTimeoutOption, PassThroughOptions {}

export interface PtyEvent {
  kind: 'data' | 'exit'
  data?: string
  exitCode?: number
  reason?: string
}

export interface WaitOptions {
  /** Seconds. */
  timeout?: number
  /** Poll interval in seconds. */
  interval?: number
}

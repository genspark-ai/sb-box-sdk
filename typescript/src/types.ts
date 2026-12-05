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

export interface TemplateBuildOptions {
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

export interface GrantOptions {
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

export interface CreateSandboxOptions {
  /** Template name; defaults to `"base"` when neither name nor id is given. */
  template?: string
  templateId?: string
  /** Lifetime in seconds. 0 / omitted = no deadline. */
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
  /** Seconds each request of this call may take (default 120). */
  requestTimeout?: number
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
export interface MigrateOptions extends RequestTimeoutOption {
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

export interface ExecOptions {
  cwd?: string
  envVars?: Record<string, string>
  user?: string
  /** Seconds, default 60, max 600. */
  timeout?: number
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
  /** Re-attach after this sequence id (the last `seq` you processed); omit to start from the beginning. */
  fromSeq?: number
}

export interface RunCodeOptions {
  language?: string
  contextId?: string
  envVars?: Record<string, string>
  /** Seconds, default 60, max 540. */
  timeout?: number
  images?: 'base64' | 'omit'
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

export interface StartCommandOptions {
  cwd?: string
  envVars?: Record<string, string>
  user?: string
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

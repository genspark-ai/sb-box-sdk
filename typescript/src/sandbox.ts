import { errorFromResponse, IncompleteWriteError, NotFoundError, ResultUnknownError, SbBoxError, WaitTimeoutError } from './errors.js'
import { ensureStringMap, type Http } from './http.js'
import { parseJsonData, parseSse } from './sse.js'
import type {
  CodeResult, CommandResult, ConnectOptions, ExecEvent, ExecOptions, FileEntry, Grant, GrantOptions, MetricPoint,
  MigrateOptions, Migration, OutputHandlers, ProcessInfo, PtyEvent, PtyOptions, ReadStreamOptions,
  RequestTimeoutOption, ResourceUpdate, RunCodeOptions, SandboxInfo, SandboxState, SandboxVersion,
  StartCommandOptions, WaitOptions, WritableLike, WriteData, WriteManyOptions, WriteOptions,
} from './types.js'

/** Request budget (seconds) of the calls that start or restart a sandbox, unless `requestTimeout` says otherwise. */
const BOOT_TIMEOUT = 120

const DEFAULT_SHELL = ['/bin/sh', '-c']

function argv(command: string | string[]): string[] {
  if (typeof command === 'string') return [...DEFAULT_SHELL, command]
  if (!Array.isArray(command) || command.length === 0) throw new TypeError('command must be a non-empty argv array or a shell string')
  return command
}

function execBody(command: string | string[], opts: ExecOptions | StartCommandOptions, withTimeout: boolean, max?: number) {
  const body: Record<string, unknown> = { command: argv(command) }
  if (opts.cwd) body.cwd = opts.cwd
  const env = ensureStringMap('envVars', opts.envVars)
  if (env) body.envVars = env
  if (opts.user) body.user = opts.user
  if (withTimeout) {
    const t = (opts as ExecOptions).timeout ?? 60
    if (max !== undefined && t > max) throw new RangeError(`timeout must be <= ${max} seconds`)
    body.timeout = t
  }
  return body
}

async function* execEvents(res: Response): AsyncGenerator<ExecEvent> {
  if (!res.body) return
  let execId: string | undefined
  for await (const m of parseSse(res.body)) {
    const d = parseJsonData<Record<string, unknown>>(m) ?? {}
    switch (m.event) {
      case 'execId':
        execId = typeof d.execId === 'string' ? d.execId : undefined
        break
      case 'stdout':
      case 'stderr': {
        const seq = m.id !== undefined && /^\d+$/.test(m.id) ? Number(m.id) : undefined
        yield { kind: m.event, data: String(d.data ?? ''), execId, ...(seq !== undefined ? { seq } : {}) }
        break
      }
      case 'exit':
        yield { kind: 'exit', exitCode: Number(d.exitCode ?? 0), execId }
        return
      case 'gap':
        yield { kind: 'gap', data: String(d.error ?? m.data), execId }
        break
      case 'done':
        yield { kind: 'done', data: String(d.status ?? ''), execId }
        return
      case 'error':
        yield { kind: 'error', data: String(d.error ?? m.data), stage: typeof d.stage === 'string' ? d.stage : undefined, execId }
        return
      default:
        break
    }
  }
}

/** The error an `error` event of a streamed command stands for. */
function streamFailure(ev: ExecEvent): SbBoxError {
  const detail = { error: ev.data || 'command failed', stage: ev.stage }
  if (ev.stage === 'timeout') return errorFromResponse(408, detail, new Headers())
  return new SbBoxError({ status: 0, message: detail.error, detail })
}

const encoder = new TextEncoder()

function chunkBytes(chunk: unknown): Uint8Array {
  if (chunk instanceof Uint8Array) return chunk
  if (typeof chunk === 'string') return encoder.encode(chunk)
  throw new TypeError('files.write: every chunk must be a Uint8Array')
}

/** A request body that pulls from an (async) iterator, one chunk at a time. */
function streamOf(it: Iterator<unknown> | AsyncIterator<unknown>): ReadableStream<Uint8Array> {
  return new ReadableStream<Uint8Array>({
    async pull(controller) {
      const r = await it.next()
      if (r.done) controller.close()
      else controller.enqueue(chunkBytes(r.value))
    },
    async cancel(reason) {
      await it.return?.(reason)
    },
  })
}

/** Split `files.write` input into the request body and the byte count the sandbox should store. */
function writeSource(data: WriteData, size?: number): { body: Uint8Array | Blob | ReadableStream<Uint8Array>; expected?: number } {
  if (size !== undefined && (!Number.isInteger(size) || size < 0)) throw new RangeError('files.write: size must be a non-negative integer')
  const known = (n: number) => {
    if (size !== undefined && size !== n) throw new RangeError(`files.write: size=${size} does not match the ${n} bytes passed`)
    return n
  }
  if (typeof data === 'string') {
    const body = encoder.encode(data)
    return { body, expected: known(body.length) }
  }
  if (data instanceof Uint8Array) return { body: data, expected: known(data.length) }
  if (typeof Blob !== 'undefined' && data instanceof Blob) return { body: data, expected: known(data.size) }
  if (data && typeof data === 'object') {
    const d = data as Partial<ReadableStream<Uint8Array> & AsyncIterable<unknown> & Iterable<unknown>>
    if (typeof d.getReader === 'function') return { body: data as ReadableStream<Uint8Array>, expected: size }
    if (typeof d[Symbol.asyncIterator] === 'function') return { body: streamOf(d[Symbol.asyncIterator]!()), expected: size }
    if (typeof d[Symbol.iterator] === 'function') return { body: streamOf(d[Symbol.iterator]!()), expected: size }
  }
  throw new TypeError('files.write: data must be a string, Uint8Array, Blob, ReadableStream, Readable or an (async) iterable of Uint8Array')
}

/** The chunks of a response body; leaving early cancels it (and closes the connection). */
async function* bodyChunks(body: ReadableStream<Uint8Array> | null): AsyncGenerator<Uint8Array> {
  if (!body) return
  const reader = body.getReader()
  let ended = false
  try {
    while (true) {
      const { value, done } = await reader.read()
      if (done) { ended = true; return }
      yield value
    }
  } finally {
    if (!ended) await reader.cancel().catch(() => undefined)
    reader.releaseLock()
  }
}

/** Write one chunk to a Node `Writable`, waiting for `drain` when it asks to. */
function writeNode(dest: WritableLike, chunk: Uint8Array): Promise<void> | void {
  if (dest.write(chunk) !== false) return
  return new Promise<void>((resolve, reject) => {
    const ok = () => { dest.removeListener('error', bad); resolve() }
    const bad = (e: unknown) => { dest.removeListener('drain', ok); reject(e) }
    dest.once('drain', ok)
    dest.once('error', bad)
  })
}

/** A background command started with `sandbox.commands.start()`. */
export class BackgroundCommand {
  constructor(
    private readonly http: Http,
    readonly sandboxId: string,
    readonly execId: string,
    readonly pid: number,
  ) {}

  private out = ''
  private err = ''
  /** Standard output seen so far by `connect()` / `result()` on this handle. */
  get stdout(): string { return this.out }
  /** Standard error seen so far by `connect()` / `result()` on this handle. */
  get stderr(): string { return this.err }

  private p(suffix: string) { return `/sandboxes/${encodeURIComponent(this.sandboxId)}/commands/${encodeURIComponent(this.execId)}${suffix}` }

  async input(data: string): Promise<number> {
    const r = await this.http.request<{ written: number }>(this.p('/input'), { method: 'POST', json: { data } })
    return r.written
  }

  async close(): Promise<void> {
    await this.http.request(this.p('/close'), { method: 'POST' })
  }

  /** Block until the command exits; returns its exit code. `timeout` is seconds (default 600). */
  async wait(timeout = 600): Promise<number> {
    const r = await this.http.request<{ exitCode: number }>(this.p('/wait'), { method: 'POST', timeout: timeout + 30, long: true })
    return r.exitCode
  }

  /**
   * Follow the command to its end and return its output and exit code. Attaches to the output
   * stream (calling `onStdout` / `onStderr` per chunk; an async callback is awaited), then asks
   * for the exit status. Output produced before this handle attached is only included while the
   * server still holds it.
   */
  async result(opts: OutputHandlers & ConnectOptions = {}): Promise<CommandResult> {
    for await (const ev of this.connect({ fromSeq: opts.fromSeq })) {
      if (ev.kind === 'stdout') await opts.onStdout?.(ev.data ?? '')
      else if (ev.kind === 'stderr') await opts.onStderr?.(ev.data ?? '')
    }
    return { stdout: this.out, stderr: this.err, exitCode: await this.wait() }
  }

  async kill(signal = 9): Promise<void> {
    await this.http.request(`/sandboxes/${encodeURIComponent(this.sandboxId)}/commands/kill`, {
      method: 'POST', json: { pid: this.pid, signal },
    })
  }

  /**
   * Attach to the command's output stream (SSE; user guide §8.3 / §15.4). Yields `stdout` /
   * `stderr` events carrying `seq`, a `gap` event when the server had to drop unread output,
   * `error` on a server-side failure, and a final `done` event once the command has exited.
   * Detaching never kills the command. Pass `fromSeq` (the last `seq` you processed) to
   * re-attach without replay. A command the server already reaped yields nothing (404) or an
   * `error` event followed by `done`.
   */
  async *connect(opts: ConnectOptions = {}): AsyncGenerator<ExecEvent> {
    let res: Response
    try {
      res = await this.http.raw(this.p('/connect'), {
        headers: { Accept: 'text/event-stream' }, timeout: 3600, bodyDeadline: false, long: true,
        query: opts.fromSeq ? { from_seq: opts.fromSeq } : undefined,
      })
    } catch (e) {
      if (e instanceof NotFoundError) return
      throw e
    }
    for await (const ev of execEvents(res)) {
      if (ev.kind === 'stdout') this.out += ev.data ?? ''
      else if (ev.kind === 'stderr') this.err += ev.data ?? ''
      yield ev
    }
  }
}

export class Commands {
  constructor(private readonly http: Http, private readonly sandboxId: string) {}
  private p(suffix: string) { return `/sandboxes/${encodeURIComponent(this.sandboxId)}/commands${suffix}` }

  async start(command: string | string[], opts: StartCommandOptions = {}): Promise<BackgroundCommand> {
    const r = await this.http.request<{ execId: string; pid: number }>(this.p('/start'), {
      method: 'POST', json: execBody(command, opts, false), timeout: 120,
    })
    return new BackgroundCommand(this.http, this.sandboxId, r.execId, r.pid)
  }

  async list(): Promise<ProcessInfo[]> {
    return this.http.request<ProcessInfo[]>(this.p(''), { retry: true })
  }

  async kill(pid: number, signal = 9): Promise<void> {
    await this.http.request(this.p('/kill'), { method: 'POST', json: { pid, signal } })
  }

  async sendStdin(pid: number, data: string): Promise<void> {
    await this.http.request(this.p('/send-stdin'), { method: 'POST', json: { pid, data } })
  }
}

export class Files {
  constructor(private readonly http: Http, private readonly sandboxId: string) {}
  private p(suffix: string) { return `/sandboxes/${encodeURIComponent(this.sandboxId)}/files${suffix}` }

  /**
   * Write `data` to `path` and return the number of bytes stored. `data` is a string (UTF-8
   * encoded), a `Uint8Array`, a `Blob`, a web `ReadableStream`, a Node `Readable`, or an (async)
   * iterable of `Uint8Array` chunks; everything but the first two is streamed, never loaded
   * whole. When the byte count is known (in-memory data, a `Blob`, or `size`) it is sent as
   * `Content-Length` and checked against what the sandbox stored (`IncompleteWriteError`).
   */
  async write(path: string, data: WriteData, opts: WriteOptions = {}): Promise<number> {
    const { body, expected } = writeSource(data, opts.size)
    const r = await this.http.request<{ written?: unknown } | undefined>(this.p('/stream'), {
      method: 'POST', body, contentLength: expected, query: { path, user: opts.user }, timeout: opts.timeout ?? 600, long: true,
    })
    const written = typeof r?.written === 'number' ? r.written : undefined
    if (expected !== undefined && written !== undefined && written !== expected) throw new IncompleteWriteError(path, expected, written)
    return written ?? 0
  }

  /**
   * Write several files, at most `concurrency` (default 4) at a time; returns the byte count of
   * each, in input order. `files` is `{ path: data }` or an iterable of `[path, data]` pairs.
   * The first failure rejects the call; writes already in flight still run to their end.
   */
  async writeMany(files: Record<string, WriteData> | Iterable<readonly [string, WriteData]>, opts: WriteManyOptions = {}): Promise<number[]> {
    const pairs: Array<readonly [string, WriteData]> =
      typeof (files as Iterable<unknown>)[Symbol.iterator] === 'function'
        ? [...(files as Iterable<readonly [string, WriteData]>)]
        : Object.entries(files as Record<string, WriteData>)
    const out = new Array<number>(pairs.length)
    let next = 0
    let failed = false
    const worker = async () => {
      while (!failed && next < pairs.length) {
        const i = next++
        try {
          out[i] = await this.write(pairs[i][0], pairs[i][1], { user: opts.user })
        } catch (e) {
          failed = true
          throw e
        }
      }
    }
    const n = Math.min(pairs.length, Math.max(1, Math.floor(opts.concurrency ?? 4)))
    await Promise.all(Array.from({ length: n }, worker))
    return out
  }

  async read(path: string, opts: { user?: string } = {}): Promise<Uint8Array> {
    const res = await this.http.raw(this.p('/stream'), { query: { path, user: opts.user }, timeout: 600, retry: true, long: true })
    return new Uint8Array(await res.arrayBuffer())
  }

  private async open(path: string, opts: ReadStreamOptions): Promise<ReadableStream<Uint8Array> | null> {
    const res = await this.http.raw(this.p('/stream'), {
      query: { path, user: opts.user }, timeout: opts.timeout ?? 600, retry: true, long: true,
    })
    return res.body
  }

  /**
   * The file's bytes in chunks, as they arrive, without holding the whole file in memory:
   * `for await (const chunk of sandbox.files.readStream(path))`. The request is made on the
   * first iteration; leaving the loop early closes the connection.
   */
  async *readStream(path: string, opts: ReadStreamOptions = {}): AsyncGenerator<Uint8Array> {
    yield* bodyChunks(await this.open(path, opts))
  }

  /**
   * Stream `path` into `dest` — a local file path (Node), a Node `Writable` or a web
   * `WritableStream` — and return the byte count. A stream you pass in is left open.
   */
  async download(path: string, dest: string | WritableLike | WritableStream<Uint8Array>, opts: ReadStreamOptions = {}): Promise<number> {
    const body = await this.open(path, opts)
    let total = 0
    if (typeof dest === 'string') {
      let fh: import('node:fs/promises').FileHandle
      try {
        fh = await (await import('node:fs/promises')).open(dest, 'w')
      } catch (e) {
        await body?.cancel().catch(() => undefined)
        throw e
      }
      try {
        for await (const chunk of bodyChunks(body)) {
          for (let off = 0; off < chunk.length;) off += (await fh.write(chunk, off, chunk.length - off)).bytesWritten
          total += chunk.length
        }
      } finally {
        await fh.close()
      }
      return total
    }
    if (typeof (dest as WritableStream<Uint8Array>).getWriter === 'function') {
      let writer: WritableStreamDefaultWriter<Uint8Array>
      try {
        writer = (dest as WritableStream<Uint8Array>).getWriter()
      } catch (e) {
        await body?.cancel().catch(() => undefined)
        throw e
      }
      try {
        for await (const chunk of bodyChunks(body)) {
          await writer.write(chunk)
          total += chunk.length
        }
      } finally {
        writer.releaseLock()
      }
      return total
    }
    for await (const chunk of bodyChunks(body)) {
      await writeNode(dest as WritableLike, chunk)
      total += chunk.length
    }
    return total
  }

  async readText(path: string, opts: { user?: string; encoding?: string } = {}): Promise<string> {
    const bytes = await this.read(path, opts)
    return new TextDecoder(opts.encoding ?? 'utf-8').decode(bytes)
  }

  async list(path = '/', opts: { user?: string } = {}): Promise<FileEntry[]> {
    return this.http.request<FileEntry[]>(this.p('/list'), { query: { path, user: opts.user }, retry: true })
  }
}

/** An interactive terminal opened with `sandbox.pty.open()`. */
export class PtySession {
  constructor(
    private readonly http: Http,
    readonly sandboxId: string,
    readonly execId: string,
    readonly pid: number,
  ) {}
  private p(suffix: string) { return `/sandboxes/${encodeURIComponent(this.sandboxId)}/pty/${encodeURIComponent(this.execId)}${suffix}` }

  async input(data: Uint8Array | string): Promise<void> {
    const bytes = typeof data === 'string' ? new TextEncoder().encode(data) : data
    await this.http.request(this.p('/input'), { method: 'POST', body: bytes })
  }

  async resize(rows: number, cols: number): Promise<void> {
    await this.http.request(this.p('/resize'), { method: 'POST', json: { rows, cols } })
  }

  async kill(): Promise<void> {
    await this.http.request(this.p('/kill'), { method: 'POST' })
  }

  /** Stream terminal output (SSE). Ends with a `exit` event. */
  async *connect(): AsyncGenerator<PtyEvent> {
    const res = await this.http.raw(this.p('/connect'), { headers: { Accept: 'text/event-stream' }, timeout: 3600, bodyDeadline: false, long: true })
    if (!res.body) return
    for await (const m of parseSse(res.body)) {
      const d = parseJsonData<Record<string, unknown>>(m) ?? {}
      if (m.event === 'data') yield { kind: 'data', data: String(d.data ?? '') }
      else if (m.event === 'exit') {
        yield { kind: 'exit', exitCode: d.exitCode === undefined ? undefined : Number(d.exitCode), reason: typeof d.reason === 'string' ? d.reason : undefined }
        return
      }
    }
  }
}

export interface PtyWsHandlers {
  onData?: (data: string, seq?: number) => void
  onExit?: (exitCode: number) => void
  onError?: (error: string) => void
}

/** A terminal over the WebSocket transport (`GET /sandboxes/{id}/ws/pty`). */
export class PtyWebSocket {
  constructor(private readonly ws: WsLike) {}

  input(data: string): void { this.ws.send(JSON.stringify({ type: 'stdin', data })) }
  resize(rows: number, cols: number): void { this.ws.send(JSON.stringify({ type: 'resize', rows, cols })) }
  kill(): void { this.ws.send(JSON.stringify({ type: 'kill' })) }
  close(): void { this.ws.close() }
}

interface WsLike {
  send(data: string): void
  close(): void
  addEventListener(type: string, listener: (ev: { data?: unknown; message?: string }) => void): void
}

export class Pty {
  constructor(private readonly http: Http, private readonly sandboxId: string) {}

  async open(opts: PtyOptions = {}): Promise<PtySession> {
    const json: Record<string, unknown> = {
      command: opts.command ?? ['/bin/bash'],
      rows: opts.rows ?? 24,
      cols: opts.cols ?? 80,
    }
    if (opts.cwd) json.cwd = opts.cwd
    const env = ensureStringMap('envVars', opts.envVars)
    if (env) json.envVars = env
    const r = await this.http.request<{ execId: string; pid: number }>(
      `/sandboxes/${encodeURIComponent(this.sandboxId)}/pty`, { method: 'POST', json, timeout: 120 },
    )
    return new PtySession(this.http, this.sandboxId, r.execId, r.pid)
  }

  /**
   * Open a terminal over WebSocket. Uses the global `WebSocket` (Node 22+, browsers) or the
   * optional `ws` package. Resolves once the socket is open and the start frame is sent.
   */
  async connectWs(opts: PtyOptions = {}, handlers: PtyWsHandlers = {}): Promise<PtyWebSocket> {
    const url = new URL(this.http.url(`/sandboxes/${encodeURIComponent(this.sandboxId)}/ws/pty`))
    url.protocol = url.protocol === 'https:' ? 'wss:' : 'ws:'
    const apiKey = await this.http.apiKey()
    const headers = { ...this.http.opts.defaultHeaders, 'X-Api-Key': apiKey, 'User-Agent': this.http.opts.userAgent }

    let ws: WsLike
    const G = globalThis as { WebSocket?: new (url: string, protocols?: string[]) => WsLike }
    if (G.WebSocket) {
      // Browser-style constructor cannot set headers: fall back to the query parameter.
      url.searchParams.set('api_key', apiKey)
      ws = new G.WebSocket(url.toString())
    } else {
      let mod: { default?: unknown; WebSocket?: unknown }
      try {
        mod = (await import('ws')) as unknown as { default?: unknown; WebSocket?: unknown }
      } catch {
        throw new SbBoxError({ status: 0, message: 'pty.connectWs needs a WebSocket implementation: upgrade to Node 22+ or `npm install ws`' })
      }
      const Ctor = (mod.default ?? mod.WebSocket) as new (url: string, opts: { headers: Record<string, string> }) => WsLike
      ws = new Ctor(url.toString(), { headers })
    }

    await new Promise<void>((resolve, reject) => {
      ws.addEventListener('open', () => resolve())
      ws.addEventListener('error', (ev) => reject(new SbBoxError({ status: 0, message: `pty websocket error: ${ev.message ?? 'connection failed'}` })))
    })
    const start: Record<string, unknown> = {}
    if (opts.command) start.command = opts.command
    if (opts.cwd) start.cwd = opts.cwd
    if (opts.rows) start.rows = opts.rows
    if (opts.cols) start.cols = opts.cols
    if (opts.envVars) start.envVars = ensureStringMap('envVars', opts.envVars)
    ws.send(JSON.stringify(start))
    ws.addEventListener('message', (ev) => {
      let frame: Record<string, unknown>
      try { frame = JSON.parse(String(ev.data)) } catch { return }
      if (frame.type === 'stdout') handlers.onData?.(String(frame.data ?? ''), typeof frame.seq === 'number' ? frame.seq : undefined)
      else if (frame.type === 'exit') handlers.onExit?.(Number(frame.exitCode ?? 0))
      else if (frame.type === 'error') handlers.onError?.(String(frame.error ?? ''))
    })
    return new PtyWebSocket(ws)
  }
}

/** Handle on one sandbox, bound to the client that created it. */
export class Sandbox {
  readonly commands: Commands
  readonly files: Files
  readonly pty: Pty
  private _info: SandboxInfo

  constructor(private readonly http: Http, info: SandboxInfo) {
    this._info = info
    this.commands = new Commands(http, info.id)
    this.files = new Files(http, info.id)
    this.pty = new Pty(http, info.id)
  }

  /** The last record seen for this sandbox (call `refresh()` to update). */
  get info(): SandboxInfo { return this._info }
  get id(): string { return this._info.id }
  get state(): SandboxState { return this._info.state }
  get templateId(): string | undefined { return this._info.templateId ?? this._info.template_id }
  get region(): string | undefined { return this._info.region }
  get metadata(): Record<string, string> { return this._info.metadata ?? {} }
  get versions(): SandboxVersion[] { return this._info.versions ?? [] }
  get createdAt(): string | undefined { return this._info.createdAt ?? this._info.created_at }
  get frozenAt(): string | undefined { return this._info.frozenAt }
  get timeoutAt(): string | undefined { return this._info.timeoutAt }
  /** Token to reach a sandbox created with `allowPublicTraffic: false` (create response only). */
  get trafficAccessToken(): string | undefined { return this._info.trafficAccessToken }

  /** Public URL of a port inside the sandbox. */
  portUrl(port: number): string {
    const tpl = this._info.portUrl
    if (!tpl) throw new SbBoxError({ status: 0, message: `sandbox ${this.id} has no portUrl` })
    return tpl.replace('{port}', String(port))
  }

  private p(suffix = '') { return `/sandboxes/${encodeURIComponent(this.id)}${suffix}` }

  private update(info: SandboxInfo): this {
    this._info = { ...this._info, ...info }
    return this
  }

  async refresh(): Promise<this> {
    return this.update(await this.http.request<SandboxInfo>(this.p(), { retry: true }))
  }

  async kill(): Promise<void> {
    await this.http.request(this.p(), { method: 'DELETE', retry: true })
  }

  /** Freeze. The server may answer 202 (still freezing); with `wait` (default) we poll until `frozen`. */
  async freeze(opts: { wait?: boolean } & WaitOptions = {}): Promise<this> {
    const r = await this.http.request<SandboxInfo & { status?: string }>(this.p('/freeze'), { method: 'POST', retry: true, timeout: 120 })
    if (r.id) this.update(r)
    else if (r.state) this._info = { ...this._info, state: r.state }
    if (opts.wait === false || this.state === 'frozen') return this
    return this.waitForState('frozen', { timeout: opts.timeout ?? 90, interval: opts.interval ?? 2 })
  }

  async waitForState(target: SandboxState | SandboxState[], opts: WaitOptions = {}): Promise<this> {
    const targets = Array.isArray(target) ? target : [target]
    const deadline = Date.now() + (opts.timeout ?? 90) * 1000
    const interval = (opts.interval ?? 2) * 1000
    while (true) {
      await this.refresh()
      if (targets.includes(this.state)) return this
      if (Date.now() + interval > deadline) {
        throw new WaitTimeoutError(`sandbox ${this.id} is ${this.state}, not ${targets.join('/')}, after ${opts.timeout ?? 90}s`)
      }
      await new Promise((r) => setTimeout(r, interval))
    }
  }

  /** `timeout` is the sandbox's new lifetime in seconds; `requestTimeout` is how long this call may take (default 120 s). */
  async resume(opts: { timeout?: number } & RequestTimeoutOption = {}): Promise<this> {
    const json: Record<string, unknown> = {}
    if (opts.timeout !== undefined) json.timeout = opts.timeout
    return this.update(await this.http.request<SandboxInfo>(this.p('/resume'), {
      method: 'POST', json, retry: true, timeout: opts.requestTimeout ?? BOOT_TIMEOUT,
    }))
  }

  async rollback(opts: { version?: number; timeout?: number } & RequestTimeoutOption = {}): Promise<this> {
    const json: Record<string, unknown> = { version: opts.version ?? 0 }
    if (opts.timeout !== undefined) json.timeout = opts.timeout
    return this.update(await this.http.request<SandboxInfo>(this.p('/rollback'), {
      method: 'POST', json, timeout: opts.requestTimeout ?? BOOT_TIMEOUT,
    }))
  }

  /**
   * Clone into a new sandbox owned by the caller. Retries on 503 + Retry-After until `timeout` (s);
   * `requestTimeout` bounds each request (default 120 s).
   */
  async clone(opts: { version?: number; metadata?: Record<string, string>; timeout?: number } & RequestTimeoutOption = {}): Promise<Sandbox> {
    const json: Record<string, unknown> = { version: opts.version ?? 0 }
    const md = ensureStringMap('metadata', opts.metadata)
    if (md) json.metadata = md
    const total = opts.timeout ?? 120
    const info = await this.http.request<SandboxInfo>(this.p('/clone'), {
      method: 'POST', json, timeout: opts.requestTimeout ?? BOOT_TIMEOUT, retryOn503Until: Date.now() + total * 1000,
    })
    return new Sandbox(this.http, info)
  }

  /** Set the lifetime deadline in seconds from now; 0 clears it. */
  async setTimeout(seconds: number): Promise<void> {
    await this.http.request(this.p('/timeout'), { method: 'POST', json: { timeout: seconds }, retry: true })
  }

  async reset(opts: { timeout?: number } & RequestTimeoutOption = {}): Promise<this> {
    const total = opts.timeout ?? 120
    return this.update(await this.http.request<SandboxInfo>(this.p('/reset'), {
      method: 'POST', timeout: opts.requestTimeout ?? BOOT_TIMEOUT, retryOn503Until: Date.now() + total * 1000,
    }))
  }

  /**
   * Grow the disk to `diskSizeGB` GB (grow only; online on a running sandbox). `apply: 'later'`
   * only records the size; it takes effect on the next resume or reset. The returned
   * `ResourceUpdate` says how far it got (`applied` / `pending`).
   */
  async growDisk(diskSizeGB: number, opts: { apply?: 'now' | 'later' } = {}): Promise<ResourceUpdate> {
    if (opts.apply !== undefined && opts.apply !== 'now' && opts.apply !== 'later') throw new TypeError("apply must be 'now' or 'later'")
    const json: Record<string, unknown> = { diskSizeGB }
    if (opts.apply) json.apply = opts.apply
    const raw = (await this.http.request<Record<string, unknown>>(this.p('/resources'), { method: 'PATCH', json, timeout: 120 })) ?? {}
    const pending = (raw.pending as Record<string, unknown> | undefined) ?? {}
    const sandbox = raw.sandbox as SandboxInfo | undefined
    if (sandbox) this.update(sandbox)
    return {
      applied: (raw.applied as Record<string, unknown> | undefined) ?? {}, pending,
      done: Object.keys(pending).length === 0, sandbox, raw,
    }
  }

  /**
   * Move the sandbox onto another template, keeping its disk. A cold boot, like `reset`:
   * processes are killed and memory is discarded. Pass the target's `templateId` or its name as
   * `template`. `Migration.changed` lists what differed; an empty list means the target differed
   * in nothing and nothing was restarted. Retries on 503 + Retry-After until `timeout` (s).
   */
  async migrate(opts: MigrateOptions): Promise<Migration> {
    if (!opts || Boolean(opts.templateId) === Boolean(opts.template)) throw new TypeError('migrate: pass templateId or template (a name), exactly one')
    const json = opts.templateId ? { templateId: opts.templateId } : { templateName: opts.template }
    const total = opts.timeout ?? 120
    const raw = (await this.http.request<Record<string, unknown>>(this.p('/migrate'), {
      method: 'POST', json, timeout: opts.requestTimeout ?? BOOT_TIMEOUT, retryOn503Until: Date.now() + total * 1000,
    })) ?? {}
    const m = (raw.migration as Record<string, unknown> | undefined) ?? {}
    const sandbox = raw.sandbox as SandboxInfo | undefined
    if (sandbox) this.update(sandbox)
    return {
      fromTemplateId: typeof m.fromTemplateId === 'string' ? m.fromTemplateId : undefined,
      toTemplateId: typeof m.toTemplateId === 'string' ? m.toTemplateId : undefined,
      changed: Array.isArray(m.changed) ? m.changed.map(String) : [],
      sandbox, raw,
    }
  }

  async metrics(opts: { start?: number; end?: number } = {}): Promise<MetricPoint[]> {
    return this.http.request<MetricPoint[]>(this.p('/metrics'), { query: { start: opts.start, end: opts.end }, retry: true })
  }

  async grant(userId: string, opts: GrantOptions = {}): Promise<Grant> {
    const json: Record<string, unknown> = { perm: opts.perm ?? 'read' }
    if (opts.expiresAt) json.expires_at = opts.expiresAt
    if (opts.reason) json.reason = opts.reason
    return this.http.request<Grant>(this.p(`/grants/${encodeURIComponent(userId)}`), { method: 'PUT', json })
  }

  async grants(): Promise<Grant[]> {
    return this.http.request<Grant[]>(this.p('/grants'), { retry: true })
  }

  async revoke(userId: string): Promise<void> {
    await this.http.request(this.p(`/grants/${encodeURIComponent(userId)}`), { method: 'DELETE' })
  }

  /**
   * Run a command and wait for it. A non-zero exit is returned, not thrown. With `onStdout` /
   * `onStderr` the output is streamed: each callback gets the chunks as they arrive (an async
   * callback is awaited), and the returned result still carries the whole output. `exec` is never
   * retried; a connection lost after the request was sent throws `ResultUnknownError`.
   */
  async exec(command: string | string[], opts: ExecOptions & OutputHandlers = {}): Promise<CommandResult> {
    if (opts.onStdout || opts.onStderr) {
      let stdout = ''
      let stderr = ''
      for await (const ev of this.execStream(command, opts)) {
        if (ev.kind === 'stdout') {
          stdout += ev.data ?? ''
          await opts.onStdout?.(ev.data ?? '')
        } else if (ev.kind === 'stderr') {
          stderr += ev.data ?? ''
          await opts.onStderr?.(ev.data ?? '')
        } else if (ev.kind === 'exit') {
          return { stdout, stderr, exitCode: ev.exitCode ?? 0 }
        } else if (ev.kind === 'error') {
          throw streamFailure(ev)
        }
      }
      throw new ResultUnknownError("the command's output stream ended without an exit status")
    }
    const body = execBody(command, opts, true, 600)
    return this.http.request<CommandResult>(this.p('/exec'), {
      method: 'POST', json: body, timeout: (body.timeout as number) + 30, long: true, sent: true,
    })
  }

  /**
   * Run a command and stream its output as it is produced. Never retried; a connection lost
   * after the request was sent throws `ResultUnknownError`.
   */
  async *execStream(command: string | string[], opts: ExecOptions = {}): AsyncGenerator<ExecEvent> {
    const body = execBody(command, opts, true, 600)
    const res = await this.http.raw(this.p('/sse/exec'), {
      method: 'POST', json: body, headers: { Accept: 'text/event-stream' }, timeout: (body.timeout as number) + 30,
      long: true, sent: true,
    })
    yield* execEvents(res)
  }

  /** Execute code in the sandbox's stateful interpreter. Never retried (`ResultUnknownError`, as `exec`). */
  async runCode(code: string, opts: RunCodeOptions = {}): Promise<CodeResult> {
    const timeout = opts.timeout ?? 60
    if (timeout > 540) throw new RangeError('runCode timeout must be <= 540 seconds')
    const json: Record<string, unknown> = { code, language: opts.language ?? 'python', timeout }
    if (opts.contextId) json.contextId = opts.contextId
    const env = ensureStringMap('envVars', opts.envVars)
    if (env) json.envVars = env
    if (opts.images) json.images = opts.images
    return this.http.request<CodeResult>(this.p('/run-code'), { method: 'POST', json, timeout: timeout + 30, long: true, sent: true })
  }
}

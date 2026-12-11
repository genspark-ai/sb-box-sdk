import { errorFromResponse, IncompleteWriteError, NotFoundError, redact, ResultUnknownError, SbBoxError, WaitTimeoutError } from './errors.js'
import { ensureStringMap, lifetime, listResult, needId, type Http } from './http.js'
import { parseJsonData, parseSse } from './sse.js'
import { makeStream, type SbBoxStream } from './stream.js'
import type {
  CloneOptions, CodeResult, CommandResult, ConnectOptions, ExecEvent, ExecOptions, FileEntry, FreezeOptions, Grant,
  GrantOptions, GrowDiskOptions, ListResult, MetricPoint, MigrateOptions, Migration, OutputHandlers, PassThroughOptions,
  ProcessInfo, PtyEvent, PtyOpenOptions, PtyOptions, PtyConnectOptions, ReadStreamOptions, ResetOptions, ResourceUpdate, ResumeOptions,
  RollbackOptions, RunCodeOptions, SandboxInfo, SandboxState, SandboxVersion, StartCommandOptions, WaitOptions,
  WritableLike, WriteData, WriteManyOptions, WriteOptions,
} from './types.js'

/** Request budget (seconds) of the calls that start or restart a sandbox, unless `requestTimeout` says otherwise. */
const BOOT_TIMEOUT = 120
/** How much longer than the command's own timeout an `exec` / `runCode` request may take. */
const EXEC_MARGIN = 30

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
function streamFailure(ev: ExecEvent, secrets?: readonly (string | undefined)[]): SbBoxError {
  const detail = { error: ev.data || 'command failed', stage: ev.stage }
  if (ev.stage === 'timeout') return errorFromResponse(408, detail, new Headers(), '', secrets)
  return new SbBoxError({ status: 0, message: detail.error, detail, secrets })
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

/**
 * Where `files.download` writes when given a path: a temporary file beside the destination
 * (`<dest>.<random>.part`), moved onto it only when the whole file has arrived. A download that
 * fails removes the temporary file and leaves the destination as it was (absent, or with its
 * previous content).
 */
async function downloadToPath(dest: string, body: ReadableStream<Uint8Array> | null): Promise<number> {
  let fs: typeof import('node:fs/promises')
  let final: string
  let tmp: string
  let fh: import('node:fs/promises').FileHandle
  try {
    fs = await import('node:fs/promises')
    const { randomBytes } = await import('node:crypto')
    // Write through a symlink, as opening the path itself would.
    final = await fs.realpath(dest).catch(() => dest)
    tmp = `${final}.${randomBytes(6).toString('hex')}.part`
    fh = await fs.open(tmp, 'wx')
  } catch (e) {
    await body?.cancel().catch(() => undefined)
    throw e
  }
  let total = 0
  try {
    try {
      for await (const chunk of bodyChunks(body)) {
        for (let off = 0; off < chunk.length;) off += (await fh.write(chunk, off, chunk.length - off)).bytesWritten
        total += chunk.length
      }
    } finally {
      await fh.close()
    }
    // An existing destination keeps its permissions, as a rewrite in place would.
    const mode = await fs.stat(final).then((st) => st.mode & 0o7777, () => undefined)
    if (mode !== undefined) await fs.chmod(tmp, mode).catch(() => undefined)
    await fs.rename(tmp, final)
  } catch (e) {
    await fs.unlink(tmp).catch(() => undefined)
    throw e
  }
  return total
}

/** A background command: started with `sandbox.commands.start()`, or addressed by its exec id with `sandbox.commands.ref()`. */
export class BackgroundCommand {
  private _pid: number

  constructor(
    private readonly http: Http,
    readonly sandboxId: string,
    readonly execId: string,
    pid: number,
  ) {
    this._pid = pid
  }

  /**
   * The process id; `0` when it is not known — a handle made by `commands.ref(execId)` without
   * a pid, until `kill()` has looked it up.
   */
  get pid(): number { return this._pid }

  private out = ''
  private err = ''
  /**
   * Standard output collected by the last `result()` on this handle; `''` until then.
   * Iterating `connect()` keeps nothing here.
   */
  get stdout(): string { return this.out }
  /** Standard error collected by the last `result()` on this handle; `''` until then. */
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
    return this.waitWithin(timeout + 30)
  }

  /** The `wait` request, with `budget` seconds for the request itself. */
  private async waitWithin(budget: number): Promise<number> {
    const r = await this.http.request<{ exitCode: number }>(this.p('/wait'), { method: 'POST', timeout: budget, long: true })
    return r.exitCode
  }

  /**
   * Follow the command to its end and return its output and exit code. Attaches to the output
   * stream (calling `onStdout` / `onStderr` per chunk; an async callback is awaited), then asks
   * for the exit status. Output produced before this handle attached is only included while the
   * server still holds it.
   *
   * This is the call that collects: it returns the stdout / stderr it saw and leaves exactly
   * that in `stdout` / `stderr` of the handle (a second call replaces it; a call that fails
   * part-way leaves what it had collected). `requestTimeout` is the silence bound of the stream
   * (see `connect`) and also the budget of the `wait` request that follows. The stream is
   * closed before this returns or throws, also when a callback throws.
   */
  async result(opts: OutputHandlers & ConnectOptions = {}): Promise<CommandResult> {
    const events = this.connect({ fromSeq: opts.fromSeq, requestTimeout: opts.requestTimeout })
    // `result()` is the call that collects; `connect()` itself keeps nothing.
    let stdout = ''
    let stderr = ''
    try {
      while (true) {
        let next: IteratorResult<ExecEvent>
        try {
          next = await events.next()
        } catch (e) {
          // No stream to follow (any more); `wait` says whether the command is known at all.
          if (e instanceof NotFoundError && e.status === 404) break
          throw e
        }
        if (next.done) break
        const ev = next.value
        if (ev.kind === 'stdout') {
          stdout += ev.data ?? ''
          await opts.onStdout?.(ev.data ?? '')
        } else if (ev.kind === 'stderr') {
          stderr += ev.data ?? ''
          await opts.onStderr?.(ev.data ?? '')
        }
      }
    } finally {
      // The handle holds what this call collected (also when it ends in an error).
      this.out = stdout
      this.err = stderr
      await events.close() // whatever ended the loop — a failing callback included — the stream is closed
    }
    // With `requestTimeout`, the follow-up `wait` request is bounded by the same number.
    return { stdout, stderr, exitCode: await (opts.requestTimeout !== undefined ? this.waitWithin(opts.requestTimeout) : this.wait()) }
  }

  /**
   * Signal the command. The API kills by pid: a handle made by `commands.ref(execId)` without a
   * pid first reads the sandbox's command list once, keeps the pid it finds on the handle, then
   * kills. A command that is not in the list is a `NotFoundError`, and no kill is sent.
   */
  async kill(signal = 9): Promise<void> {
    const commands = `/sandboxes/${encodeURIComponent(this.sandboxId)}/commands`
    if (!this._pid) {
      const rows = await this.http.request<ProcessInfo[] | undefined>(commands, { retry: true })
      const row = (Array.isArray(rows) ? rows : []).find((r) => r && r.execId === this.execId && r.pid)
      if (!row) throw new NotFoundError({ status: 404, message: `command ${this.execId} is not running in sandbox ${this.sandboxId}` })
      this._pid = row.pid
    }
    await this.http.request(`${commands}/kill`, { method: 'POST', json: { pid: this._pid, signal } })
  }

  /**
   * Attach to the command's output stream (SSE; user guide §8.3 / §15.4). Yields `stdout` /
   * `stderr` events carrying `seq`, a `gap` event when the server had to drop unread output,
   * `error` on a server-side failure, and a final `done` event once the command has exited.
   * Detaching never kills the command. Pass `fromSeq` (the last `seq` you processed) to
   * re-attach without replay; `fromSeq: 0` is a position like any other: from the first event.
   * A stream that does not exist (an unknown exec id, a killed sandbox) throws `NotFoundError`
   * when it is opened — on the first iteration; a command the server already reaped may instead
   * answer an `error` event followed by `done`.
   *
   * `requestTimeout` is a silence bound (seconds): the longest the stream may go without
   * receiving a byte, the wait for the response included — not the life of the stream. Past it
   * the iteration throws `SbBoxConnectionError` and the stream is closed. Not given: no bound.
   *
   * Leaving the iteration (the end, `break`, a throw, `return()`, `close()`) closes the stream
   * and its connection at once.
   */
  connect(opts: ConnectOptions = {}): SbBoxStream<ExecEvent> {
    return makeStream((signal) => this.follow(opts, signal))
  }

  private async *follow(opts: ConnectOptions, signal: AbortSignal): AsyncGenerator<ExecEvent> {
    const res = await this.http.raw(this.p('/connect'), {
      headers: { Accept: 'text/event-stream' }, timeout: 3600, bodyDeadline: false, long: true, signal,
      idleTimeout: opts.requestTimeout,
      query: opts.fromSeq !== undefined ? { from_seq: opts.fromSeq } : undefined,
    })
    // Each chunk goes to the consumer and nowhere else: a long-running command costs no
    // memory beyond the chunk in hand.
    yield* execEvents(res)
  }
}

export class Commands {
  constructor(private readonly http: Http, private readonly sandboxId: string) {}
  private p(suffix: string) { return `/sandboxes/${encodeURIComponent(this.sandboxId)}/commands${suffix}` }

  /** Start a command in the background. `requestTimeout` is how long the start request may take (default 120 s). */
  async start(command: string | string[], opts: StartCommandOptions = {}): Promise<BackgroundCommand> {
    const r = await this.http.request<{ execId: string; pid: number }>(this.p('/start'), {
      method: 'POST', json: execBody(command, opts, false), timeout: opts.requestTimeout ?? BOOT_TIMEOUT,
      extraBody: opts.extraBody, extraQuery: opts.extraQuery,
    })
    return new BackgroundCommand(this.http, this.sandboxId, r.execId, r.pid)
  }

  /**
   * A handle for a command that is already running, from its exec id. No request is made and
   * nothing is checked: a wrong id shows as `NotFoundError` on first use. `input`, `close`,
   * `wait`, `connect` and `result` need the exec id only; `kill` needs the pid — pass it when
   * you have it, else `kill` looks it up. `stdout` / `stderr` start empty.
   */
  ref(execId: string, pid?: number): BackgroundCommand {
    return new BackgroundCommand(this.http, this.sandboxId, needId('execId', execId), pid || 0)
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

  private async open(path: string, opts: ReadStreamOptions, signal?: AbortSignal): Promise<ReadableStream<Uint8Array> | null> {
    const res = await this.http.raw(this.p('/stream'), {
      query: { path, user: opts.user }, timeout: opts.timeout ?? 600, retry: true, long: true, signal,
    })
    return res.body
  }

  /**
   * The file's bytes in chunks, as they arrive, without holding the whole file in memory:
   * `for await (const chunk of sandbox.files.readStream(path))`. The request is made on the
   * first iteration; leaving the loop (`break`, a throw, `return()`, `close()`) closes the
   * connection at once.
   */
  readStream(path: string, opts: ReadStreamOptions = {}): SbBoxStream<Uint8Array> {
    return makeStream((signal) => this.chunks(path, opts, signal))
  }

  private async *chunks(path: string, opts: ReadStreamOptions, signal: AbortSignal): AsyncGenerator<Uint8Array> {
    yield* bodyChunks(await this.open(path, opts, signal))
  }

  /**
   * Stream `path` into `dest` — a local file path (Node), a Node `Writable` or a web
   * `WritableStream` — and return the byte count. With a path, the bytes go to a temporary file
   * beside it (`<dest>.<random>.part`) that replaces the destination once the whole file has
   * arrived; on any failure the temporary file is removed, so no empty or partial file is left
   * and a file that was already there keeps its content. A stream you pass in is written as the
   * bytes arrive, is left open, and is yours to discard on failure.
   */
  async download(path: string, dest: string | WritableLike | WritableStream<Uint8Array>, opts: ReadStreamOptions = {}): Promise<number> {
    const body = await this.open(path, opts)
    let total = 0
    if (typeof dest === 'string') return downloadToPath(dest, body)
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

/** An interactive terminal: opened with `sandbox.pty.open()`, or addressed by its exec id with `sandbox.pty.ref()`. */
export class PtySession {
  constructor(
    private readonly http: Http,
    readonly sandboxId: string,
    readonly execId: string,
    /** The process id; `0` when it is not known (a handle made by `pty.ref(execId)` without a pid). */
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

  /**
   * Stream terminal output (SSE). Ends with a `exit` event. `requestTimeout` is a silence bound
   * (seconds): the longest the stream may go without receiving a byte, the wait for the response
   * included; past it the iteration throws `SbBoxConnectionError` and the stream is closed. Not
   * given: no bound. Leaving the iteration (`break`, a throw, `return()`, `close()`) closes the
   * stream and its connection at once.
   */
  connect(opts: PtyConnectOptions = {}): SbBoxStream<PtyEvent> {
    return makeStream((signal) => this.follow(opts, signal))
  }

  private async *follow(opts: PtyConnectOptions, signal: AbortSignal): AsyncGenerator<PtyEvent> {
    const res = await this.http.raw(this.p('/connect'), {
      headers: { Accept: 'text/event-stream' }, timeout: 3600, bodyDeadline: false, long: true, signal, idleTimeout: opts.requestTimeout,
    })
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

/**
 * Callbacks of `pty.connectWs`. A handler that throws closes the socket; the failure is then
 * passed to `onError` (as `handler failed: …`) when there is one.
 */
export interface PtyWsHandlers {
  onData?: (data: string, seq?: number) => void
  onExit?: (exitCode: number) => void
  onError?: (error: string) => void
}

/** A terminal over the WebSocket transport (`GET /sandboxes/{id}/ws/pty`). */
export class PtyWebSocket {
  private closed = false

  constructor(private readonly ws: WsLike) {}

  input(data: string): void { this.ws.send(JSON.stringify({ type: 'stdin', data })) }
  resize(rows: number, cols: number): void { this.ws.send(JSON.stringify({ type: 'resize', rows, cols })) }
  kill(): void { this.ws.send(JSON.stringify({ type: 'kill' })) }
  /** Close the socket. Closing twice is harmless. */
  close(): void {
    if (this.closed) return
    this.closed = true
    this.ws.close()
  }
}

interface WsLike {
  send(data: string): void
  close(): void
  addEventListener(type: string, listener: (ev: { data?: unknown; message?: string }) => void): void
}

export class Pty {
  constructor(private readonly http: Http, private readonly sandboxId: string) {}

  /** Open a terminal. `requestTimeout` is how long the open request may take (default 120 s). */
  async open(opts: PtyOpenOptions = {}): Promise<PtySession> {
    const json: Record<string, unknown> = {
      command: opts.command ?? ['/bin/bash'],
      rows: opts.rows ?? 24,
      cols: opts.cols ?? 80,
    }
    if (opts.cwd) json.cwd = opts.cwd
    const env = ensureStringMap('envVars', opts.envVars)
    if (env) json.envVars = env
    const r = await this.http.request<{ execId: string; pid: number }>(
      `/sandboxes/${encodeURIComponent(this.sandboxId)}/pty`,
      { method: 'POST', json, timeout: opts.requestTimeout ?? BOOT_TIMEOUT, extraBody: opts.extraBody, extraQuery: opts.extraQuery },
    )
    return new PtySession(this.http, this.sandboxId, r.execId, r.pid)
  }

  /**
   * A handle for a terminal that is already open, from its exec id. No request is made and
   * nothing is checked: a wrong id shows as `NotFoundError` on first use. `input`, `resize`,
   * `kill` and `connect` need the exec id only.
   */
  ref(execId: string, pid?: number): PtySession {
    return new PtySession(this.http, this.sandboxId, needId('execId', execId), pid || 0)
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

    try {
      await new Promise<void>((resolve, reject) => {
        ws.addEventListener('open', () => resolve())
        ws.addEventListener('error', (ev) => reject(new SbBoxError({ status: 0, message: `pty websocket error: ${ev.message ?? 'connection failed'}`, secrets: [apiKey] })))
      })
    } catch (e) {
      try { ws.close() } catch { /* never opened */ }
      throw e
    }
    const session = new PtyWebSocket(ws)
    const start: Record<string, unknown> = {}
    if (opts.command) start.command = opts.command
    if (opts.cwd) start.cwd = opts.cwd
    if (opts.rows) start.rows = opts.rows
    if (opts.cols) start.cols = opts.cols
    if (opts.envVars) start.envVars = ensureStringMap('envVars', opts.envVars)
    try {
      ws.send(JSON.stringify(start))
    } catch (e) {
      session.close()
      throw e
    }
    ws.addEventListener('message', (ev) => {
      let frame: Record<string, unknown>
      try { frame = JSON.parse(String(ev.data)) } catch { return }
      try {
        if (frame.type === 'stdout') handlers.onData?.(String(frame.data ?? ''), typeof frame.seq === 'number' ? frame.seq : undefined)
        else if (frame.type === 'exit') handlers.onExit?.(Number(frame.exitCode ?? 0))
        else if (frame.type === 'error') handlers.onError?.(String(frame.error ?? ''))
      } catch (e) {
        // A handler that throws ends the terminal's stream: the socket is closed first. The
        // failure is then reported to `onError`; without one (or when `onError` itself threw)
        // it goes where it went before, to the runtime's handling of a throwing listener.
        session.close()
        if (!handlers.onError || frame.type === 'error') throw e
        handlers.onError(redact(`handler failed: ${e instanceof Error ? e.message : String(e)}`))
      }
    })
    return session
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
    if (!tpl) throw new SbBoxError({ status: 0, message: `sandbox ${this.id} has no portUrl (a handle made by ref() has no record until refresh())` })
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

  /**
   * Freeze. The server may answer 202 (still freezing); with `wait` (default) we poll until `frozen`.
   * An "already frozen" answer is not the record: the record is then read with one
   * `GET /sandboxes/{id}`. A 202 without `wait` only sets the state it was told (no GET).
   * `timeout` / `interval` bound that wait; `requestTimeout` is how long the freeze request itself may take (default 120 s).
   */
  async freeze(opts: FreezeOptions = {}): Promise<this> {
    const r = await this.http.request<SandboxInfo & { status?: string }>(this.p('/freeze'), {
      method: 'POST', retry: true, timeout: opts.requestTimeout ?? BOOT_TIMEOUT, extraBody: opts.extraBody, extraQuery: opts.extraQuery,
    })
    if (r.id) this.update(r)
    // "Already frozen": the answer is not the record, so the record is read once.
    else if (r.state === 'frozen') return this.refresh()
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

  /**
   * `timeout` is the sandbox's new lifetime in seconds (sent as given, fractions included);
   * `requestTimeout` is how long this call may take (default 120 s).
   */
  async resume(opts: ResumeOptions = {}): Promise<this> {
    const json: Record<string, unknown> = {}
    if (opts.timeout !== undefined) json.timeout = lifetime('timeout', opts.timeout)
    return this.update(await this.http.request<SandboxInfo>(this.p('/resume'), {
      method: 'POST', json, retry: true, timeout: opts.requestTimeout ?? BOOT_TIMEOUT, extraBody: opts.extraBody, extraQuery: opts.extraQuery,
    }))
  }

  async rollback(opts: RollbackOptions = {}): Promise<this> {
    if (opts.version !== undefined && !(Number.isInteger(opts.version) && opts.version >= 0)) {
      throw new TypeError('version must be 0 (the newest save point) or the number of an earlier one')
    }
    const json: Record<string, unknown> = { version: opts.version ?? 0 }
    if (opts.timeout !== undefined) json.timeout = lifetime('timeout', opts.timeout)
    return this.update(await this.http.request<SandboxInfo>(this.p('/rollback'), {
      method: 'POST', json, timeout: opts.requestTimeout ?? BOOT_TIMEOUT, extraBody: opts.extraBody, extraQuery: opts.extraQuery,
    }))
  }

  /** Until when a `503` + `Retry-After` is waited out; `undefined` (the 503 is thrown at once) with `waitOnBusy: false`. */
  private busyUntil(opts: { timeout?: number; waitOnBusy?: boolean }): number | undefined {
    return opts.waitOnBusy === false ? undefined : Date.now() + (opts.timeout ?? 120) * 1000
  }

  /**
   * Clone into a new sandbox owned by the caller. Retries on 503 + Retry-After until `timeout` (s)
   * unless `waitOnBusy: false`; `requestTimeout` bounds each request (default 120 s).
   */
  async clone(opts: CloneOptions = {}): Promise<Sandbox> {
    const json: Record<string, unknown> = { version: opts.version ?? 0 }
    const md = ensureStringMap('metadata', opts.metadata)
    if (md) json.metadata = md
    const info = await this.http.request<SandboxInfo>(this.p('/clone'), {
      method: 'POST', json, timeout: opts.requestTimeout ?? BOOT_TIMEOUT, retryOn503Until: this.busyUntil(opts),
      extraBody: opts.extraBody, extraQuery: opts.extraQuery,
    })
    return new Sandbox(this.http, info)
  }

  /** Set the lifetime deadline in seconds from now (sent as given, fractions included); 0 clears it. */
  async setTimeout(seconds: number, opts: PassThroughOptions = {}): Promise<void> {
    await this.http.request(this.p('/timeout'), {
      method: 'POST', json: { timeout: lifetime('seconds', seconds) }, retry: true, extraBody: opts.extraBody, extraQuery: opts.extraQuery,
    })
  }

  /** Cold-boot from the disk. Retries on 503 + Retry-After until `timeout` (s) unless `waitOnBusy: false`. */
  async reset(opts: ResetOptions = {}): Promise<this> {
    return this.update(await this.http.request<SandboxInfo>(this.p('/reset'), {
      method: 'POST', timeout: opts.requestTimeout ?? BOOT_TIMEOUT, retryOn503Until: this.busyUntil(opts),
      extraBody: opts.extraBody, extraQuery: opts.extraQuery,
    }))
  }

  /**
   * Grow the disk to `diskSizeGB` GB (grow only; online on a running sandbox). `apply: 'later'`
   * only records the size; it takes effect on the next resume or reset. The returned
   * `ResourceUpdate` says how far it got (`applied` / `pending`).
   */
  async growDisk(diskSizeGB: number, opts: GrowDiskOptions = {}): Promise<ResourceUpdate> {
    if (opts.apply !== undefined && opts.apply !== 'now' && opts.apply !== 'later') throw new TypeError("apply must be 'now' or 'later'")
    if (!(Number.isInteger(diskSizeGB) && diskSizeGB > 0)) throw new TypeError('diskSizeGB must be a positive whole number of GB')
    const json: Record<string, unknown> = { diskSizeGB }
    if (opts.apply) json.apply = opts.apply
    const raw = (await this.http.request<Record<string, unknown>>(this.p('/resources'), {
      method: 'PATCH', json, timeout: opts.requestTimeout ?? BOOT_TIMEOUT, extraBody: opts.extraBody, extraQuery: opts.extraQuery,
    })) ?? {}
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
   * in nothing and nothing was restarted. Retries on 503 + Retry-After until `timeout` (s)
   * unless `waitOnBusy: false`.
   */
  async migrate(opts: MigrateOptions): Promise<Migration> {
    if (!opts || Boolean(opts.templateId) === Boolean(opts.template)) throw new TypeError('migrate: pass templateId or template (a name), exactly one')
    const json = opts.templateId ? { templateId: opts.templateId } : { templateName: opts.template }
    const raw = (await this.http.request<Record<string, unknown>>(this.p('/migrate'), {
      method: 'POST', json, timeout: opts.requestTimeout ?? BOOT_TIMEOUT, retryOn503Until: this.busyUntil(opts),
      extraBody: opts.extraBody, extraQuery: opts.extraQuery,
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

  /** The metric points — an array that also carries `raw`, the answer as received (`hasMore` is always `false`). */
  async metrics(opts: { start?: number; end?: number } = {}): Promise<ListResult<MetricPoint>> {
    const data = await this.http.request<MetricPoint[]>(this.p('/metrics'), { query: { start: opts.start, end: opts.end }, retry: true })
    return listResult<MetricPoint>(data, false, data)
  }

  async grant(userId: string, opts: GrantOptions = {}): Promise<Grant> {
    const json: Record<string, unknown> = { perm: opts.perm ?? 'read' }
    if (opts.expiresAt) json.expires_at = opts.expiresAt
    if (opts.reason) json.reason = opts.reason
    return this.http.request<Grant>(this.p(`/grants/${encodeURIComponent(userId)}`), {
      method: 'PUT', json, extraBody: opts.extraBody, extraQuery: opts.extraQuery,
    })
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
          throw streamFailure(ev, this.http.secrets())
        }
      }
      throw new ResultUnknownError("the command's output stream ended without an exit status")
    }
    const body = execBody(command, opts, true, 600)
    return this.http.request<CommandResult>(this.p('/exec'), {
      method: 'POST', json: body, timeout: opts.requestTimeout ?? (body.timeout as number) + EXEC_MARGIN, long: true, sent: true,
      extraBody: opts.extraBody, extraQuery: opts.extraQuery,
    })
  }

  /**
   * Run a command and stream its output as it is produced. Never retried; a connection lost
   * after the request was sent throws `ResultUnknownError`. Leaving the iteration (`break`, a
   * throw, `return()`, `close()`) closes the stream and its connection at once; the command
   * itself is not killed by that.
   */
  execStream(command: string | string[], opts: ExecOptions = {}): SbBoxStream<ExecEvent> {
    return makeStream((signal) => this.streamExec(command, opts, signal))
  }

  private async *streamExec(command: string | string[], opts: ExecOptions, signal: AbortSignal): AsyncGenerator<ExecEvent> {
    const body = execBody(command, opts, true, 600)
    const res = await this.http.raw(this.p('/sse/exec'), {
      method: 'POST', json: body, headers: { Accept: 'text/event-stream' },
      timeout: opts.requestTimeout ?? (body.timeout as number) + EXEC_MARGIN,
      long: true, sent: true, signal, extraBody: opts.extraBody, extraQuery: opts.extraQuery,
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
    return this.http.request<CodeResult>(this.p('/run-code'), {
      method: 'POST', json, timeout: opts.requestTimeout ?? timeout + EXEC_MARGIN, long: true, sent: true,
      extraBody: opts.extraBody, extraQuery: opts.extraQuery,
    })
  }
}

import { createReadStream, mkdtempSync, readFileSync, rmSync, statSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { Readable, Writable } from 'node:stream'
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest'
import {
  IncompleteWriteError, PoolTimeoutError, ResultUnknownError,
  AuthenticationError, ClientDisconnectedError, CommandTimeoutError, ConflictError, DiskLostError, ForbiddenError,
  InsufficientCreditsError, InterpreterStartFailedError, InterpreterUnavailableError, LimitError, MemoryExpiredError,
  NotFoundError, PlanRequiredError, RegionRetiredError, SbBox, SbBoxConnectionError, SbBoxError, ServerError,
  TemplateBuildError, ValidationError, WaitTimeoutError, errorFromResponse, parseSse, redact,
} from '../src/index.js'
import { Http, SDK_VERSION } from '../src/http.js'
import { KEY, startMock } from './mock-server.js'

let mock: Awaited<ReturnType<typeof startMock>>
let sb: SbBox

beforeAll(async () => {
  mock = await startMock()
  sb = new SbBox({ apiKey: KEY, baseUrl: mock.url })
})
afterAll(() => mock.close())
beforeEach(() => {
  mock.state.requests.length = 0
  mock.state.freezeMode = '200'
  mock.state.freezePolls = 0
  mock.state.cloneRetries = 0
  mock.state.flakyGets = 0
  for (const h of mock.state.hangs) h.destroy()
  mock.state.hangs.length = 0
  mock.state.buildPolls = 2
  mock.state.buildOutcome = 'ready'
  mock.state.files.clear()
  mock.state.killed.clear()
  mock.state.migrateRetries = 0
  mock.state.writtenOverride = null
})

const last = () => mock.state.requests.at(-1)!

describe('client construction', () => {
  it('requires a key and names the env vars', () => {
    const vars = ['SBBOX_API_KEY', 'GSK_API_KEY', 'SBBOX_BASE_URL'] as const
    const saved = Object.fromEntries(vars.map((v) => [v, process.env[v]]))
    for (const v of vars) delete process.env[v]
    try {
      expect(() => new SbBox()).toThrow(/SBBOX_API_KEY.*GSK_API_KEY/)
      process.env.GSK_API_KEY = KEY
      expect(new SbBox().baseUrl).toBe('https://www.genspark.ai/api/sb-box/v1')
      process.env.SBBOX_BASE_URL = 'https://example.test/api/sb-box/v1/'
      expect(new SbBox().baseUrl).toBe('https://example.test/api/sb-box/v1')
    } finally {
      for (const v of vars) {
        if (saved[v] === undefined) delete process.env[v]
        else process.env[v] = saved[v]
      }
    }
  })

  it('sends X-Api-Key and User-Agent', async () => {
    await sb.regions()
    expect(last().headers['x-api-key']).toBe(KEY)
    expect(last().headers['user-agent']).toMatch(new RegExp('^sbbox-typescript-sdk/' + SDK_VERSION.replace(/\./g, '\\.')))
  })

  it('rejects a bad key with AuthenticationError', async () => {
    const bad = new SbBox({ apiKey: 'gsk-wrong', baseUrl: mock.url })
    await expect(bad.regions()).rejects.toBeInstanceOf(AuthenticationError)
  })
})

describe('account', () => {
  it('regions / limits / usage', async () => {
    expect((await sb.regions()).default).toBe('westus2')
    const l = await sb.limits()
    expect(l.limits.maxConcurrentSandboxes).toBe(20)
    const u = await sb.usage(7)
    expect(u.days).toBe(7)
    expect(last().query.get('days')).toBe('7')
  })
})

describe('sandbox lifecycle', () => {
  it('create defaults to templateName base and exposes the record', async () => {
    const s = await sb.sandboxes.create()
    expect(last().json).toEqual({ templateName: 'base' })
    expect(s.id).toBe('sbx-1')
    expect(s.state).toBe('running')
    expect(s.portUrl(8080)).toBe('https://8080-sbx-1.sandbox.example.test')
    expect(s.trafficAccessToken).toBe('tok')
    expect(s.versions[0].version).toBe(1)
  })

  it('create forwards options and validates metadata values', async () => {
    await sb.sandboxes.create({ templateId: 'tpl-x', timeout: 300, onTimeout: 'kill', metadata: { a: 'b' }, envVars: { X: '1' }, network: { allowInternetAccess: false } })
    expect(last().json).toEqual({ templateId: 'tpl-x', timeout: 300, lifecycle: { onTimeout: 'kill' }, metadata: { a: 'b' }, envVars: { X: '1' }, network: { allowInternetAccess: false } })
    await expect(sb.sandboxes.create({ metadata: { n: 1 as unknown as string } })).rejects.toThrow(/metadata\.n must be a string/)
  })

  it('list / shared / get / kill → 404 afterwards', async () => {
    const rows = await sb.sandboxes.list(['running', 'frozen'])
    expect(last().query.get('state')).toBe('running,frozen')
    expect(rows).toHaveLength(2)
    await sb.sandboxes.list()
    expect(last().query.has('state')).toBe(false)
    expect((await sb.sandboxes.shared())[0].id).toBe('sbx-shared')
    const s = await sb.sandboxes.get('sbx-9')
    expect(s.id).toBe('sbx-9')
    await s.kill()
    await expect(s.refresh()).rejects.toBeInstanceOf(NotFoundError)
    await expect(sb.sandboxes.get('sbx-missing')).rejects.toBeInstanceOf(NotFoundError)
  })

  it('freeze 200 returns the frozen record', async () => {
    const s = await sb.sandboxes.get('sbx-1')
    await s.freeze()
    expect(s.state).toBe('frozen')
    expect(mock.state.requests.filter((r) => r.method === 'POST')).toHaveLength(1)
  })

  it('freeze 202 polls until frozen', async () => {
    mock.state.freezeMode = '202'
    mock.state.freezePolls = 2
    const s = await sb.sandboxes.get('sbx-1')
    await s.freeze({ interval: 0.01 })
    expect(s.state).toBe('frozen')
    expect(mock.state.requests.filter((r) => r.method === 'GET' && r.path.endsWith('/sbx-1')).length).toBeGreaterThanOrEqual(3)
  })

  it('freeze 202 without wait returns freezing; wait timeout throws', async () => {
    mock.state.freezeMode = '202'
    const s = await sb.sandboxes.get('sbx-1')
    await s.freeze({ wait: false })
    expect(s.state).toBe('freezing')
    mock.state.freezePolls = 1000
    await expect(s.waitForState('frozen', { timeout: 0.05, interval: 0.02 })).rejects.toBeInstanceOf(WaitTimeoutError)
  })

  it('already-frozen shape is handled', async () => {
    mock.state.freezeMode = 'already'
    const s = await sb.sandboxes.get('sbx-1')
    mock.state.requests.length = 0
    await s.freeze()
    expect(s.state).toBe('frozen')
    expect(mock.state.requests.map((r) => r.method)).toEqual(['POST', 'GET']) // 0.3: the record is read once
  })

  it('resume / rollback / setTimeout / reset / metrics', async () => {
    const s = await sb.sandboxes.get('sbx-1')
    await s.resume({ timeout: 120 })
    expect(last().json).toEqual({ timeout: 120 })
    await s.rollback({ version: 1 })
    expect(last().json).toEqual({ version: 1 })
    expect(s.metadata.rolledBackTo).toBe('1')
    await s.setTimeout(0)
    expect(last().json).toEqual({ timeout: 0 })
    await s.reset()
    expect(last().path.endsWith('/reset')).toBe(true)
    const m = await s.metrics({ start: 1, end: 2 })
    expect(m[0].cpuUsedPct).toBe(2.5)
    expect(last().query.get('end')).toBe('2')
  })

  it('clone retries 503 with Retry-After', async () => {
    mock.state.cloneRetries = 2
    const s = await sb.sandboxes.get('sbx-1')
    const c = await s.clone({ metadata: { from: 'sbx-1' } })
    expect(c.id).toBe('sbx-clone')
    expect(c.metadata.from).toBe('sbx-1')
    expect(mock.state.requests.filter((r) => r.path.endsWith('/clone'))).toHaveLength(3)
  })

  it('grants on sandboxes', async () => {
    const s = await sb.sandboxes.get('sbx-1')
    const g = await s.grant('u2', { perm: 'write', expiresAt: '2027-01-01T00:00:00Z' })
    expect(g.permission).toBe('write')
    expect(last().json).toEqual({ perm: 'write', expires_at: '2027-01-01T00:00:00Z' })
    expect((await s.grants())[0].permission).toBe('write')
    await s.revoke('u2')
    expect(last().method).toBe('DELETE')
  })

  it('id-based shortcuts on sandboxes resource', async () => {
    const s = await sb.sandboxes.freeze('sbx-5')
    expect(s.state).toBe('frozen')
    await sb.sandboxes.kill('sbx-5')
    expect(mock.state.killed.has('sbx-5')).toBe(true)
  })
})

describe('commands', () => {
  it('exec: string → sh -c, non-zero exit is data, 408 throws', async () => {
    const s = await sb.sandboxes.get('sbx-1')
    const r = await s.exec('echo hi', { cwd: '/tmp', envVars: { A: 'b' }, user: 'user', timeout: 10 })
    expect(last().json).toEqual({ command: ['/bin/sh', '-c', 'echo hi'], cwd: '/tmp', envVars: { A: 'b' }, user: 'user', timeout: 10 })
    expect(r.exitCode).toBe(0)
    const f = await s.exec(['fail'])
    expect(f.exitCode).toBe(3)
    expect(f.stderr).toBe('boom\n')
    const err = await s.exec(['sleep', '999']).catch((e) => e)
    expect(err).toBeInstanceOf(CommandTimeoutError)
    expect(err.killed).toBe(true)
    await expect(s.exec('x', { timeout: 601 })).rejects.toThrow(RangeError)
  })

  it('execStream yields parsed SSE events', async () => {
    const s = await sb.sandboxes.get('sbx-1')
    const events = []
    for await (const e of s.execStream(['echo'])) events.push(e)
    expect(events).toEqual([
      { kind: 'stdout', data: 'hello\n', execId: 'e1', seq: 1 },
      { kind: 'stderr', data: 'warn\n', execId: 'e1', seq: 2 },
      { kind: 'stdout', data: 'multi\nline', execId: 'e1', seq: 3 },
      { kind: 'exit', exitCode: 2, execId: 'e1' },
    ])
    const errs = []
    for await (const e of s.execStream(['sleep'])) errs.push(e)
    expect(errs.at(-1)).toMatchObject({ kind: 'error', data: 'timed out', stage: 'timeout' })
  })

  it('runCode results and error', async () => {
    const s = await sb.sandboxes.get('sbx-1')
    const ok = await s.runCode('1+1', { contextId: 'ctx', images: 'omit' })
    expect(last().json).toEqual({ code: '1+1', language: 'python', timeout: 60, contextId: 'ctx', images: 'omit' })
    expect(ok.results[0].text).toBe('2')
    expect(ok.error).toBeNull()
    const bad = await s.runCode('raise ValueError("x")')
    expect(bad.error?.name).toBe('ValueError')
    await expect(s.runCode('x', { timeout: 541 })).rejects.toThrow(RangeError)
  })

  it('background commands', async () => {
    const s = await sb.sandboxes.get('sbx-1')
    const bg = await s.commands.start(['cat'])
    expect(last().json).toEqual({ command: ['cat'] })
    expect(bg.pid).toBe(4242)
    expect(await bg.input('abc')).toBe(3)
    const out = []
    for await (const e of bg.connect()) out.push(e)
    expect(out).toEqual([
      { kind: 'stdout', data: 'bg\n', seq: 1 }, { kind: 'stderr', data: 'warn', seq: 2 },
      { kind: 'gap', data: 'output gap — ring evicted unread bytes' }, { kind: 'done', data: 'disconnected' },
    ])
    expect(mock.state.connectFromSeq).toBeNull()
    for await (const _e of bg.connect({ fromSeq: 2 })) { /* drain */ }
    expect(mock.state.connectFromSeq).toBe('2')
    await bg.close()
    expect(await bg.wait()).toBe(7)
    await bg.kill()
    expect(last().json).toEqual({ pid: 4242, signal: 9 })
    expect((await s.commands.list())[0].execId).toBe('bg-1')
    await s.commands.sendStdin(4242, 'x')
    expect(last().json).toEqual({ pid: 4242, data: 'x' })
  })

  it('connect on a command stream that does not exist is NotFoundError (0.3)', async () => {
    const s = await sb.sandboxes.get('sbx-1')
    const bg = await s.commands.start(['x'])
    const gone = Object.create(Object.getPrototypeOf(bg), Object.getOwnPropertyDescriptors(bg))
    Object.defineProperty(gone, 'execId', { value: 'bg-gone' })
    const out: unknown[] = []
    const e = await (async () => { for await (const ev of gone.connect()) out.push(ev) })().catch((x: unknown) => x)
    expect(e).toBeInstanceOf(NotFoundError)
    expect(out).toEqual([])
  })
})

describe('files', () => {
  it('bytes round-trip, text helpers, list, missing file', async () => {
    const s = await sb.sandboxes.get('sbx-1')
    const bytes = new Uint8Array([0, 255, 10, 13, 200])
    expect(await s.files.write('/tmp/bin', bytes, { user: 'root' })).toBe(5)
    expect(last().headers['content-type']).toBe('application/octet-stream')
    expect(last().query.get('user')).toBe('root')
    expect(Array.from(await s.files.read('/tmp/bin'))).toEqual(Array.from(bytes))
    await s.files.write('/tmp/t.txt', 'héllo')
    expect(await s.files.readText('/tmp/t.txt')).toBe('héllo')
    const ls = await s.files.list('/tmp')
    expect(ls.map((e) => e.name).sort()).toEqual(['bin', 't.txt'])
    await expect(s.files.read('/nope')).rejects.toBeInstanceOf(NotFoundError)
  })
})

describe('pty', () => {
  it('open / input raw / resize / connect / kill', async () => {
    const s = await sb.sandboxes.get('sbx-1')
    const p = await s.pty.open({ rows: 40, cols: 120 })
    expect(last().json).toEqual({ command: ['/bin/bash'], rows: 40, cols: 120 })
    await p.input('ls\n')
    expect(last().body.toString()).toBe('ls\n')
    expect(last().headers['content-type']).toBe('application/octet-stream')
    await p.resize(50, 100)
    const ev = []
    for await (const e of p.connect()) ev.push(e)
    expect(ev).toEqual([{ kind: 'data', data: '$ ' }, { kind: 'exit', exitCode: 0, reason: 'eof' }])
    await p.kill()
  })
})

describe('templates', () => {
  it('build requires image or dockerfile and waitReady polls to ready', async () => {
    await expect(sb.templates.build({ name: 'x' })).rejects.toThrow(TypeError)
    const b = await sb.templates.build({ name: 'n', image: 'ubuntu:24.04', cpuCount: 2 })
    expect(last().json).toEqual({ name: 'n', image: 'ubuntu:24.04', cpuCount: 2 })
    expect(b.templateId).toBe('tpl-new')
    const t = await sb.templates.waitReady(b.templateId, { interval: 0.01 })
    expect(t.status).toBe('ready')
  })

  it('waitReady throws TemplateBuildError on error, WaitTimeoutError on deadline', async () => {
    mock.state.buildOutcome = 'error'
    const e = await sb.templates.waitReady('tpl-new', { interval: 0.01 }).catch((x) => x)
    expect(e).toBeInstanceOf(TemplateBuildError)
    expect(e.buildError).toBe('docker pull failed')
    mock.state.buildPolls = 1000
    await expect(sb.templates.waitReady('tpl-new', { timeout: 0.03, interval: 0.02 })).rejects.toBeInstanceOf(WaitTimeoutError)
  })

  it('list / shared / get / delete / grants', async () => {
    expect((await sb.templates.list())[0].namespace).toBe('public')
    expect((await sb.templates.shared())[0].id).toBe('tpl-shared')
    expect((await sb.templates.get('tpl-base')).cpuCount).toBe(1)
    await sb.templates.delete('tpl-base')
    const g = await sb.templates.grant('tpl-base', 'u2')
    expect(g.permission).toBe('read')
    expect((await sb.templates.grants('tpl-base'))).toHaveLength(1)
    await sb.templates.revoke('tpl-base', 'u2')
  })
})

describe('errors', () => {
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  const hit = (p: string, retry = false): Promise<any> =>
    (sb as unknown as { http: { request: (p: string, o?: { retry?: boolean }) => Promise<unknown> } }).http.request(p, { retry }).catch((e: unknown) => e)

  it('maps every documented status/code', async () => {
    const plan = await hit('/errors/plan')
    expect(plan).toBeInstanceOf(PlanRequiredError)
    expect(plan).toBeInstanceOf(ForbiddenError)
    expect(plan.plan).toBe('free')
    expect(plan.upgrade).toBe('https://x/plans')
    expect(plan.requestId).toBe('req-1')
    const credits = await hit('/errors/credits')
    expect(credits).toBeInstanceOf(InsufficientCreditsError)
    expect(credits.balance).toBe(-3)
    const limit = await hit('/errors/limit')
    expect(limit).toBeInstanceOf(LimitError)
    expect(limit).toBeInstanceOf(ConflictError)
    expect(limit.limit).toBe(20)
    expect(limit.code).toBe('sb_box_concurrency_limit')
    const retired = await hit('/errors/retired')
    expect(retired).toBeInstanceOf(RegionRetiredError)
    expect(retired).toBeInstanceOf(NotFoundError)
    expect(retired.region).toBe('eastus')
    const mem = await hit('/errors/memory')
    expect(mem).toBeInstanceOf(MemoryExpiredError)
    expect(mem.recovery).toEqual(['reset'])
    const disk = await hit('/errors/disk')
    expect(disk).toBeInstanceOf(DiskLostError)
    expect((disk as DiskLostError).recovery).toEqual(['rollback'])
    expect((disk as DiskLostError).resumable).toBe(false)
    const v = await hit('/errors/422')
    expect(v).toBeInstanceOf(ValidationError)
    expect(v.message).toMatch(/validation failed.*timeout/)
    expect(await hit('/errors/interp')).toBeInstanceOf(InterpreterUnavailableError)
    const i502 = await hit('/errors/interp502')
    expect(i502).toBeInstanceOf(InterpreterStartFailedError)
    expect(i502).toBeInstanceOf(ServerError)
  })

  it('redacts keys in messages', async () => {
    const e = await hit('/errors/leak')
    expect(e.message).toBe('bad key gsk-REDACTED rejected')
    expect(redact(`a ${KEY} b`)).toBe('a gsk-REDACTED b')
  })

  it('status-only mapping for codes the mock does not serve', () => {
    const h = new Headers({ 'retry-after': '3' })
    expect(errorFromResponse(499, { detail: 'x' }, h)).toBeInstanceOf(ClientDisconnectedError)
    expect(errorFromResponse(504, 'gateway', h)).toBeInstanceOf(ServerError)
    expect(errorFromResponse(503, {}, h).retryAfter).toBe(3)
    expect(errorFromResponse(418, {}, new Headers())).toBeInstanceOf(SbBoxError)
  })

  it('retries idempotent reads on 503 but not non-idempotent calls', async () => {
    mock.state.flakyGets = 2
    expect(await hit('/errors/flaky', true)).toEqual({ ok: true })
    mock.state.flakyGets = 5
    const e = await hit('/errors/flaky', true)
    expect(e).toBeInstanceOf(ServerError)
    expect(e.status).toBe(503)
  }, 15000)

  it('retries means retries after the first attempt (3 → four tries)', async () => {
    const three = new SbBox({ apiKey: KEY, baseUrl: mock.url, retries: 3 })
    const two = new SbBox({ apiKey: KEY, baseUrl: mock.url, retries: 2 })
    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    const via = (c: SbBox): Promise<any> =>
      (c as unknown as { http: { request: (p: string, o?: { retry?: boolean }) => Promise<unknown> } }).http.request('/errors/flaky', { retry: true }).catch((e: unknown) => e)
    mock.state.flakyGets = 3
    expect(await via(three)).toEqual({ ok: true })
    mock.state.flakyGets = 3
    const e = await via(two)
    expect(e).toBeInstanceOf(ServerError)
    expect(e.status).toBe(503)
  }, 15000)

  it('a raw stream that never ends is aborted at the deadline', async () => {
    const http = (sb as unknown as { http: Http }).http
    const res = await http.raw('/errors/hang', { headers: { Accept: 'text/event-stream' }, timeout: 0.2 })
    expect(res.status).toBe(200)
    const events: string[] = []
    const err = await (async () => {
      for await (const m of parseSse(res.body!)) events.push(m.event)
    })().catch((x: unknown) => x)
    expect(events).toEqual(['execId'])
    expect(err).toBeInstanceOf(SbBoxConnectionError)
    expect((err as Error).message).toMatch(/stream timed out/)
    mock.state.hangs.forEach((r) => r.end())
    mock.state.hangs.length = 0
  })

  it('bodyDeadline: false leaves an unbounded stream alone past the timeout', async () => {
    const http = (sb as unknown as { http: Http }).http
    const res = await http.raw('/errors/hang', { headers: { Accept: 'text/event-stream' }, timeout: 0.1, bodyDeadline: false })
    const reader = res.body!.getReader()
    await reader.read()
    await new Promise((r) => setTimeout(r, 250))
    const hung = mock.state.hangs.pop()!
    hung.write('event: exit\ndata: {"exitCode":0}\n\n')
    hung.end()
    const rest = await reader.read()
    expect(rest.done).toBe(false)
    expect(new TextDecoder().decode(rest.value)).toContain('exit')
  })

  it('connection errors become SbBoxConnectionError', async () => {
    const dead = new SbBox({ apiKey: KEY, baseUrl: 'http://127.0.0.1:1', retries: 0 })
    await expect(dead.regions()).rejects.toBeInstanceOf(SbBoxConnectionError)
  })

  it('request timeout surfaces as a connection error', async () => {
    const slow = new SbBox({ apiKey: KEY, baseUrl: mock.url, timeout: 0.01, retries: 0, fetch: (u, i) => new Promise((_, rej) => i?.signal?.addEventListener('abort', () => rej(i.signal!.reason))) })
    const e = await slow.regions().catch((x) => x)
    expect(e).toBeInstanceOf(SbBoxConnectionError)
    expect(e.message).toMatch(/timed out/)
  })
})

describe('sse parser', () => {
  it('handles CRLF, comments, multi-line data and a trailing event without blank line', async () => {
    const text = ': ping\r\nevent: stdout\r\nid: 1\r\ndata: a\r\ndata: b\r\n\r\ndata: {"x":1}\nevent: exit'
    const stream = new ReadableStream<Uint8Array>({
      start(c) { c.enqueue(new TextEncoder().encode(text.slice(0, 7))); c.enqueue(new TextEncoder().encode(text.slice(7))); c.close() },
    })
    const out = []
    for await (const m of parseSse(stream)) out.push(m)
    expect(out).toEqual([
      { event: 'stdout', data: 'a\nb', id: '1' },
      { event: 'exit', data: '{"x":1}', id: undefined },
    ])
  })
})

// ---------- 0.2: transport options, streaming files, growDisk / migrate, callback exec, result-unknown ----------

const realFetch: typeof fetch = (u, i) => globalThis.fetch(u, i)
const method = (i?: RequestInit) => i?.method ?? 'GET'
const pathOf = (u: Parameters<typeof fetch>[0]) => new URL(String(u)).pathname.replace(/^.*\/sbx-1/, '')
/** A fetch that never answers until its signal aborts. */
const hang: typeof fetch = (_u, i) => new Promise((_, rej) => i?.signal?.addEventListener('abort', () => rej(i.signal!.reason)))
/** GETs reach the mock; everything else fails with `err()`. */
const failing = (err: () => unknown): typeof fetch => (u, i) => (method(i) === 'GET' ? realFetch(u, i) : Promise.reject(err()))
const connectRefused = () => new TypeError('fetch failed', { cause: Object.assign(new Error('connect ECONNREFUSED 127.0.0.1:1'), { code: 'ECONNREFUSED' }) })
const resetByPeer = () => new TypeError('fetch failed', { cause: Object.assign(new Error('read ECONNRESET'), { code: 'ECONNRESET' }) })

describe('transport options', () => {
  it('defaultHeaders ride every request', async () => {
    const c = new SbBox({ apiKey: KEY, baseUrl: mock.url, defaultHeaders: { 'X-Trace': 't-1', accept: 'text/plain' } })
    await (await c.sandboxes.get('sbx-1')).exec('echo hi')
    expect(mock.state.requests.map((r) => r.headers['x-trace'])).toEqual(['t-1', 't-1'])
    expect(last().headers['x-api-key']).toBe(KEY)
    expect(last().headers.accept).toBe('application/json') // the SDK's own headers win
  })

  it.each(['X-Api-Key', 'user-agent'])('defaultHeaders cannot replace %s', (name) => {
    expect(() => new SbBox({ apiKey: KEY, defaultHeaders: { [name]: 'x' } })).toThrow(/defaultHeaders/)
    expect(() => new SbBox({ apiKey: KEY, defaultHeaders: { [name]: 'x' } })).toThrow(TypeError)
  })

  it('onRequest runs on every request and on every retry, sync or async', async () => {
    let n = 0
    const seen: string[] = []
    const c = new SbBox({
      apiKey: KEY, baseUrl: mock.url,
      onRequest: async (req) => {
        await Promise.resolve()
        seen.push(`${req.method} ${new URL(req.url).pathname.split('/v1')[1]}`)
        req.headers['X-Stamp'] = String(++n)
      },
    })
    const s = await c.sandboxes.get('sbx-1')
    await s.files.list('/tmp')
    expect(mock.state.requests.map((r) => r.headers['x-stamp'])).toEqual(['1', '2'])
    expect(seen).toEqual(['GET /sandboxes/sbx-1', 'GET /sandboxes/sbx-1/files/list'])
    const sync = new SbBox({ apiKey: KEY, baseUrl: mock.url, onRequest: (req) => { req.headers['X-Stamp'] = 's' } })
    await sync.regions()
    expect(last().headers['x-stamp']).toBe('s')
    // one stamp per attempt, each on a fresh copy of the headers
    mock.state.requests.length = 0
    mock.state.flakyGets = 1
    await (c as unknown as { http: Http }).http.request('/errors/flaky', { retry: true })
    expect(mock.state.requests.map((r) => r.headers['x-stamp'])).toEqual(['3', '4'])
  })

  it('an error thrown by onRequest fails the call as it is and frees the slot', async () => {
    let fail = true
    const c = new SbBox({ apiKey: KEY, baseUrl: mock.url, limits: { maxConnections: 1 }, onRequest: () => { if (fail) throw new RangeError('no token') } })
    await expect(c.regions()).rejects.toBeInstanceOf(RangeError)
    expect(mock.state.requests).toHaveLength(0)
    fail = false
    expect((await c.regions()).default).toBe('westus2')
  })

  it('a full budget fails fast with PoolTimeoutError: nothing sent, never retried', async () => {
    let calls = 0
    let go = () => {}
    const gate = new Promise<void>((r) => { go = r })
    const c = new SbBox({
      apiKey: KEY, baseUrl: mock.url, limits: { maxConnections: 1 }, poolTimeout: 0.05,
      fetch: async (u, i) => { calls++; await gate; return realFetch(u, i) },
    })
    const first = c.sandboxes.get('sbx-1') // holds the only short slot
    const e = await c.sandboxes.get('sbx-1').catch((x: unknown) => x) // a GET: retried on other transport errors
    expect(e).toBeInstanceOf(PoolTimeoutError)
    expect(e).toBeInstanceOf(SbBoxConnectionError)
    expect((e as Error).message).toMatch(/no free connection within 0\.05s/)
    expect(calls).toBe(1)
    go()
    expect((await first).id).toBe('sbx-1')
    expect((await c.sandboxes.get('sbx-1')).id).toBe('sbx-1') // the slot came back
  })

  it('your own fetch owns pooling: no budget unless a limit is set', async () => {
    let go = () => {}
    const gate = new Promise<void>((r) => { go = r })
    const c = new SbBox({
      apiKey: KEY, baseUrl: mock.url, poolTimeout: 0.05,
      fetch: async (u, i) => { await gate; return realFetch(u, i) },
    })
    // More calls than either default budget (100 short / 200 long), all held open past poolTimeout.
    const calls = Array.from({ length: 130 }, () => c.sandboxes.get('sbx-1').then((s) => s.id, (e: unknown) => e))
    await new Promise((r) => setTimeout(r, 120))
    go()
    expect((await Promise.all(calls)).filter((r) => r !== 'sbx-1')).toEqual([])
  })

  it('short and long-running calls have separate budgets', async () => {
    const c = new SbBox({
      apiKey: KEY, baseUrl: mock.url, limits: { maxConnections: 1 }, longLimits: { maxConnections: 1 }, poolTimeout: 0.05, retries: 0, timeout: 0.5,
      fetch: (u, i) => (String(u).endsWith('/regions') ? hang(u, i) : realFetch(u, i)),
    })
    const s = await c.sandboxes.get('sbx-1')
    const stuck = c.regions().catch((e: unknown) => e) // takes the short slot
    await expect(c.limits()).rejects.toBeInstanceOf(PoolTimeoutError)
    expect((await s.exec('echo hi')).exitCode).toBe(0) // the long budget is untouched
    expect(await stuck).toBeInstanceOf(SbBoxConnectionError)
    expect((await c.limits()).plan).toBe('plus') // and the short slot came back
  })

  it('a waiting request gets the slot as soon as it is free', async () => {
    let inFlight = 0
    let peak = 0
    const c = new SbBox({
      apiKey: KEY, baseUrl: mock.url, limits: { maxConnections: 2 },
      fetch: async (u, i) => {
        peak = Math.max(peak, ++inFlight)
        await new Promise((r) => setTimeout(r, 10))
        try { return await realFetch(u, i) } finally { inFlight-- }
      },
    })
    const rs = await Promise.all(Array.from({ length: 7 }, () => c.regions()))
    expect(rs).toHaveLength(7)
    expect(peak).toBe(2)
  })

  it('a stream holds its slot until it ends or is cancelled', async () => {
    const c = new SbBox({ apiKey: KEY, baseUrl: mock.url, longLimits: { maxConnections: 1 }, poolTimeout: 0.05 })
    const s = await c.sandboxes.get('sbx-1')
    mock.state.files.set('/big', Buffer.alloc(4 * 1024 * 1024, 1))
    const it1 = s.files.readStream('/big')
    expect((await it1.next()).done).toBe(false) // stream open, not finished
    await expect(s.exec('echo hi')).rejects.toBeInstanceOf(PoolTimeoutError)
    await it1.return(undefined) // cancelled: the slot is back
    expect((await s.exec('echo hi')).exitCode).toBe(0)
    for await (const _e of s.execStream(['echo'])) { /* read to the end */ }
    for await (const _e of s.execStream(['echo'])) break // left early
    expect((await s.exec('echo hi')).exitCode).toBe(0)
  })

  it('limits and poolTimeout are validated', () => {
    expect(() => new SbBox({ apiKey: KEY, limits: { maxConnections: 0 } })).toThrow(TypeError)
    expect(() => new SbBox({ apiKey: KEY, longLimits: { maxConnections: Number.NaN } })).toThrow(/longLimits/)
    expect(() => new SbBox({ apiKey: KEY, poolTimeout: -1 })).toThrow(/poolTimeout/)
    expect(() => new SbBox({ apiKey: KEY, limits: { maxConnections: Infinity }, poolTimeout: null })).not.toThrow()
  })

  it('long-running calls use longFetch', async () => {
    const short = new Set<string>()
    const long = new Set<string>()
    const c = new SbBox({
      apiKey: KEY, baseUrl: mock.url,
      fetch: (u, i) => { short.add(pathOf(u)); return realFetch(u, i) },
      longFetch: (u, i) => { long.add(pathOf(u)); return realFetch(u, i) },
    })
    const s = await c.sandboxes.get('sbx-1')
    await s.exec('echo hi')
    for await (const _e of s.execStream('echo hi')) { /* drain */ }
    await s.exec('echo hi', { onStdout: () => undefined })
    await s.files.write('/tmp/a', 'x')
    await s.files.read('/tmp/a')
    for await (const _c of s.files.readStream('/tmp/a')) { /* drain */ }
    await s.runCode('1+1')
    const bg = await s.commands.start('sleep 1')
    await bg.wait()
    for await (const _e of bg.connect()) { /* drain */ }
    const p = await s.pty.open()
    for await (const _e of p.connect()) { /* drain */ }
    await s.setTimeout(60)
    await s.files.list('/tmp')
    expect([...long].sort()).toEqual(['/commands/bg-1/connect', '/commands/bg-1/wait', '/exec', '/files/stream', '/pty/pty-1/connect', '/run-code', '/sse/exec'])
    expect([...short].sort()).toEqual(['', '/commands/start', '/files/list', '/pty', '/timeout'])
  })

  it.each(['create', 'resume', 'rollback', 'clone', 'reset', 'migrate'] as const)('%s takes a requestTimeout (default 120 s)', async (call) => {
    const s = await sb.sandboxes.get('sbx-1')
    const run = (requestTimeout?: number) => {
      if (call === 'create') return sb.sandboxes.create({ requestTimeout })
      if (call === 'migrate') return s.migrate({ templateId: 'tpl-new', requestTimeout })
      return s[call]({ requestTimeout })
    }
    const spy = vi.spyOn(globalThis, 'setTimeout')
    try {
      await run(200)
      expect(spy.mock.calls.map((c) => c[1])).toContain(200_000)
      expect(spy.mock.calls.map((c) => c[1])).not.toContain(120_000)
      spy.mockClear()
      await run()
      expect(spy.mock.calls.map((c) => c[1])).toContain(120_000)
    } finally {
      spy.mockRestore()
    }
    const slow = new SbBox({ apiKey: KEY, baseUrl: mock.url, retries: 0, fetch: (u, i) => (method(i) === 'GET' ? realFetch(u, i) : hang(u, i)) })
    const h = await slow.sandboxes.get('sbx-1')
    const e = await (call === 'create' ? slow.sandboxes.create({ requestTimeout: 0.03 })
      : call === 'migrate' ? h.migrate({ template: 'x', requestTimeout: 0.03 })
        : h[call]({ requestTimeout: 0.03 })).catch((x: unknown) => x)
    expect(e).toBeInstanceOf(SbBoxConnectionError)
    expect((e as Error).message).toMatch(/timed out after 0\.03s/)
  })
})

describe('result unknown', () => {
  const handle = async (f: typeof fetch) => new SbBox({ apiKey: KEY, baseUrl: mock.url, retries: 0, fetch: f }).sandboxes.get('sbx-1')

  it.each(['exec', 'runCode', 'execStream', 'exec with callbacks'])('%s: a connection lost after sending is ResultUnknownError', async (call) => {
    for (const err of [resetByPeer, () => new TypeError('terminated')]) {
      const s = await handle(failing(err))
      const e = await (async () => {
        if (call === 'exec') await s.exec('make install')
        else if (call === 'runCode') await s.runCode('x = 1')
        else if (call === 'execStream') for await (const _e of s.execStream('make install')) { /* drain */ }
        else await s.exec('make install', { onStdout: () => undefined })
      })().catch((x: unknown) => x)
      expect(e).toBeInstanceOf(ResultUnknownError)
      expect(e).toBeInstanceOf(SbBoxConnectionError)
      expect((e as { cause?: unknown }).cause).toBeInstanceOf(TypeError)
    }
  })

  it('a connection never made is a plain connection error', async () => {
    const s = await handle(failing(connectRefused))
    for (const run of [() => s.exec('make install'), () => s.runCode('x'), () => s.exec('x', { onStderr: () => undefined })]) {
      const e = await run().catch((x: unknown) => x)
      expect(e).toBeInstanceOf(SbBoxConnectionError)
      expect(e).not.toBeInstanceOf(ResultUnknownError)
    }
  })

  it('other calls keep the plain connection error', async () => {
    const s = await handle(failing(resetByPeer))
    const e = await s.setTimeout(60).catch((x: unknown) => x)
    expect(e).toBeInstanceOf(SbBoxConnectionError)
    expect(e).not.toBeInstanceOf(ResultUnknownError)
  })

  it('a request timeout on exec is result-unknown too', async () => {
    const s = await handle((u, i) => (method(i) === 'GET' ? realFetch(u, i) : hang(u, i)))
    const spy = vi.spyOn(globalThis, 'setTimeout').mockImplementation(((fn: () => void) => { queueMicrotask(fn); return 0 }) as unknown as typeof setTimeout)
    const e = await s.exec('sleep 1', { timeout: 1 }).catch((x: unknown) => x).finally(() => spy.mockRestore())
    expect(e).toBeInstanceOf(ResultUnknownError)
    expect((e as Error).message).toMatch(/timed out after 31s/)
  })

  it('against real sockets: a dropped connection vs. a refused one', async () => {
    const s = await sb.sandboxes.get('sbx-1')
    expect(await s.exec(['drop']).catch((x: unknown) => x)).toBeInstanceOf(ResultUnknownError)
    const seen: string[] = []
    const mid = await s.exec(['drop'], { onStdout: (d) => { seen.push(d) } }).catch((x: unknown) => x) // breaks mid-stream
    expect(mid).toBeInstanceOf(ResultUnknownError)
    expect(seen).toEqual(['partial'])
    const closed = await startMock() // a port nothing listens on any more
    await closed.close()
    const port = new URL(closed.url).port
    const refused = await handle((u, i) => (method(i) === 'GET' ? realFetch(u, i) : realFetch(String(u).replace(/:\d+\//, `:${port}/`), i)))
    const e = await refused.exec('echo hi').catch((x: unknown) => x)
    expect(e).toBeInstanceOf(SbBoxConnectionError)
    expect(e).not.toBeInstanceOf(ResultUnknownError)
  })
})

describe('files: streaming', () => {
  let dir: string
  beforeAll(() => { dir = mkdtempSync(join(tmpdir(), 'sbbox-sdk-')) })
  afterAll(() => rmSync(dir, { recursive: true, force: true }))

  it('write streams a Node Readable with its length', async () => {
    const src = join(dir, 'big.bin')
    writeFileSync(src, Buffer.from('ab'.repeat(1_500_000)))
    const s = await sb.sandboxes.get('sbx-1')
    expect(await s.files.write('/data/big.bin', createReadStream(src, { start: 2 }), { size: statSync(src).size - 2 })).toBe(2_999_998)
    expect(last().headers['content-length']).toBe('2999998')
    expect(last().headers['content-type']).toBe('application/octet-stream')
    expect(last().headers['transfer-encoding']).toBeUndefined()
    expect(mock.state.files.get('/data/big.bin')!.equals(readFileSync(src).subarray(2))).toBe(true)
    expect(await s.files.write('/data/r', Readable.from([Buffer.from('he'), Buffer.from('llo')]))).toBe(5)
    expect(last().headers['transfer-encoding']).toBe('chunked')
  })

  it('write streams iterables, async iterables, web streams and Blobs', async () => {
    const s = await sb.sandboxes.get('sbx-1')
    const enc = (t: string) => new TextEncoder().encode(t)
    expect(await s.files.write('/a', [enc('he'), enc('llo')])).toBe(5)
    expect(last().headers['transfer-encoding']).toBe('chunked')
    expect(mock.state.files.get('/a')!.toString()).toBe('hello')
    expect(await s.files.write('/b', [enc('he'), enc('llo')], { size: 5 })).toBe(5)
    expect(last().headers['content-length']).toBe('5')
    async function* gen() { yield enc('he'); yield enc('llo') }
    expect(await s.files.write('/c', gen(), { user: 'root' })).toBe(5)
    expect(last().query.get('user')).toBe('root')
    expect(mock.state.files.get('/c')!.toString()).toBe('hello')
    const web = new ReadableStream<Uint8Array>({ start(c) { c.enqueue(enc('xy')); c.enqueue(enc('z')); c.close() } })
    expect(await s.files.write('/d', web)).toBe(3)
    expect(mock.state.files.get('/d')!.toString()).toBe('xyz')
    expect(await s.files.write('/e', new Blob(['blob ', 'data']))).toBe(9)
    expect(last().headers['content-length']).toBe('9')
    expect(last().headers['content-type']).toBe('application/octet-stream')
    expect(mock.state.files.get('/e')!.toString()).toBe('blob data')
  })

  it('write checks what the sandbox stored', async () => {
    mock.state.writtenOverride = 2
    const s = await sb.sandboxes.get('sbx-1')
    const e = await s.files.write('/a', 'hello').catch((x: unknown) => x)
    expect(e).toBeInstanceOf(IncompleteWriteError)
    expect(e).toBeInstanceOf(SbBoxError)
    expect([(e as IncompleteWriteError).expected, (e as IncompleteWriteError).written, (e as IncompleteWriteError).path]).toEqual([5, 2, '/a'])
    await expect(s.files.write('/a', new Blob(['hello']))).rejects.toBeInstanceOf(IncompleteWriteError)
    await expect(s.files.write('/a', [new Uint8Array(5)], { size: 5 })).rejects.toBeInstanceOf(IncompleteWriteError)
    expect(await s.files.write('/a', [new Uint8Array(5)])).toBe(2) // length unknown: nothing to compare
    await expect(s.files.write('/a', 'hello', { size: 4 })).rejects.toThrow(/size=4/)
    await expect(s.files.write('/a', new Blob(['hello']), { size: 4 })).rejects.toThrow(RangeError)
    await expect(s.files.write('/a', 5 as unknown as string)).rejects.toThrow(TypeError)
  })

  it('writeMany keeps input order and bounds the concurrency', async () => {
    let inFlight = 0
    let peak = 0
    const c = new SbBox({
      apiKey: KEY, baseUrl: mock.url,
      longFetch: async (u, i) => {
        peak = Math.max(peak, ++inFlight)
        await new Promise((r) => setTimeout(r, 5))
        try { return await realFetch(u, i) } finally { inFlight-- }
      },
    })
    const s = await c.sandboxes.get('sbx-1')
    expect(await s.files.writeMany({ '/a': 'x', '/b': new Uint8Array(2) })).toEqual([1, 2])
    expect(await s.files.writeMany([['/c', new Blob(['123'])]], { user: 'root' })).toEqual([3])
    expect(last().query.get('user')).toBe('root')
    expect([...mock.state.files.keys()].sort()).toEqual(['/a', '/b', '/c'])
    expect(peak).toBeLessThanOrEqual(2)
    peak = 0
    const many = Array.from({ length: 12 }, (_, i) => [`/m/${i}`, 'x'.repeat(i)] as const)
    expect(await s.files.writeMany(many)).toEqual(many.map((_, i) => i))
    expect(peak).toBe(4)
    peak = 0
    expect(await s.files.writeMany(new Map(many), { concurrency: 2 })).toEqual(many.map((_, i) => i))
    expect(peak).toBe(2)
    expect(await s.files.writeMany({})).toEqual([])
    mock.state.writtenOverride = 99
    await expect(s.files.writeMany(many)).rejects.toBeInstanceOf(IncompleteWriteError)
  })

  it('readStream and download', async () => {
    const big = Buffer.from('0123456789'.repeat(300_000))
    mock.state.files.set('/big', big)
    const s = await sb.sandboxes.get('sbx-1')
    const chunks: Uint8Array[] = []
    for await (const c of s.files.readStream('/big')) chunks.push(c)
    expect(chunks.length).toBeGreaterThan(1)
    expect(Buffer.concat(chunks).equals(big)).toBe(true)
    const out = join(dir, 'out.bin')
    expect(await s.files.download('/big', out)).toBe(big.length)
    expect(readFileSync(out).equals(big)).toBe(true)
    const parts: Buffer[] = []
    let ended = false
    const sink = new Writable({ highWaterMark: 1024, write(c, _e, cb) { parts.push(Buffer.from(c)); setImmediate(cb) }, final(cb) { ended = true; cb() } })
    expect(await s.files.download('/big', sink, { user: 'root' })).toBe(big.length)
    expect(last().query.get('user')).toBe('root')
    await new Promise((r) => sink.end(r))
    expect(Buffer.concat(parts).equals(big)).toBe(true)
    expect(ended).toBe(true) // only because the test ended it: download leaves the stream open
    let n = 0
    const web = new WritableStream<Uint8Array>({ write(c) { n += c.length } })
    expect(await s.files.download('/big', web)).toBe(big.length)
    expect(n).toBe(big.length)
    expect(web.locked).toBe(false)
    await expect((async () => { for await (const _c of s.files.readStream('/missing')) { /* none */ } })()).rejects.toBeInstanceOf(NotFoundError)
    await expect(s.files.download('/missing', join(dir, 'never.bin'))).rejects.toBeInstanceOf(NotFoundError)
    expect(() => statSync(join(dir, 'never.bin'))).toThrow() // nothing created for a failed request
  })
})

describe('resources / migrate / region', () => {
  it('growDisk', async () => {
    const s = await sb.sandboxes.get('sbx-1')
    const r = await s.growDisk(40)
    expect(last().method).toBe('PATCH')
    expect(last().path.endsWith('/sandboxes/sbx-1/resources')).toBe(true)
    expect(last().json).toEqual({ diskSizeGB: 40 })
    expect(r.done).toBe(true)
    expect(r.applied).toEqual({ diskSizeGB: 'host+guest' })
    expect(r.sandbox?.diskSizeGB).toBe(40)
    expect(s.info.diskSizeGB).toBe(40)
    const later = await sb.sandboxes.growDisk('sbx-1', 60, { apply: 'later' })
    expect(last().json).toEqual({ diskSizeGB: 60, apply: 'later' })
    expect(later.done).toBe(false)
    expect(later.pending).toEqual({ diskSizeGB: 'guest-resize' })
    expect(later.raw.applied).toEqual({ diskSizeGB: 'recorded' })
    await expect(s.growDisk(40, { apply: 'soon' as 'now' })).rejects.toThrow(TypeError)
    // Refused before anything is sent: a size that is not a positive whole number, a negative version.
    for (const size of [0, -5, 1.5]) await expect(s.growDisk(size)).rejects.toThrow(TypeError)
    await expect(s.rollback({ version: -1 })).rejects.toThrow(TypeError)
    await expect(sb.sandboxes.rollback('sbx-1', { version: -1 })).rejects.toThrow(TypeError)
  })

  it('migrate waits out Retry-After and updates the handle', async () => {
    mock.state.migrateRetries = 1
    const s = await sb.sandboxes.get('sbx-1')
    const m = await s.migrate({ templateId: 'tpl-new' })
    expect(mock.state.requests.filter((r) => r.path.endsWith('/migrate'))).toHaveLength(2)
    expect(last().json).toEqual({ templateId: 'tpl-new' })
    expect([m.fromTemplateId, m.toTemplateId, m.changed]).toEqual(['tpl-base', 'tpl-new', ['guestImage', 'cpuCount']])
    expect(s.templateId).toBe('tpl-new')
    expect(s.info.cpuCount).toBe(4)
    const byName = await sb.sandboxes.migrate('sbx-1', { template: 'bigger' })
    expect(last().json).toEqual({ templateName: 'bigger' })
    expect(byName.toTemplateId).toBe('tpl-by-name')
    for (const bad of [{}, { templateId: 'a', template: 'b' }]) await expect(s.migrate(bad)).rejects.toThrow(TypeError)
    mock.state.migrateRetries = 1000
    await expect(s.migrate({ templateId: 'tpl-new', timeout: 0 })).rejects.toBeInstanceOf(ServerError)
  })

  it('create sends region', async () => {
    await sb.sandboxes.create({ template: 'mine', region: 'westus2' })
    expect(last().json).toEqual({ templateName: 'mine', region: 'westus2' })
    await sb.sandboxes.create()
    expect(last().json).toEqual({ templateName: 'base' })
  })
})

describe('commands: callbacks and results', () => {
  it('exec with callbacks streams and returns the result', async () => {
    const out: string[] = []
    const err: string[] = []
    const s = await sb.sandboxes.get('sbx-1')
    const r = await s.exec(['sh', '-c', 'x'], { onStdout: (d) => { out.push(d) }, onStderr: (d) => { err.push(d) }, cwd: '/w', timeout: 5 })
    expect(last().path.endsWith('/sse/exec')).toBe(true)
    expect(last().json).toEqual({ command: ['sh', '-c', 'x'], cwd: '/w', timeout: 5 })
    expect(r).toEqual({ stdout: 'hello\nmulti\nline', stderr: 'warn\n', exitCode: 2 })
    expect([out, err]).toEqual([['hello\n', 'multi\nline'], ['warn\n']])
    const one = await s.exec('x', { onStderr: (d) => { err.push(d) } }) // one callback is enough
    expect(one.stdout).toBe('hello\nmulti\nline')
    await s.exec('x')
    expect(last().path.endsWith('/exec') && !last().path.endsWith('/sse/exec')).toBe(true)
  })

  it('async callbacks are awaited in order', async () => {
    const log: string[] = []
    const s = await sb.sandboxes.get('sbx-1')
    const slow = async (d: string) => { await new Promise((r) => setTimeout(r, 5)); log.push(d) }
    const r = await s.exec('x', { onStdout: slow, onStderr: slow })
    expect(log).toEqual(['hello\n', 'warn\n', 'multi\nline'])
    expect(r.exitCode).toBe(2)
    await expect(s.exec('x', { onStdout: () => { throw new RangeError('stop') } })).rejects.toBeInstanceOf(RangeError)
  })

  it('exec with callbacks maps stream errors', async () => {
    const s = await sb.sandboxes.get('sbx-1')
    const cb = { onStdout: () => undefined }
    const t = await s.exec(['sleep', '99'], cb).catch((x: unknown) => x)
    expect(t).toBeInstanceOf(CommandTimeoutError)
    expect((t as CommandTimeoutError).status).toBe(408)
    const a = await s.exec(['agent'], cb).catch((x: unknown) => x)
    expect(a).toBeInstanceOf(SbBoxError)
    expect(a).not.toBeInstanceOf(CommandTimeoutError)
    expect((a as SbBoxError).message).toBe('agent gone')
    expect((a as SbBoxError).detail).toEqual({ error: 'agent gone', stage: 'exec' })
    await expect(s.exec(['noexit'], cb)).rejects.toBeInstanceOf(ResultUnknownError)
  })

  it('background result collects output and the exit code', async () => {
    const s = await sb.sandboxes.get('sbx-1')
    const bg = await s.commands.start('job')
    expect([bg.stdout, bg.stderr]).toEqual(['', ''])
    const seen: string[] = []
    const r = await bg.result({ onStdout: async (d) => { seen.push(d) } })
    expect(r).toEqual({ stdout: 'bg\n', stderr: 'warn', exitCode: 7 })
    expect(seen).toEqual(['bg\n'])
    expect([bg.stdout, bg.stderr]).toEqual(['bg\n', 'warn'])
    expect(last().path.endsWith('/commands/bg-1/wait')).toBe(true)
    const again = await s.commands.start('job')
    for await (const _e of again.connect()) { /* drain */ }
    expect(again.stdout).toBe('') // 0.3.1: connect() alone keeps nothing; result() collects
    await again.result({ fromSeq: 2 })
    expect(mock.state.connectFromSeq).toBe('2')
  })
})

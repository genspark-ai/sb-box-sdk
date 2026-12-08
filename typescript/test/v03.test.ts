/** The rules added in 0.3 (API.md, "Rules added in 0.3"), asserted on the requests the mock received. */
import { chmodSync, mkdtempSync, readFileSync, readdirSync, rmSync, statSync, symlinkSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { inspect } from 'node:util'
import { join } from 'node:path'
import { Writable } from 'node:stream'
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest'
import {
  BackgroundCommand, NotFoundError, PtySession, ResultUnknownError, Sandbox, SbBox, SbBoxConnectionError, SbBoxError,
  ServerError, TemplateBuildError, ValidationError, WaitTimeoutError, errorFromResponse, exchangeOidcToken, redact,
  type ExecEvent, type ListResult, type SandboxSummary,
} from '../src/index.js'
import { SDK_VERSION } from '../src/http.js'
import { freshOidc, KEY, startMock, type Recorded } from './mock-server.js'

let mock: Awaited<ReturnType<typeof startMock>>
let sb: SbBox
let dir: string

beforeAll(async () => {
  mock = await startMock()
  sb = new SbBox({ apiKey: KEY, baseUrl: mock.url })
  dir = mkdtempSync(join(tmpdir(), 'sbbox-v03-'))
})
afterAll(async () => {
  rmSync(dir, { recursive: true, force: true })
  await mock.close()
})
beforeEach(() => {
  const st = mock.state
  st.requests.length = 0
  st.freezeMode = '200'
  st.freezePolls = 0
  st.cloneRetries = 0
  st.migrateRetries = 0
  st.resetRetries = 0
  st.busyRetryAfter = '0'
  st.flakyGets = 0
  st.listShape = false
  st.files.clear()
  st.killed.clear()
  st.connectFromSeq = null
  st.oidc = freshOidc()
  for (const g of st.gated) g.destroy()
  st.gated.length = 0
})

const BASE = '/api/sb-box/v1'
const SB = `${BASE}/sandboxes/sbx-9`
const reqs = () => mock.state.requests
const last = () => reqs().at(-1)!
/** `METHOD path` of every request received, without the API prefix. */
const wire = () => reqs().map((r) => `${r.method} ${r.path.slice(BASE.length)}`)
const text = (r: Recorded) => r.body.toString()
const caught = async (p: Promise<unknown> | (() => Promise<unknown>)): Promise<any> => // eslint-disable-line @typescript-eslint/no-explicit-any
  (typeof p === 'function' ? p() : p).then(() => { throw new Error('expected the call to fail') }, (e: unknown) => e)
const drain = async <T>(it: AsyncIterable<T>): Promise<T[]> => { const out: T[] = []; for await (const x of it) out.push(x); return out }
const realFetch = globalThis.fetch
const hang: typeof fetch = (_u, i) => new Promise((_, rej) => i?.signal?.addEventListener('abort', () => rej(i.signal!.reason)))

describe('version', () => {
  it('is 0.3.x in the code, the package and on the wire', async () => {
    expect(SDK_VERSION).toMatch(/^0\.3\.\d+$/)
    expect(JSON.parse(readFileSync(join(__dirname, '..', 'package.json'), 'utf8')).version).toBe(SDK_VERSION)
    await sb.regions()
    expect(last().headers['user-agent']).toMatch(new RegExp(`^sbbox-typescript-sdk/${SDK_VERSION.replace(/\./g, '\\.')} `))
  })
})

describe('handles by id', () => {
  it('ref is synchronous, sends nothing and has only the id', () => {
    const s = sb.sandboxes.ref('sbx-9')
    expect(s).toBeInstanceOf(Sandbox) // not a promise: the handle itself
    expect(reqs()).toEqual([])
    expect(s.id).toBe('sbx-9')
    expect(s.state).toBe('unknown')
    expect([s.templateId, s.region, s.createdAt, s.frozenAt, s.timeoutAt, s.trafficAccessToken]).toEqual(Array(6).fill(undefined))
    expect(s.versions).toEqual([])
    expect(s.metadata).toEqual({})
    expect(s.info).toEqual({ id: 'sbx-9', state: 'unknown' })
    expect(() => s.portUrl(8080)).toThrow(SbBoxError)
    expect(() => s.portUrl(8080)).toThrow(/no portUrl/)
    expect(reqs()).toEqual([])
  })

  it('ref refuses an empty id', () => {
    for (const bad of ['', '   ', undefined, null, 7]) expect(() => sb.sandboxes.ref(bad as string)).toThrow(TypeError)
    expect(reqs()).toEqual([])
  })

  it('a ref handle runs the whole surface without a GET of the record', async () => {
    const s = sb.sandboxes.ref('sbx-9')
    expect((await s.exec('echo hi')).exitCode).toBe(0)
    expect((await drain(s.execStream('echo hi'))).at(-1)!.kind).toBe('exit')
    expect((await s.runCode('1+1')).results.length).toBe(1)
    await s.files.write('/f', 'data')
    expect(await s.files.readText('/f')).toBe('data')
    expect((await s.files.list('/')).length).toBe(1)
    expect(await s.files.download('/f', join(dir, 'surface.bin'))).toBe(4)
    const bg = await s.commands.start('sleep 1')
    expect(bg.pid).toBe(4242)
    expect((await s.commands.list()).length).toBe(1)
    expect((await s.pty.open()).execId).toBe('pty-1')
    await s.setTimeout(60)
    expect((await s.metrics()).length).toBe(1)
    await s.grant('u2')
    await s.grants()
    await s.revoke('u2')
    expect((await s.clone()).id).toBe('sbx-clone')
    await s.resume()
    await s.rollback()
    await s.reset()
    await s.growDisk(40)
    await s.migrate({ templateId: 'tpl-new' })
    await s.freeze() // answered with the frozen record: nothing to poll
    await s.kill()
    expect(wire().filter((w) => w === 'GET /sandboxes/sbx-9')).toEqual([])
    expect(reqs().length).toBe(23) // one request per call above
  })

  it('the record is filled in by refresh() and by lifecycle answers', async () => {
    const a = sb.sandboxes.ref('sbx-9')
    await a.refresh()
    expect(wire()).toEqual(['GET /sandboxes/sbx-9'])
    expect([a.state, a.templateId, a.region]).toEqual(['running', 'tpl-base', 'westus2'])
    expect(a.portUrl(80)).toBe('https://80-sbx-9.sandbox.example.test')
    for (const call of ['freeze', 'resume', 'rollback', 'reset'] as const) {
      const h = sb.sandboxes.ref('sbx-9')
      await h[call]()
      expect(h.templateId).toBe('tpl-base')
      expect(h.state).toBe(call === 'freeze' ? 'frozen' : 'running')
    }
    const g = sb.sandboxes.ref('sbx-9')
    await g.growDisk(40)
    expect(g.info.diskSizeGB).toBe(40)
    const m = sb.sandboxes.ref('sbx-9')
    await m.migrate({ templateId: 'tpl-new' })
    expect(m.templateId).toBe('tpl-new')
    expect(wire().filter((w) => w === 'GET /sandboxes/sbx-9').length).toBe(1) // only the refresh() asked for
  })

  it('freeze reads the record only to poll for frozen', async () => {
    mock.state.freezeMode = '202'
    mock.state.freezePolls = 1
    const s = sb.sandboxes.ref('sbx-9')
    await s.freeze({ interval: 0.01 })
    expect(s.state).toBe('frozen')
    expect(wire()).toEqual(['POST /sandboxes/sbx-9/freeze', 'GET /sandboxes/sbx-9', 'GET /sandboxes/sbx-9'])
    reqs().length = 0
    await sb.sandboxes.ref('sbx-9').freeze({ wait: false })
    expect(wire()).toEqual(['POST /sandboxes/sbx-9/freeze'])
  })

  it('an "already frozen" answer is not the record: one GET fills the handle', async () => {
    mock.state.freezeMode = 'already'
    const fetched = await sb.sandboxes.get('sbx-9')
    const forms: Array<() => Promise<Sandbox>> = [
      () => sb.sandboxes.ref('sbx-9').freeze(),
      () => sb.sandboxes.ref('sbx-9').freeze({ wait: false }),
      () => sb.sandboxes.freeze('sbx-9'),
      () => sb.sandboxes.freeze('sbx-9', { wait: false }),
      () => fetched.freeze(),
    ]
    for (const form of forms) {
      reqs().length = 0
      const s = await form()
      expect(wire()).toEqual(['POST /sandboxes/sbx-9/freeze', 'GET /sandboxes/sbx-9']) // exactly one read
      expect([s.state, s.templateId, s.region]).toEqual(['frozen', 'tpl-base', 'westus2'])
      expect(s.portUrl(80)).toBe('https://80-sbx-9.sandbox.example.test')
    }
  })

  it('a 202 without wait only sets the state it was told: no GET', async () => {
    mock.state.freezeMode = '202'
    for (const form of [() => sb.sandboxes.ref('sbx-9').freeze({ wait: false }), () => sb.sandboxes.freeze('sbx-9', { wait: false })]) {
      reqs().length = 0
      const s = await form()
      expect(wire()).toEqual(['POST /sandboxes/sbx-9/freeze'])
      expect([s.state, s.templateId]).toEqual(['freezing', undefined])
    }
  })

  it('the id is not checked: a killed sandbox is NotFoundError on first use', async () => {
    mock.state.killed.add('sbx-9')
    const s = sb.sandboxes.ref('sbx-9')
    expect(reqs()).toEqual([])
    expect(await caught(s.exec('x'))).toBeInstanceOf(NotFoundError)
    expect(wire()).toEqual(['POST /sandboxes/sbx-9/exec'])
  })

  it('commands.ref needs no request and works by exec id', async () => {
    const s = sb.sandboxes.ref('sbx-9')
    const cmd = s.commands.ref('bg-1', 4242)
    expect(cmd).toBeInstanceOf(BackgroundCommand)
    expect([cmd.execId, cmd.pid, cmd.sandboxId, cmd.stdout, cmd.stderr]).toEqual(['bg-1', 4242, 'sbx-9', '', ''])
    expect(s.commands.ref('bg-1').pid).toBe(0) // not known
    expect(reqs()).toEqual([])
    for (const bad of ['', ' ', undefined]) expect(() => s.commands.ref(bad as string)).toThrow(TypeError)
    expect(await cmd.input('abc')).toBe(3)
    await cmd.close()
    expect(await cmd.wait()).toBe(7)
    expect((await drain(cmd.connect())).map((e) => e.kind)).toEqual(['stdout', 'stderr', 'gap', 'done'])
    expect(cmd.stdout).toBe('') // 0.3.1: iterating connect() keeps nothing on the handle
    const r = await s.commands.ref('bg-1').result()
    expect(r).toEqual({ stdout: 'bg\n', stderr: 'warn', exitCode: 7 })
    reqs().length = 0
    await cmd.kill(15)
    expect(wire()).toEqual(['POST /sandboxes/sbx-9/commands/kill']) // a known pid: that one request
    expect(last().json).toEqual({ pid: 4242, signal: 15 })
  })

  it('commands.ref without a pid looks it up once to kill', async () => {
    const cmd = sb.sandboxes.ref('sbx-9').commands.ref('bg-1')
    await cmd.kill()
    expect(wire()).toEqual(['GET /sandboxes/sbx-9/commands', 'POST /sandboxes/sbx-9/commands/kill'])
    expect(last().json).toEqual({ pid: 4242, signal: 9 })
    expect(cmd.pid).toBe(4242) // remembered on the handle
    reqs().length = 0
    await cmd.kill()
    expect(wire()).toEqual(['POST /sandboxes/sbx-9/commands/kill'])

    reqs().length = 0
    const gone = sb.sandboxes.ref('sbx-9').commands.ref('bg-unknown')
    const e = await caught(gone.kill())
    expect(e).toBeInstanceOf(NotFoundError)
    expect(e.status).toBe(404)
    expect(e.message).toMatch(/bg-unknown is not running/)
    expect([e.body, [...e.headers]]).toEqual(['', []]) // raised client-side
    expect(wire()).toEqual(['GET /sandboxes/sbx-9/commands']) // no kill was sent
  })

  it('pty.ref needs no request and works by exec id', async () => {
    const s = sb.sandboxes.ref('sbx-9')
    const p = s.pty.ref('pty-1')
    expect(p).toBeInstanceOf(PtySession)
    expect([p.execId, p.pid, s.pty.ref('pty-1', 99).pid]).toEqual(['pty-1', 0, 99])
    expect(() => s.pty.ref('')).toThrow(TypeError)
    expect(reqs()).toEqual([])
    await p.input('ls\n')
    await p.resize(40, 120)
    expect((await drain(p.connect())).map((e) => e.kind)).toEqual(['data', 'exit'])
    await p.kill()
    expect(wire()).toEqual(['input', 'resize', 'connect', 'kill'].map((x) => `${x === 'connect' ? 'GET' : 'POST'} /sandboxes/sbx-9/pty/pty-1/${x}`))
  })
})

describe('budgets on every call', () => {
  type Call = (requestTimeout?: number) => Promise<unknown>
  const h = () => sb.sandboxes.ref('sbx-9')
  const calls: Array<[string, number, Call]> = [
    ['create', 120, (t) => sb.sandboxes.create({ requestTimeout: t })],
    ['freeze', 120, (t) => h().freeze({ requestTimeout: t })],
    ['freeze by id', 120, (t) => sb.sandboxes.freeze('sbx-9', { requestTimeout: t })],
    ['resume', 120, (t) => h().resume({ requestTimeout: t })],
    ['resume by id', 120, (t) => sb.sandboxes.resume('sbx-9', { requestTimeout: t })],
    ['rollback', 120, (t) => h().rollback({ requestTimeout: t })],
    ['rollback by id', 120, (t) => sb.sandboxes.rollback('sbx-9', { requestTimeout: t })],
    ['clone', 120, (t) => h().clone({ requestTimeout: t })],
    ['clone by id', 120, (t) => sb.sandboxes.clone('sbx-9', { requestTimeout: t })],
    ['reset', 120, (t) => h().reset({ requestTimeout: t })],
    ['reset by id', 120, (t) => sb.sandboxes.reset('sbx-9', { requestTimeout: t })],
    ['migrate', 120, (t) => h().migrate({ templateId: 'tpl-new', requestTimeout: t })],
    ['migrate by id', 120, (t) => sb.sandboxes.migrate('sbx-9', { templateId: 'tpl-new', requestTimeout: t })],
    ['growDisk', 120, (t) => h().growDisk(40, { requestTimeout: t })],
    ['growDisk by id', 120, (t) => sb.sandboxes.growDisk('sbx-9', 40, { requestTimeout: t })],
    ['commands.start', 120, (t) => h().commands.start('x', { requestTimeout: t })],
    ['pty.open', 120, (t) => h().pty.open({ requestTimeout: t })],
    ['templates.build', 120, (t) => sb.templates.build({ image: 'ubuntu:24.04', requestTimeout: t })],
    ['exec', 90, (t) => h().exec('x', { requestTimeout: t })],
    ['exec with callbacks', 90, (t) => h().exec('x', { requestTimeout: t, onStdout: () => undefined })],
    ['execStream', 90, (t) => drain(h().execStream('x', { requestTimeout: t }))],
    ['runCode', 90, (t) => h().runCode('1', { requestTimeout: t })],
  ]

  it.each(calls)('%s: %i s by default, requestTimeout replaces it and is never sent', async (_name, dflt, call) => {
    const spy = vi.spyOn(globalThis, 'setTimeout')
    try {
      await call()
      expect(spy.mock.calls.map((c) => c[1])).toContain(dflt * 1000)
      spy.mockClear()
      reqs().length = 0
      await call(777)
      expect(spy.mock.calls.map((c) => c[1])).toContain(777_000)
      expect(spy.mock.calls.map((c) => c[1])).not.toContain(dflt * 1000)
    } finally {
      spy.mockRestore()
    }
    expect(reqs().length).toBe(1)
    expect(last().url).not.toContain('?')
    expect(text(last())).not.toMatch(/777|requestTimeout/)
  })

  it('exec / runCode: the default follows the command timeout; the command timeout in the body is unchanged', async () => {
    const spy = vi.spyOn(globalThis, 'setTimeout')
    try {
      await h().exec('x', { timeout: 10 })
      expect(spy.mock.calls.map((c) => c[1])).toContain(40_000)
      expect(last().json).toEqual({ command: ['/bin/sh', '-c', 'x'], timeout: 10 })
      spy.mockClear()
      await h().exec('x', { timeout: 10, requestTimeout: 5 })
      expect(spy.mock.calls.map((c) => c[1])).toContain(5_000)
      expect(spy.mock.calls.map((c) => c[1])).not.toContain(40_000)
      expect(last().json).toEqual({ command: ['/bin/sh', '-c', 'x'], timeout: 10 })
      spy.mockClear()
      await h().runCode('1', { timeout: 20 })
      expect(spy.mock.calls.map((c) => c[1])).toContain(50_000)
      expect((last().json as { timeout: number }).timeout).toBe(20)
    } finally {
      spy.mockRestore()
    }
  })

  it('a requestTimeout shorter than the command timeout ends the request first', async () => {
    const slow = new SbBox({ apiKey: KEY, baseUrl: mock.url, fetch: hang }).sandboxes.ref('sbx-9')
    for (const run of [
      () => slow.exec('sleep 60', { requestTimeout: 0.03 }),
      () => slow.runCode('x', { requestTimeout: 0.03 }),
      () => drain(slow.execStream('sleep 60', { requestTimeout: 0.03 })),
    ]) {
      const e = await caught(run)
      expect(e).toBeInstanceOf(ResultUnknownError)
      expect(e.message).toMatch(/timed out after 0\.03s/)
    }
    const once = new SbBox({ apiKey: KEY, baseUrl: mock.url, fetch: hang, retries: 0 }).sandboxes.ref('sbx-9')
    for (const run of [
      () => once.freeze({ requestTimeout: 0.03 }),
      () => once.growDisk(40, { requestTimeout: 0.03 }),
      () => once.commands.start('x', { requestTimeout: 0.03 }),
      () => once.pty.open({ requestTimeout: 0.03 }),
    ]) {
      const e = await caught(run)
      expect(e).toBeInstanceOf(SbBoxConnectionError)
      expect(e).not.toBeInstanceOf(ResultUnknownError)
      expect(e.message).toMatch(/timed out after 0\.03s/)
    }
    const b = await caught(new SbBox({ apiKey: KEY, baseUrl: mock.url, fetch: hang }).templates.build({ image: 'x', requestTimeout: 0.03 }))
    expect(b.message).toMatch(/timed out after 0\.03s/)
  }, 20000)
})

describe('waitOnBusy and retries: 0', () => {
  const busy = { clone: 'cloneRetries', reset: 'resetRetries', migrate: 'migrateRetries' } as const
  const run = (c: SbBox, call: keyof typeof busy, byId: boolean, waitOnBusy?: boolean) => {
    const opts = { templateId: 'tpl-new', ...(waitOnBusy === undefined ? {} : { waitOnBusy }) }
    return byId ? c.sandboxes[call]('sbx-9', opts) : c.sandboxes.ref('sbx-9')[call](opts)
  }

  it.each(['clone', 'reset', 'migrate'] as const)('%s: waitOnBusy false raises the first 503 at once, after one request', async (call) => {
    for (const byId of [false, true]) {
      reqs().length = 0
      mock.state[busy[call]] = 2
      mock.state.busyRetryAfter = '7'
      const e = await caught(run(sb, call, byId, false))
      expect(e).toBeInstanceOf(ServerError)
      expect([e.status, e.retryAfter]).toEqual([503, 7])
      expect(wire()).toEqual([`POST /sandboxes/sbx-9/${call}`])
    }
  })

  it.each(['clone', 'reset', 'migrate'] as const)('%s: a client with retries 0 does not wait either', async (call) => {
    const once = new SbBox({ apiKey: KEY, baseUrl: mock.url, retries: 0 })
    for (const byId of [false, true]) {
      reqs().length = 0
      mock.state[busy[call]] = 2
      mock.state.busyRetryAfter = '7'
      const e = await caught(run(once, call, byId))
      expect(e).toBeInstanceOf(ServerError)
      expect([e.status, e.retryAfter]).toEqual([503, 7])
      expect(reqs().length).toBe(1)
    }
  })

  it.each(['clone', 'reset', 'migrate'] as const)('%s: the wait is on by default (and with waitOnBusy true)', async (call) => {
    for (const w of [undefined, true]) {
      reqs().length = 0
      mock.state[busy[call]] = 2
      await run(sb, call, false, w)
      expect(wire()).toEqual(Array(3).fill(`POST /sandboxes/sbx-9/${call}`))
    }
  })

  it('retries 0 repeats nothing: one request for a read that answers 503', async () => {
    const once = new SbBox({ apiKey: KEY, baseUrl: mock.url, retries: 0 })
    const http = (once as unknown as { http: { request(p: string, o: object): Promise<unknown> } }).http
    mock.state.flakyGets = 3
    expect(await caught(http.request('/errors/flaky', { retry: true }))).toBeInstanceOf(ServerError)
    expect(reqs().length).toBe(1)
  })

  it('retries 0 leaves the polling a caller asks for alone', async () => {
    const once = new SbBox({ apiKey: KEY, baseUrl: mock.url, retries: 0 })
    mock.state.freezeMode = '202'
    mock.state.freezePolls = 2
    const s = await once.sandboxes.freeze('sbx-9', { interval: 0.01 })
    expect(s.state).toBe('frozen')
    expect(reqs().length).toBe(4)
  })
})

describe('pass-through: extraBody and extraQuery', () => {
  const extra = { extraBody: { future: { a: 1 }, nothing: null }, extraQuery: { x: 1, flag: true, off: false, s: 'a b', gone: null, absent: undefined } }
  const QUERY = '?x=1&flag=true&off=false&s=a+b'
  const h = () => sb.sandboxes.ref('sbx-9')
  const plus = (body: object) => ({ ...body, future: { a: 1 }, nothing: null })
  const sh = (c: string) => ['/bin/sh', '-c', c]
  const calls: Array<[string, () => Promise<unknown>, string, object]> = [
    ['create', () => sb.sandboxes.create({ timeout: 60, ...extra }), 'POST /sandboxes', { templateName: 'base', timeout: 60 }],
    ['freeze', () => h().freeze(extra), `POST /sandboxes/sbx-9/freeze`, {}],
    ['freeze by id', () => sb.sandboxes.freeze('sbx-9', extra), `POST /sandboxes/sbx-9/freeze`, {}],
    ['resume', () => h().resume({ timeout: 30, ...extra }), `POST /sandboxes/sbx-9/resume`, { timeout: 30 }],
    ['resume by id', () => sb.sandboxes.resume('sbx-9', extra), `POST /sandboxes/sbx-9/resume`, {}],
    ['rollback', () => h().rollback({ version: 2, ...extra }), `POST /sandboxes/sbx-9/rollback`, { version: 2 }],
    ['rollback by id', () => sb.sandboxes.rollback('sbx-9', extra), `POST /sandboxes/sbx-9/rollback`, { version: 0 }],
    ['clone', () => h().clone({ metadata: { a: 'b' }, ...extra }), `POST /sandboxes/sbx-9/clone`, { version: 0, metadata: { a: 'b' } }],
    ['clone by id', () => sb.sandboxes.clone('sbx-9', extra), `POST /sandboxes/sbx-9/clone`, { version: 0 }],
    ['reset', () => h().reset(extra), `POST /sandboxes/sbx-9/reset`, {}],
    ['reset by id', () => sb.sandboxes.reset('sbx-9', extra), `POST /sandboxes/sbx-9/reset`, {}],
    ['migrate', () => h().migrate({ template: 'py', ...extra }), `POST /sandboxes/sbx-9/migrate`, { templateName: 'py' }],
    ['migrate by id', () => sb.sandboxes.migrate('sbx-9', { templateId: 't', ...extra }), `POST /sandboxes/sbx-9/migrate`, { templateId: 't' }],
    ['growDisk', () => h().growDisk(40, { apply: 'now', ...extra }), `PATCH /sandboxes/sbx-9/resources`, { diskSizeGB: 40, apply: 'now' }],
    ['growDisk by id', () => sb.sandboxes.growDisk('sbx-9', 40, extra), `PATCH /sandboxes/sbx-9/resources`, { diskSizeGB: 40 }],
    ['setTimeout', () => h().setTimeout(60, extra), `POST /sandboxes/sbx-9/timeout`, { timeout: 60 }],
    ['setTimeout by id', () => sb.sandboxes.setTimeout('sbx-9', 60, extra), `POST /sandboxes/sbx-9/timeout`, { timeout: 60 }],
    ['exec', () => h().exec('x', extra), `POST /sandboxes/sbx-9/exec`, { command: sh('x'), timeout: 60 }],
    ['exec with callbacks', () => h().exec('x', { onStdout: () => undefined, ...extra }), `POST /sandboxes/sbx-9/sse/exec`, { command: sh('x'), timeout: 60 }],
    ['execStream', () => drain(h().execStream('x', extra)), `POST /sandboxes/sbx-9/sse/exec`, { command: sh('x'), timeout: 60 }],
    ['runCode', () => h().runCode('1', extra), `POST /sandboxes/sbx-9/run-code`, { code: '1', language: 'python', timeout: 60 }],
    ['commands.start', () => h().commands.start('x', extra), `POST /sandboxes/sbx-9/commands/start`, { command: sh('x') }],
    ['pty.open', () => h().pty.open(extra), `POST /sandboxes/sbx-9/pty`, { command: ['/bin/bash'], rows: 24, cols: 80 }],
    ['templates.build', () => sb.templates.build({ image: 'ubuntu:24.04', name: 'n', ...extra }), 'POST /templates/build', { image: 'ubuntu:24.04', name: 'n' }],
    ['grant', () => h().grant('u2', { perm: 'write', ...extra }), `PUT /sandboxes/sbx-9/grants/u2`, { perm: 'write' }],
    ['grant by id', () => sb.sandboxes.grant('sbx-9', 'u2', extra), `PUT /sandboxes/sbx-9/grants/u2`, { perm: 'read' }],
    ['templates.grant', () => sb.templates.grant('tpl-base', 'u2', extra), 'PUT /templates/tpl-base/grants/u2', { perm: 'read' }],
  ]

  it.each(calls)('%s merges both', async (_name, call, where, body) => {
    await call()
    expect(wire()).toEqual([where])
    expect(last().json).toEqual(plus(body))
    expect(text(last())).toBe(JSON.stringify(plus(body))) // the SDK's fields first, then the caller's, null as null
    expect(last().url.slice(last().path.length)).toBe(QUERY)
    expect(last().headers['content-type']).toBe('application/json')
  })

  it('the caller\'s keys win, whole values (a shallow merge)', async () => {
    await sb.sandboxes.create({
      template: 'py', timeout: 60, network: { allowOut: ['a'], denyOut: ['b'] }, metadata: { k: 'v' },
      extraBody: { templateName: 'other', timeout: null, network: { allowOut: ['z'] }, metadata: 7 },
    })
    expect(text(last())).toBe('{"templateName":"other","timeout":null,"metadata":7,"network":{"allowOut":["z"]}}')
    await sb.sandboxes.ref('sbx-9').exec('x', { timeout: 5, extraBody: { timeout: 9, command: ['true'] } })
    expect(last().json).toEqual({ command: ['true'], timeout: 9 })
    await sb.templates.build({ image: 'a', extraBody: { image: 'b', requestTimeout: 3 } }) // nothing in extraBody is dropped
    expect(last().json).toEqual({ image: 'b', requestTimeout: 3 })
  })

  it('a call without a body still sends none when extraBody is absent or empty', async () => {
    const s = sb.sandboxes.ref('sbx-9')
    for (const call of [() => s.freeze(), () => s.freeze({ extraBody: {} }), () => s.reset(), () => s.reset({ extraBody: {}, extraQuery: {} }),
      () => sb.sandboxes.freeze('sbx-9', { extraBody: {} }), () => sb.sandboxes.reset('sbx-9')]) {
      await call()
      expect(last().body.length).toBe(0)
      expect(last().headers['content-type']).toBeUndefined()
      expect(last().url).toBe(last().path) // the URL is unchanged
    }
    await s.reset({ extraBody: { mode: 'x' } })
    expect([text(last()), last().headers['content-type']]).toEqual(['{"mode":"x"}', 'application/json'])
    await s.resume({ extraBody: {} }) // 0.2 sent {} here and still does
    expect(text(last())).toBe('{}')
  })

  it('extraQuery reaches the two list calls, wins over the SDK\'s key, and null leaves the parameter out', async () => {
    await sb.sandboxes.list('running', { extraQuery: { limit: 5, cursor: 'abc' } })
    expect(last().url).toBe(`${BASE}/sandboxes?state=running&limit=5&cursor=abc`)
    await sb.sandboxes.list(['running', 'frozen'], { extraQuery: { state: 'exited' } })
    expect(last().url).toBe(`${BASE}/sandboxes?state=exited`)
    await sb.sandboxes.list('running', { extraQuery: { state: null } })
    expect(last().url).toBe(`${BASE}/sandboxes`)
    await sb.sandboxes.list(undefined, { extraQuery: { all: true } })
    expect(last().url).toBe(`${BASE}/sandboxes?all=true`)
    await sb.sandboxes.list('running')
    expect(last().url).toBe(`${BASE}/sandboxes?state=running`)
    await sb.templates.list({ extraQuery: { limit: 2, deep: false } })
    expect(last().url).toBe(`${BASE}/templates?limit=2&deep=false`)
    await sb.templates.list()
    expect(last().url).toBe(`${BASE}/templates`)
  })

  it('neither changes the retry class of a call', async () => {
    mock.state.cloneRetries = 1
    await sb.sandboxes.ref('sbx-9').clone({ extraBody: { a: 1 }, extraQuery: { q: 1 } })
    expect(reqs().map((r) => [r.url, text(r)])).toEqual(Array(2).fill([`${SB}/clone?q=1`, '{"version":0,"a":1}']))
  })
})

describe('lifetimes go on the wire as given', () => {
  it.each([[300, '300'], [1.5, '1.5'], [0, '0'], [0.25, '0.25'], [300.0, '300']])('%d → %s', async (n, bytes) => {
    const s = sb.sandboxes.ref('sbx-9')
    await s.setTimeout(n)
    expect(text(last())).toBe(`{"timeout":${bytes}}`)
    await sb.sandboxes.setTimeout('sbx-9', n)
    expect(text(last())).toBe(`{"timeout":${bytes}}`)
    await s.resume({ timeout: n })
    expect(text(last())).toBe(`{"timeout":${bytes}}`)
    await s.rollback({ timeout: n })
    expect(text(last())).toBe(`{"version":0,"timeout":${bytes}}`)
    await sb.sandboxes.create({ timeout: n })
    expect(text(last())).toBe(`{"templateName":"base","timeout":${bytes}}`)
  })

  it('NaN and infinities are refused client-side', async () => {
    const s = sb.sandboxes.ref('sbx-9')
    for (const bad of [Number.NaN, Infinity, -Infinity]) {
      for (const call of [() => s.setTimeout(bad), () => s.resume({ timeout: bad }), () => s.rollback({ timeout: bad }),
        () => sb.sandboxes.create({ timeout: bad }), () => sb.sandboxes.setTimeout('sbx-9', bad), () => sb.sandboxes.resume('sbx-9', { timeout: bad })]) {
        expect(await caught(call)).toBeInstanceOf(RangeError)
      }
    }
    expect(reqs()).toEqual([])
  })
})

describe('list results keep their envelope', () => {
  const rows = [{ id: 'sbx-1', template_id: 'tpl-base', state: 'running' }, { id: 'sbx-2', template_id: 'tpl-base', state: 'frozen' }]

  it('sandboxes.list() is still the array, with hasMore and raw', async () => {
    const list: ListResult<SandboxSummary> = await sb.sandboxes.list()
    expect(Array.isArray(list)).toBe(true)
    expect(Object.getPrototypeOf(list)).toBe(Array.prototype)
    expect(list).toEqual(rows) // equal to a plain array
    expect(list).toStrictEqual(rows)
    expect(rows).toEqual(list)
    expect([list.length, list[1].id, list.map((r) => r.id), [...list].length]).toEqual([2, 'sbx-2', ['sbx-1', 'sbx-2'], 2])
    expect(JSON.stringify(list)).toBe(JSON.stringify(rows))
    expect(Object.keys(list)).toEqual(['0', '1'])
    const seen: string[] = []
    for (const r of list) seen.push(r.id)
    for (const k in list) seen.push(k)
    expect(seen).toEqual(['sbx-1', 'sbx-2', '0', '1'])
    expect(list.hasMore).toBe(false)
    expect(list.raw).toEqual({ sandboxes: rows, hasMore: false })
    expect(Object.getOwnPropertyDescriptor(list, 'hasMore')!.enumerable).toBe(false)
    expect(Object.getOwnPropertyDescriptor(list, 'raw')!.enumerable).toBe(false)
  })

  it('hasMore follows the answer; a bare array is its own raw', async () => {
    mock.state.listShape = true
    const more = await sb.sandboxes.list()
    expect([more.hasMore, more.length]).toEqual([true, 2])
    expect(more.raw).toEqual({ sandboxes: rows, hasMore: true })
    mock.state.listShape = 'bare'
    const bare = await sb.sandboxes.list()
    expect(bare).toEqual(rows)
    expect([bare.hasMore, bare.raw]).toEqual([false, rows])
  })

  it('templates.list(): hasMore is false when the answer has none', async () => {
    const t = await sb.templates.list()
    const expected = [{ id: 'tpl-base', name: 'base', namespace: 'public', status: 'ready', can_create: true }]
    expect(t).toEqual(expected)
    expect([t.hasMore, t.raw]).toEqual([false, { templates: expected }])
    expect(JSON.stringify(t)).toBe(JSON.stringify(expected))
  })

  it('metrics() carries raw, on the handle and by id', async () => {
    const point = { timestamp: 't', timestampUnix: 1, cpuCount: 1, cpuUsedPct: 2.5, memUsed: 1, memTotal: 2, diskUsed: 3, diskTotal: 4 }
    for (const m of [await sb.sandboxes.ref('sbx-9').metrics(), await sb.sandboxes.metrics('sbx-9')]) {
      expect(m).toEqual([point])
      expect([m.raw, m.hasMore, Object.keys(m)]).toEqual([[point], false, ['0']])
    }
  })
})

describe('errors carry the answer', () => {
  it('a plain call: status, headers (case-insensitive) and the raw body', async () => {
    const e = await caught(sb.sandboxes.get('sbx-missing'))
    expect(e).toBeInstanceOf(NotFoundError)
    expect(e.status).toBe(404)
    expect(e.headers).toBeInstanceOf(Headers)
    expect([e.headers.get('X-Request-Id'), e.headers.get('x-request-id'), e.headers.get('Content-Type')]).toEqual(['req-1', 'req-1', 'application/json'])
    expect(e.body).toBe('{"detail":"sandbox not found"}')
    expect(e.detail).toEqual({ detail: 'sandbox not found' }) // detail stays the parsed form
    expect([e.message, String(e), e.requestId]).toEqual(['sandbox not found', 'NotFoundError: sandbox not found', 'req-1'])
    mock.state.resetRetries = 1
    const busy = await caught(sb.sandboxes.ref('sbx-9').reset({ waitOnBusy: false }))
    expect([busy.status, busy.headers.get('retry-after'), busy.body]).toEqual([503, '0', '{"detail":"storage busy"}'])
  })

  it('a body that is not JSON, and a 4xx without a class of its own', async () => {
    const http = (sb as unknown as { http: { request(p: string): Promise<unknown> } }).http
    const e = await caught(http.request('/errors/teapot'))
    expect(e.constructor).toBe(SbBoxError)
    expect([e.status, e.body, e.detail, e.headers.get('X-Teapot')]).toEqual([418, '<html>short and stout</html>', '<html>short and stout</html>', 'yes'])
    const v = await caught(http.request('/errors/422'))
    expect(v).toBeInstanceOf(ValidationError)
    expect(JSON.parse(v.body)).toEqual(v.detail)
  })

  it('streamed calls: SSE and file streams', async () => {
    const gone = sb.sandboxes.ref('sbx-missing')
    for (const run of [
      () => drain(gone.execStream('x')),
      () => gone.exec('x', { onStdout: () => undefined }),
      () => drain(gone.commands.ref('c').connect()),
      () => drain(gone.pty.ref('p').connect()),
      () => drain(gone.files.readStream('/f')),
      () => gone.files.read('/f'),
      () => gone.files.download('/f', join(dir, 'err.bin')),
      () => gone.files.download('/f', new Writable({ write(_c, _e, cb) { cb() } })),
      () => gone.files.write('/f', 'x'),
    ]) {
      const e = await caught(run)
      expect(e).toBeInstanceOf(NotFoundError)
      expect([e.status, e.body, e.headers.get('x-request-id')]).toEqual([404, '{"detail":"sandbox not found"}', 'req-1'])
    }
    const f = await caught(drain(sb.sandboxes.ref('sbx-9').files.readStream('/nope')))
    expect([f.status, f.body]).toEqual([404, '{"detail":"file not found"}'])
  })

  it('the keyless exchange', async () => {
    mock.state.oidc.status = 503
    for (const run of [() => exchangeOidcToken('tok-1', { baseUrl: mock.url }), () => SbBox.fromOidc('tok-1', { baseUrl: mock.url }).regions()]) {
      const e = await caught(run)
      expect(e).toBeInstanceOf(ServerError)
      expect([e.status, e.retryAfter, e.headers.get('Retry-After'), e.body]).toEqual([503, 5, '5', '{"detail":"come back"}'])
    }
    mock.state.oidc.status = 201
    const refused = await caught(exchangeOidcToken('tok-bad', { baseUrl: mock.url }))
    expect([refused.status, refused.body, refused.headers.get('content-type')]).toEqual([401, '{"detail":"token refused"}', 'application/json'])
  })

  it('an error not raised for a response has status 0, empty headers and an empty body', async () => {
    const dead = new SbBox({ apiKey: KEY, baseUrl: 'http://127.0.0.1:1', retries: 0 })
    const errors = [
      await caught(dead.regions()),
      new WaitTimeoutError('late'),
      new SbBoxError({ status: 0, message: 'x' }),
      await caught(new SbBox({ apiKey: KEY, baseUrl: mock.url, fetch: hang, timeout: 0.02, retries: 0 }).regions()),
    ]
    expect(errors[0]).toBeInstanceOf(SbBoxConnectionError)
    for (const e of errors) {
      expect(e.status).toBe(0)
      expect(e.headers).toBeInstanceOf(Headers)
      expect([[...e.headers], e.body]).toEqual([[], ''])
    }
  })

  it('headers and body are not in the message, and the key is not in them', async () => {
    const e = await caught(sb.sandboxes.get('sbx-missing'))
    expect(`${e.message} ${String(e)}`).not.toMatch(/req-1|\{/)
    expect(JSON.stringify([...e.headers]) + e.body).not.toContain(KEY)
    const leak = await caught((sb as unknown as { http: { request(p: string): Promise<unknown> } }).http.request('/errors/leak'))
    expect([leak.message, leak.body, leak.detail]).toEqual(['bad key gsk-REDACTED rejected', '{"detail":"bad key gsk-REDACTED rejected"}', { detail: 'bad key gsk-REDACTED rejected' }])
    const made = errorFromResponse(409, { detail: 'x' }, new Headers({ 'X-A': '1' }), '{"detail":"x"}')
    expect([made.headers.get('x-a'), made.body, errorFromResponse(409, { detail: 'x' }, new Headers()).body]).toEqual(['1', '{"detail":"x"}', ''])
  })
})

describe('redaction covers everything an error exposes', () => {
  /** Every form in which an error shows what it carries. */
  const exposed = (e: any): string => [ // eslint-disable-line @typescript-eslint/no-explicit-any
    e.message, String(e), inspect(e, { depth: 6 }), JSON.stringify(e), e.stack, e.code ?? '', e.requestId ?? '',
    JSON.stringify(e.detail), e.body, JSON.stringify([...e.headers]), inspect(e.detail, { depth: 6 }), JSON.stringify(e.field('seen') ?? null),
  ].join('\n')
  const paths = (s: Sandbox): Array<[string, () => Promise<unknown>]> => [
    ['plain call', () => s.refresh()],
    ['exec', () => s.exec('x')],
    ['SSE: execStream', () => drain(s.execStream('x'))],
    ['SSE: exec with callbacks', () => s.exec('x', { onStdout: () => undefined })],
    ['SSE: connect', () => drain(s.commands.ref('c').connect())],
    ['SSE: pty connect', () => drain(s.pty.ref('p').connect())],
    ['file stream', () => drain(s.files.readStream('/f'))],
    ['file read', () => s.files.read('/f')],
    ['download to a path', () => s.files.download('/f', join(dir, 'echo.bin'))],
    ['download to a stream', () => s.files.download('/f', new Writable({ write(_c, _e, cb) { cb() } }))],
    ['file write', () => s.files.write('/f', 'x')],
  ]

  it.each(paths(new SbBox({ apiKey: KEY, baseUrl: 'http://unused.invalid' }).sandboxes.ref('x')).map(([n], i) => [n, i] as const))(
    '%s: a key echoed in a nested JSON detail and in a header', async (_name, i) => {
      const e = await caught(paths(sb.sandboxes.ref('sbx-echo'))[i][1])
      expect(e.status).toBe(403)
      expect(exposed(e)).not.toContain(KEY)
      expect(exposed(e)).not.toContain('gsk-test')
      expect(e.message).toBe('key gsk-REDACTED may not do this')
      expect(e.code).toBe('denied:gsk-REDACTED')
      expect(e.detail).toEqual({ detail: { code: 'denied:gsk-REDACTED', message: 'key gsk-REDACTED may not do this', seen: ['first gsk-REDACTED', { deep: 'gsk-REDACTED', n: 1 }], ok: true } })
      expect(JSON.parse(e.body)).toEqual(e.detail)
      expect([e.headers.get('x-echo-key'), e.headers.get('X-Request-Id'), e.requestId]).toEqual(['gsk-REDACTED', 'req-gsk-REDACTED', 'req-gsk-REDACTED'])
      expect(e.headers.get('content-type')).toBe('application/json') // other headers are carried as they are
    })

  it.each(paths(new SbBox({ apiKey: KEY, baseUrl: 'http://unused.invalid' }).sandboxes.ref('x')).map(([n], i) => [n, i] as const))(
    '%s: a key echoed in a plain-text body', async (_name, i) => {
      const e = await caught(paths(sb.sandboxes.ref('sbx-echotext'))[i][1])
      expect(e).toBeInstanceOf(ValidationError)
      expect(exposed(e)).not.toContain('gsk-test')
      expect([e.body, e.detail, e.message]).toEqual(Array(3).fill('rejected key gsk-REDACTED\n'))
      expect(e.headers.get('x-echo-key')).toBe('Bearer gsk-REDACTED')
    })

  it('the client\'s own key is replaced even when it does not look like gsk-…', async () => {
    const own = 'custom-0123456789abcdef'
    const c = new SbBox({ apiKey: own, baseUrl: mock.url })
    for (const id of ['sbx-echo', 'sbx-echotext']) {
      for (const [, run] of paths(c.sandboxes.ref(id))) {
        const e = await caught(run)
        expect(exposed(e)).not.toContain(own)
        expect(exposed(e)).not.toContain('custom-0123')
        expect(e.body).toContain('[redacted]')
        expect(e.headers.get('x-echo-key')).toMatch(/^(Bearer )?\[redacted\]$/)
      }
    }
    expect(last().headers['x-api-key']).toBe(own) // the key itself still goes on the wire
  })

  it('the keyless exchange: the OIDC token and any key', async () => {
    const token = 'tok-echo-eyJhbGciOiJSUzI1NiJ9.payload.signature'
    for (const run of [() => exchangeOidcToken(token, { baseUrl: mock.url }), () => SbBox.fromOidc(token, { baseUrl: mock.url }).regions(),
      () => SbBox.fromOidc(() => token, { baseUrl: mock.url }).sandboxes.ref('sbx-9').exec('x')]) {
      const e = await caught(run)
      expect(e.status).toBe(401)
      const all = exposed(e)
      expect(all).not.toContain(token)
      expect(all).not.toContain('tok-echo')
      expect(all).not.toContain('gsk-test')
      expect(e.detail).toEqual({ detail: { code: 'refused:[redacted]', message: 'token [redacted] refused', tokens: ['[redacted]', { again: '[redacted]' }], key: 'gsk-REDACTED' } })
      expect(JSON.parse(e.body)).toEqual(e.detail)
      expect([e.headers.get('x-echo-token'), e.headers.get('x-echo-key'), e.code]).toEqual(['[redacted]', 'gsk-REDACTED', 'refused:[redacted]'])
      expect(e.message).toMatch(/^token \[redacted\] refused \(the OIDC token was refused/)
    }
    // A key obtained by an exchange is the client's own too.
    const c = SbBox.fromOidc('tok-1', { baseUrl: mock.url })
    const e = await caught(c.sandboxes.ref('sbx-echo').refresh())
    expect(mock.state.oidc.issued).toEqual(['gsk-key-1'])
    expect(exposed(e)).not.toContain('gsk-key-1')
  })

  it('a key obtained by an exchange that does not look like gsk-… is replaced in every field', async () => {
    mock.state.oidc.keyPrefix = 'xchg-live-key-'
    const c = SbBox.fromOidc(() => 'tok-1', { baseUrl: mock.url })
    for (const id of ['sbx-echo', 'sbx-echotext']) {
      for (const [, run] of paths(c.sandboxes.ref(id))) {
        const e = await caught(run)
        expect(exposed(e)).not.toContain('xchg-live')
        expect(e.body).toContain('[redacted]')
        expect(e.headers.get('x-echo-key')).toMatch(/^(Bearer )?\[redacted\]$/)
        if (id === 'sbx-echo') {
          expect(e.detail).toEqual({ detail: { code: 'denied:[redacted]', message: 'key [redacted] may not do this', seen: ['first [redacted]', { deep: '[redacted]', n: 1 }], ok: true } })
          expect([e.message, e.code, e.requestId]).toEqual(['key [redacted] may not do this', 'denied:[redacted]', 'req-[redacted]'])
        } else {
          expect([e.body, e.detail, e.message]).toEqual(Array(3).fill('rejected key [redacted]\n'))
        }
      }
    }
    expect(mock.state.oidc.issued).toEqual(['xchg-live-key-1'])
    expect(last().headers['x-api-key']).toBe('xchg-live-key-1')
    const sse = await caught(c.sandboxes.ref('sbx-9').exec(['leak'], { onStdout: () => undefined }))
    expect([sse.message, sse.detail.error]).toEqual(['agent said [redacted]', 'agent said [redacted]'])
  })

  it('errors made from an SSE error event', async () => {
    const s = sb.sandboxes.ref('sbx-9')
    for (const [cmd, status] of [[['leak'], 0], [['leak', 'late'], 408]] as const) {
      const e = await caught(s.exec([...cmd], { onStdout: () => undefined }))
      expect(e.status).toBe(status)
      expect(exposed(e)).not.toContain('gsk-test')
      expect([e.message, e.detail.error]).toEqual(['agent said gsk-REDACTED', 'agent said gsk-REDACTED'])
    }
    const own = 'custom-0123456789abcdef'
    const e = await caught(new SbBox({ apiKey: own, baseUrl: mock.url }).sandboxes.ref('sbx-9').exec(['leak'], { onStderr: () => undefined }))
    expect(exposed(e)).not.toContain(own)
    expect(e.message).toBe('agent said [redacted]')
  })

  it('a credential in the runtime\'s own error does not ride along as the cause', async () => {
    const own = 'custom-0123456789abcdef'
    const failing: typeof fetch = async (_u, i) => {
      const sent = new Headers(i?.headers).get('x-api-key')
      throw Object.assign(new TypeError(`fetch failed for key ${sent}`), { cause: Object.assign(new Error(`socket closed after ${sent}`), { code: 'ECONNRESET' }) })
    }
    for (const key of [KEY, own]) {
      const s = new SbBox({ apiKey: key, baseUrl: mock.url, retries: 0, fetch: failing }).sandboxes.ref('sbx-9')
      for (const run of [() => s.refresh(), () => s.exec('x')]) {
        const e = await caught(run)
        expect(e).toBeInstanceOf(SbBoxConnectionError)
        expect(inspect(e, { depth: 6 }) + e.stack + e.message + e.cause.message + e.cause.stack + e.cause.cause.message).not.toContain(key)
        expect([e.cause.name, e.cause.cause.code]).toEqual(['TypeError', 'ECONNRESET'])
      }
    }
    // Nothing to redact: the runtime's error is the cause, as it is.
    const plain = new TypeError('fetch failed')
    const e = await caught(new SbBox({ apiKey: KEY, baseUrl: mock.url, retries: 0, fetch: async () => { throw plain } }).regions())
    expect(e.cause).toBe(plain)
  })

  it('a response that echoes no credential is carried byte for byte', async () => {
    const e = await caught(sb.sandboxes.get('sbx-missing'))
    expect(e.body).toBe('{"detail":"sandbox not found"}')
    expect(e.detail).toEqual({ detail: 'sandbox not found' })
    expect([...e.headers].filter(([k]) => k !== 'date')).toEqual([
      ['connection', 'keep-alive'], ['content-type', 'application/json'], ['keep-alive', 'timeout=5'], ['transfer-encoding', 'chunked'], ['x-request-id', 'req-1'],
    ])
    const http = (sb as unknown as { http: { request(p: string): Promise<unknown> } }).http
    const t = await caught(http.request('/errors/teapot'))
    expect([t.body, t.detail]).toEqual(['<html>short and stout</html>', '<html>short and stout</html>'])
    const raw = { detail: { code: 'x', list: ['gsk is a prefix, gsk- alone is not a key', { n: 1 }] } }
    const made = errorFromResponse(409, raw, new Headers({ 'X-A': 'gsk' }), JSON.stringify(raw))
    expect(made.detail).toBe(raw) // not even copied
    expect([made.body, made.headers.get('x-a')]).toEqual([JSON.stringify(raw), 'gsk'])
  })

  it('redact() takes extra secrets and leaves short ones alone', () => {
    expect(redact('a gsk-abc.def b sekret-12345 c', ['sekret-12345', undefined, 'a'])).toBe('a gsk-REDACTED b [redacted] c')
    expect(new TemplateBuildError('tpl-1', `pull failed with ${KEY}`).buildError).toBe('pull failed with gsk-REDACTED')
  })
})

describe('fixes', () => {
  it('a redirect is an error, not a result: not followed, never retried', async () => {
    const e = await caught(sb.sandboxes.get('sbx-moved')) // a read: retried on 502/503/504, not on this
    expect(e.constructor).toBe(SbBoxError) // the base class, no subclass
    expect(e.status).toBe(307)
    expect(e.headers.get('Location')).toBe(`${mock.url}/followed`)
    expect([e.requestId, e.message, e.body]).toEqual(['req-307', 'HTTP 307', ''])
    expect(wire()).toEqual(['GET /sandboxes/sbx-moved'])

    const s = sb.sandboxes.ref('sbx-moved')
    const calls: Array<() => Promise<unknown>> = [
      () => s.exec('x'),
      () => drain(s.execStream('x')),
      () => s.files.read('/f'),
      () => drain(s.files.readStream('/f')),
      () => s.files.download('/f', join(dir, 'moved.bin')),
      () => s.files.write('/f', 'x'),
      () => s.resume(),
      () => s.reset(),
      () => s.kill(),
      () => drain(s.commands.ref('c').connect()),
      () => s.commands.ref('c').result(), // a 3xx from the stream is not "no stream": no wait follows
    ]
    for (const call of calls) {
      reqs().length = 0
      const err = await caught(call)
      expect(err.constructor).toBe(SbBoxError)
      expect(err.status).toBe(307)
      expect(reqs().length).toBe(1)
      expect(wire()[0]).not.toContain('/followed')
    }
    expect(readdirSync(dir).filter((f) => f.startsWith('moved'))).toEqual([])
  })

  it.each([300, 301, 302, 303, 304, 308])('every 3xx is the general error (%i)', async (status) => {
    const http = (sb as unknown as { http: { request(p: string, o: object): Promise<unknown> } }).http
    const e = await caught(http.request('/errors/redirect', { query: { status }, retry: true }))
    expect(e.constructor).toBe(SbBoxError)
    expect(e.status).toBe(status)
    expect(reqs().length).toBe(1)
    expect(errorFromResponse(status, undefined, new Headers()).constructor).toBe(SbBoxError)
  })

  it('a fetch the caller supplies is told not to follow, and a 3xx it hands back is raised', async () => {
    const seen: Array<RequestRedirect | undefined> = []
    const own = new SbBox({ apiKey: KEY, baseUrl: mock.url, fetch: (u, i) => { seen.push(i?.redirect); return realFetch(u, i) } })
    expect((await caught(own.sandboxes.get('sbx-moved'))).status).toBe(307)
    await own.sandboxes.ref('sbx-9').exec('x')
    expect(seen).toEqual(['manual', 'manual'])
    const canned = new SbBox({ apiKey: KEY, baseUrl: mock.url, fetch: async () => new Response('', { status: 302, headers: { Location: 'https://elsewhere.test/' } }) })
    const e = await caught(canned.regions())
    expect([e.constructor, e.status, e.headers.get('location')]).toEqual([SbBoxError, 302, 'https://elsewhere.test/'])
  })

  it('the keyless exchange does not follow a redirect either', async () => {
    mock.state.oidc.status = 307
    const e = await caught(exchangeOidcToken('tok-1', { baseUrl: mock.url }))
    expect([e.constructor, e.status]).toEqual([SbBoxError, 307])
    expect(e.headers.get('location')).toMatch(/\/api\/oidc\/followed$/)
    expect(mock.state.oidc.exchanges.length).toBe(1)
    expect(reqs().map((r) => r.path)).toEqual(['/api/oidc/exchange'])
  })

  it('connect() on a stream that does not exist is NotFoundError, at the first read', async () => {
    const s = sb.sandboxes.ref('sbx-9')
    const it = s.commands.ref('bg-gone').connect()
    expect(reqs()).toEqual([]) // lazy: the request goes out on the first iteration
    const e = await caught(it.next())
    expect(e).toBeInstanceOf(NotFoundError)
    expect([e.status, e.message]).toEqual([404, 'command not found'])
    expect(wire()).toEqual(['GET /sandboxes/sbx-9/commands/bg-gone/connect'])
    expect(await caught(drain(sb.sandboxes.ref('sbx-missing').commands.ref('bg-1').connect()))).toBeInstanceOf(NotFoundError)
  })

  it('result() leaves a missing stream to wait()', async () => {
    const s = sb.sandboxes.ref('sbx-9')
    // The stream is gone but the exit status is still held: result() reports it, as in 0.2.
    expect(await s.commands.ref('bg-reaped').result()).toEqual({ stdout: '', stderr: '', exitCode: 7 })
    // Unknown to wait as well: NotFoundError.
    expect(await caught(s.commands.ref('bg-gone').result())).toBeInstanceOf(NotFoundError)
    expect(wire().slice(-2)).toEqual(['GET /sandboxes/sbx-9/commands/bg-gone/connect', 'POST /sandboxes/sbx-9/commands/bg-gone/wait'])
  })

  it('fromSeq 0 is a position', async () => {
    const cmd = sb.sandboxes.ref('sbx-9').commands.ref('bg-1')
    const C = `${SB}/commands/bg-1/connect`
    await drain(cmd.connect({ fromSeq: 0 }))
    expect([last().url, mock.state.connectFromSeq]).toEqual([`${C}?from_seq=0`, '0'])
    await drain(cmd.connect())
    expect([last().url, mock.state.connectFromSeq]).toEqual([C, null])
    await drain(cmd.connect({ fromSeq: undefined }))
    expect(last().url).toBe(C)
    await drain(cmd.connect({ fromSeq: 17 }))
    expect(last().url).toBe(`${C}?from_seq=17`)
    await cmd.result({ fromSeq: 0 })
    expect(reqs().filter((r) => r.path === C).at(-1)!.url).toBe(`${C}?from_seq=0`)
  })

  describe('download to a path', () => {
    let d: string
    beforeEach(() => { d = mkdtempSync(join(dir, 'dl-')) })
    const s = () => sb.sandboxes.ref('sbx-9')

    it('a failed download leaves nothing behind', async () => {
      const dest = join(d, 'out.bin')
      expect(await caught(s().files.download('/missing', dest))).toBeInstanceOf(NotFoundError)
      expect(readdirSync(d)).toEqual([]) // no empty file, no temporary file
      const e = await caught(s().files.download('/broken', dest))
      expect(e).toBeInstanceOf(SbBoxConnectionError)
      expect(readdirSync(d)).toEqual([]) // no partial file
    })

    it('a file already at the destination keeps its content on failure', async () => {
      const dest = join(d, 'out.bin')
      writeFileSync(dest, 'previous')
      expect(await caught(s().files.download('/broken', dest))).toBeInstanceOf(SbBoxConnectionError)
      expect(await caught(s().files.download('/missing', dest))).toBeInstanceOf(NotFoundError)
      expect(readFileSync(dest, 'utf8')).toBe('previous')
      expect(readdirSync(d)).toEqual(['out.bin'])
    })

    it('writes to <dest>.<random>.part beside the destination and renames on success', async () => {
      const dest = join(d, 'out.bin')
      writeFileSync(dest, 'previous')
      chmodSync(dest, 0o640)
      const done = s().files.download('/gated', dest)
      await vi.waitFor(() => {
        expect(mock.state.gated.length).toBe(1)
        expect(readdirSync(d).length).toBe(2)
      })
      const part = readdirSync(d).find((f) => f !== 'out.bin')!
      expect(part).toMatch(/^out\.bin\.[0-9a-f]{12}\.part$/)
      expect(readFileSync(dest, 'utf8')).toBe('previous') // untouched until the whole file has arrived
      mock.state.gated[0].end('second')
      expect(await done).toBe(12)
      expect(readFileSync(dest, 'utf8')).toBe('first,second')
      expect(readdirSync(d)).toEqual(['out.bin'])
      expect(statSync(dest).mode & 0o777).toBe(0o640) // a replaced file keeps its permissions

      mock.state.files.set('/big', Buffer.from('0123456789'.repeat(100_000)))
      expect(await s().files.download('/big', join(d, 'new.bin'))).toBe(1_000_000)
      expect(readFileSync(join(d, 'new.bin')).equals(mock.state.files.get('/big')!)).toBe(true)
      expect(readdirSync(d).sort()).toEqual(['new.bin', 'out.bin'])
    })

    it('a failure mid-way removes the temporary file', async () => {
      const dest = join(d, 'out.bin')
      const done = caught(s().files.download('/gated', dest))
      await vi.waitFor(() => {
        expect(mock.state.gated.length).toBe(1)
        expect(readdirSync(d).length).toBe(1)
      })
      expect(readdirSync(d)[0]).toMatch(/^out\.bin\.[0-9a-f]{12}\.part$/)
      mock.state.gated[0].destroy()
      expect(await done).toBeInstanceOf(SbBoxConnectionError)
      expect(readdirSync(d)).toEqual([])
    })

    it('writes through a symlink', async () => {
      mock.state.files.set('/f', Buffer.from('data'))
      writeFileSync(join(d, 'real.bin'), 'old')
      symlinkSync(join(d, 'real.bin'), join(d, 'link.bin'))
      expect(await s().files.download('/f', join(d, 'link.bin'))).toBe(4)
      expect(readFileSync(join(d, 'real.bin'), 'utf8')).toBe('data')
      expect(readdirSync(d).sort()).toEqual(['link.bin', 'real.bin'])
    })

    it('a stream you pass in is written as the bytes arrive and left to you', async () => {
      const parts: string[] = []
      const sink = new Writable({ write(c, _e, cb) { parts.push(String(c)); cb() } })
      expect(await caught(s().files.download('/broken', sink))).toBeInstanceOf(SbBoxConnectionError)
      expect(parts.join('')).toBe('partial')
      expect(sink.destroyed).toBe(false)
    })
  })
})

describe('unchanged for 0.2 callers', () => {
  it('the requests are byte-for-byte what they were', async () => {
    const s = await sb.sandboxes.create({ template: 'py312', timeout: 3600 })
    expect([last().url, text(last())]).toEqual([`${BASE}/sandboxes`, '{"templateName":"py312","timeout":3600}'])
    await s.resume({ timeout: 600 })
    expect(text(last())).toBe('{"timeout":600}')
    await s.resume()
    expect(text(last())).toBe('{}')
    await s.setTimeout(0)
    expect(text(last())).toBe('{"timeout":0}')
    await s.reset()
    expect([last().url, last().body.length]).toEqual([`${BASE}/sandboxes/sbx-1/reset`, 0])
    await s.exec('x')
    expect(text(last())).toBe('{"command":["/bin/sh","-c","x"],"timeout":60}')
    await sb.templates.build({ name: 'n', image: 'i', cpuCount: 2 })
    expect(text(last())).toBe('{"name":"n","image":"i","cpuCount":2}')
    const events: ExecEvent[] = await drain((await s.commands.start('x')).connect())
    expect(events.length).toBe(4)
    expect(last().url).toBe(`${BASE}/sandboxes/sbx-1/commands/bg-1/connect`)
  })
})

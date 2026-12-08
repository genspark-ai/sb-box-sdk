/**
 * The rules added in 0.3.1 (API.md, "Rules added in 0.3.1"): a stream ends when its consumer
 * does — observed on the mock, which records every response the client closed before the
 * server had finished it — and the silence bound on command and PTY streams.
 */
import { readFileSync } from 'node:fs'
import { join } from 'node:path'
import type { AddressInfo } from 'node:net'
import { Writable } from 'node:stream'
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest'
import { WebSocketServer, type WebSocket as ServerSocket } from 'ws'
import {
  parseSse, ResultUnknownError, SbBox, SbBoxConnectionError, type Sandbox, type SbBoxStream,
} from '../src/index.js'
import { Http, SDK_VERSION } from '../src/http.js'
import { KEY, startMock } from './mock-server.js'

let mock: Awaited<ReturnType<typeof startMock>>
/** One long-running call at a time: a stream that kept its connection slot makes the next call fail fast. */
let sb: SbBox
let s: Sandbox

beforeAll(async () => {
  mock = await startMock()
  sb = new SbBox({ apiKey: KEY, baseUrl: mock.url, longLimits: { maxConnections: 1 }, poolTimeout: 0.2 })
  s = sb.sandboxes.ref('sbx-9')
})
afterAll(() => mock.close())
beforeEach(() => {
  const st = mock.state
  for (const h of [...st.hangs, ...st.gated]) h.destroy()
  st.hangs.length = 0
  st.gated.length = 0
  st.requests.length = 0
  st.dropped.length = 0
  st.files.clear()
})

const P = '/sandboxes/sbx-9'
const wire = () => mock.state.requests.map((r) => `${r.method} ${r.path.replace('/api/sb-box/v1', '')}`)
const caught = async (p: Promise<unknown> | (() => Promise<unknown>)): Promise<any> => // eslint-disable-line @typescript-eslint/no-explicit-any
  (typeof p === 'function' ? p() : p).then(() => { throw new Error('expected the call to fail') }, (e: unknown) => e)
const pause = (ms: number) => new Promise((r) => setTimeout(r, ms))
/** Fails when `p` has not settled within `ms`: "before control returns" must not mean "at the next byte". */
const soon = <T>(p: Promise<T>, ms = 1000): Promise<T> => Promise.race([p, pause(ms).then(() => { throw new Error(`still pending after ${ms} ms`) })])
/** The client closed exactly one response, the one at `path`, and its connection slot is free again. */
const released = async (path: string) => {
  // The slot is back when the call returns: with one slot and a 0.2 s pool wait this would fail.
  expect((await s.exec('echo ok')).exitCode).toBe(0)
  await vi.waitFor(() => expect(mock.state.dropped).toEqual([path]))
}

type Open = () => SbBoxStream<unknown>
/** Every streamed call, against a server that sends something and then keeps the response open and silent. */
const held: Array<[string, string, Open]> = [
  ['execStream', `${P}/sse/exec`, () => s.execStream(['hold'])],
  ['commands connect', `${P}/commands/bg-hold/connect`, () => s.commands.ref('bg-hold').connect()],
  ['pty connect', `${P}/pty/pty-hold/connect`, () => s.pty.ref('pty-hold').connect()],
  ['files.readStream', `${P}/files/stream`, () => s.files.readStream('/gated')],
]
/** How many items a held stream delivers before it goes silent. */
const before = (name: string) => (name === 'files.readStream' ? 1 : 2)

describe('version', () => {
  it('is 0.3.1', async () => {
    expect(SDK_VERSION).toBe('0.3.1')
    expect(JSON.parse(readFileSync(join(__dirname, '..', 'package.json'), 'utf8')).version).toBe('0.3.1')
    await sb.regions()
    expect(mock.state.requests.at(-1)!.headers['user-agent']).toMatch(/^sbbox-typescript-sdk\/0\.3\.1 /)
  })
})

describe.each(held)('a stream ends when its consumer does: %s', (name, path, open) => {
  it('break after the first event', async () => {
    let n = 0
    for await (const _ev of open()) { n++; break }
    expect(n).toBe(1)
    await released(path)
  })

  it('a throw inside the loop', async () => {
    const e = await caught(async () => { for await (const _ev of open()) throw new Error('boom') })
    expect(e.message).toBe('boom')
    await released(path)
  })

  it('return() on the iterator', async () => {
    const it = open()
    expect((await it.next()).done).toBe(false)
    expect(await it.return('bye')).toEqual({ done: true, value: 'bye' })
    await released(path)
  })

  it('throw() on the iterator', async () => {
    const it = open()
    await it.next()
    expect((await caught(it.throw(new Error('mine')))).message).toBe('mine')
    await released(path)
  })

  it('return() while a read is waiting for data does not wait for the next byte', async () => {
    const it = open()
    for (let i = 0; i < before(name); i++) expect((await it.next()).done).toBe(false)
    const waiting = it.next() // the server is silent now
    await pause(30)
    await soon(it.return(undefined))
    expect(await soon(waiting)).toEqual({ done: true, value: undefined }) // not an error: the consumer ended it
    await released(path)
  })

  it('close(), twice, also while a read is waiting; iterating after it yields nothing', async () => {
    const it = open()
    await it.next()
    const waiting = name === 'files.readStream' ? it.next() : undefined
    const first = it.close()
    await soon(Promise.all([first, it.close()]))
    await it.close()
    await it.return(undefined)
    if (waiting) expect(await soon(waiting)).toEqual({ done: true, value: undefined })
    await released(path)
    const sent = mock.state.requests.length
    expect(await it.next()).toEqual({ done: true, value: undefined })
    const more: unknown[] = []
    for await (const ev of it) more.push(ev)
    expect(more).toEqual([])
    expect(mock.state.requests.length).toBe(sent) // and nothing was sent again
    expect(mock.state.dropped).toEqual([path])
  })

  it('close() with unread data still buffered', async () => {
    if (name !== 'commands connect') return // the one mock stream that keeps sending: bg-drip
    const it = s.commands.ref('bg-drip').connect()
    await it.next()
    await pause(200) // several chunks have arrived and nobody is reading
    await soon(it.close())
    await released(`${P}/commands/bg-drip/connect`)
  })

  it('closed before the first iteration: no request at all', async () => {
    const it = open()
    await it.close()
    expect(await it.next()).toEqual({ done: true, value: undefined })
    const viaReturn = open()
    await viaReturn.return(undefined)
    for await (const _ev of viaReturn) throw new Error('nothing to iterate')
    expect(wire()).toEqual([])
  })

  it('await using (where the runtime has Symbol.asyncDispose)', async () => {
    const dispose = (Symbol as { asyncDispose?: symbol }).asyncDispose
    if (dispose === undefined) return
    const it = open() as SbBoxStream<unknown> & Record<symbol, () => Promise<void>>
    await it.next()
    await it[dispose]()
    await released(path)
  })
})

describe('a stream that reaches its end', () => {
  it('gives its slot back, and closing it afterwards is harmless', async () => {
    mock.state.files.set('/f', Buffer.from('data'))
    const streams: Array<[() => SbBoxStream<unknown>, number]> = [
      [() => s.execStream('echo hi'), 4], [() => s.commands.ref('bg-1').connect(), 4], [() => s.pty.ref('pty-1').connect(), 2], [() => s.files.readStream('/f'), 1],
    ]
    for (const [open, count] of streams) {
      const it = open()
      const got: unknown[] = []
      for await (const ev of it) got.push(ev)
      expect(got.length).toBe(count)
      await it.close()
      await it.close()
      expect(await it.next()).toEqual({ done: true, value: undefined })
      expect((await s.exec('echo ok')).exitCode).toBe(0)
    }
    expect(mock.state.dropped).toEqual([]) // the server finished every one of them
  })

  it('an error from the stream ends it: the slot is free and it yields nothing more', async () => {
    const it = sb.sandboxes.ref('sbx-missing').execStream('x')
    expect((await caught(it.next())).status).toBe(404)
    expect(await it.next()).toEqual({ done: true, value: undefined })
    await it.close()
    expect((await s.exec('echo ok')).exitCode).toBe(0)
    expect(wire().filter((w) => w.includes('sbx-missing')).length).toBe(1)
  })
})

describe('a throw inside a callback', () => {
  it.each([
    ['sync', () => { throw new Error('cb') }],
    ['async', async () => { await pause(1); throw new Error('cb') }],
  ])('exec with a %s onStdout that throws', async (_kind, onStdout) => {
    expect((await caught(s.exec(['hold'], { onStdout }))).message).toBe('cb')
    await released(`${P}/sse/exec`)
  })

  it.each([
    ['onStdout', { onStdout: () => { throw new Error('cb') } }],
    ['onStderr', { onStderr: async () => { throw new Error('cb') } }],
  ])('result() with an %s that throws: the stream is closed and no wait is sent', async (_which, handlers) => {
    const cmd = s.commands.ref('bg-hold')
    expect((await caught(cmd.result(handlers))).message).toBe('cb')
    expect(wire()).toEqual([`GET ${P}/commands/bg-hold/connect`])
    await released(`${P}/commands/bg-hold/connect`)
  })

  it('download into a stream whose write fails', async () => {
    for (const sink of [
      new WritableStream<Uint8Array>({ write() { throw new Error('sink') } }),
      { write() { throw new Error('sink') }, once() { /* never */ }, removeListener() { /* never */ } },
      new Writable({ highWaterMark: 1, write(_c, _e, cb) { cb(new Error('sink')) } }),
    ]) {
      mock.state.dropped.length = 0
      expect((await caught(s.files.download('/gated', sink))).message).toBe('sink')
      await released(`${P}/files/stream`)
    }
  })

  it('parseSse on a response body: leaving the loop cancels the body', async () => {
    const http = (sb as unknown as { http: Http }).http
    const res = await http.raw(`${P}/commands/bg-hold/connect`, { long: true, timeout: 3600, bodyDeadline: false })
    for await (const _m of parseSse(res.body!)) break
    await released(`${P}/commands/bg-hold/connect`)
  })
})

describe('the WebSocket terminal', () => {
  let wss: WebSocketServer
  let sockets: ServerSocket[]
  let closed: number
  let ws: SbBox
  beforeAll(async () => {
    wss = new WebSocketServer({ port: 0, host: '127.0.0.1' })
    await new Promise((r) => wss.once('listening', r))
    wss.on('connection', (sock) => {
      sockets.push(sock)
      sock.on('close', () => { closed++ })
      sock.on('message', () => { // the start frame: answer with output
        sock.send(JSON.stringify({ type: 'stdout', data: '$ ', seq: 1 }))
        sock.send(JSON.stringify({ type: 'stdout', data: 'ls', seq: 2 }))
      })
    })
    ws = new SbBox({ apiKey: KEY, baseUrl: `http://127.0.0.1:${(wss.address() as AddressInfo).port}/api/sb-box/v1` })
  })
  afterAll(() => new Promise((r) => { for (const c of wss.clients) c.terminate(); wss.close(() => r(undefined)) }))
  beforeEach(() => { sockets = []; closed = 0 })

  it('a handler that throws closes the socket and reports to onError', async () => {
    const seen: string[] = []
    const errors: string[] = []
    await ws.sandboxes.ref('sbx-9').pty.connectWs({}, {
      onData: (d) => { seen.push(d); throw new Error(`cannot draw ${KEY}`) },
      onError: (e) => { errors.push(e) },
    })
    await vi.waitFor(() => expect(closed).toBe(1))
    expect(seen.length).toBeGreaterThanOrEqual(1)
    expect(errors[0]).toBe('handler failed: cannot draw gsk-REDACTED')
  })

  it('close() ends it; closing twice is harmless', async () => {
    const seen: string[] = []
    const term = await ws.sandboxes.ref('sbx-9').pty.connectWs({}, { onData: (d) => { seen.push(d) } })
    await vi.waitFor(() => expect(seen).toEqual(['$ ', 'ls']))
    term.close()
    term.close()
    await vi.waitFor(() => expect(closed).toBe(1))
    sockets[0].send(JSON.stringify({ type: 'stdout', data: 'late' }), () => undefined)
    await pause(30)
    expect(seen).toEqual(['$ ', 'ls']) // nothing after the close
  })
})

describe('iterating a command stream does not keep its output', () => {
  it('connect() keeps nothing on the handle, however long the stream', async () => {
    for (const cmd of [s.commands.ref('bg-1'), await s.commands.start('job')]) {
      const seen: string[] = []
      for await (const ev of cmd.connect()) if (ev.kind === 'stdout' || ev.kind === 'stderr') seen.push(ev.data ?? '')
      expect(seen).toEqual(['bg\n', 'warn']) // the consumer got every chunk
      expect([cmd.stdout, cmd.stderr]).toEqual(['', ''])
      expect(JSON.stringify(cmd)).not.toMatch(/bg\\n|warn/) // not under any other field either
    }
    const long = s.commands.ref('bg-drip')
    let chunks = 0
    for await (const ev of long.connect()) {
      if (ev.kind === 'stdout') chunks++
      expect([long.stdout, long.stderr]).toEqual(['', '']) // not while iterating either
    }
    expect(chunks).toBe(12)
    expect(long.stdout).toBe('')
  })

  it('result() is the call that collects: it returns everything and leaves it on the handle', async () => {
    const cmd = s.commands.ref('bg-1')
    for await (const _ev of cmd.connect()) { /* a plain iteration first: it must not show up below */ }
    const seen: string[] = []
    const r = await cmd.result({ onStdout: (d) => { seen.push(d) } })
    expect(r).toEqual({ stdout: 'bg\n', stderr: 'warn', exitCode: 7 })
    expect(seen).toEqual(['bg\n'])
    expect([cmd.stdout, cmd.stderr]).toEqual(['bg\n', 'warn'])
    expect(await cmd.result()).toEqual({ stdout: 'bg\n', stderr: 'warn', exitCode: 7 }) // each call returns what it collected
    expect([cmd.stdout, cmd.stderr]).toEqual(['bg\n', 'warn'])
    for await (const _ev of cmd.connect()) { /* and iterating afterwards leaves the handle as result() left it */ }
    expect([cmd.stdout, cmd.stderr]).toEqual(['bg\n', 'warn'])
    const drip = await s.commands.ref('bg-drip').result()
    expect(drip.stdout).toBe('1;2;3;4;5;6;7;8;9;10;11;12;')
  })

  it('execStream and a terminal\'s connect keep nothing either (as before)', async () => {
    const sandbox = sb.sandboxes.ref('sbx-9')
    const before = JSON.stringify(sandbox)
    for await (const _ev of sandbox.execStream('echo hi')) { /* drain */ }
    expect(JSON.stringify(sandbox)).toBe(before)
    const pty = sandbox.pty.ref('pty-1')
    const shape = JSON.stringify(pty)
    for await (const _ev of pty.connect()) { /* drain */ }
    expect(JSON.stringify(pty)).toBe(shape)
  })
})

describe('a silence bound on command and PTY streams', () => {
  const drain = async <T>(it: AsyncIterable<T>): Promise<T[]> => { const out: T[] = []; for await (const x of it) out.push(x); return out }
  const timers = async (run: () => Promise<unknown>): Promise<unknown[]> => {
    const spy = vi.spyOn(globalThis, 'setTimeout')
    try {
      await run()
      return spy.mock.calls.map((c) => c[1])
    } finally {
      spy.mockRestore()
    }
  }
  const calls: Array<[string, (requestTimeout?: number) => Promise<unknown>, string]> = [
    ['commands connect', (t) => drain(s.commands.ref('bg-1').connect({ requestTimeout: t })), `${P}/commands/bg-1/connect`],
    ['commands connect with fromSeq', (t) => drain(s.commands.ref('bg-1').connect({ fromSeq: 0, requestTimeout: t })), `${P}/commands/bg-1/connect?from_seq=0`],
    ['result', (t) => s.commands.ref('bg-1').result({ requestTimeout: t }), `${P}/commands/bg-1/connect`],
    ['pty connect', (t) => drain(s.pty.ref('pty-1').connect({ requestTimeout: t })), `${P}/pty/pty-1/connect`],
  ]

  it.each(calls)('%s: requestTimeout is the bound applied, and is never sent', async (_name, call, url) => {
    const applied = await timers(() => call(7))
    expect(applied).toContain(7000) // the wait for the response, then every wait for a chunk
    expect(applied.filter((ms) => ms === 7000).length).toBeGreaterThanOrEqual(2)
    expect(applied).not.toContain(3_600_000)
    const r = mock.state.requests.find((x) => x.path.endsWith('/connect'))!
    expect([r.url, r.body.length]).toEqual([`/api/sb-box/v1${url}`, 0])
  })

  it.each(calls)('%s: not given, the budget is what it was', async (_name, call) => {
    const applied = await timers(() => call())
    expect(applied).toContain(3_600_000) // the 0.3.0 bound on the wait for the response; none on the body (next test)
  })

  it('not given: a silent stream is left alone', async () => {
    const it = s.commands.ref('bg-hold').connect()
    await it.next()
    await it.next()
    let settled = false
    const waiting = it.next().finally(() => { settled = true })
    await pause(400)
    expect(settled).toBe(false)
    expect(mock.state.dropped).toEqual([])
    await it.close()
    expect(await waiting).toEqual({ done: true, value: undefined })
    await released(`${P}/commands/bg-hold/connect`)
  })

  it.each([
    ['commands connect', () => s.commands.ref('bg-hold').connect({ requestTimeout: 0.15 }), `${P}/commands/bg-hold/connect`],
    ['pty connect', () => s.pty.ref('pty-hold').connect({ requestTimeout: 0.15 }), `${P}/pty/pty-hold/connect`],
  ] as Array<[string, () => SbBoxStream<unknown>, string]>)('%s: silence past the bound is a connection error, and the response is closed', async (_name, open, path) => {
    const it = open()
    const got: unknown[] = []
    const t0 = Date.now()
    const e = await caught(async () => { for await (const ev of it) got.push(ev) })
    expect(Date.now() - t0).toBeLessThan(1500)
    expect(got.length).toBe(2) // what arrived before the silence was delivered
    expect(e).toBeInstanceOf(SbBoxConnectionError)
    expect(e).not.toBeInstanceOf(ResultUnknownError) // a read: nothing was started by it
    expect(e.message).toMatch(/connect: stream timed out: no data for 0\.15s$/)
    expect(await it.next()).toEqual({ done: true, value: undefined })
    await released(path)
  })

  it('result(): the same, and no wait follows', async () => {
    const cmd = s.commands.ref('bg-hold')
    const e = await caught(cmd.result({ requestTimeout: 0.15 }))
    expect(e).toBeInstanceOf(SbBoxConnectionError)
    expect(e.message).toMatch(/no data for 0\.15s/)
    expect([cmd.stdout, cmd.stderr]).toEqual(['one', 'two']) // a result() that fails part-way leaves what it had collected
    await vi.waitFor(() => expect(mock.state.dropped.length).toBe(1))
    mock.state.dropped.length = 0
    const again = await caught(cmd.result({ fromSeq: 1, requestTimeout: 0.15 }))
    expect(again.message).toMatch(/no data for 0\.15s/)
    expect([cmd.stdout, cmd.stderr]).toEqual(['one', 'two']) // replaced by the second call's, not appended to
    mock.state.requests.splice(0, 1)
    expect(wire()).toEqual([`GET ${P}/commands/bg-hold/connect`])
    await released(`${P}/commands/bg-hold/connect`)
  })

  it.each([
    ['commands connect', () => s.commands.ref('bg-mute').connect({ requestTimeout: 0.15 }), `${P}/commands/bg-mute/connect`],
    ['pty connect', () => s.pty.ref('pty-mute').connect({ requestTimeout: 0.15 }), `${P}/pty/pty-mute/connect`],
  ] as Array<[string, () => SbBoxStream<unknown>, string]>)('%s: it also bounds the wait for the response', async (_name, open, path) => {
    const e = await caught(open().next())
    expect(e).toBeInstanceOf(SbBoxConnectionError)
    expect(e.message).toMatch(/timed out after 0\.15s/)
    await released(path)
  })

  it('result({ requestTimeout }) bounds the wait request that follows with the same number', async () => {
    const hangWait: typeof fetch = (u, i) => (String(u).endsWith('/wait')
      ? new Promise((_, rej) => i?.signal?.addEventListener('abort', () => rej(i.signal!.reason)))
      : fetch(u, i))
    const cmd = new SbBox({ apiKey: KEY, baseUrl: mock.url, fetch: hangWait }).sandboxes.ref('sbx-9').commands.ref('bg-1')
    const e = await caught(cmd.result({ requestTimeout: 0.15 }))
    expect(e).toBeInstanceOf(SbBoxConnectionError)
    expect(e.message).toMatch(/commands\/bg-1\/wait: request timed out after 0\.15s$/)
    expect([cmd.stdout, cmd.stderr]).toEqual(['bg\n', 'warn']) // the stream had been followed to its end
    const withBound = await timers(() => s.commands.ref('bg-1').result({ requestTimeout: 7 }))
    expect(withBound).not.toContain(630_000)
    expect(withBound.filter((ms) => ms === 7000).length).toBeGreaterThanOrEqual(3) // response, chunks, wait
    expect(await timers(() => s.commands.ref('bg-1').result())).toContain(630_000) // not given: wait's own 600 + 30 s
    expect(await timers(() => s.commands.ref('bg-1').wait())).toContain(630_000)
  })

  it('execStream keeps its own error on a timeout: result unknown', async () => {
    const e = await caught(async () => { for await (const _ev of s.execStream(['hold'], { requestTimeout: 0.15 })) { /* until it times out */ } })
    expect(e).toBeInstanceOf(ResultUnknownError)
    expect(e.message).toMatch(/stream timed out after 0\.15s/)
    await released(`${P}/sse/exec`)
  })

  it('it is not the life of the stream: one that keeps delivering runs to its end', async () => {
    const cmd = s.commands.ref('bg-drip') // a chunk every 40 ms for about half a second
    const t0 = Date.now()
    const events = await drain(cmd.connect({ requestTimeout: 0.2 }))
    expect(Date.now() - t0).toBeGreaterThan(300) // well past the bound
    expect(events.map((e) => e.kind)).toEqual([...Array(12).fill('stdout'), 'done'])
    expect((await s.commands.ref('bg-drip').result({ requestTimeout: 0.2 })).stdout).toBe('1;2;3;4;5;6;7;8;9;10;11;12;')
    expect(mock.state.dropped).toEqual([])
  })

  it('a slow consumer is not silence', async () => {
    const got: string[] = []
    for await (const ev of s.commands.ref('bg-drip').connect({ requestTimeout: 0.15 })) {
      got.push(ev.kind)
      if (got.length <= 2) await pause(250) // longer than the bound, while data is waiting
    }
    expect(got.length).toBe(13)
  })
})

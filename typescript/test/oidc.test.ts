/** Keyless access: an OIDC token is exchanged for a short-lived key. */
import { inspect } from 'node:util'
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest'
import {
  AuthenticationError, ExchangedKey, OidcError, SbBox, SbBoxConnectionError, SbBoxError, ServerError,
  exchangeOidcToken, githubActionsToken,
} from '../src/index.js'
import { oidcExchangeUrl } from '../src/oidc.js'
import { freshOidc, KEY, startMock } from './mock-server.js'

let mock: Awaited<ReturnType<typeof startMock>>

beforeAll(async () => { mock = await startMock() })
afterAll(() => mock.close())
beforeEach(() => {
  mock.state.requests.length = 0
  mock.state.oidc = freshOidc()
})
afterEach(() => { vi.restoreAllMocks() })

const ex = () => mock.state.oidc
/** Tokens as the exchange received them. */
const tokens = () => ex().exchanges.map((r) => r.headers.authorization)
/** Keys as the API received them, in order. */
const calls = () => mock.state.requests.filter((r) => r.path !== '/api/oidc/exchange').map((r) => r.headers['x-api-key'])
/** A token source that hands out `values` one after the other. */
const source = (...values: string[]) => { let i = 0; return () => values[i++] }
/** Move the clock the key's lifetime is measured on. */
const elapse = (seconds: number) => {
  const now = performance.now()
  vi.spyOn(performance, 'now').mockReturnValue(now + seconds * 1000)
}

describe('keyless access (OIDC)', () => {
  it('exchanges the token on first use and reuses the key', async () => {
    const c = SbBox.fromOidc('tok-1', { baseUrl: mock.url })
    expect(ex().exchanges).toEqual([]) // nothing until the first request
    expect((await c.sandboxes.get('sbx-abc123')).id).toBe('sbx-abc123')
    await c.sandboxes.get('sbx-abc123')
    expect(ex().exchanges.length).toBe(1)
    const e = ex().exchanges[0]
    expect([e.method, e.path, e.body.length]).toEqual(['POST', '/api/oidc/exchange', 0])
    expect(e.headers.authorization).toBe('Bearer tok-1')
    expect(e.headers['x-api-key']).toBeUndefined()
    expect(calls()).toEqual(['gsk-key-1', 'gsk-key-1'])
  })

  it('a function gives a fresh token for each exchange and the key is renewed before it expires', async () => {
    const c = SbBox.fromOidc(source('tok-1', 'tok-2'), { baseUrl: mock.url })
    await c.sandboxes.get('sbx-abc123')
    elapse(3600 - 61) // not yet inside the margin
    await c.sandboxes.get('sbx-abc123')
    expect(ex().exchanges.length).toBe(1)
    elapse(3600 - 30) // the key nears its end: the next request exchanges again first
    await c.sandboxes.get('sbx-abc123')
    expect(tokens()).toEqual(['Bearer tok-1', 'Bearer tok-2'])
    expect(calls()).toEqual(['gsk-key-1', 'gsk-key-1', 'gsk-key-2'])
  })

  it('the renewal margin is a tenth of a short lifetime', async () => {
    ex().expiresIn = 100
    const c = SbBox.fromOidc(source('tok-1', 'tok-2'), { baseUrl: mock.url })
    await c.regions()
    elapse(89)
    await c.regions()
    expect(ex().exchanges.length).toBe(1)
    elapse(91)
    await c.regions()
    expect(calls()).toEqual(['gsk-key-1', 'gsk-key-1', 'gsk-key-2'])
  })

  it('takes an async token source', async () => {
    const c = SbBox.fromOidc(async () => 'tok-3', { baseUrl: mock.url })
    expect((await c.regions()).default).toBe('westus2')
    expect(tokens()).toEqual(['Bearer tok-3'])
  })

  it('a key refused early is replaced once', async () => {
    const c = SbBox.fromOidc(source('tok-1', 'tok-2', 'tok-3'), { baseUrl: mock.url })
    await c.sandboxes.get('sbx-abc123')
    ex().revoked.add('gsk-key-1')
    expect((await c.sandboxes.get('sbx-abc123')).id).toBe('sbx-abc123')
    expect(calls()).toEqual(['gsk-key-1', 'gsk-key-1', 'gsk-key-2'])
    // a call that is never retried on its own gets the same single extra try: a 401 ran nothing
    ex().revoked.add('gsk-key-2')
    const s = await c.sandboxes.get('sbx-abc123')
    expect((await s.exec(['echo', 'hi'])).stdout).toBe('echo hi\n')
    expect(ex().exchanges.length).toBe(3)
  })

  it('a key that is refused again after the one replacement fails the call', async () => {
    const c = SbBox.fromOidc(source('tok-1', 'tok-2', 'tok-3'), { baseUrl: mock.url })
    await c.regions()
    ex().revoked.add('gsk-key-1').add('gsk-key-2')
    await expect(c.regions()).rejects.toBeInstanceOf(AuthenticationError)
    expect(calls()).toEqual(['gsk-key-1', 'gsk-key-1', 'gsk-key-2'])
    expect(ex().exchanges.length).toBe(2)
  })

  it('requests refused together share one replacement', async () => {
    const c = SbBox.fromOidc(source('tok-1', 'tok-2', 'tok-3'), { baseUrl: mock.url })
    await c.regions()
    ex().revoked.add('gsk-key-1')
    ex().delayMs = 20
    await Promise.all(Array.from({ length: 5 }, () => c.regions()))
    expect(ex().exchanges.length).toBe(2)
  })

  it('a plain token cannot renew and says so', async () => {
    const c = SbBox.fromOidc('tok-1', { baseUrl: mock.url })
    await c.sandboxes.get('sbx-abc123')
    elapse(3600)
    const e = await c.sandboxes.get('sbx-abc123').catch((x: unknown) => x)
    expect(e).toBeInstanceOf(OidcError)
    expect(e).toBeInstanceOf(SbBoxError)
    expect((e as OidcError).message).toMatch(/function/)
    expect((e as OidcError).name).toBe('OidcError')
    expect(ex().exchanges.length).toBe(1)
  })

  it('a plain token does not re-exchange when its key is refused', async () => {
    const c = SbBox.fromOidc('tok-1', { baseUrl: mock.url })
    await c.regions()
    ex().revoked.add('gsk-key-1')
    await expect(c.regions()).rejects.toBeInstanceOf(AuthenticationError)
    expect(ex().exchanges.length).toBe(1)
  })

  it('a refused token is an authentication error that says what to check', async () => {
    const c = SbBox.fromOidc('not-trusted', { baseUrl: mock.url })
    const e = await c.sandboxes.get('sbx-abc123').catch((x: unknown) => x) as AuthenticationError
    expect(e).toBeInstanceOf(AuthenticationError)
    expect(e.status).toBe(401)
    expect(e.message).toMatch(/trust rule/)
    expect(e.message).toMatch(/issuer and subjects/)
    expect(e.message).toMatch(/audience/)
    expect(e.message).not.toContain('not-trusted')
    expect(inspect(e)).not.toContain('not-trusted')
    expect(calls()).toEqual([])
  })

  it('an exchange that cannot decide carries retryAfter', async () => {
    for (const status of [503, 429]) {
      ex().status = status
      const e = await SbBox.fromOidc('tok-1', { baseUrl: mock.url }).sandboxes.get('sbx-abc123').catch((x: unknown) => x) as SbBoxError
      expect(e).toBeInstanceOf(SbBoxError)
      expect(e.status).toBe(status)
      expect(e.retryAfter).toBe(5)
      if (status === 503) expect(e).toBeInstanceOf(ServerError)
    }
    expect(calls()).toEqual([])
    // the next request tries the exchange again
    ex().status = 200
    const c = SbBox.fromOidc('tok-1', { baseUrl: mock.url })
    ex().status = 503
    await expect(c.regions()).rejects.toBeInstanceOf(ServerError)
    ex().status = 200
    expect((await c.regions()).default).toBe('westus2')
  })

  it('an exchange that cannot connect is a connection error without the token', async () => {
    const e = await exchangeOidcToken('tok-secret', {
      baseUrl: mock.url, fetch: () => Promise.reject(new TypeError('fetch failed for tok-secret')),
    }).catch((x: unknown) => x) as SbBoxConnectionError
    expect(e).toBeInstanceOf(SbBoxConnectionError)
    expect(e.message).toMatch(/\/api\/oidc\/exchange/)
    expect(e.message).not.toContain('tok-secret')
    const slow = await exchangeOidcToken('tok-1', {
      baseUrl: mock.url, timeout: 0.01,
      fetch: (_u, i) => new Promise((_, rej) => i?.signal?.addEventListener('abort', () => rej(i.signal!.reason))),
    }).catch((x: unknown) => x)
    expect(slow).toBeInstanceOf(SbBoxConnectionError)
    expect((slow as Error).message).toMatch(/timed out/)
  })

  it('the key never shows in JSON or inspect', async () => {
    const key = await exchangeOidcToken('tok-1', { baseUrl: mock.url })
    expect(key).toBeInstanceOf(ExchangedKey)
    expect(key.apiKey).toBe('gsk-key-1')
    expect([key.keyId, key.scopes, key.rule, key.expiresIn]).toEqual(['k1', ['gsk:sb-box'], 'ci', 3600])
    expect(JSON.stringify(key)).not.toContain('gsk-key-1')
    expect(JSON.parse(JSON.stringify(key))).toEqual({ keyId: 'k1', expiresIn: 3600, scopes: ['gsk:sb-box'], rule: 'ci', raw: key.raw })
    expect(inspect(key)).not.toContain('gsk-key-1')
    expect(inspect(key, { showHidden: true, depth: null })).not.toContain('gsk-key-1')
    expect(`${String(key)}`).not.toContain('gsk-key-1')
    expect(Object.keys(key)).not.toContain('apiKey')
    expect('api_key' in key.raw).toBe(false)
    expect(key.raw).toEqual({ key_id: 'k1', expires_in: 3600, scopes: ['gsk:sb-box'], rule: 'ci' })
  })

  it('an exchange answer without a key is an OidcError', async () => {
    const answer = (body: unknown) => exchangeOidcToken('tok-1', {
      baseUrl: mock.url, fetch: async () => new Response(JSON.stringify(body), { status: 201 }),
    })
    await expect(answer({ status: 'ok', data: {} })).rejects.toBeInstanceOf(OidcError)
    await expect(answer({ status: 'ok' })).rejects.toBeInstanceOf(OidcError)
    expect((await answer({ status: 'ok', data: { api_key: 'gsk-k' } })).expiresIn).toBe(3600)
    await expect(exchangeOidcToken('', { baseUrl: mock.url })).rejects.toBeInstanceOf(OidcError)
  })

  it("the exchange lives on the API's origin", async () => {
    expect(oidcExchangeUrl('https://www.example.com/api/sb-box/v1')).toBe('https://www.example.com/api/oidc/exchange')
    expect(oidcExchangeUrl('http://127.0.0.1:8080/api/sb-box/v1/')).toBe('http://127.0.0.1:8080/api/oidc/exchange')
    expect(() => oidcExchangeUrl('api.test/v1')).toThrow(TypeError)
    expect(() => oidcExchangeUrl('api.test:8080/v1')).toThrow(/absolute/)
    // and that is where the client and the single exchange go
    const seen: string[] = []
    const fetchSpy: typeof fetch = async (u, i) => {
      seen.push(`${i?.method} ${String(u)}`)
      return new Response(JSON.stringify({ status: 'ok', data: { api_key: 'gsk-k', expires_in: 600 } }), { status: 201 })
    }
    await exchangeOidcToken('tok-1', { baseUrl: 'https://api.test:8443/api/sb-box/v1/', fetch: fetchSpy })
    expect(seen).toEqual(['POST https://api.test:8443/api/oidc/exchange'])
    await expect(exchangeOidcToken('tok-1', { baseUrl: 'api.test/v1', fetch: fetchSpy })).rejects.toBeInstanceOf(TypeError)
    await expect(SbBox.fromOidc('tok-1', { baseUrl: 'api.test/v1', fetch: fetchSpy }).regions()).rejects.toBeInstanceOf(TypeError)
    expect(seen.length).toBe(1)
  })

  it('githubActionsToken asks the runner for a token with the audience', async () => {
    const vars = ['ACTIONS_ID_TOKEN_REQUEST_URL', 'ACTIONS_ID_TOKEN_REQUEST_TOKEN'] as const
    const saved = Object.fromEntries(vars.map((v) => [v, process.env[v]]))
    for (const v of vars) delete process.env[v]
    const seen: Array<{ url: string; headers: Record<string, string> }> = []
    let answer: () => Response = () => new Response(JSON.stringify({ value: 'gh-oidc-token' }), { status: 200 })
    const fetchSpy: typeof fetch = async (u, i) => {
      seen.push({ url: String(u), headers: i?.headers as Record<string, string> })
      return answer()
    }
    try {
      const none = await githubActionsToken('gsk/tr-abc', { fetch: fetchSpy }).catch((x: unknown) => x)
      expect(none).toBeInstanceOf(OidcError)
      expect((none as OidcError).message).toMatch(/permissions: id-token: write/)
      expect(seen).toEqual([])

      process.env.ACTIONS_ID_TOKEN_REQUEST_URL = 'https://gh.test/token?api-version=2'
      process.env.ACTIONS_ID_TOKEN_REQUEST_TOKEN = 'runner-token'
      expect(await githubActionsToken('gsk/tr-abc', { fetch: fetchSpy })).toBe('gh-oidc-token')
      expect(seen[0].url).toBe('https://gh.test/token?api-version=2&audience=gsk%2Ftr-abc')
      expect(seen[0].headers.Authorization).toBe('Bearer runner-token')

      process.env.ACTIONS_ID_TOKEN_REQUEST_URL = 'https://gh.test/token'
      await githubActionsToken('gsk/tr-abc', { fetch: fetchSpy })
      expect(seen[1].url).toBe('https://gh.test/token?audience=gsk%2Ftr-abc')

      answer = () => new Response('nope', { status: 403 })
      const refused = await githubActionsToken('gsk/tr-abc', { fetch: fetchSpy }).catch((x: unknown) => x) as OidcError
      expect(refused).toBeInstanceOf(OidcError)
      expect(refused.status).toBe(403)
      answer = () => new Response('{}', { status: 200 })
      await expect(githubActionsToken('gsk/tr-abc', { fetch: fetchSpy })).rejects.toBeInstanceOf(OidcError)
      const down = await githubActionsToken('gsk/tr-abc', { fetch: () => Promise.reject(new TypeError('runner-token')) }).catch((x: unknown) => x)
      expect(down).toBeInstanceOf(SbBoxConnectionError)
      expect((down as Error).message).not.toContain('runner-token')

      // end to end: the job's token buys the key
      answer = () => new Response(JSON.stringify({ value: 'tok-2' }), { status: 200 })
      const c = SbBox.fromOidc(() => githubActionsToken('gsk/tr-abc', { fetch: fetchSpy }), { baseUrl: mock.url })
      expect((await c.regions()).default).toBe('westus2')
      expect(tokens()).toEqual(['Bearer tok-2'])
    } finally {
      for (const v of vars) {
        if (saved[v] === undefined) delete process.env[v]
        else process.env[v] = saved[v]
      }
    }
  })

  it('concurrent first requests cause exactly one exchange', async () => {
    let asked = 0
    ex().delayMs = 30
    const c = SbBox.fromOidc(async () => { asked++; return 'tok-1' }, { baseUrl: mock.url })
    const got = await Promise.all(Array.from({ length: 8 }, (_, i) => (i % 2 ? c.regions() : c.sandboxes.get('sbx-abc123'))))
    expect(got.length).toBe(8)
    expect(asked).toBe(1)
    expect(ex().exchanges.length).toBe(1)
    expect(calls()).toEqual(Array(8).fill('gsk-key-1'))
  })

  it('keeps the usual client options, except apiKey', async () => {
    const saved = process.env.SBBOX_API_KEY
    process.env.SBBOX_API_KEY = KEY // a stored key in the environment is not used by a keyless client
    try {
      const hooked: string[] = []
      const c = SbBox.fromOidc('tok-1', {
        baseUrl: mock.url, defaultHeaders: { 'X-Trace': 't-1' }, userAgentSuffix: 'ci/1',
        onRequest: (req) => { hooked.push(req.headers['X-Api-Key']) },
      })
      expect(c.baseUrl).toBe(mock.url)
      await c.regions()
      const r = mock.state.requests.at(-1)!
      expect(r.headers['x-api-key']).toBe('gsk-key-1')
      expect(r.headers['x-trace']).toBe('t-1')
      expect(r.headers['user-agent']).toMatch(/ ci\/1$/)
      expect(ex().exchanges[0].headers['user-agent']).toMatch(/^sbbox-typescript-sdk\/.* ci\/1$/)
      expect(hooked).toEqual(['gsk-key-1']) // the hook sees the request as it is sent
    } finally {
      if (saved === undefined) delete process.env.SBBOX_API_KEY
      else process.env.SBBOX_API_KEY = saved
    }
    expect(() => SbBox.fromOidc('tok-1', { apiKey: KEY } as never)).toThrow(TypeError)
    expect(() => SbBox.fromOidc('')).toThrow(OidcError)
    expect(() => SbBox.fromOidc('tok-1', { defaultHeaders: { 'x-api-key': 'k' } })).toThrow(/defaultHeaders/)
  })

  it('a token source that fails, or returns nothing, fails the call without an exchange', async () => {
    const boom = SbBox.fromOidc(() => { throw new RangeError('no token today') }, { baseUrl: mock.url })
    await expect(boom.regions()).rejects.toBeInstanceOf(RangeError)
    const empty = SbBox.fromOidc(() => '', { baseUrl: mock.url })
    await expect(empty.regions()).rejects.toBeInstanceOf(OidcError)
    expect(ex().exchanges).toEqual([])
  })
})

// Loads the BUILT package the way a user does — CommonJS and ES modules — and makes one real HTTP
// call to a local server. Plain Node, no test framework: the test suite needs a newer Node than
// the package supports, so this is what proves the package itself on every supported runtime.
import assert from 'node:assert/strict'
import { createServer } from 'node:http'
import { createRequire } from 'node:module'

const cjs = createRequire(import.meta.url)('../dist/index.cjs')
const esm = await import('../dist/index.js')
for (const [name, mod] of [['cjs', cjs], ['esm', esm]]) {
  for (const symbol of ['SbBox', 'SbBoxError', 'githubActionsToken', 'exchangeOidcToken']) {
    assert.equal(typeof mod[symbol], 'function', `${name}: ${symbol} is exported`)
  }
}

const seen = []
const server = createServer((req, res) => {
  seen.push({ method: req.method, url: req.url, key: req.headers['x-api-key'] })
  if (req.url.includes('/sandboxes/sbx-moved')) {
    // A redirect to this same server: following it would show up as one more request.
    res.writeHead(307, { location: `http://${req.headers.host}/api/sb-box/v1/followed`, 'x-request-id': 'req-307' })
    return res.end()
  }
  res.writeHead(200, { 'content-type': 'application/json' })
  res.end(JSON.stringify({ plan: 'free', limits: {}, usage: {} }))
})
await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve))
try {
  const baseUrl = `http://127.0.0.1:${server.address().port}/api/sb-box/v1`
  for (const mod of [cjs, esm]) {
    const limits = await new mod.SbBox({ apiKey: 'gsk-smoke', baseUrl }).limits()
    assert.equal(limits.plan, 'free')
  }
  assert.equal(seen.length, 2)
  for (const request of seen) {
    assert.equal(request.method, 'GET')
    assert.ok(request.url.endsWith('/limits'), request.url)
    assert.equal(request.key, 'gsk-smoke')
  }
  // The runtime's own fetch on this Node version: a handle by id sends nothing, a redirect is
  // not followed and is raised with the response's status, headers and body.
  for (const mod of [cjs, esm]) {
    seen.length = 0
    const sandbox = new mod.SbBox({ apiKey: 'gsk-smoke', baseUrl }).sandboxes.ref('sbx-moved')
    assert.equal(seen.length, 0)
    const error = await sandbox.refresh().then(() => undefined, (e) => e)
    assert.ok(error instanceof mod.SbBoxError, 'a 3xx is an SbBoxError')
    assert.equal(error.status, 307)
    assert.ok(error.headers.get('Location').endsWith('/followed'))
    assert.equal(error.body, '')
    assert.equal(seen.length, 1, 'the redirect was not followed and not retried')
  }
} finally {
  server.close()
}
console.log(`dist ok on Node ${process.versions.node}: cjs + esm load, one request each, redirects not followed`)

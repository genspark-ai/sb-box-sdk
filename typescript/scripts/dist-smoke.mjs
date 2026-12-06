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
} finally {
  server.close()
}
console.log(`dist ok on Node ${process.versions.node}: cjs + esm load, one request each`)

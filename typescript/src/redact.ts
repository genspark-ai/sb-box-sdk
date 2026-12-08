/** Redaction of credentials in everything an error exposes. `safeCause` and `redactHeaders` are internal. */
const KEY_RE = /gsk-[A-Za-z0-9._-]+/g

/** Shorter "secrets" are not replaced: they would match ordinary text. */
const MIN_SECRET_LENGTH = 8

/**
 * Replace any credential that leaked into a string. A `gsk-…` token becomes `gsk-REDACTED`.
 * Each of `secrets` — any other credential the request itself carried: an API key not of the
 * `gsk-` form, the OIDC token of a keyless exchange — becomes `[redacted]`; it is looked for as
 * a literal, and only when it is 8 characters or longer. Text without a credential is returned
 * unchanged.
 */
export function redact(text: string, secrets?: readonly (string | undefined)[]): string {
  let out = text.replace(KEY_RE, 'gsk-REDACTED')
  for (const s of secrets ?? []) {
    if (typeof s === 'string' && s.length >= MIN_SECRET_LENGTH && out.includes(s)) out = out.split(s).join('[redacted]')
  }
  return out
}

/**
 * `redact` for a parsed body: every string inside it (object values and array items, at any
 * depth; keys are left alone). A value without a credential is returned as it is (the same
 * object); otherwise a copy with the strings replaced.
 */
export function redactDeep<T>(value: T, secrets?: readonly (string | undefined)[], depth = 0): T {
  if (typeof value === 'string') return redact(value, secrets) as unknown as T
  if (!value || typeof value !== 'object' || depth > 64) return value
  if (Array.isArray(value)) {
    let changed = false
    const out = value.map((v) => { const r = redactDeep(v, secrets, depth + 1); if (r !== v) changed = true; return r })
    return changed ? (out as unknown as T) : value
  }
  const proto = Object.getPrototypeOf(value)
  if (proto !== Object.prototype && proto !== null) return value // only plain JSON data is walked
  let changed = false
  const out: Record<string, unknown> = {}
  for (const [k, v] of Object.entries(value as Record<string, unknown>)) {
    const r = redactDeep(v, secrets, depth + 1)
    if (r !== v) changed = true
    out[k] = r
  }
  return changed ? (out as T) : value
}

/** The response's headers with every value redacted; the same object when nothing had to change. */
export function redactHeaders(headers: Headers, secrets?: readonly (string | undefined)[]): Headers {
  let changed = false
  const out = new Headers()
  headers.forEach((v, k) => {
    const r = redact(v, secrets)
    if (r !== v) changed = true
    out.append(k, r)
  })
  return changed ? out : headers
}

/**
 * The `cause` an SDK error may carry: the runtime's error as it is, unless its message or stack
 * (or its own cause's) holds a credential — then a copy with the same name and code and
 * redacted text.
 */
export function safeCause(e: unknown, secrets?: readonly (string | undefined)[], depth = 0): unknown {
  if (typeof e === 'string') return redact(e, secrets)
  if (!e || typeof e !== 'object' || depth > 4) return e
  const src = e as { name?: unknown; message?: unknown; stack?: unknown; code?: unknown; cause?: unknown; errors?: unknown }
  const message = typeof src.message === 'string' ? redact(src.message, secrets) : src.message
  const stack = typeof src.stack === 'string' ? redact(src.stack, secrets) : src.stack
  const cause = safeCause(src.cause, secrets, depth + 1)
  const errors = Array.isArray(src.errors) ? src.errors.map((x) => safeCause(x, secrets, depth + 1)) : src.errors
  const sameErrors = !Array.isArray(src.errors) || (errors as unknown[]).every((x, i) => x === (src.errors as unknown[])[i])
  if (message === src.message && stack === src.stack && cause === src.cause && sameErrors) return e
  const copy = new Error(typeof message === 'string' ? message : '') as Error & { code?: unknown; cause?: unknown; errors?: unknown }
  if (typeof src.name === 'string') copy.name = src.name
  if (typeof stack === 'string') copy.stack = stack
  if (src.code !== undefined) copy.code = src.code
  if (cause !== undefined) copy.cause = cause
  if (errors !== undefined) copy.errors = errors
  return copy
}

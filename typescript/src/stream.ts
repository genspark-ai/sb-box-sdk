/**
 * A streamed answer: an async iterator that owns one HTTP response.
 *
 * It is the async generator it always was — `for await`, `next()`, `return()`, `throw()` — and
 * also has `close()`. Leaving the iteration for any reason (the end, `break`, an error thrown
 * in the loop, `return()`, `throw()`, `close()`) cancels the response body before control
 * returns, so the connection is released at once and never waits for garbage collection. That
 * holds while a `next()` is still waiting for data too: the read is aborted and that `next()`
 * resolves as done. Closing twice is harmless; after a close, iteration yields nothing. Where
 * the runtime has `Symbol.asyncDispose`, the stream also works with `await using`.
 */
export type SbBoxStream<T> = AsyncGenerator<T> & {
  /** End the stream now and release its connection. Safe to call more than once, at any time. */
  close(): Promise<void>
}

const DONE: IteratorReturnResult<undefined> = { done: true, value: undefined }

class Stream<T> {
  private readonly ac = new AbortController()
  private inner?: AsyncGenerator<T>
  private closed = false
  private closing?: Promise<void>

  constructor(private readonly start: (signal: AbortSignal) => AsyncGenerator<T>) {}

  [Symbol.asyncIterator](): this { return this }

  async next(): Promise<IteratorResult<T, undefined>> {
    if (this.closed) return DONE
    this.inner ??= this.start(this.ac.signal) // the request goes out on the first iteration
    let r: IteratorResult<T>
    try {
      r = await this.inner.next()
    } catch (e) {
      if (this.closed) return DONE // closed while this read was waiting: the abort is not an error
      this.closed = true // the generator ended by throwing; its `finally` blocks cancelled the body
      throw e
    }
    if (this.closed) return DONE
    if (r.done) {
      this.closed = true
      return DONE
    }
    return r
  }

  close(): Promise<void> {
    this.closing ??= (async () => {
      this.closed = true
      // A read that is waiting for data would keep the generator (and the connection) busy
      // until the next byte: abort it. Then unwind the generator, whose `finally` blocks cancel
      // the response body and give the connection slot back.
      this.ac.abort(new Error('stream closed'))
      if (this.inner) await this.inner.return(undefined).catch(() => undefined)
    })()
    return this.closing
  }

  async return(value?: unknown): Promise<IteratorResult<T, unknown>> {
    await this.close()
    return { done: true, value: await value }
  }

  async throw(e?: unknown): Promise<IteratorResult<T, unknown>> {
    await this.close()
    throw e
  }
}

// `await using stream = …` where the runtime has it (absent on older Node 18 releases).
const asyncDispose = (Symbol as { asyncDispose?: symbol }).asyncDispose
if (typeof asyncDispose === 'symbol') {
  Object.defineProperty(Stream.prototype, asyncDispose, {
    value(this: Stream<unknown>) { return this.close() }, writable: true, configurable: true,
  })
}

/** Wrap a generator that takes the stream's abort signal (it must pass it to its request). */
export function makeStream<T>(start: (signal: AbortSignal) => AsyncGenerator<T>): SbBoxStream<T> {
  return new Stream<T>(start) as unknown as SbBoxStream<T>
}

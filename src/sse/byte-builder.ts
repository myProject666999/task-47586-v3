/**
 * A small growable byte accumulator used by the SSE scanner.
 *
 * It exists so that byte-at-a-time feeding (one `push(Buffer.from([b]))`
 * per byte) is O(1) amortised per byte with no per-byte allocation, while
 * bulk chunk feeding copies each content run at most once per line.
 *
 * Backing buffers are released when a line/block was unusually large so that
 * an idle session keeps only small steady-state allocations (memory target 4).
 */
export class ByteBuilder {
  private buf: Buffer;
  private len = 0;

  constructor(initialCapacity = 128) {
    this.buf = Buffer.allocUnsafe(initialCapacity);
  }

  get length(): number {
    return this.len;
  }

  /** Current contents as a view valid until the next mutation. */
  bytes(): Buffer {
    return this.buf.subarray(0, this.len);
  }

  appendByte(b: number): void {
    if (this.len === this.buf.length) this.grow(this.len + 1);
    this.buf[this.len] = b;
    this.len += 1;
  }

  /** Append `src[start, end)` without allocating a subarray view. */
  appendRange(src: Buffer, start: number, end: number): void {
    const n = end - start;
    if (n <= 0) return;
    if (this.len + n > this.buf.length) this.grow(this.len + n);
    src.copy(this.buf, this.len, start, end);
    this.len += n;
  }

  /** Drop accumulated bytes, optionally releasing an oversized backing store. */
  reset(releaseAboveCapacity = Number.POSITIVE_INFINITY): void {
    this.len = 0;
    if (this.buf.length > releaseAboveCapacity) {
      this.buf = Buffer.allocUnsafe(0);
    }
  }

  private grow(required: number): void {
    let cap = this.buf.length || 64;
    while (cap < required) cap *= 2;
    const next = Buffer.allocUnsafe(cap);
    if (this.len > 0) this.buf.copy(next, 0, 0, this.len);
    this.buf = next;
  }
}

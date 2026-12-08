/**
 * Streaming, byte-accurate SSE parser with zero third-party dependencies.
 *
 * Design invariants
 * -----------------
 * 1. The scanner is a deterministic byte automaton. All cross-call state is
 *    explicit (`crPending`, the current line builder, per-event field state),
 *    so feeding one byte at a time, arbitrary chunks, or the whole stream in
 *    one call produces the identical event sequence.
 * 2. Line boundaries are ASCII (`0x0A` LF, `0x0D` CR, or CRLF). A CR always
 *    terminates the current line immediately; a following LF is consumed as
 *    the paired half of CRLF even when it arrives in a later `push()` call.
 *    This is the classic split-CRLF bug source and is handled explicitly.
 * 3. UTF-8 is decoded only for completed field/event values, never per chunk,
 *    so a multibyte character cut across chunks is reassembled by the line
 *    /data-block accumulator before decoding.
 * 4. An event is handed out synchronously from the `push()` call that receives
 *    the terminating blank line (target 1).
 * 5. A block whose raw wire size exceeds `maxEventBytes` is diagnosed once and
 *    discarded at its closing blank line; the scanner keeps tracking framing
 *    so later blocks are unaffected (target 2).
 * 6. `finish()` reports a trailing half-block as {@link IncompleteStream} and
 *    never emits it as an event (target 6).
 */

import { ByteBuilder } from './byte-builder.ts';
import {
  DEFAULT_MAX_EVENT_BYTES,
  type IncompleteStream,
  type ParseSseBytesResult,
  type SseDiagnostic,
  type SseEvent,
  type SseParserOptions,
} from './types.ts';

const CR = 0x0d;
const LF = 0x0a;
const COLON = 0x3a;
const SPACE = 0x20;
const NUL = 0x00;
const BOM0 = 0xef;
const BOM1 = 0xbb;
const BOM2 = 0xbf;

const FIELD_DATA = [0x64, 0x61, 0x74, 0x61] as const; // "data"
const FIELD_EVENT = [0x65, 0x76, 0x65, 0x6e, 0x74] as const; // "event"
const FIELD_ID = [0x69, 0x64] as const; // "id"
const FIELD_RETRY = [0x72, 0x65, 0x74, 0x72, 0x79] as const; // "retry"

/** Normalise any supported chunk input to a Buffer view (zero-copy where possible). */
export function toBufferView(input: Uint8Array | ArrayBuffer | Buffer): Buffer {
  if (Buffer.isBuffer(input)) return input;
  if (input instanceof ArrayBuffer) return Buffer.from(input);
  const view = input as Uint8Array;
  return Buffer.from(view.buffer, view.byteOffset, view.byteLength);
}

/**
 * Parse a complete SSE byte stream in one call. Convenience wrapper around
 * {@link SseParser}; useful as the whole-feed baseline in differential tests.
 */
export function parseSseBytes(
  bytes: Uint8Array | ArrayBuffer | Buffer,
  options: SseParserOptions = {},
): ParseSseBytesResult {
  const events: SseEvent[] = [];
  const diagnostics: SseDiagnostic[] = [];
  const parser = new SseParser({
    ...options,
    onEvent: (event) => {
      events.push(event);
      options.onEvent?.(event);
    },
    onDiagnostic: (diagnostic) => {
      diagnostics.push(diagnostic);
      options.onDiagnostic?.(diagnostic);
    },
  });
  parser.push(bytes);
  const incomplete = parser.finish();
  return { events, diagnostics, incomplete };
}

export class SseParser {
  private readonly maxEventBytes: number;
  private readonly onEventCb?: (event: SseEvent) => void;
  private readonly onDiagnosticCb?: (diagnostic: SseDiagnostic) => void;
  private readonly decoder = new TextDecoder('utf-8', { ignoreBOM: true });

  // --- scanner state -------------------------------------------------------
  /** Content bytes of the line currently being collected (terminator excluded). */
  private readonly line = new ByteBuilder(128);
  /** Count of content bytes in the current line, even while discarding an oversized block. */
  private lineCount = 0;
  /** `true` when the previous byte was CR that ended a line; next LF is paired. */
  private crPending = false;
  /** Whether the first line of the stream has not yet been inspected for BOM. */
  private firstLine = true;

  // --- current event block state ------------------------------------------
  /** Raw bytes of all `data:` values, each followed by an inserted LF join. */
  private readonly dataBlock = new ByteBuilder(256);
  private eventField: string | null = null;
  private hasEventField = false;
  /** The persistent last-event-id buffer (spec: updated by valid `id:` lines). */
  private lastEventId = '';
  /** lastEventId value at the start of the current block (for atomic discard). */
  private lastIdAtBlockStart = '';
  /** Id value applied by THIS block, and whether an `id:` field was applied. */
  private idValue: string | null = null;
  private hasIdField = false;
  private retryMs: number | null = null;

  // --- block accounting / discard -----------------------------------------
  /** Raw bytes counted for the block currently open since the last blank line. */
  private blockBytes = 0;
  /** Set once the block crosses the cap; the block is discarded at its end. */
  private oversized = false;
  /** Any non-comment/blank line or field seen in the open block (finish hint). */
  private blockTouched = false;
  private finished = false;
  private lastIncomplete: IncompleteStream | null = null;

  constructor(options: SseParserOptions = {}) {
    this.maxEventBytes =
      typeof options.maxEventBytes === 'number' && options.maxEventBytes > 0
        ? Math.floor(options.maxEventBytes)
        : DEFAULT_MAX_EVENT_BYTES;
    this.onEventCb = options.onEvent;
    this.onDiagnosticCb = options.onDiagnostic;
  }

  /** Current persistent last-event-id buffer (mirrors EventSource.lastEventId). */
  get lastEventId(): string {
    return this.lastEventId;
  }

  /**
   * Feed a chunk of upstream bytes. Every event whose terminating blank line
   * is contained (or completed by CR) in this call is emitted synchronously
   * via the `onEvent` callback and returned in order.
   */
  push(input: Uint8Array | ArrayBuffer | Buffer): SseEvent[] {
    const chunk = toBufferView(input);
    const events: SseEvent[] = [];
    const n = chunk.length;
    let pos = 0;
    /** Start offset of the current line's content within this chunk. */
    let lineStart = 0;

    // The hot path finds the next CR/LF with native indexOf (memchr) and does
    // JS state work per LINE rather than per byte; cross-chunk CRLF pairing and
    // carried line prefixes remain explicit state.
    while (pos < n) {
      // Consume the LF paired with a CR that ended the previous line (the CR
      // may have arrived in an earlier push call).
      if (this.crPending) {
        this.crPending = false;
        if (chunk[pos] === LF) {
          this.accountBlockBytes(1);
          pos += 1;
          lineStart = pos;
          continue;
        }
        // The CR was a lone terminator; this byte starts the next line.
      }

      const crAt = chunk.indexOf(CR, pos);
      const lfAt = chunk.indexOf(LF, pos);
      let eolPos: number;
      let eolIsCr: boolean;
      if (crAt === -1 && lfAt === -1) {
        break; // remaining run is an unterminated line handled after the loop
      } else if (crAt === -1) {
        eolPos = lfAt;
        eolIsCr = false;
      } else if (lfAt === -1) {
        eolPos = crAt;
        eolIsCr = true;
      } else if (crAt < lfAt) {
        eolPos = crAt;
        eolIsCr = true;
      } else {
        eolPos = lfAt;
        eolIsCr = false;
      }

      const runLen = eolPos - lineStart;
      this.lineCount += runLen;
      this.accountBlockBytes(runLen + 1); // line content run + terminator byte

      // Contiguous line view: carried cross-chunk prefix + this run, or a
      // zero-copy view of the chunk range when there is no carried prefix.
      let line: Buffer;
      if (this.line.length > 0) {
        if (!this.oversized) this.line.appendRange(chunk, lineStart, eolPos);
        line = this.line.bytes();
      } else {
        line = chunk.subarray(lineStart, eolPos);
      }
      this.processLine(line, events);
      this.resetLine();

      if (eolIsCr) {
        // Pair with an immediately following LF (same chunk or next push) as
        // CRLF; otherwise the CR is a lone line terminator.
        if (eolPos + 1 < n && chunk[eolPos + 1] === LF) {
          this.accountBlockBytes(1);
          pos = eolPos + 2;
          lineStart = pos;
          this.crPending = false;
        } else {
          this.crPending = true;
          pos = eolPos + 1;
          lineStart = pos;
        }
      } else {
        pos = eolPos + 1;
        lineStart = pos;
        this.crPending = false;
      }
    }

    // Trailing run without a terminator: carry it into the line builder.
    const tailLen = n - lineStart;
    if (tailLen > 0) {
      this.lineCount += tailLen;
      this.accountBlockBytes(tailLen);
      if (!this.oversized) this.line.appendRange(chunk, lineStart, n);
    }
    return events;
  }

  /** Add bytes to the current block accounting; raise the oversize flag once. */
  private accountBlockBytes(n: number): void {
    this.blockBytes += n;
    if (!this.oversized && this.blockBytes > this.maxEventBytes) {
      this.enterOversize();
    }
  }

  /**
   * Signal upstream EOF / disconnect. Returns an explicit unfinished-block
   * notice when the stream does not end at a blank-line boundary, else null.
   * Safe to call once; subsequent calls return the same result.
   */
  finish(): IncompleteStream | null {
    if (this.finished) return this.lastIncomplete;
    this.finished = true;

    const tailLineBytes = this.lineCount;
    // A trailing line without a terminator was never field-parsed, so detect a
    // partial `data` field directly from its buffered bytes for the notice.
    const tailHasDataField = this.tailLineLooksLikeData();
    const open =
      this.blockTouched ||
      this.dataBlock.length > 0 ||
      tailLineBytes > 0 ||
      tailHasDataField ||
      this.hasEventField ||
      this.hasIdField ||
      this.retryMs !== null;

    if (!open) {
      this.lastIncomplete = null;
      return null;
    }

    const notice: IncompleteStream = {
      code: 'STREAM_INCOMPLETE',
      tailLineBytes,
      blockBytes: this.blockBytes,
      hasData: this.dataBlock.length > 0 || tailHasDataField,
      message:
        'Upstream SSE stream ended before the terminating blank line; ' +
        'the trailing partial event was not delivered as an event.',
    };
    this.lastIncomplete = notice;
    return notice;
  }

  /**
   * True when the unterminated final line (still in the line builder) has a
   * field name of `data` per the same rule as complete lines: exactly `data`
   * with no colon (bare data field, empty value) or `data:` as the prefix.
   */
  private tailLineLooksLikeData(): boolean {
    if (this.oversized || this.lineCount === 0) return false;
    const raw = this.line.bytes();
    let offset = 0;
    if (this.firstLine && raw.length >= 3 && raw[0] === BOM0 && raw[1] === BOM1 && raw[2] === BOM2) {
      offset = 3;
    }
    const len = raw.length - offset;
    if (len === 4 && raw[offset] === FIELD_DATA[0] && raw[offset + 1] === FIELD_DATA[1] &&
      raw[offset + 2] === FIELD_DATA[2] && raw[offset + 3] === FIELD_DATA[3]) {
      return true; // bare "data" line
    }
    return (
      len >= 5 &&
      raw[offset] === FIELD_DATA[0] &&
      raw[offset + 1] === FIELD_DATA[1] &&
      raw[offset + 2] === FIELD_DATA[2] &&
      raw[offset + 3] === FIELD_DATA[3] &&
      raw[offset + 4] === COLON
    );
  }

  // -----------------------------------------------------------------------

  private enterOversize(): void {
    this.oversized = true;
    // Report the canonical crossing point (the first byte strictly beyond the
    // cap, i.e. limit+1) rather than the batch-accounted total at detection:
    // bulk indexOf scanning may detect the crossing after a whole line run, so
    // the observed total would otherwise depend on chunk partition. The real
    // block size still accumulates in blockBytes for wireBytes/finish reports.
    const diagnostic: SseDiagnostic = {
      code: 'EVENT_TOO_LARGE',
      message: `SSE event block exceeds ${this.maxEventBytes} bytes; discarding this event only`,
      limitBytes: this.maxEventBytes,
      countedBytes: this.maxEventBytes + 1,
    };
    this.onDiagnosticCb?.(diagnostic);
  }

  /**
   * Parse one complete line view. `line` covers exactly the line content
   * (terminator excluded); it is either a zero-copy subarray of the current
   * chunk or the contiguous cross-chunk builder view.
   */
  private processLine(line: Buffer, events: SseEvent[]): void {
    // While discarding an oversized block, line bytes are intentionally not
    // stored (and in byte-at-a-time feeding the terminator call's own chunk
    // range is empty), so the real blank line is recognised solely by the
    // cross-call content counter being zero.
    if (this.oversized) {
      if (this.lineCount === 0) this.dispatchBlank(events);
      return;
    }

    // Inspect the very first stream line for a leading UTF-8 BOM.
    let start = 0;
    if (this.firstLine) {
      this.firstLine = false;
      if (
        line.length >= 3 &&
        line[0] === BOM0 &&
        line[1] === BOM1 &&
        line[2] === BOM2
      ) {
        start = 3;
      }
    }

    // Empty line (or a BOM-only first line) => end of the event block.
    if (line.length - start <= 0) {
      this.dispatchBlank(events);
      return;
    }

    // Lines beginning with U+003A are keep-alive comments and are ignored.
    if (line[start] === COLON) {
      this.blockTouched = true;
      return;
    }

    // Split field name / value at the first colon (scan from the BOM offset).
    let colon = -1;
    for (let k = start; k < line.length; k += 1) {
      if (line[k] === COLON) {
        colon = k;
        break;
      }
    }
    const nameEnd = colon === -1 ? line.length : colon;
    let valueStart = colon === -1 ? line.length : colon + 1;
    // Remove exactly one optional U+0020 after the colon.
    if (colon !== -1 && valueStart < line.length && line[valueStart] === SPACE) {
      valueStart += 1;
    }

    this.applyField(line, start, nameEnd, valueStart);
    this.blockTouched = true;
  }

  private resetLine(): void {
    this.line.reset(4096);
    this.lineCount = 0;
  }

  /**
   * Apply a field parsed from `line`. The field name is `line[nameStart,nameEnd)`
   * and the value is `line[valueStart,line.length)`; no name/value subarrays
   * are allocated on the hot `data` path.
   */
  private applyField(line: Buffer, nameStart: number, nameEnd: number, valueStart: number): void {
    const nameLen = nameEnd - nameStart;
    if (nameLen === FIELD_DATA.length && nameEquals(line, nameStart, FIELD_DATA)) {
      // Each data line contributes its value bytes followed by the spec's
      // U+000A join. Range copy keeps the hot path allocation-free.
      this.dataBlock.appendRange(line, valueStart, line.length);
      this.dataBlock.appendByte(LF);
      return;
    }
    if (nameLen === FIELD_EVENT.length && nameEquals(line, nameStart, FIELD_EVENT)) {
      // EventSource semantics (verified against Node's built-in EventSource /
      // undici): within one block the event type is the LAST NON-EMPTY `event:`
      // value. An empty `event:` line (or a bare `event` line) does not reset a
      // type already set in this block; with no non-empty value the type is the
      // default "message" at dispatch.
      const valueText = this.decoder.decode(line.subarray(valueStart));
      this.hasEventField = true;
      if (valueText.length > 0) this.eventField = valueText;
      return;
    }
    if (nameLen === FIELD_ID.length && nameEquals(line, nameStart, FIELD_ID)) {
      // An id value containing U+0000 is ignored entirely (buffer unchanged).
      for (let k = valueStart; k < line.length; k += 1) {
        if (line[k] === NUL) return;
      }
      this.lastEventId = this.decoder.decode(line.subarray(valueStart));
      this.idValue = this.lastEventId;
      this.hasIdField = true;
      return;
    }
    if (nameLen === FIELD_RETRY.length && nameEquals(line, nameStart, FIELD_RETRY)) {
      const ms = parseRetryMillis(line.subarray(valueStart));
      if (ms !== null) this.retryMs = ms;
      return;
    }
    // Unknown field name: ignore the line.
  }

  /** Blank line: dispatch (or discard) the accumulated block. */
  private dispatchBlank(events: SseEvent[]): void {
    // Capture every per-block value BEFORE resetting, since reset clears them.
    const wasOversized = this.oversized;
    const hadData = this.dataBlock.length > 0;
    const wireBytes = this.blockBytes;
    const dataBytes = hadData ? this.dataBlock.bytes() : null;
    const resolvedType = this.eventField !== null ? this.eventField : 'message';
    const explicitId = this.hasIdField ? this.idValue : null;
    const hasId = this.hasIdField;
    const retryMs = this.retryMs;
    const lastEventId = this.lastEventId;
    const idAtBlockStart = this.lastIdAtBlockStart;

    this.resetBlockState();

    if (wasOversized) {
      // Discard the whole block atomically: roll back the persistent id buffer
      // in case an `id:` line before the cap crossing updated it, so the
      // discarded event cannot advance the reconnect cursor of later events.
      this.lastEventId = idAtBlockStart;
      this.lastIdAtBlockStart = idAtBlockStart;
      return;
    }
    if (!hadData || dataBytes === null) {
      // Spec: an event block with an empty data buffer dispatches nothing.
      return;
    }

    const decoded = this.decoder.decode(dataBytes);
    const data = decoded.endsWith('\n') ? decoded.slice(0, -1) : decoded;
    const event: SseEvent = {
      type: resolvedType,
      data,
      lastEventId,
      id: explicitId,
      hasId,
      retryMs,
      wireBytes,
    };
    events.push(event);
    this.onEventCb?.(event);
  }

  /** Clear all per-event-block state. The persistent lastEventId survives. */
  private resetBlockState(): void {
    this.dataBlock.reset(4096);
    this.eventField = null;
    this.hasEventField = false;
    this.idValue = null;
    this.hasIdField = false;
    this.retryMs = null;
    this.blockBytes = 0;
    this.oversized = false;
    this.blockTouched = false;
    // The next block starts from the current persistent id buffer.
    this.lastIdAtBlockStart = this.lastEventId;
  }
}

function nameEquals(buf: Buffer, start: number, expected: readonly number[]): boolean {
  for (let k = 0; k < expected.length; k += 1) {
    if (buf[start + k] !== expected[k]) return false;
  }
  return true;
}

/**
 * Validate a `retry:` value per spec: only ASCII digits, non-empty.
 * Returns the integer in milliseconds, or null when the field must be ignored.
 */
export function parseRetryMillis(value: Buffer): number | null {
  if (value.length === 0) return null;
  for (let k = 0; k < value.length; k += 1) {
    const c = value[k];
    if (c < 0x30 || c > 0x39) return null;
  }
  // All digits: interpret as base-ten integer. Number() keeps normal delays
  // exact for realistic values and stays deterministic for arbitrary lengths.
  return Number(value.toString('latin1'));
}

/**
 * Public types for the byte-accurate SSE parser.
 *
 * The parsing model follows the WHATWG HTML specification
 * ("Server-sent events" / "Interpreting an event stream") and is verified
 * against Node's built-in EventSource (undici) oracle in test/differential.
 */

/** Default per-event raw-block cap: 1 MiB. A block strictly larger is dropped. */
export const DEFAULT_MAX_EVENT_BYTES = 1024 * 1024;

/** UTF-8 BOM (U+FEFF) encoded as bytes; allowed once at the very start. */
export const UTF8_BOM = [0xef, 0xbb, 0xbf] as const;

/** A fully completed SSE event, handed out at the terminating blank line. */
export interface SseEvent {
  /**
   * Resolved event type. The `event:` field value, or `"message"` when the
   * field is absent or its value is empty (matches EventSource dispatch).
   */
  readonly type: string;
  /**
   * Decoded `data` value. Multiple `data:` lines are joined with U+000A and
   * the join appended after the last line is removed — exactly the
   * MessageEvent.data / EventSource behaviour.
   */
  readonly data: string;
  /**
   * Persistent last-event-id buffer at the moment this event was dispatched.
   * Mirrors `MessageEvent.lastEventId` / `EventSource.lastEventId`. It can be
   * non-empty even when this block has no `id:` field (the value persists).
   */
  readonly lastEventId: string;
  /** The id value explicitly set by this block's own valid `id:` field, else null. */
  readonly id: string | null;
  /** True when this block contained an `id:` field that was applied. */
  readonly hasId: boolean;
  /** Valid `retry:` value in milliseconds, or null when absent/invalid. */
  readonly retryMs: number | null;
  /** Raw wire bytes counted for this block (field lines + terminators). */
  readonly wireBytes: number;
}

/** Diagnostic emitted for recoverable framing problems. */
export interface SseDiagnostic {
  readonly code: 'EVENT_TOO_LARGE';
  readonly message: string;
  /** Configured cap in bytes. */
  readonly limitBytes: number;
  /** Block size (bytes) at the moment the cap was crossed. */
  readonly countedBytes: number;
}

/**
 * Report for a stream that ended (upstream disconnect / EOF) without a clean
 * blank-line boundary. This is NEVER delivered as an {@link SseEvent}.
 */
export interface IncompleteStream {
  readonly code: 'STREAM_INCOMPLETE';
  /** Bytes of the final line that never received any line terminator. */
  readonly tailLineBytes: number;
  /** Raw bytes accumulated in the open block since the last blank line. */
  readonly blockBytes: number;
  /** Whether the open block had accumulated at least one `data:` field. */
  readonly hasData: boolean;
  /** Human-readable, stable English code/message for gateway logging. */
  readonly message: string;
}

export interface SseParserOptions {
  /**
   * Maximum raw size in bytes of one event block. When the block grows
   * strictly beyond this, an {@link SseDiagnostic} is emitted once and the
   * whole block is discarded; parsing of subsequent blocks continues.
   * Default: {@link DEFAULT_MAX_EVENT_BYTES}.
   */
  readonly maxEventBytes?: number;
  /** Called synchronously for every event completed inside a `push()` call. */
  readonly onEvent?: (event: SseEvent) => void;
  /** Called synchronously for every diagnostic (e.g. oversized block). */
  readonly onDiagnostic?: (diagnostic: SseDiagnostic) => void;
}

/** Result of the one-shot convenience parser. */
export interface ParseSseBytesResult {
  readonly events: SseEvent[];
  readonly diagnostics: SseDiagnostic[];
  readonly incomplete: IncompleteStream | null;
}

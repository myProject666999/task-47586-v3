/**
 * ChatStreamSession — the gateway-side pipeline for ONE upstream conversation.
 *
 * Wiring:
 *   upstream bytes
 *     -> SseParser (byte-exact framing, cap, incomplete detection)
 *     -> canonical SSE frames (forwarded to browsers / SDKs as `bytes`)
 *     -> chat JSON interpretation (delta text, usage accumulation, [DONE])
 *
 * Guarantees relevant to the incident post-mortem:
 *  - Every completed upstream event is forwarded synchronously from the
 *    `push()` call that receives its end (no cross-call buffering of events).
 *  - `[DONE]` is terminal: exactly one `done` chat event and one forwarded
 *    `[DONE]` frame; every byte/event after the first `[DONE]` is discarded.
 *  - `lastEventId` (the reconnect cursor) advances only to the resolved
 *    last-event-id of fully dispatched events. A trailing half-block reported
 *    by `finish()` never advances it.
 *  - Chunk partition does not affect `bytes`, `chatEvents`, usage or cursor:
 *    the parser is a pure byte automaton and the encoder is a pure function.
 */

import { SseParser } from '../sse/parser.ts';
import { encodeSseEvent } from '../sse/serialize.ts';
import type {
  IncompleteStream,
  SseDiagnostic,
  SseEvent,
  SseParserOptions,
} from '../sse/types.ts';
import {
  DONE_MARKER,
  extractDeltaTexts,
  extractUsage,
  UsageAccumulator,
  type TokenUsage,
} from './protocol.ts';

export type ChatStreamEvent =
  | { readonly kind: 'delta'; readonly text: string; readonly choiceIndex: number }
  | { readonly kind: 'usage'; readonly usage: TokenUsage }
  | { readonly kind: 'done' }
  | { readonly kind: 'invalid-json'; readonly data: string; readonly error: string };

export interface ChatStreamSessionOptions {
  readonly parser?: SseParserOptions;
}

export interface SessionPushResult {
  /** Canonical downstream SSE bytes produced during this call (may be empty). */
  readonly bytes: Buffer;
  /** High-level chat events produced during this call, in order. */
  readonly chatEvents: ChatStreamEvent[];
  /** Parser diagnostics produced during this call (e.g. oversized block). */
  readonly diagnostics: SseDiagnostic[];
  /** Raw parsed SSE events produced during this call, in order. */
  readonly events: SseEvent[];
}

export interface SessionFinishResult {
  readonly incomplete: IncompleteStream | null;
  readonly usage: TokenUsage & { readonly samples: number };
  /** Reconnect cursor: last event id from a fully dispatched event. */
  readonly lastEventId: string;
  /** Whether the terminal [DONE] was observed and emitted once. */
  readonly done: boolean;
  /** Total incremental text characters accumulated (UTF-16 code units). */
  readonly totalDeltaChars: number;
  /** Number of delta pieces delivered. */
  readonly deltaCount: number;
}

export class ChatStreamSession {
  private readonly parser: SseParser;
  private readonly usageAcc = new UsageAccumulator();

  private frameChunks: Buffer[] = [];
  private callChatEvents: ChatStreamEvent[] = [];
  private callDiagnostics: SseDiagnostic[] = [];

  private doneFlag = false;
  private cursor = '';
  private totalDeltaChars = 0;
  private deltaCount = 0;

  constructor(options: ChatStreamSessionOptions = {}) {
    this.parser = new SseParser({
      ...options.parser,
      onEvent: (event) => this.handleSseEvent(event),
      onDiagnostic: (diagnostic) => this.callDiagnostics.push(diagnostic),
    });
  }

  /** The underlying framing parser (exposed for advanced/test use). */
  get sseParser(): SseParser {
    return this.parser;
  }

  get done(): boolean {
    return this.doneFlag;
  }

  /** Reconnect cursor — only ids of completely dispatched events. */
  get lastEventId(): string {
    return this.cursor;
  }

  get usage(): TokenUsage & { readonly samples: number } {
    return this.usageAcc.snapshot();
  }

  /** Feed arbitrary upstream bytes; returns everything produced in this call. */
  push(chunk: Uint8Array | ArrayBuffer | Buffer): SessionPushResult {
    this.frameChunks = [];
    this.callChatEvents = [];
    this.callDiagnostics = [];

    const events = this.parser.push(chunk);
    const bytes = this.frameChunks.length === 0 ? Buffer.alloc(0) : Buffer.concat(this.frameChunks);

    const result: SessionPushResult = {
      bytes,
      chatEvents: this.callChatEvents,
      diagnostics: this.callDiagnostics,
      events,
    };
    // Detach per-call arrays so the next push starts clean; the returned
    // result owns the arrays/objects the caller consumed.
    this.frameChunks = [];
    this.callChatEvents = [];
    this.callDiagnostics = [];
    return result;
  }

  /** Upstream ended (or disconnected). Returns the explicit half-block notice. */
  finish(): SessionFinishResult {
    const incomplete = this.parser.finish();
    return {
      incomplete,
      usage: this.usageAcc.snapshot(),
      lastEventId: this.cursor,
      done: this.doneFlag,
      totalDeltaChars: this.totalDeltaChars,
      deltaCount: this.deltaCount,
    };
  }

  // -----------------------------------------------------------------------

  private handleSseEvent(event: SseEvent): void {
    // Everything after the first terminal [DONE] is discarded, including
    // duplicate DONE markers and any trailing frames.
    if (this.doneFlag) return;

    // This event is fully complete (blank line received); its resolved id is
    // eligible as the reconnect cursor.
    this.cursor = event.lastEventId;

    // Forward a canonical, EventSource-compatible frame to browsers/SDKs.
    this.frameChunks.push(encodeSseEvent(event));

    if (event.data === DONE_MARKER) {
      this.doneFlag = true;
      this.callChatEvents.push({ kind: 'done' });
      return;
    }

    this.interpretData(event.data);
  }

  private interpretData(data: string): void {
    let json: unknown;
    try {
      json = JSON.parse(data);
    } catch (err) {
      this.callChatEvents.push({
        kind: 'invalid-json',
        data,
        error: err instanceof Error ? err.message : String(err),
      });
      return;
    }

    const usage = extractUsage(json);
    if (usage !== null) {
      this.usageAcc.add(usage);
      this.callChatEvents.push({ kind: 'usage', usage });
    }

    const pieces = extractDeltaTexts(json);
    for (const piece of pieces) {
      if (piece.text.length === 0) continue;
      this.totalDeltaChars += piece.text.length;
      this.deltaCount += 1;
      this.callChatEvents.push({
        kind: 'delta',
        text: piece.text,
        choiceIndex: piece.choiceIndex,
      });
    }
  }
}

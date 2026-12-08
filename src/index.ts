/**
 * Public API of the dependency-free SSE / inference-stream gateway core.
 *
 * @example
 * ```ts
 * import { ChatStreamSession } from './index.ts';
 * const session = new ChatStreamSession();
 * for await (const chunk of upstreamBody) {
 *   const out = session.push(chunk);
 *   downstream.write(out.bytes);
 * }
 * const end = session.finish();
 * if (end.incomplete) log.warn('half event dropped', end.incomplete);
 * ```
 */

export { SseParser, parseSseBytes, parseRetryMillis, toBufferView } from './sse/parser.ts';
export { encodeSseEvent, encodeSseEvents } from './sse/serialize.ts';
export { ByteBuilder } from './sse/byte-builder.ts';
export {
  DEFAULT_MAX_EVENT_BYTES,
  UTF8_BOM,
  type SseEvent,
  type SseDiagnostic,
  type IncompleteStream,
  type SseParserOptions,
  type ParseSseBytesResult,
} from './sse/types.ts';

export {
  ChatStreamSession,
  type ChatStreamEvent,
  type ChatStreamSessionOptions,
  type SessionPushResult,
  type SessionFinishResult,
} from './chat/session.ts';
export {
  DONE_MARKER,
  UsageAccumulator,
  extractUsage,
  extractDeltaTexts,
  type TokenUsage,
  type DeltaText,
} from './chat/protocol.ts';

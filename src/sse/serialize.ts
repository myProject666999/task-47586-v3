/**
 * Canonical SSE frame encoder.
 *
 * The gateway forwards parsed events as deterministic, EventSource-compatible
 * bytes using LF line endings. Every field value is encoded as
 * `field: <value>` with exactly one separating space; the parser strips that
 * one space on the way back, so any value (including values that themselves
 * start with a space) round-trips exactly. Multi-line `data` values (produced
 * by several upstream `data:` lines joined with U+000A) are split back into
 * one `data:` line per U+000A.
 */

import type { SseEvent } from './types.ts';

/**
 * Encode one parsed event as a complete SSE frame, always ending with the
 * blank line (`\n\n`). The output is a function of the event alone, so the
 * bytes produced from a chunked feed are identical to those from a one-shot
 * feed.
 */
export function encodeSseEvent(event: SseEvent): Buffer {
  const lines: string[] = [];

  if (event.hasId && event.id !== null) {
    lines.push(`id: ${event.id}`);
  }
  // Only emit an explicit event type when it is not the default "message";
  // omitting it makes EventSource dispatch onmessage exactly like the default.
  if (event.type !== 'message') {
    lines.push(`event: ${event.type}`);
  }
  if (event.retryMs !== null && Number.isFinite(event.retryMs)) {
    lines.push(`retry: ${event.retryMs}`);
  }

  // Reverse the spec's multi-data-line join without losing embedded '\n'.
  const dataParts = event.data.split('\n');
  for (const part of dataParts) {
    lines.push(`data: ${part}`);
  }

  return Buffer.from(lines.join('\n') + '\n\n', 'utf8');
}

/**
 * Concatenate encoded frames for a list of events. Provided as a convenience
 * for tests and for sinks that buffer a whole batch.
 */
export function encodeSseEvents(events: readonly SseEvent[]): Buffer {
  return Buffer.concat(events.map((event) => encodeSseEvent(event)));
}

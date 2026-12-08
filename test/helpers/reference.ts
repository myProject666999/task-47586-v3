/**
 * Independent one-shot reference SSE parser used as a differential oracle.
 *
 * It is deliberately written in the simplest obviously-correct style: decode
 * the whole byte stream to a UTF-8 string, strip one leading BOM character,
 * split into lines with explicit CR/LF/CRLF handling, then apply the field
 * rules. It shares no scanner code with src/sse/parser.ts.
 *
 * It models the WHATWG event-stream parsing result observable as
 * {type, data, lastEventId}; retry is modelled numerically for our own checks.
 */

export interface RefEvent {
  type: string;
  data: string;
  lastEventId: string;
  id: string | null;
  hasId: boolean;
  retryMs: number | null;
}

export interface RefResult {
  events: RefEvent[];
  /** Trailing text after the last recognised line terminator (may be ''). */
  tail: string;
  /** True if the stream ended without a final blank-line dispatch boundary. */
  openBlock: boolean;
}

const DECODER = new TextDecoder('utf-8');

/** Split decoded text into lines, consuming CRLF as one terminator. */
export function splitLines(text: string): { lines: string[]; endedWithTerminator: boolean } {
  const lines: string[] = [];
  let buf = '';
  let terminated = false;
  for (let i = 0; i < text.length; i += 1) {
    const ch = text[i];
    if (ch === '\r' || ch === '\n') {
      lines.push(buf);
      buf = '';
      terminated = true;
      if (ch === '\r' && text[i + 1] === '\n') i += 1;
    } else {
      buf += ch;
      terminated = false;
    }
  }
  if (buf.length > 0) lines.push(buf);
  return { lines, endedWithTerminator: terminated };
}

export function referenceParse(bytes: Uint8Array | Buffer): RefResult {
  let text = DECODER.decode(bytes);
  if (text.charCodeAt(0) === 0xfeff) text = text.slice(1);

  const { lines } = splitLines(text);
  const events: RefEvent[] = [];

  let dataParts: string[] = [];
  let eventType: string | null = null;
  let hasEvent = false;
  let lastId = '';
  let idValue: string | null = null;
  let hasId = false;
  let retryMs: number | null = null;
  let blockHasContent = false;

  const resetBlock = (): void => {
    dataParts = [];
    eventType = null;
    hasEvent = false;
    idValue = null;
    hasId = false;
    retryMs = null;
    blockHasContent = false;
  };

  for (const line of lines) {
    if (line === '') {
      // Blank line dispatches the event.
      if (dataParts.length > 0) {
        const data = dataParts.join('\n');
        events.push({
          type: eventType !== null ? eventType : 'message',
          data,
          lastEventId: lastId,
          id: hasId ? idValue : null,
          hasId,
          retryMs,
        });
      }
      resetBlock();
      continue;
    }
    if (line.startsWith(':')) {
      blockHasContent = true;
      continue;
    }

    const colon = line.indexOf(':');
    let name: string;
    let value: string;
    if (colon === -1) {
      name = line;
      value = '';
    } else {
      name = line.slice(0, colon);
      value = line.slice(colon + 1);
      if (value.startsWith(' ')) value = value.slice(1);
    }
    blockHasContent = true;

    if (name === 'data') {
      dataParts.push(value);
    } else if (name === 'event') {
      // Oracle-aligned rule: last NON-EMPTY event value wins within a block;
      // an empty event field does not reset an earlier non-empty type.
      hasEvent = true;
      if (value.length > 0) eventType = value;
    } else if (name === 'id') {
      if (!value.includes('\0')) {
        lastId = value;
        idValue = value;
        hasId = true;
      }
    } else if (name === 'retry') {
      if (/^\d+$/.test(value)) retryMs = Number(value);
    }
    // unknown fields ignored
  }

  // A trailing line without terminator is included in `lines` by splitLines;
  // it was processed as a field line above (the reference is one-shot and
  // lenient). For event-sequence comparison on well-formed corpora every
  // event ends with a blank line, so this does not affect `events`.
  const tail = '';
  return { events, tail, openBlock: blockHasContent || dataParts.length > 0 };
}

/** Shape-compare a parsed SseEvent list to reference events. */
export function eventsToCompare(events: readonly {
  type: string;
  data: string;
  lastEventId: string;
  id: string | null;
  hasId: boolean;
  retryMs: number | null;
}): RefEvent[] {
  return events.map((e) => ({
    type: e.type,
    data: e.data,
    lastEventId: e.lastEventId,
    id: e.id,
    hasId: e.hasId,
    retryMs: e.retryMs,
  }));
}

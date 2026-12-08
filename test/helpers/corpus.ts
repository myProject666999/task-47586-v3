/**
 * Deterministic corpus generators for differential / adversarial testing.
 *
 * Three families:
 *  - buildEolMatrix(): exhaustive enumeration of CR / LF / CRLF choices for
 *    every terminator slot of several small skeletons (mixed endings and the
 *    cross-slot CR+LF pairing ambiguity are covered).
 *  - buildHandCases(): named adversarial / regression byte streams.
 *  - generateChatCorpus(): realistic inference-chat SSE with multilingual
 *    delta text, usage and [DONE], plus metadata for exact assertions.
 *  - generateAdversarial(): grammar-ish random byte streams.
 */

import { mulberry32, randInt, type Rng } from './rng.ts';
import type { TokenUsage } from '../../src/chat/protocol.ts';

export type EolStyle = 'LF' | 'CR' | 'CRLF';
export const EOL_BYTES: Record<EolStyle, Buffer> = {
  LF: Buffer.from([0x0a]),
  CR: Buffer.from([0x0d]),
  CRLF: Buffer.from([0x0d, 0x0a]),
};

export interface CorpusCase {
  id: string;
  category: 'eol-matrix' | 'hand' | 'chat' | 'adversarial';
  bytes: Buffer;
  description: string;
  /** EOL style per terminator slot, when the case comes from the EOL matrix. */
  eolSequence?: EolStyle[];
}

function encodeLines(lines: string[], eols: EolStyle[]): Buffer {
  const parts: Buffer[] = [];
  for (let i = 0; i < lines.length; i += 1) {
    parts.push(Buffer.from(lines[i], 'utf8'));
    parts.push(EOL_BYTES[eols[i] ?? 'LF']);
  }
  return Buffer.concat(parts);
}

/** Enumerate all 3^k EOL sequences for k terminator slots. */
function* eolSequences(k: number): Generator<EolStyle[]> {
  const styles: EolStyle[] = ['LF', 'CR', 'CRLF'];
  const total = 3 ** k;
  for (let n = 0; n < total; n += 1) {
    const seq: EolStyle[] = [];
    let v = n;
    for (let i = 0; i < k; i += 1) {
      seq.push(styles[v % 3]);
      v = Math.floor(v / 3);
    }
    yield seq;
  }
}

interface Skeleton {
  id: string;
  lines: string[];
  description: string;
}

const EOL_SKELETONS: Skeleton[] = [
  {
    id: 'one-data-event',
    lines: ['data: x', ''],
    description: 'single data line + blank line (2 terminator slots)',
  },
  {
    id: 'full-fields',
    lines: ['id: 1', 'event: tick', 'retry: 250', 'data: hello', ''],
    description: 'id/event/retry/data + blank (5 slots)',
  },
  {
    id: 'multi-data-two-events',
    lines: ['data: a', 'data: b', '', 'data: c', ''],
    description: 'two data lines then two events (5 slots)',
  },
  {
    id: 'comments-interspersed',
    lines: [': ping', 'data: y', '', ': pong', ''],
    description: 'comments around one event (5 slots)',
  },
  {
    id: 'empty-data-line',
    lines: ['data:', ''],
    description: 'single empty data value + blank (2 slots)',
  },
];

export function buildEolMatrix(): CorpusCase[] {
  const cases: CorpusCase[] = [];
  for (const skeleton of EOL_SKELETONS) {
    const k = skeleton.lines.length;
    for (const seq of eolSequences(k)) {
      cases.push({
        id: `eol/${skeleton.id}/${seq.join('-')}`,
        category: 'eol-matrix',
        bytes: encodeLines(skeleton.lines, seq),
        description: `${skeleton.description}; terminators=${seq.join(',')}`,
        eolSequence: seq,
      });
    }
  }
  return cases;
}

function b64(s: string): Buffer {
  return Buffer.from(s, 'utf8');
}

/** Named hand-built cases targeting every known edge / incident symptom. */
export function buildHandCases(): CorpusCase[] {
  const cases: CorpusCase[] = [];
  const add = (id: string, bytes: Buffer, description: string): void => {
    cases.push({ id: `hand/${id}`, category: 'hand', bytes, description });
  };

  add('bom-basic', Buffer.concat([Buffer.from([0xef, 0xbb, 0xbf]), b64('data: bom-ok\n\n')]), 'UTF-8 BOM at stream start');
  add('bom-only', Buffer.from([0xef, 0xbb, 0xbf]), 'stream containing only a splittable BOM');
  add('bom-after-newline', b64('\n\xEF\xBB\xBFdata: x\n\n'), 'BOM not at start (ordinary bytes in first line)');
  add('crlf-standard', b64('data: crlf\r\n\r\n'), 'standard CRLF event');
  add('cr-only', b64('data: cr\r\r'), 'all lone-CR endings');
  add('mixed-eol-stream', b64('data: a\r\ndata: b\r\n\ndata: c\ndata: d\r\n\n'), 'mixed LF/CR/CRLF across events');
  add('split-cr-lf-corpus', b64('data: x\r\n\r\n'), 'CRLF pairs; random/byte splitting cuts between CR and LF');
  add('triple-cr', b64('data: x\r\r\r'), 'CR terminator, blank CR, extra CR');
  add('four-cr-blanks', b64('\r\r\r\r'), 'four lone CR empty lines');
  add('comment-colon', b64(': keepalive comment\n:another\n\ndata: after-comments\n\n'), 'colon comments including no space');
  add('unknown-fields', b64('foo: bar\nbaz: qux\ndata: known\nx-unknown: 1\n\n'), 'unknown field names ignored');
  add('field-name-trailing-space', b64('data : ignored\n\n'), 'field name "data " is unknown -> no event');
  add('no-colon-data', b64('data\ndata: x\n\n'), 'bare "data" line is empty data value');
  add('double-space-value', b64('data:  leading-space\n\n'), 'exactly one of two spaces stripped');
  add('empty-data', b64('data:\n\n'), 'empty data value dispatches empty string');
  add('empty-event-field', b64('event: \ndata: x\n\n'), 'empty event field resolves to message');
  add('nul-id', b64('id: a\x00b\ndata: x\n\n'), 'NUL in id ignores the id field');
  add('nul-id-after-valid', b64('id: 7\ndata: a\n\nid: bad\x00\ndata: b\n\n'), 'NUL id leaves previous lastEventId');
  add('retry-valid', b64('retry: 1500\ndata: x\n\n'), 'valid retry digits');
  add('retry-no-space', b64('retry:2000\ndata: x\n\n'), 'retry without space after colon');
  add('retry-leading-zero', b64('retry: 007\ndata: x\n\n'), 'leading zeros still all digits -> 7');
  add('retry-bad-alpha', b64('retry: 12a\ndata: x\n\n'), 'invalid retry ignored');
  add('retry-negative', b64('retry: -5\ndata: x\n\n'), 'negative retry ignored');
  add('retry-double-space', b64('retry:  1500\ndata: x\n\n'), 'two spaces make value non-digits -> ignored');
  add('duplicate-done', b64('data: [DONE]\n\ndata: [DONE]\n\n'), 'two DONE markers: terminal once');
  add('garbage-after-done', b64('data: [DONE]\n\ndata: {"choices":[{"delta":{"content":"late"}}]}\n\nid: 99\n'), 'frames after DONE discarded even mid-block');
  add('done-then-random', Buffer.concat([b64('data: [DONE]\n\n'), Buffer.from(Array.from({ length: 4096 }, (_, i) => 0x41 + (i % 26)))]), '4KB of arbitrary bytes after DONE');
  add('incomplete-no-terminator', b64('data: this-is-a-half-event-without-terminator'), 'trailing line without terminator');
  add('incomplete-after-lf', b64('data: {"choices":[]}\n'), 'field line terminated but no blank line');
  add('incomplete-mid-utf8', Buffer.concat([b64('data: 你'), Buffer.from([0xe4, 0xbd])]), 'UTF-8 sequence cut at stream end');
  add('incomplete-cr-pending', b64('data: x\r'), 'ends right after CR that terminated the data line');
  add('unicode-separators-in-data', b64('data: {"t":"a\u2028b\u0085c\u2028d"}\n\n'), 'U+2028/U+0085 are content, not line breaks');
  add('emoji-4byte', b64('data: {"delta":{"content":"😀🎉"}}\n\n'), '4-byte UTF-8 characters');
  add('crlf-in-json-string-escaped', b64('data: {"text":"line1\\nline2"}\n\n'), 'escaped \\n in JSON stays two bytes');
  add('many-events-one-block', buildManyEvents(300), '300 events accumulated in one byte blob');
  add('oversize-just-over-1m', buildOversize(1024 * 1024 + 64), 'data line just over 1 MiB payload -> block dropped');
  add('oversize-2m', buildOversize(2 * 1024 * 1024), '2 MiB event dropped, following event survives');
  add('exactly-1m-wire', buildExactBoundary(), 'block at exactly 1 MiB wire size accepted');
  return cases;
}

function buildManyEvents(count: number): Buffer {
  const parts: Buffer[] = [];
  for (let i = 0; i < count; i += 1) {
    parts.push(b64(`id: e${i}\ndata: {"i":${i}}\n\n`));
  }
  return Buffer.concat(parts);
}

function buildOversize(payloadLen: number): Buffer {
  // One oversized data event followed by a normal event that must survive.
  const big = Buffer.from('data: ' + 'a'.repeat(payloadLen) + '\n\n', 'ascii');
  const after = b64('id: after\ndata: {"ok":true}\n\n');
  return Buffer.concat([big, after]);
}

function buildExactBoundary(): Buffer {
  // Construct a block whose total wire size is exactly DEFAULT_MAX_EVENT_BYTES.
  // Prefix "data: " is 6 bytes, terminating LF + blank LF = 2 bytes overhead.
  const overhead = 6 + 2;
  const payloadLen = 1024 * 1024 - overhead;
  return Buffer.from('data: ' + 'b'.repeat(payloadLen) + '\n\n', 'ascii');
}

export interface ChatCorpusMeta {
  readonly bytes: Buffer;
  readonly texts: string[];
  readonly usage: TokenUsage;
  /** Explicit id values of every block that carried an id, in wire order. */
  readonly idSequence: string[];
  readonly doneMarkers: number;
  readonly eventBlockCount: number;
  readonly seed: number;
}

const TEXT_POOL = [
  '首段文字不能丢。',
  'The first delta must arrive.',
  '流式输出，按字节切分也不变。',
  '断线重连后不应重复生成。',
  'EventSource 与本解析器结果一致。',
  '🎉🚀😀 多字节字符被切开也能拼回。',
  '用量要累计：prompt + completion = total。',
  '事件顺序必须和上游一致。',
];

/** Generate a realistic chat stream with known expected outputs. */
export function generateChatCorpus(seed: number, eventCount = 24): ChatCorpusMeta {
  const rng = mulberry32(seed);
  const parts: Buffer[] = [];
  const texts: string[] = [];
  const idSequence: string[] = [];
  let promptTokens = 0;
  let completionTokens = 0;

  for (let i = 1; i <= eventCount; i += 1) {
    const id = `chat-${seed}-${i}`;
    idSequence.push(id);
    const piece = TEXT_POOL[randInt(rng, 0, TEXT_POOL.length)];
    texts.push(piece);
    const chunk = {
      id: `chatcmpl-${seed}-${i}`,
      object: 'chat.completion.chunk',
      created: 1700000000 + i,
      model: 'test-model',
      choices: [
        { index: 0, delta: { role: i === 1 ? 'assistant' : undefined, content: piece }, finish_reason: null },
      ],
      usage: null,
    };
    // Vary EOL style per event so the chat corpus mixes line endings.
    const eol = EOL_BYTES[(['LF', 'CRLF', 'CR'] as EolStyle[])[i % 3]];
    const line = (content: string): void => {
      parts.push(Buffer.from(content, 'utf8'));
      parts.push(eol);
    };
    line(`id: ${id}`);
    line('event: chat.chunk');
    line(`data: ${JSON.stringify(chunk)}`);
    parts.push(eol); // empty blank line terminator
    completionTokens += piece.length;
  }

  // Final usage chunk (OpenAI include_usage shape: empty choices).
  const p = 128 + eventCount * 3;
  const c = completionTokens;
  promptTokens += p;
  idSequence.push(`chat-${seed}-usage`);
  const usageChunk = {
    id: `chatcmpl-${seed}-usage`,
    object: 'chat.completion.chunk',
    choices: [],
    usage: { prompt_tokens: p, completion_tokens: c, total_tokens: p + c },
  };
  parts.push(b64(`id: chat-${seed}-usage\n`));
  parts.push(b64('data: ' + JSON.stringify(usageChunk) + '\n\n'));

  // Terminal marker.
  idSequence.push(`chat-${seed}-done`);
  parts.push(b64(`id: chat-${seed}-done\n`));
  parts.push(b64('data: [DONE]\n\n'));

  return {
    bytes: Buffer.concat(parts),
    texts,
    usage: { promptTokens: promptTokens, completionTokens: c, totalTokens: promptTokens + c },
    idSequence,
    doneMarkers: 1,
    eventBlockCount: eventCount + 2,
    seed,
  };
}

/** Grammar-ish random bytes that exercise the scanner without crashing. */
export function generateAdversarial(seed: number, maxBytes = 4096): CorpusCase {
  const rng: Rng = mulberry32(seed);
  const tokens = [
    'data', 'event', 'id', 'retry', 'unknown', ':', ' ', '\n', '\r', '\r\n',
    '[DONE]', '{"a":1}', '{"choices":[{"delta":{"content":"x"}}]}',
    '中文', '😀', '\t', '\0', '0', '12345', '  ', ':',
  ];
  const chunks: Buffer[] = [];
  let size = 0;
  while (size < maxBytes) {
    const tok = tokens[Math.floor(rng() * tokens.length)];
    const buf = Buffer.from(tok, 'utf8');
    chunks.push(buf);
    size += buf.length;
    if (rng() < 0.2) {
      // Random raw byte occasionally.
      const raw = Buffer.from([randInt(rng, 0, 256)]);
      chunks.push(raw);
      size += 1;
    }
  }
  return {
    id: `adv/${seed}`,
    category: 'adversarial',
    bytes: Buffer.concat(chunks).subarray(0, maxBytes + 64),
    description: `grammar-random seed=${seed}`,
  };
}

/** Build the full static corpus set (matrix + hand cases). */
export function buildStaticCorpus(): CorpusCase[] {
  return [...buildEolMatrix(), ...buildHandCases()];
}

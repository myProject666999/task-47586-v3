import { test } from 'node:test';
import assert from 'node:assert/strict';
import {
  SseParser,
  parseSseBytes,
  encodeSseEvent,
  DEFAULT_MAX_EVENT_BYTES,
  type SseEvent,
} from '../src/index.ts';
import { buildEolMatrix, buildHandCases, generateAdversarial } from './helpers/corpus.ts';
import { referenceParse, eventsToCompare } from './helpers/reference.ts';
import { mulberry32, splitChunks } from './helpers/rng.ts';

const COMPARE_KEYS = ['type', 'data', 'lastEventId', 'id', 'hasId', 'retryMs'] as const;

function project(events: readonly SseEvent[]): unknown[] {
  return events.map((e) => {
    const out: Record<string, unknown> = {};
    for (const k of COMPARE_KEYS) out[k] = e[k];
    return out;
  });
}

/** Feed a corpus through a fresh parser using every split strategy; compare. */
function assertChunkInvariant(corpus: Buffer, label: string): void {
  const baseline = parseSseBytes(corpus);
  const rng = mulberry32(0xc0ffee ^ corpus.length);
  // Byte-at-a-time is the strongest boundary coverage but O(n) calls; for large
  // fixtures the 'tiny' (1..6 byte) strategy plus the dedicated oversize
  // byte-at-a-time regression already cover it.
  const strategies: Array<{ name: 'byte' | 'tiny' | 'mixed' | 'big' | 'random-cuts'; reps: number }> =
    corpus.length > 64 * 1024
      ? [
          { name: 'tiny', reps: 2 },
          { name: 'mixed', reps: 2 },
          { name: 'big', reps: 1 },
          { name: 'random-cuts', reps: 2 },
        ]
      : [
          { name: 'byte', reps: 1 },
          { name: 'tiny', reps: 2 },
          { name: 'mixed', reps: 2 },
          { name: 'big', reps: 1 },
          { name: 'random-cuts', reps: 2 },
        ];
  for (const { name: strategy, reps } of strategies) {
    for (let rep = 0; rep < reps; rep += 1) {
      const got: SseEvent[] = [];
      const diags: ReturnType<typeof parseSseBytes>['diagnostics'] = [];
      const parser = new SseParser({
        onEvent: (e) => got.push(e),
        onDiagnostic: (d) => diags.push(d),
      });
      const chunks = splitChunks(corpus, strategy, rng);
      for (const chunk of chunks) parser.push(chunk);
      const incomplete = parser.finish();
      assert.deepEqual(
        project(got),
        project(baseline.events),
        `${label}: event mismatch under strategy=${strategy} rep=${rep}`,
      );
      assert.deepEqual(
        diags.map((d) => [d.code, d.limitBytes]),
        baseline.diagnostics.map((d) => [d.code, d.limitBytes]),
        `${label}: diagnostic mismatch under ${strategy}`,
      );
      assert.equal(
        incomplete?.code ?? null,
        baseline.incomplete?.code ?? null,
        `${label}: incomplete mismatch under ${strategy}`,
      );
      if (incomplete && baseline.incomplete) {
        assert.equal(incomplete.tailLineBytes, baseline.incomplete.tailLineBytes, `${label}: tail bytes`);
        assert.equal(incomplete.blockBytes, baseline.incomplete.blockBytes, `${label}: block bytes`);
        assert.equal(incomplete.hasData, baseline.incomplete.hasData, `${label}: hasData`);
      }
    }
  }
}

test('spec edge semantics match the EventSource oracle findings', () => {
  const cases: Array<[string, string, Array<Partial<SseEvent>>]> = [
    ['empty event field defaults to message', 'event: \ndata: x\n\n', [{ type: 'message', data: 'x' }]],
    ['bare data line is empty value', 'data\ndata: x\n\n', [{ data: '\nx' }]],
    ['empty data line joins', 'data: a\ndata:\ndata: b\n\n', [{ data: 'a\n\nb' }]],
    ['NUL id ignored', 'id: a\x00b\ndata: x\n\n', [{ lastEventId: '', hasId: false }]],
    ['two spaces strip exactly one', 'data:  hello\n\n', [{ data: ' hello' }]],
    ['space before colon makes unknown field', 'data : x\n\n', []],
    ['CR-only endings dispatch', 'data: x\r\r', [{ data: 'x' }]],
    ['CR CR LF pairing', 'data: x\r\r\n', [{ data: 'x' }]],
    ['lone CR joins data lines', 'data: a\rdata: b\r\r', [{ data: 'a\nb' }]],
    ['BOM stripped', '\uFEFFdata: bom\n\n', [{ data: 'bom' }]],
    ['invalid retry ignored', 'retry: 12a\ndata: x\n\n', [{ retryMs: null }]],
    ['valid retry parsed', 'retry: 1500\ndata: x\n\n', [{ retryMs: 1500 }]],
    ['retry no space valid', 'retry:2000\ndata: x\n\n', [{ retryMs: 2000 }]],
    ['retry leading zeros', 'retry: 007\ndata: x\n\n', [{ retryMs: 7 }]],
    ['retry negative ignored', 'retry: -5\ndata: x\n\n', [{ retryMs: null }]],
  ];
  for (const [name, text, expected] of cases) {
    const { events } = parseSseBytes(Buffer.from(text, 'utf8'));
    if (expected.length === 0) {
      assert.equal(events.length, 0, `${name}: expected no events, got ${JSON.stringify(events)}`);
      continue;
    }
    assert.equal(events.length, expected.length, `${name}: event count`);
    expected.forEach((exp, i) => {
      for (const [k, v] of Object.entries(exp)) {
        assert.equal((events[i] as Record<string, unknown>)[k], v, `${name}: ${k}`);
      }
    });
  }
});

test('no event is dispatched without a blank line; finish reports incomplete', () => {
  const r1 = parseSseBytes(Buffer.from('data: x\n', 'utf8'));
  assert.equal(r1.events.length, 0);
  assert.ok(r1.incomplete);
  assert.equal(r1.incomplete?.hasData, true);
  assert.equal(r1.incomplete?.tailLineBytes, 0);

  const r2 = parseSseBytes(Buffer.from('data: x', 'utf8'));
  assert.equal(r2.events.length, 0);
  assert.ok(r2.incomplete);
  assert.equal(r2.incomplete?.tailLineBytes, 7);

  const r3 = parseSseBytes(Buffer.from('data: x\r', 'utf8'));
  assert.equal(r3.events.length, 0);
  assert.ok(r3.incomplete);
  assert.equal(r3.incomplete?.hasData, true);

  // Clean boundaries -> no incomplete notice.
  for (const clean of ['', '\n', '\n\n', 'data: x\n\n', 'data: x\r\r', ': c\n\n', '\r\n']) {
    const r = parseSseBytes(Buffer.from(clean, 'utf8'));
    assert.equal(r.incomplete, null, `clean tail ${JSON.stringify(clean)} should be complete`);
  }
});

test('event is handed out synchronously inside the terminating push call', () => {
  let delivered = false;
  let deliveredDuringFirstPush = false;
  const p = new SseParser({
    onEvent: () => {
      delivered = true;
      deliveredDuringFirstPush = inFirstPush;
    },
  });
  let inFirstPush = true;
  // Feed the event so the final blank line is terminated by a lone CR at the
  // end of this chunk (its paired LF arrives in the next call).
  p.push(Buffer.from('data: x\r\n\r', 'utf8'));
  inFirstPush = false;
  assert.equal(delivered, true, 'event delivered');
  assert.equal(deliveredDuringFirstPush, true, 'delivery happened inside the terminating push() call');
  // The paired LF must be swallowed as CRLF, not create an extra blank event.
  const after = p.push(Buffer.from('\n', 'utf8'));
  assert.equal(after.length, 0);
  p.finish();
});

test('exhaustive EOL matrix matches the independent reference and is split-invariant', () => {
  const matrix = buildEolMatrix();
  assert.ok(matrix.length >= 500, `matrix should be exhaustive, got ${matrix.length}`);
  let checked = 0;
  for (const c of matrix) {
    const ours = parseSseBytes(c.bytes);
    const ref = referenceParse(c.bytes);
    assert.deepEqual(
      project(ours.events),
      eventsToCompare(ref.events),
      `EOL matrix mismatch: ${c.id} [${c.eolSequence?.join(',')}] bytes=${c.bytes.toString('hex').slice(0, 120)}`,
    );
    assertChunkInvariant(c.bytes, c.id);
    checked += 1;
  }
  assert.equal(checked, matrix.length);
});

test('all hand cases are split-invariant and most match the reference', () => {
  const hand = buildHandCases();
  for (const c of hand) {
    assertChunkInvariant(c.bytes, c.id);
  }
  // Reference has no size cap, so oversized boundary cases are checked
  // separately with cap disabled.
  const cappedIds = new Set(['hand/oversize-just-over-1m', 'hand/oversize-2m']);
  for (const c of hand) {
    if (cappedIds.has(c.id)) continue;
    const ours = parseSseBytes(c.bytes);
    const ref = referenceParse(c.bytes);
    assert.deepEqual(project(ours.events), eventsToCompare(ref.events), `hand/reference mismatch: ${c.id}`);
  }
});

test('oversize block is diagnosed and discarded; later events survive; no tail leak', () => {
  // Crossing line is followed by more fields and the real blank line: the
  // discard state must persist until that real blank, so the tail fields of
  // the dropped block never become a spurious event.
  const corpus = Buffer.concat([
    Buffer.from('id: dropped-block\ndata: ' + 'z'.repeat(2 * 1024 * 1024) + '\n', 'ascii'),
    Buffer.from('event: leaked-type\ndata: must-not-escape\n\n', 'utf8'),
    Buffer.from('id: survivor\ndata: {"ok":true}\n\n', 'utf8'),
  ]);
  const events: SseEvent[] = [];
  const diags: ReturnType<typeof parseSseBytes>['diagnostics'] = [];
  const parser = new SseParser({
    maxEventBytes: DEFAULT_MAX_EVENT_BYTES,
    onEvent: (e) => events.push(e),
    onDiagnostic: (d) => diags.push(d),
  });
  // Feed byte-at-a-time too, to exercise crossing mid-chunk-stream.
  for (let i = 0; i < corpus.length; i += 1) parser.push(corpus.subarray(i, i + 1));
  const incomplete = parser.finish();

  assert.equal(diags.length, 1, `exactly one diagnostic, got ${JSON.stringify(diags)}`);
  assert.equal(diags[0].code, 'EVENT_TOO_LARGE');
  assert.equal(diags[0].limitBytes, DEFAULT_MAX_EVENT_BYTES);
  assert.ok(diags[0].countedBytes > DEFAULT_MAX_EVENT_BYTES);
  assert.equal(events.length, 1, `only survivor event, got ${events.map((e) => e.data)}`);
  assert.equal(events[0].data, '{"ok":true}');
  assert.equal(events[0].id, 'survivor');
  assert.equal(events[0].lastEventId, 'survivor', 'discarded block id must not leak into cursor');
  assert.equal(incomplete, null);

  // Same corpus in one shot via the convenience API.
  const one = parseSseBytes(corpus);
  assert.equal(one.events.length, 1);
  assert.equal(one.diagnostics.length, 1);
});

test('exactly 1 MiB wire block is accepted; strictly larger is dropped', () => {
  const exact = buildHandCases().find((c) => c.id === 'hand/exactly-1m-wire');
  assert.ok(exact);
  assert.equal(exact.bytes.length, DEFAULT_MAX_EVENT_BYTES, 'fixture must be exactly 1 MiB');
  const rExact = parseSseBytes(exact.bytes);
  assert.equal(rExact.events.length, 1);
  assert.equal(rExact.diagnostics.length, 0);
  assert.equal(rExact.events[0].data.length, DEFAULT_MAX_EVENT_BYTES - 8);

  const justOver = buildHandCases().find((c) => c.id === 'hand/oversize-just-over-1m');
  assert.ok(justOver);
  const rOver = parseSseBytes(justOver.bytes);
  assert.equal(rOver.diagnostics.length, 1);
  // The oversized event is dropped; the trailing normal event survives.
  assert.equal(rOver.events.length, 1);
  assert.equal(rOver.events[0].data, '{"ok":true}');
});

test('canonical frames round-trip through the parser with identical triples', () => {
  const corpus = buildHandCases().find((c) => c.id === 'hand/mixed-eol-stream')!;
  const parsed = parseSseBytes(corpus.bytes).events;
  const frames = Buffer.concat(parsed.map((e) => encodeSseEvent(e)));
  const reParsed = parseSseBytes(frames).events;
  assert.deepEqual(project(reParsed), project(parsed));
});

test('random adversarial bytes never crash and are split-invariant', () => {
  for (let seed = 1; seed <= 40; seed += 1) {
    const c = generateAdversarial(seed, 2048 + seed * 37);
    assertChunkInvariant(c.bytes, c.id);
    const r = parseSseBytes(c.bytes, { maxEventBytes: Number.MAX_SAFE_INTEGER });
    const ref = referenceParse(c.bytes);
    assert.deepEqual(
      project(r.events),
      eventsToCompare(ref.events),
      `adversarial/reference mismatch seed=${seed}`,
    );
  }
});

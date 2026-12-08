import { test } from 'node:test';
import assert from 'node:assert/strict';
import { ChatStreamSession, parseSseBytes } from '../src/index.ts';
import { generateChatCorpus, buildHandCases } from './helpers/corpus.ts';
import { mulberry32, splitChunks } from './helpers/rng.ts';

/** Run a session over a corpus with a given split strategy; return all outputs. */
function runSessionSplit(
  bytes: Buffer,
  strategy: Parameters<typeof splitChunks>[1],
  seed: number,
): {
  bytes: Buffer;
  chatEvents: unknown[];
  usage: ReturnType<ChatStreamSession['usage']>;
  lastEventId: string;
  done: boolean;
  incompleteCode: string | null;
  diagnostics: unknown[];
} {
  const session = new ChatStreamSession();
  const rng = mulberry32(seed);
  const chunks = splitChunks(bytes, strategy, rng);
  const byteParts: Buffer[] = [];
  const chatEvents: unknown[] = [];
  const diagnostics: unknown[] = [];
  for (const chunk of chunks) {
    const out = session.push(chunk);
    byteParts.push(out.bytes);
    chatEvents.push(...out.chatEvents);
    diagnostics.push(...out.diagnostics);
  }
  const finish = session.finish();
  return {
    bytes: Buffer.concat(byteParts),
    chatEvents,
    usage: finish.usage,
    lastEventId: finish.lastEventId,
    done: finish.done,
    incompleteCode: finish.incomplete?.code ?? null,
    diagnostics,
  };
}

test('realistic chat corpus: every delta text, usage, cursor and done match metadata', () => {
  const meta = generateChatCorpus(20261209, 24);

  // One-shot baseline.
  const base = runSessionSplit(meta.bytes, 'big', 1);
  assert.equal(base.done, true);
  assert.equal(base.incompleteCode, null);
  assert.equal(base.lastEventId, meta.idSequence[meta.idSequence.length - 1]);

  const deltas = base.chatEvents.filter((e) => (e as { kind: string }).kind === 'delta') as Array<{
    text: string;
  }>;
  assert.equal(deltas.length, meta.texts.length);
  assert.deepEqual(
    deltas.map((d) => d.text),
    meta.texts,
    'delta pieces arrive in order, including multilingual/emoji text',
  );

  const doneEvents = base.chatEvents.filter((e) => (e as { kind: string }).kind === 'done');
  assert.equal(doneEvents.length, 1, 'terminal done fires exactly once');

  const usageEvents = base.chatEvents.filter((e) => (e as { kind: string }).kind === 'usage');
  assert.equal(usageEvents.length, 1, 'only the final usage chunk carries usage');
  assert.deepEqual(
    {
      promptTokens: base.usage.promptTokens,
      completionTokens: base.usage.completionTokens,
      totalTokens: base.usage.totalTokens,
    },
    meta.usage,
    'accumulated usage equals the generator accounting',
  );

  // The forwarded canonical stream must re-parse to the same SSE event triples.
  const reParsed = parseSseBytes(base.bytes);
  assert.equal(reParsed.events.length, meta.eventBlockCount);
  const original = parseSseBytes(meta.bytes);
  assert.deepEqual(
    reParsed.events.map((e) => [e.type, e.data, e.lastEventId]),
    original.events.map((e) => [e.type, e.data, e.lastEventId]),
    'canonical forwarded bytes are EventSource-equivalent to the upstream bytes',
  );
});

test('session output is identical under every split strategy (chunk invariance)', () => {
  const meta = generateChatCorpus(777, 12);
  const strategies = ['byte', 'tiny', 'mixed', 'big', 'random-cuts'] as const;
  const baseline = runSessionSplit(meta.bytes, 'big', 42);
  for (const strategy of strategies) {
    const run = runSessionSplit(meta.bytes, strategy, 1234 + strategy.length);
    assert.ok(run.bytes.equals(baseline.bytes), `forwarded bytes differ under ${strategy}`);
    assert.deepEqual(run.chatEvents, baseline.chatEvents, `chat events differ under ${strategy}`);
    assert.deepEqual(run.usage, baseline.usage, `usage differs under ${strategy}`);
    assert.equal(run.lastEventId, baseline.lastEventId, `cursor differs under ${strategy}`);
    assert.equal(run.done, baseline.done, `done differs under ${strategy}`);
    assert.equal(run.incompleteCode, baseline.incompleteCode);
  }
});

test('duplicate [DONE] and frames after it are discarded; one terminal frame', () => {
  const corpus = Buffer.from(
    [
      'id: 1\ndata: {"choices":[{"delta":{"content":"a"}}]}\n\n',
      'data: [DONE]\n\n',
      'data: [DONE]\n\n',
      'id: 2\ndata: {"choices":[{"delta":{"content":"late"}}]}\n\n',
    ].join(''),
    'utf8',
  );
  const session = new ChatStreamSession();
  const out = session.push(corpus);
  const finish = session.finish();

  const done = out.chatEvents.filter((e) => e.kind === 'done');
  assert.equal(done.length, 1);
  const deltas = out.chatEvents.filter((e) => e.kind === 'delta');
  assert.equal(deltas.length, 1, 'only the pre-DONE delta is delivered');
  assert.equal((deltas[0] as { text: string }).text, 'a');
  assert.equal(finish.done, true);
  // Exactly one forwarded DONE frame, and no frame for the post-DONE event.
  const frames = parseSseBytes(out.bytes).events;
  assert.equal(frames.length, 2, 'one delta frame + one DONE frame');
  assert.equal(frames[1].data, '[DONE]');
  assert.equal(session.lastEventId, '1', 'cursor stops at the event before/at terminal; post-DONE id ignored');
});

test('reconnect cursor only advances from fully completed events; half block ignored', () => {
  // Three complete events with ids 1..3, then a half block that already has an
  // id line but no terminating blank line (upstream disconnect mid-event).
  const corpus = Buffer.from(
    'id: 1\ndata: {"choices":[{"delta":{"content":"a"}}]}\n\n' +
      'id: 2\ndata: {"choices":[{"delta":{"content":"b"}}]}\n\n' +
      'id: 3\ndata: {"choices":[{"delta":{"content":"c"}}]}\n\n' +
      'id: 4\ndata: {"choices":[{"delta":{"content":"half',
    'utf8',
  );
  const session = new ChatStreamSession();
  // Feed byte-at-a-time to maximise boundary stress.
  for (let i = 0; i < corpus.length; i += 1) session.push(corpus.subarray(i, i + 1));
  const finish = session.finish();

  assert.equal(session.lastEventId, '3', 'cursor must not advance to the half event id 4');
  assert.ok(finish.incomplete, 'half block must be reported incomplete');
  assert.equal(finish.incomplete?.hasData, true);
  const deltas = [];
  // Re-run collecting chat events via per-push results.
  const s2 = new ChatStreamSession();
  for (let i = 0; i < corpus.length; i += 1) {
    const r = s2.push(corpus.subarray(i, i + 1));
    for (const e of r.chatEvents) if (e.kind === 'delta') deltas.push(e.text);
  }
  assert.deepEqual(deltas, ['a', 'b', 'c'], 'complete events delivered in order; half never emitted');
});

test('usage is accumulated across multiple usage-bearing chunks', () => {
  const corpus = Buffer.from(
    'data: {"usage":{"prompt_tokens":10,"completion_tokens":2,"total_tokens":12}}\n\n' +
      'data: {"usage":{"prompt_tokens":5,"completion_tokens":3}}\n\n' +
      'data: [DONE]\n\n',
    'utf8',
  );
  const session = new ChatStreamSession();
  const out = session.push(corpus);
  const finish = session.finish();
  assert.deepEqual(finish.usage, {
    promptTokens: 15,
    completionTokens: 5,
    totalTokens: 20, // second chunk total missing -> p+c = 8; 12+8
    samples: 2,
  });
  assert.equal(out.chatEvents.filter((e) => e.kind === 'usage').length, 2);
});

test('malformed data JSON is reported but never crashes and the frame is forwarded', () => {
  const corpus = Buffer.from('data: not-json-at-all\n\ndata: [DONE]\n\n', 'utf8');
  const session = new ChatStreamSession();
  const out = session.push(corpus);
  const bad = out.chatEvents.find((e) => e.kind === 'invalid-json');
  assert.ok(bad, 'invalid-json chat event emitted');
  assert.equal((bad as { data: string }).data, 'not-json-at-all');
  assert.equal(out.chatEvents.filter((e) => e.kind === 'done').length, 1);
  // The raw data frame is still forwarded verbatim (canonical framing preserves it).
  const reparsed = parseSseBytes(out.bytes).events;
  assert.equal(reparsed[0].data, 'not-json-at-all');
});

test('every hand corpus drives the session without throwing and stays split-invariant', () => {
  const cases = buildHandCases();
  for (const c of cases) {
    const one = runSessionSplit(c.bytes, 'big', 1);
    const strategies: Array<Parameters<typeof splitChunks>[1]> =
      c.bytes.length > 64 * 1024 ? ['tiny', 'mixed'] : ['byte', 'tiny', 'mixed'];
    for (const strategy of strategies) {
      const run = runSessionSplit(c.bytes, strategy, 99);
      assert.ok(run.bytes.equals(one.bytes), `${c.id}: bytes differ under ${strategy}`);
      assert.deepEqual(run.chatEvents, one.chatEvents, `${c.id}: chat events differ under ${strategy}`);
      assert.deepEqual(run.usage, one.usage, `${c.id}: usage differs under ${strategy}`);
      assert.equal(run.lastEventId, one.lastEventId, `${c.id}: cursor differs under ${strategy}`);
      assert.equal(run.done, one.done, `${c.id}: done differs under ${strategy}`);
    }
  }
});

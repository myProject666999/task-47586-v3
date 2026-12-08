import { test } from 'node:test';
import assert from 'node:assert/strict';
import { parseSseBytes } from '../src/index.ts';
import { generateAdversarial } from './helpers/corpus.ts';
import { runEventSourceOracle, ourTriples } from './helpers/es-oracle.ts';

/**
 * Regression for a subtle EventSource semantics edge found by the fuzz 对拍:
 * within one event block, repeated `event:` fields resolve to the LAST
 * NON-EMPTY value; a later empty `event:` does not reset an earlier type.
 * The oracle worker now captures every dispatched MessageEvent via
 * dispatchEvent wrapping, so named/garbage event types are observed too.
 */

const VARIANTS: Array<[string, string, string, string]> = [
  // [id, sse bytes, expected resolved type, expected data]
  ['empty-only', 'event: \ndata: x\n\n', 'message', 'x'],
  ['garbage-then-empty', 'event: garbage-type\nevent:\ndata: x\n\n', 'garbage-type', 'x'],
  ['garbage-then-space-empty', 'event: garbage-type\nevent: \ndata: x\n\n', 'garbage-type', 'x'],
  ['two-nonempty-last-wins', 'event: first\nevent: second\ndata: x\n\n', 'second', 'x'],
  ['empty-then-garbage', 'event:\nevent: garbage-type\ndata: x\n\n', 'garbage-type', 'x'],
  ['bare-event-after-garbage', 'event: garbage-type\nevent\ndata: x\n\n', 'garbage-type', 'x'],
  ['normal-single', 'event: chat.chunk\ndata: {"a":1}\n\n', 'chat.chunk', '{"a":1}'],
];

test('repeated event fields: last non-empty value wins (parser)', () => {
  for (const [id, text, expectedType, expectedData] of VARIANTS) {
    const r = parseSseBytes(Buffer.from(text, 'utf8'));
    assert.equal(r.events.length, 1, `${id}: one event`);
    assert.equal(r.events[0].type, expectedType, `${id}: type`);
    assert.equal(r.events[0].data, expectedData, `${id}: data`);
  }
});

test('repeated event fields match the built-in EventSource (all types captured)', { timeout: 120_000 }, async () => {
  const inputs = VARIANTS.map(([id, text]) => {
    const bytes = Buffer.from(text, 'utf8');
    return { id, bytes, ourEvents: parseSseBytes(bytes).events };
  });

  // Plus the exact adversarial corpus that exposed the listener-blind spot,
  // and its diverging 3264-byte block (bytes [192,3456) of the seed).
  const adv = generateAdversarial(20157, 64 + ((157 * 137) % 8192));
  const block = adv.bytes.subarray(192, 3456);
  inputs.push(
    { id: 'adv-20157-full', bytes: adv.bytes, ourEvents: parseSseBytes(adv.bytes, { maxEventBytes: Number.MAX_SAFE_INTEGER }).events },
    { id: 'adv-20157-block', bytes: Buffer.from(block), ourEvents: parseSseBytes(block, { maxEventBytes: Number.MAX_SAFE_INTEGER }).events },
  );

  const batch = await runEventSourceOracle(inputs, 180_000);
  assert.equal(batch.fatal, undefined);
  const byId = new Map(batch.results.map((r) => [r.id, r]));

  for (const input of inputs) {
    const r = byId.get(input.id);
    assert.ok(r, `${input.id}: oracle result present`);
    assert.equal(r?.error, undefined, `${input.id}: oracle error ${r?.error}`);
    assert.equal(r?.timedOut, undefined, `${input.id}: oracle timeout`);
    assert.deepEqual(
      r?.events,
      ourTriples(input.ourEvents),
      `${input.id}: EventSource triples must match (all event types captured)`,
    );
  }
});

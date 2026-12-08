import { test } from 'node:test';
import assert from 'node:assert/strict';
import { parseSseBytes } from '../src/index.ts';
import { buildEolMatrix, buildHandCases, generateChatCorpus, generateAdversarial, type CorpusCase } from './helpers/corpus.ts';
import { referenceParse, eventsToCompare } from './helpers/reference.ts';
import { runEventSourceOracle, ourTriples } from './helpers/es-oracle.ts';

/**
 * Cross-check our parser against TWO independent oracles on the same bytes:
 *  1. test/helpers/reference.ts — a simple one-shot string-spec implementation.
 *  2. Node's built-in EventSource (undici, WHATWG implementation) over loopback
 *     HTTP — the platform stand-in for a browser EventSource.
 *
 * The EventSource batch is a curated-but-broad subset (the full 3^k matrix is
 * checked against the reference + split invariance in parser.test.ts; the
 * fuzz script runs a larger ES sample and writes records/).
 */

function pickEsCases(): CorpusCase[] {
  const matrix = buildEolMatrix();
  const hand = buildHandCases();
  const chosen: CorpusCase[] = [];

  // Every case of the two 2-slot skeletons (18 exhaustive EOL sequences).
  for (const c of matrix) {
    if (c.id.startsWith('eol/one-data-event/') || c.id.startsWith('eol/empty-data-line/')) {
      chosen.push(c);
    }
  }
  // Deterministic stride sample of the 5-slot skeletons (~60).
  const fiveSlot = matrix.filter(
    (c) =>
      c.id.startsWith('eol/full-fields/') ||
      c.id.startsWith('eol/multi-data-two-events/') ||
      c.id.startsWith('eol/comments-interspersed/'),
  );
  for (let i = 0; i < fiveSlot.length; i += 13) chosen.push(fiveSlot[i]);

  // All well-formed hand cases (oversize is compared with the cap disabled so
  // the framing itself is still checked against EventSource).
  chosen.push(...hand);

  // A few realistic chat corpora and adversarial seeds.
  for (const seed of [1, 2, 3]) chosen.push({ ...generateChatCorpus(seed, 10), category: 'chat', description: `chat seed ${seed}`, id: `chat-es/${seed}` } as CorpusCase);
  for (let seed = 1; seed <= 12; seed += 1) chosen.push(generateAdversarial(5000 + seed, 1200));

  // De-duplicate by id.
  const seen = new Set<string>();
  return chosen.filter((c) => (seen.has(c.id) ? false : (seen.add(c.id), true)));
}

test('reference parser agrees with the streaming parser on the ES corpus set (cap disabled)', () => {
  const cases = pickEsCases();
  let checked = 0;
  for (const c of cases) {
    const ours = parseSseBytes(c.bytes, { maxEventBytes: Number.MAX_SAFE_INTEGER });
    const ref = referenceParse(c.bytes);
    assert.deepEqual(
      ourTriples(ours.events),
      eventsToCompare(ref.events).map((e) => ({ type: e.type, data: e.data, lastEventId: e.lastEventId })),
      `reference mismatch: ${c.id}`,
    );
    checked += 1;
  }
  assert.ok(checked >= 120, `expected a broad corpus set, got ${checked}`);
});

test('built-in EventSource parses the same bytes into the same event triples', { timeout: 240_000 }, async () => {
  const cases = pickEsCases();

  // Our parse (cap disabled, so size policy does not hide framing differences).
  const ourByid = new Map<string, ReturnType<typeof parseSseBytes>['events']>();
  const oracleInputs = cases.map((c) => {
    const result = parseSseBytes(c.bytes, { maxEventBytes: Number.MAX_SAFE_INTEGER });
    ourByid.set(c.id, result.events);
    return { id: c.id, bytes: c.bytes, ourEvents: result.events };
  });

  const batch = await runEventSourceOracle(oracleInputs, 200_000);
  assert.equal(batch.fatal, undefined, `oracle worker fatal: ${batch.fatal}`);
  const byId = new Map(batch.results.map((r) => [r.id, r]));

  const mismatches: string[] = [];
  let timedOut = 0;
  let errored = 0;
  for (const c of cases) {
    const result = byId.get(c.id);
    if (!result) {
      mismatches.push(`${c.id}: no oracle result`);
      continue;
    }
    if (result.timedOut) timedOut += 1;
    if (result.error) errored += 1;
    const expected = ourTriples(ourByid.get(c.id) ?? []);
    if (JSON.stringify(result.events) !== JSON.stringify(expected)) {
      mismatches.push(
        `${c.id}\n  ours=${JSON.stringify(expected).slice(0, 400)}\n  es  =${JSON.stringify(result.events).slice(0, 400)}`,
      );
    }
  }

  // The oracle must be healthy: no worker-level errors/timeouts on this set
  // (individual weird bytes still produce a parse, not a worker failure).
  assert.equal(errored, 0, `oracle reported errors: ${batch.results.filter((r) => r.error).map((r) => `${r.id}:${r.error}`).join(' | ')}`);
  assert.equal(timedOut, 0, `${timedOut} oracle cases timed out`);
  assert.equal(mismatches.length, 0, `EventSource mismatches (${mismatches.length}):\n${mismatches.slice(0, 12).join('\n')}`);
});

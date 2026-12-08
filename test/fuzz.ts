/**
 * Heavy deterministic differential fuzz / 对拍 producer.
 *
 * For every generated corpus it checks, across many random chunk partitions:
 *   - streaming SseParser vs the one-shot parser (chunk invariance),
 *   - our parser triples vs the independent one-shot reference parser,
 *   - ChatStreamSession outputs (forwarded bytes / chat events / usage /
 *     cursor / done) under every split vs one-shot,
 * and then runs a stratified sample through the built-in EventSource oracle.
 *
 * Writes records/fuzz-report.json and records/es-differential.json and exits
 * non-zero on any mismatch. Run: node test/fuzz.ts
 */

import { mkdirSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { SseParser, ChatStreamSession, parseSseBytes } from '../src/index.ts';
import {
  buildStaticCorpus,
  buildHandCases,
  generateChatCorpus,
  generateAdversarial,
  type CorpusCase,
} from './helpers/corpus.ts';
import { referenceParse, eventsToCompare } from './helpers/reference.ts';
import { mulberry32, splitChunks } from './helpers/rng.ts';
import { runEventSourceOracle, ourTriples } from './helpers/es-oracle.ts';

const HERE = dirname(fileURLToPath(import.meta.url));
const RECORDS_DIR = join(HERE, '..', 'records');
mkdirSync(RECORDS_DIR, { recursive: true });

const HUGE_CAP = Number.MAX_SAFE_INTEGER;
const failures: string[] = [];
let comparisonCount = 0;
let splitRunCount = 0;

function triples(events: ReturnType<typeof parseSseBytes>['events']): unknown[] {
  return events.map((e) => [e.type, e.data, e.lastEventId, e.id, e.hasId, e.retryMs]);
}

/** Run a parser over a corpus with a strategy; return projected events. */
function parseWithSplit(bytes: Buffer, strategy: Parameters<typeof splitChunks>[1], seed: number, cap?: number) {
  const got: ReturnType<typeof parseSseBytes>['events'] = [];
  const diags: ReturnType<typeof parseSseBytes>['diagnostics'] = [];
  const parser = new SseParser({
    ...(cap === undefined ? {} : { maxEventBytes: cap }),
    onEvent: (e) => got.push(e),
    onDiagnostic: (d) => diags.push(d),
  });
  const rng = mulberry32(seed);
  for (const chunk of splitChunks(bytes, strategy, rng)) parser.push(chunk);
  const incomplete = parser.finish();
  return { got, diags, incomplete };
}

function sessionWithSplit(bytes: Buffer, strategy: Parameters<typeof splitChunks>[1], seed: number) {
  const session = new ChatStreamSession();
  const rng = mulberry32(seed);
  const parts: Buffer[] = [];
  const chat: unknown[] = [];
  const diags: unknown[] = [];
  for (const chunk of splitChunks(bytes, strategy, rng)) {
    const out = session.push(chunk);
    parts.push(out.bytes);
    chat.push(...out.chatEvents);
    diags.push(...out.diagnostics);
  }
  const fin = session.finish();
  return {
    bytes: Buffer.concat(parts),
    chat: JSON.stringify(chat),
    usage: JSON.stringify(fin.usage),
    cursor: fin.lastEventId,
    done: fin.done,
    incomplete: fin.incomplete?.code ?? null,
    diags: JSON.stringify(diags),
  };
}

function checkCorpus(c: CorpusCase): void {
  comparisonCount += 1;

  // 1) Framing vs independent reference, cap disabled (so size policy does not
  //    hide framing equivalence on the oversized fixtures).
  const ours = parseSseBytes(c.bytes, { maxEventBytes: HUGE_CAP });
  const ref = referenceParse(c.bytes);
  if (JSON.stringify(triples(ours.events)) !== JSON.stringify(eventsToCompare(ref.events).map((e) => [e.type, e.data, e.lastEventId, e.id, e.hasId, e.retryMs]))) {
    failures.push(`reference mismatch: ${c.id}`);
    return;
  }

  // 2) Streaming split invariance of the raw parser (default cap) across strategies.
  const baselineDefault = parseSseBytes(c.bytes);
  const strategies: Array<Parameters<typeof splitChunks>[1]> =
    c.bytes.length > 64 * 1024 ? ['tiny', 'mixed', 'random-cuts'] : ['byte', 'tiny', 'mixed', 'random-cuts'];
  for (const strategy of strategies) {
    for (let rep = 0; rep < 2; rep += 1) {
      splitRunCount += 1;
      const run = parseWithSplit(c.bytes, strategy, 1000 + comparisonCount * 7 + rep * 13 + strategy.length, undefined);
      if (JSON.stringify(triples(run.got)) !== JSON.stringify(triples(baselineDefault.events))) {
        failures.push(`parser split mismatch: ${c.id} ${strategy} rep${rep}`);
        return;
      }
      if (JSON.stringify(run.diags.map((d) => d.code)) !== JSON.stringify(baselineDefault.diagnostics.map((d) => d.code))) {
        failures.push(`diagnostic split mismatch: ${c.id} ${strategy}`);
        return;
      }
      if ((run.incomplete?.code ?? null) !== (baselineDefault.incomplete?.code ?? null)) {
        failures.push(`incomplete split mismatch: ${c.id} ${strategy}`);
        return;
      }
    }
  }

  // 3) Session-level chunk invariance (bytes + chat view + accounting + cursor).
  const baseSession = sessionWithSplit(c.bytes, 'big', 555);
  for (const strategy of strategies) {
    const run = sessionWithSplit(c.bytes, strategy, 777 + comparisonCount * 3 + strategy.length);
    if (!run.bytes.equals(baseSession.bytes)) {
      failures.push(`session bytes mismatch: ${c.id} ${strategy}`);
      return;
    }
    if (run.chat !== baseSession.chat || run.usage !== baseSession.usage ||
      run.cursor !== baseSession.cursor || run.done !== baseSession.done ||
      run.incomplete !== baseSession.incomplete || run.diags !== baseSession.diags) {
      failures.push(`session state mismatch: ${c.id} ${strategy}`);
      return;
    }
  }
}

async function main(): Promise<void> {
  const startedAt = new Date().toISOString();
  const t0 = Date.now();

  const corpora: CorpusCase[] = [...buildStaticCorpus()];
  for (let seed = 1; seed <= 60; seed += 1) {
    const meta = generateChatCorpus(9000 + seed, 8 + (seed % 24));
    corpora.push({
      id: `chat-fuzz/${seed}`,
      category: 'chat',
      bytes: meta.bytes,
      description: `chat corpus seed ${9000 + seed}`,
    });
  }
  for (let seed = 1; seed <= 400; seed += 1) {
    corpora.push(generateAdversarial(20000 + seed, 64 + ((seed * 137) % 8192)));
  }

  for (const c of corpora) checkCorpus(c);

  // 4) Stratified EventSource oracle sample.
  const esRng = mulberry32(0x5e5);
  const esSample: CorpusCase[] = [];
  const pushSample = (c: CorpusCase): void => {
    if (esSample.length < 220) esSample.push(c);
  };
  // All hand cases (rich edges), then deterministic spread of the rest.
  for (const c of buildHandCases()) pushSample(c);
  const rest = corpora.filter((c) => c.category !== 'hand');
  for (let i = 0; i < rest.length && esSample.length < 220; i += 1) {
    if (esRng() < 0.12) pushSample(rest[i]);
  }
  while (esSample.length < Math.min(220, rest.length + buildHandCases().length)) {
    pushSample(rest[Math.floor(esRng() * rest.length)]);
  }

  const esInputs = esSample.map((c) => {
    const events = parseSseBytes(c.bytes, { maxEventBytes: HUGE_CAP }).events;
    return { id: c.id, bytes: c.bytes, ourEvents: events };
  });
  const esStart = Date.now();
  const oracle = await runEventSourceOracle(esInputs, 300_000);
  const esDurationMs = Date.now() - esStart;
  const esById = new Map(oracle.results.map((r) => [r.id, r]));
  const esMismatches: string[] = [];
  let esErrors = 0;
  let esTimeouts = 0;
  let esMatched = 0;
  for (const input of esInputs) {
    const r = esById.get(input.id);
    if (!r) { esMismatches.push(`${input.id}: missing oracle result`); continue; }
    if (r.error) { esErrors += 1; esMismatches.push(`${input.id}: oracle error ${r.error}`); }
    if (r.timedOut) esTimeouts += 1;
    const expected = ourTriples(input.ourEvents);
    if (JSON.stringify(r.events) === JSON.stringify(expected)) esMatched += 1;
    else esMismatches.push(`${input.id}: ours=${JSON.stringify(expected).slice(0, 300)} es=${JSON.stringify(r.events).slice(0, 300)}`);
  }

  const report = {
    generatedAt: startedAt,
    durationMs: Date.now() - t0,
    node: process.version,
    platform: process.platform,
    arch: process.arch,
    corpusCount: corpora.length,
    comparisons: comparisonCount,
    splitRuns: splitRunCount,
    referenceFailures: failures.length,
    failures: failures.slice(0, 50),
    eventSource: {
      sampleCount: esInputs.length,
      matched: esMatched,
      mismatches: esMismatches.length,
      oracleErrors: esErrors,
      timeouts: esTimeouts,
      durationMs: esDurationMs,
      mismatchDetails: esMismatches.slice(0, 30),
      oracle: 'Node built-in EventSource (undici) via loopback HTTP, --experimental-eventsource',
    },
    ok: failures.length === 0 && esMismatches.length === 0 && esErrors === 0 && esTimeouts === 0,
  };

  writeFileSync(join(RECORDS_DIR, 'fuzz-report.json'), JSON.stringify(report, null, 2));
  writeFileSync(join(RECORDS_DIR, 'es-differential.json'), JSON.stringify({
    generatedAt: report.generatedAt,
    sampleCount: esInputs.length,
    matched: esMatched,
    mismatches: esMismatches,
  }, null, 2));

  console.log(JSON.stringify({
    corpusCount: report.corpusCount,
    comparisons: report.comparisons,
    splitRuns: report.splitRuns,
    referenceFailures: report.referenceFailures,
    es: report.eventSource,
    ok: report.ok,
  }, null, 2));

  if (!report.ok) {
    console.error('FUZZ FAILED:\n' + [...failures, ...esMismatches].slice(0, 20).join('\n'));
    process.exit(1);
  }
  console.log('FUZZ OK');
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});

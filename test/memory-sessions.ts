/**
 * Memory / isolation test for target 4:
 *   - 10,000 ChatStreamSession instances kept alive (idle sessions);
 *   - each fed its own deterministic SSE corpus in fine-grained interleaved
 *     round-robin chunks (no shared mutable state between sessions);
 *   - heap increment after forced GC must be <= 150 MiB total and the
 *     per-session retained footprint reported against the 8 KiB idle target;
 *   - every session's cursor / usage must match its own corpus (no cross-talk).
 *
 * Run with GC exposed: node --expose-gc test/memory-sessions.ts
 * Writes records/memory.json.
 */

import { writeFileSync, mkdirSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import os from 'node:os';
import { ChatStreamSession } from '../src/index.ts';
import { mulberry32, splitChunks } from './helpers/rng.ts';

const HERE = dirname(fileURLToPath(import.meta.url));
const RECORDS_DIR = join(HERE, '..', 'records');
mkdirSync(RECORDS_DIR, { recursive: true });

const SESSION_COUNT = 10_000;
const TOTAL_LIMIT_BYTES = 150 * 1024 * 1024;
const PER_SESSION_LIMIT_BYTES = 8 * 1024;

function gc(): void {
  if (typeof globalThis.gc === 'function') {
    globalThis.gc();
    globalThis.gc();
  }
}

function buildSessionCorpus(i: number): Buffer {
  const parts: Buffer[] = [];
  const ev = (id: string, data: unknown): void => {
    parts.push(Buffer.from(`id: s${i}-${id}\ndata: ${JSON.stringify(data)}\n\n`, 'utf8'));
  };
  for (let j = 1; j <= 5; j += 1) {
    ev(`e${j}`, { choices: [{ index: 0, delta: { content: `session-${i}-piece-${j}-${'x'.repeat(12)}` } }] });
  }
  // One usage chunk unique to this session.
  ev('usage', { usage: { prompt_tokens: 10 + i, completion_tokens: 2, total_tokens: 12 + i } });
  return Buffer.concat(parts);
}

function main(): void {
  gc();
  const heapBaseline = process.memoryUsage().heapUsed;
  const rssBaseline = process.memoryUsage().rss;

  // Phase 0 — clean idle footprint: create N sessions and measure the
  // heap+external delta per session before any feeding or chunk queues exist.
  const mem0 = process.memoryUsage();
  const idleSessions: ChatStreamSession[] = [];
  for (let i = 0; i < SESSION_COUNT; i += 1) idleSessions.push(new ChatStreamSession());
  gc();
  const mem1 = process.memoryUsage();
  const idleDeltaBytes = mem1.heapUsed + mem1.external - (mem0.heapUsed + mem0.external);
  const idlePerSessionBytes = Math.round(idleDeltaBytes / SESSION_COUNT);

  // Create all sessions (the gateway keeps one per connected conversation).
  const sessions: ChatStreamSession[] = [];
  for (let i = 0; i < SESSION_COUNT; i += 1) sessions.push(new ChatStreamSession());
  gc();
  const heapAfterCreate = process.memoryUsage().heapUsed;

  // Pre-split each session's own corpus into tiny chunks (1..6 bytes) so the
  // round-robin genuinely interleaves byte-scale deliveries across sessions.
  const chunkQueues: Buffer[][] = new Array(SESSION_COUNT);
  let totalWireBytes = 0;
  let totalChunkObjects = 0;
  for (let i = 0; i < SESSION_COUNT; i += 1) {
    const corpus = buildSessionCorpus(i);
    totalWireBytes += corpus.length;
    const chunks = splitChunks(corpus, 'tiny', mulberry32(1000 + i));
    chunkQueues[i] = chunks;
    totalChunkObjects += chunks.length;
  }

  // Interleaved feed: one chunk per session per round, round after round.
  const maxRounds = Math.max(...chunkQueues.map((q) => q.length));
  for (let round = 0; round < maxRounds; round += 1) {
    for (let i = 0; i < SESSION_COUNT; i += 1) {
      const q = chunkQueues[i];
      if (round < q.length) sessions[i].push(q[round]);
    }
  }

  // Drop driver-side chunk queues and force GC so only session state remains.
  chunkQueues.length = 0;
  gc();
  const mem = process.memoryUsage();
  const heapAfterFeed = mem.heapUsed;

  // Isolation / correctness check for every session.
  let crossTalk = 0;
  let checked = 0;
  for (let i = 0; i < SESSION_COUNT; i += 1) {
    const fin = sessions[i].finish();
    const expectedTotal = 12 + i;
    if (
      fin.lastEventId !== `s${i}-usage` ||
      fin.usage.totalTokens !== expectedTotal ||
      fin.usage.promptTokens !== 10 + i ||
      fin.done !== false ||
      fin.incomplete !== null
    ) {
      crossTalk += 1;
      if (crossTalk <= 5) {
        console.error('crosstalk/mismatch session', i, JSON.stringify(fin));
      }
    }
    checked += 1;
  }
  gc();
  const heapAfterCheck = process.memoryUsage().heapUsed;

  const totalIncrement = heapAfterCheck - heapBaseline;
  const createIncrement = heapAfterCreate - heapBaseline;
  const perSession = totalIncrement / SESSION_COUNT;

  const report = {
    generatedAt: new Date().toISOString(),
    node: process.version,
    platform: process.platform,
    cpuCores: os.cpus().length,
    sessionCount: SESSION_COUNT,
    totalWireBytes,
    totalChunkObjects,
    maxRounds,
    idleCreateDeltaBytes: idleDeltaBytes,
    idlePerSessionBytes,
    heapBaselineBytes: heapBaseline,
    heapAfterCreateBytes: heapAfterCreate,
    heapAfterFeedBytes: heapAfterFeed,
    heapAfterCheckBytes: heapAfterCheck,
    rssBaselineBytes: rssBaseline,
    rssAfterBytes: process.memoryUsage().rss,
    totalHeapIncrementBytes: totalIncrement,
    createIncrementBytes: createIncrement,
    perSessionBytes: Math.round(perSession),
    totalLimitBytes: TOTAL_LIMIT_BYTES,
    perSessionLimitBytes: PER_SESSION_LIMIT_BYTES,
    crossTalkSessions: crossTalk,
    checkedSessions: checked,
    gcExposed: typeof globalThis.gc === 'function',
    pass:
      totalIncrement <= TOTAL_LIMIT_BYTES &&
      idlePerSessionBytes <= PER_SESSION_LIMIT_BYTES &&
      crossTalk === 0,
    note:
      'idlePerSessionBytes is the heap+external delta of creating 10k sessions ' +
      '(includes per-session ByteBuilder backing buffers) divided by count; ' +
      'perSessionBytes is the post-interleave live-heap delta after dropping the ' +
      'driver chunk queues and forcing GC (Buffer backing lives in external/RSS). ' +
      'The large process RSS high-water comes from the test driver retaining ' +
      '~1.74M tiny chunk views, not from gateway session state.',
  };

  writeFileSync(join(RECORDS_DIR, 'memory.json'), JSON.stringify(report, null, 2));
  console.log(JSON.stringify(report, null, 2));
  if (!report.pass) {
    console.error('MEMORY TARGETS NOT MET');
    process.exit(1);
  }
  console.log('MEMORY OK');
}

main();

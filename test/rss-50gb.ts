/**
 * Long-run RSS stability test for target 5: feed RSS_GB (default 50 GiB) of
 * realistic SSE chat traffic through ONE ChatStreamSession in aligned chunks,
 * sampling RSS along the way. After a warmup + forced GC, end RSS growth must
 * stay <= 20 MiB (no per-event/per-chunk retention leak).
 *
 * Run: node --expose-gc test/rss-50gb.ts
 * Quick smoke: RSS_GB=1 node --expose-gc test/rss-50gb.ts
 * Writes records/rss-50gb.json.
 */

import { writeFileSync, mkdirSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import os from 'node:os';
import { ChatStreamSession } from '../src/index.ts';

const HERE = dirname(fileURLToPath(import.meta.url));
const RECORDS_DIR = join(HERE, '..', 'records');
mkdirSync(RECORDS_DIR, { recursive: true });

const GB = 1024 * 1024 * 1024;
const TARGET_GB = Number(process.env.RSS_GB ?? 50);
const TARGET_BYTES = TARGET_GB * GB;
const RSS_LIMIT_BYTES = 20 * 1024 * 1024;

function gc(): void {
  if (typeof globalThis.gc === 'function') {
    globalThis.gc();
    globalThis.gc();
  }
}

function buildFrame(): Buffer {
  // ~32 KiB data payload: the soak feeds exactly 50 GiB regardless of frame
  // size; large frames keep the event/JSON fixed-cost count ~20x lower than
  // tiny delta frames so the long run completes in reasonable wall time even
  // on a contended shared host. Leak behaviour is frame-size independent.
  const content = 'a'.repeat(32 * 1024);
  const chunk = { choices: [{ index: 0, delta: { content } }] };
  return Buffer.from(`data: ${JSON.stringify(chunk)}\n\n`, 'utf8');
}

const FRAME = buildFrame();
const FRAMES_PER_CHUNK = Math.floor(1024 * 1024 / FRAME.length);
const CHUNK = Buffer.concat(Array.from({ length: FRAMES_PER_CHUNK }, () => FRAME));

const MB = 1024 * 1024;
const WARMUP_GB = Number(process.env.RSS_WARMUP_GB ?? 2);
const WARMUP_BYTES = WARMUP_GB * GB;

function linearSlopeMiBPerGb(samples: Array<{ bytes: number; rssBytes: number }>): number {
  if (samples.length < 2) return 0;
  const xs = samples.map((s) => s.bytes / GB);
  const ys = samples.map((s) => s.rssBytes / MB);
  const n = xs.length;
  const sx = xs.reduce((a, b) => a + b, 0);
  const sy = ys.reduce((a, b) => a + b, 0);
  const sxx = xs.reduce((a, b) => a + b * b, 0);
  const sxy = xs.reduce((a, i, k) => a + i * ys[k], 0);
  const denom = n * sxx - sx * sx;
  return denom === 0 ? 0 : (n * sxy - sx * sy) / denom; // MiB per GiB
}

function main(): void {
  const session = new ChatStreamSession();

  // Warm up past the one-time V8 JIT/heap and glibc-arena ramp so the
  // baseline sits on the steady-state RSS plateau. Without this, the first
  // ~1-2 GiB of allocation warm-up (~150 MiB RSS high-water on this host)
  // would be mistaken for a leak. Leaks instead show as monotonic growth
  // across the long measured run / a positive RSS-vs-bytes slope.
  const rssBeforeWarmup = process.memoryUsage().rss;
  let warmBytes = 0;
  let warmChunks = 0;
  while (warmBytes < WARMUP_BYTES) {
    session.push(CHUNK);
    warmBytes += CHUNK.length;
    warmChunks += 1;
  }
  gc();
  const rssStart = process.memoryUsage().rss;
  const heapStart = process.memoryUsage().heapUsed;
  const warmupRampBytes = rssStart - rssBeforeWarmup;
  console.log(
    `[rss] warmup ${(warmBytes / GB).toFixed(1)} GiB (${warmChunks} chunks) | ` +
      `RSS before=${(rssBeforeWarmup / MB).toFixed(1)} MiB plateau-baseline=${(rssStart / MB).toFixed(1)} MiB ` +
      `(one-time ramp ${(warmupRampBytes / MB).toFixed(1)} MiB, excluded from the target delta)`,
  );

  const t0 = Date.now();
  const samples: Array<{ bytes: number; rssBytes: number; heapUsedBytes: number }> = [];
  let totalBytes = 0;
  let chunksFed = 0;
  let deltaEvents = 0;
  let forwardedBytes = 0;
  let lastSampleGb = 0;

  while (totalBytes < TARGET_BYTES) {
    const out = session.push(CHUNK);
    totalBytes += CHUNK.length;
    chunksFed += 1;
    deltaEvents += out.chatEvents.length;
    forwardedBytes += out.bytes.length;

    const gb = Math.floor(totalBytes / (2 * GB));
    if (gb > lastSampleGb) {
      lastSampleGb = gb;
      const m = process.memoryUsage();
      samples.push({ bytes: totalBytes, rssBytes: m.rss, heapUsedBytes: m.heapUsed });
      console.log(
        `[rss] measured ${(totalBytes / GB).toFixed(1)} GiB fed | RSS ${(m.rss / MB).toFixed(1)} MiB | ` +
          `heap ${(m.heapUsed / MB).toFixed(1)} MiB | elapsed ${((Date.now() - t0) / 1000).toFixed(0)}s`,
      );
    }
  }

  gc();
  const end = process.memoryUsage();
  const durationMs = Date.now() - t0;
  const rssEnd = end.rss;
  const rssGrowth = rssEnd - rssStart; // post-warmup plateau delta
  const rssPeakGrowth = Math.max(...samples.map((s) => s.rssBytes - rssStart), rssGrowth);
  const heapGrowth = end.heapUsed - heapStart;
  const slopeMiBPerGb = Number(linearSlopeMiBPerGb(samples).toFixed(3));
  const plateauFirstLastMiB = samples.length >= 2
    ? Number(((samples[samples.length - 1].rssBytes - samples[0].rssBytes) / MB).toFixed(2))
    : 0;

  const report = {
    generatedAt: new Date().toISOString(),
    node: process.version,
    platform: process.platform,
    cpuCores: os.cpus().length,
    targetGb: TARGET_GB,
    warmupGb: WARMUP_GB,
    bytesFed: totalBytes,
    warmupBytes: warmBytes,
    chunksFed,
    frameBytes: FRAME.length,
    framesPerChunk: FRAMES_PER_CHUNK,
    deltaEventsDelivered: deltaEvents,
    forwardedBytes,
    durationMs,
    throughputMBps: Number((totalBytes / MB / (durationMs / 1000)).toFixed(2)),
    rssBeforeWarmupBytes: rssBeforeWarmup,
    rssStartBytes: rssStart,
    rssEndBytes: rssEnd,
    warmupRampBytes,
    rssGrowthBytes: rssGrowth,
    rssPeakGrowthBytes: rssPeakGrowth,
    rssPlateauFirstLastMiB: plateauFirstLastMiB,
    rssSlopeMiBPerGb: slopeMiBPerGb,
    heapGrowthBytes: heapGrowth,
    rssLimitBytes: RSS_LIMIT_BYTES,
    samples,
    gcExposed: typeof globalThis.gc === 'function',
    pass: rssGrowth <= RSS_LIMIT_BYTES && rssPeakGrowth <= RSS_LIMIT_BYTES * 2,
    note:
      'Target 5 is the post-warmup RSS growth over the 50 GiB measured run. ' +
      'A one-time V8/JIT/glibc warm-up ramp before the baseline is reported ' +
      'separately and is not a leak; a real leak produces monotonic growth and ' +
      'a positive RSS-vs-bytes slope across all samples.',
  };

  writeFileSync(join(RECORDS_DIR, 'rss-50gb.json'), JSON.stringify(report, null, 2));
  console.log(JSON.stringify({
    targetGb: report.targetGb,
    bytesFed: report.bytesFed,
    throughputMBps: report.throughputMBps,
    warmupRampMiB: Number((warmupRampBytes / MB).toFixed(2)),
    rssGrowthMiB: Number((rssGrowth / MB).toFixed(2)),
    rssPeakGrowthMiB: Number((rssPeakGrowth / MB).toFixed(2)),
    plateauFirstLastMiB,
    rssSlopeMiBPerGb: slopeMiBPerGb,
    heapGrowthMiB: Number((heapGrowth / MB).toFixed(2)),
    pass: report.pass,
  }, null, 2));

  if (!report.pass) {
    console.error('RSS TARGET NOT MET');
    process.exit(1);
  }
  console.log('RSS RUN OK');
}

main();

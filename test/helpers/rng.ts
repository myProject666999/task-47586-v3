/** Deterministic PRNG + chunk partition strategies for repeatable fuzzing. */

export type Rng = () => number;

/** mulberry32 — fast, deterministic, seedable. */
export function mulberry32(seed: number): Rng {
  let a = seed >>> 0;
  return () => {
    a |= 0;
    a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

export function randInt(rng: Rng, min: number, maxExclusive: number): number {
  return min + Math.floor(rng() * (maxExclusive - min));
}

export function pick<T>(rng: Rng, items: readonly T[]): T {
  return items[Math.floor(rng() * items.length)];
}

/**
 * Partition `buf` into chunks according to a named strategy. The partition is
 * arbitrary with respect to SSE structure — cuts may fall inside any byte,
 * including a UTF-8 sequence or between CR and LF.
 */
export function splitChunks(
  buf: Buffer,
  strategy: 'byte' | 'tiny' | 'mixed' | 'big' | 'random-cuts',
  rng: Rng,
): Buffer[] {
  const n = buf.length;
  if (n === 0) return [];
  if (strategy === 'byte') {
    const out: Buffer[] = new Array(n);
    for (let i = 0; i < n; i += 1) out[i] = buf.subarray(i, i + 1);
    return out;
  }
  const cuts: number[] = [];
  if (strategy === 'random-cuts') {
    // Each boundary independently cut with probability ~0.15.
    for (let i = 1; i < n; i += 1) {
      if (rng() < 0.15) cuts.push(i);
    }
  } else {
    let pos = 0;
    while (pos < n) {
      let size: number;
      if (strategy === 'tiny') size = 1 + Math.floor(rng() * 6); // 1..6
      else if (strategy === 'big') size = 1024 + Math.floor(rng() * 16384); // 1KB..16KB
      else size = 1 + Math.floor(rng() * 4096); // mixed 1..4096
      pos += size;
      if (pos < n) cuts.push(pos);
    }
  }
  const out: Buffer[] = [];
  let prev = 0;
  for (const c of cuts) {
    out.push(buf.subarray(prev, c));
    prev = c;
  }
  out.push(buf.subarray(prev));
  return out.filter((c) => c.length > 0);
}

/** Feed a buffer through a parser/session using the chosen split strategy. */
export function feedWithStrategy(
  push: (chunk: Buffer) => unknown,
  buf: Buffer,
  strategy: Parameters<typeof splitChunks>[1],
  rng: Rng,
): void {
  for (const chunk of splitChunks(buf, strategy, rng)) push(chunk);
}

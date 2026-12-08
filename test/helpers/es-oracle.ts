/**
 * Client for the EventSource oracle worker. Spawns one Node process with the
 * experimental EventSource flag and batches cases through stdin/stdout JSON.
 */

import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';
import type { SseEvent } from '../../src/sse/types.ts';

const HERE = dirname(fileURLToPath(import.meta.url));
const WORKER = join(HERE, 'es-oracle-worker.ts');

export interface OracleEvent {
  type: string;
  data: string;
  lastEventId: string;
}

export interface OracleCaseResult {
  id: string;
  events: OracleEvent[];
  timedOut?: boolean;
  error?: string;
}

export interface OracleBatchResult {
  results: OracleCaseResult[];
  fatal?: string;
}

export interface OracleInputCase {
  id: string;
  bytes: Buffer;
  /** Our parsed events for this corpus; their types are registered as listeners. */
  ourEvents?: readonly SseEvent[];
}

/**
 * Run the built-in EventSource oracle over the given byte corpora.
 * @param timeoutMs overall spawn timeout
 */
export function runEventSourceOracle(
  cases: readonly OracleInputCase[],
  timeoutMs = 120_000,
): Promise<OracleBatchResult> {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, ['--experimental-eventsource', WORKER], {
      stdio: ['pipe', 'pipe', 'pipe'],
    });
    let stdout = '';
    let stderr = '';
    const timer = setTimeout(() => {
      child.kill('SIGKILL');
      reject(new Error(`ES oracle timed out after ${timeoutMs}ms. stderr: ${stderr.slice(-2000)}`));
    }, timeoutMs);
    timer.unref();

    child.stdout.setEncoding('utf8');
    child.stdout.on('data', (chunk: string) => {
      stdout += chunk;
    });
    child.stderr.setEncoding('utf8');
    child.stderr.on('data', (chunk: string) => {
      stderr += chunk;
    });
    child.on('error', (err) => {
      clearTimeout(timer);
      reject(new Error(`failed to spawn ES oracle: ${err.message}`));
    });
    child.on('close', (code) => {
      clearTimeout(timer);
      if (code !== 0 && !stdout) {
        reject(new Error(`ES oracle exited code ${code}. stderr: ${stderr.slice(-2000)}`));
        return;
      }
      try {
        const parsed = JSON.parse(stdout) as OracleBatchResult;
        if (parsed.fatal) reject(new Error(`ES oracle fatal: ${parsed.fatal}; stderr: ${stderr.slice(-1000)}`));
        else resolve(parsed);
      } catch (err) {
        reject(new Error(`ES oracle output parse failed: ${err instanceof Error ? err.message : String(err)}; stdout=${stdout.slice(0, 500)}; stderr=${stderr.slice(-1000)}`));
      }
    });

    const payload = {
      cases: cases.map((c) => ({
        id: c.id,
        bodyB64: c.bytes.toString('base64'),
        listenTypes: Array.from(new Set((c.ourEvents ?? []).map((e) => e.type))),
      })),
    };
    child.stdin.end(JSON.stringify(payload));
  });
}

/** Project our events to the comparable ES triple. */
export function ourTriples(events: readonly SseEvent[]): OracleEvent[] {
  return events.map((e) => ({ type: e.type, data: e.data, lastEventId: e.lastEventId }));
}

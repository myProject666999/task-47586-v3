/**
 * EventSource oracle worker.
 *
 * Protocol: read one JSON request from stdin:
 *   { "cases": [ { "id": string, "bodyB64": string, "listenTypes": string[] } ] }
 * write one JSON response to stdout:
 *   { "results": [ { "id", "events": [{type,data,lastEventId}], "timedOut"?: bool, "error"?: string } ] }
 *
 * Each case is served over loopback HTTP with Content-Type: text/event-stream
 * and consumed by Node's built-in EventSource (undici, WHATWG spec
 * implementation; enabled via --experimental-eventsource when spawning).
 * This is the platform reference for "the same bytes a browser EventSource
 * would parse". It is NOT a real browser — that limitation is recorded in
 * records/COMPARISON-RECORD.md.
 */

import http from 'node:http';

interface OracleCase {
  id: string;
  bodyB64: string;
  listenTypes?: string[];
}

interface OracleEvent {
  type: string;
  data: string;
  lastEventId: string;
}

interface OracleResult {
  id: string;
  events: OracleEvent[];
  timedOut?: boolean;
  error?: string;
}

function readStdin(): Promise<string> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    process.stdin.on('data', (c: Buffer | string) => chunks.push(Buffer.isBuffer(c) ? c : Buffer.from(c)));
    process.stdin.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')));
    process.stdin.on('error', reject);
  });
}

function runCase(testCase: OracleCase): Promise<OracleResult> {
  return new Promise((resolve) => {
    const body = Buffer.from(testCase.bodyB64, 'base64');
    const events: OracleEvent[] = [];
    let settled = false;
    let es: EventSource | null = null;
    let server: http.Server | null = null;

    const finish = (extra: Partial<OracleResult> = {}): void => {
      if (settled) return;
      settled = true;
      try {
        es?.close();
      } catch {
        /* ignore */
      }
      if (server) {
        server.close(() => resolve({ id: testCase.id, events, ...extra }));
        // Force-close if keep-alive connections linger.
        setTimeout(() => {
          try {
            server?.closeAllConnections?.();
          } catch {
            /* ignore */
          }
          resolve({ id: testCase.id, events, ...extra });
        }, 500).unref();
      } else {
        resolve({ id: testCase.id, events, ...extra });
      }
    };

    const timer = setTimeout(() => finish({ timedOut: true }), 4000);
    timer.unref();

    server = http.createServer((req, res) => {
      res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
      res.end(body);
      // Drain/ignore the request; EventSource uses GET.
      req.resume();
    });

    server.on('error', (err) => finish({ error: `server: ${err.message}` }));

    server.listen(0, '127.0.0.1', () => {
      const port = (server?.address() as http.AddressInfo | null)?.port;
      if (!port) {
        finish({ error: 'no port' });
        return;
      }
      try {
        es = new EventSource(`http://127.0.0.1:${port}/${encodeURIComponent(testCase.id)}`);
      } catch (err) {
        finish({ error: `EventSource ctor: ${err instanceof Error ? err.message : String(err)}` });
        return;
      }

      // Capture EVERY dispatched MessageEvent regardless of its event type.
      // addEventListener/onmessage alone would miss events whose type is not
      // "message" (e.g. a block whose last non-empty `event:` value is a
      // garbage/named type), which would create a false parser mismatch.
      const originalDispatch = es.dispatchEvent.bind(es);
      es.dispatchEvent = ((event: Event) => {
        if (event instanceof MessageEvent) {
          events.push({
            type: event.type,
            data: event.data,
            lastEventId: event.lastEventId,
          });
        }
        return originalDispatch(event);
      }) as EventSource['dispatchEvent'];

      es.onerror = () => {
        // The test server ends the response immediately; EOF surfaces as an
        // error after all events have been dispatched.
        clearTimeout(timer);
        finish();
      };
    });
  });
}

async function main(): Promise<void> {
  const raw = await readStdin();
  const request = JSON.parse(raw) as { cases: OracleCase[] };
  const results: OracleResult[] = [];
  for (const testCase of request.cases) {
    // Sequential to keep loopback servers/ports simple and CPU predictable.
    // eslint-disable-next-line no-await-in-loop
    results.push(await runCase(testCase));
  }
  process.stdout.write(JSON.stringify({ results }));
}

main().catch((err) => {
  process.stdout.write(JSON.stringify({ fatal: err instanceof Error ? err.message : String(err) }));
  process.exit(1);
});

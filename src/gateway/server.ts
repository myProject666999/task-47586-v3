/**
 * Minimal dependency-free inference streaming gateway service.
 *
 * Pipeline per client connection:
 *   client (browser EventSource / SDK)
 *     --HTTP(S)--> this gateway (node:http)
 *     --> upstream SSE (global fetch, Node 24)
 *     --> ChatStreamSession (byte-exact parse + canonical forward + usage)
 *     --> canonical text/event-stream bytes back to the client
 *
 * Reconnect: the client's `Last-Event-ID` request header (sent automatically
 * by browser EventSource) is forwarded to the upstream, and the session only
 * exposes a cursor advanced by fully completed events.
 *
 * Run:
 *   UPSTREAM_URL=http://127.0.0.1:9000/v1/chat/completions node src/gateway/server.ts
 *   PORT=8080 HOST=0.0.0.0 ...
 */

import http from 'node:http';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { Readable } from 'node:stream';
import { ChatStreamSession } from '../chat/session.ts';
import type { IncompleteStream } from '../sse/types.ts';

export interface GatewayServerOptions {
  /** Upstream SSE endpoint URL, or a function deriving it from the request. */
  readonly upstreamUrl: string | ((req: http.IncomingMessage) => string);
  readonly port?: number;
  readonly host?: string;
  /** Optional logger; defaults to stderr. */
  readonly log?: (message: string) => void;
}

/** Headers that are safe/meaningful to forward to the upstream. */
const FORWARD_REQUEST_HEADERS = new Set([
  'content-type',
  'accept',
  'authorization',
  'api-key',
  'x-api-key',
  'last-event-id',
  'user-agent',
  'accept-language',
]);

function forwardHeaders(req: http.IncomingMessage): Record<string, string> {
  const headers: Record<string, string> = {};
  for (const [key, value] of Object.entries(req.headers)) {
    if (typeof value === 'string' && FORWARD_REQUEST_HEADERS.has(key.toLowerCase())) {
      headers[key] = value;
    }
  }
  return headers;
}

function writeSseHeaders(res: http.ServerResponse): void {
  res.writeHead(200, {
    'Content-Type': 'text/event-stream; charset=utf-8',
    'Cache-Control': 'no-cache, no-transform',
    Connection: 'keep-alive',
    'X-Accel-Buffering': 'no',
  });
}

/**
 * Frame an explicit gateway-level notice for a half-ended upstream stream.
 * This is distinct from an upstream event: the session never emits the
 * partial block as an event.
 */
export function encodeIncompleteNotice(notice: IncompleteStream): Buffer {
  const payload = JSON.stringify({
    error: {
      code: 'UPSTREAM_STREAM_INCOMPLETE',
      message: notice.message,
      details: {
        tailLineBytes: notice.tailLineBytes,
        blockBytes: notice.blockBytes,
        hasData: notice.hasData,
      },
    },
  });
  return Buffer.from(`event: gateway-error\ndata: ${payload}\n\n`, 'utf8');
}

export function createGatewayServer(options: GatewayServerOptions): http.Server {
  const log = options.log ?? ((message: string) => process.stderr.write(`[sse-gateway] ${message}\n`));
  const upstreamUrl = options.upstreamUrl;

  const server = http.createServer((req, res) => {
    handleRequest(req, res, upstreamUrl, log).catch((err: unknown) => {
      log(`handler failure: ${err instanceof Error ? err.stack : String(err)}`);
      if (!res.headersSent) {
        res.writeHead(502, { 'Content-Type': 'application/json; charset=utf-8' });
        res.end(JSON.stringify({ error: { code: 'GATEWAY_INTERNAL', message: 'gateway handler failure' } }));
      } else if (!res.writableEnded) {
        res.destroy(err instanceof Error ? err : new Error(String(err)));
      }
    });
  });

  return server;
}

async function handleRequest(
  req: http.IncomingMessage,
  res: http.ServerResponse,
  upstreamUrl: string | ((req: http.IncomingMessage) => string),
  log: (message: string) => void,
): Promise<void> {
  const target = typeof upstreamUrl === 'function' ? upstreamUrl(req) : upstreamUrl;
  const method = req.method ?? 'GET';

  // Collect the request body (small JSON control payloads); streaming request
  // bodies are not expected for the chat endpoint.
  const bodyChunks: Buffer[] = [];
  for await (const chunk of req) {
    bodyChunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
  }
  const body = bodyChunks.length > 0 ? Buffer.concat(bodyChunks) : undefined;

  const abortController = new AbortController();
  const onClientClose = (): void => {
    if (!res.writableEnded) abortController.abort();
  };
  res.on('close', onClientClose);

  let upstream: Response;
  try {
    upstream = await fetch(target, {
      method,
      headers: forwardHeaders(req),
      body: body !== undefined && method !== 'GET' && method !== 'HEAD' ? body : undefined,
      signal: abortController.signal,
    });
  } catch (err) {
    if (abortController.signal.aborted) {
      // Client went away before/during upstream connect.
      res.destroy();
      return;
    }
    log(`upstream connect failed: ${err instanceof Error ? err.message : String(err)}`);
    if (!res.headersSent) {
      res.writeHead(502, { 'Content-Type': 'application/json; charset=utf-8' });
      res.end(JSON.stringify({ error: { code: 'UPSTREAM_UNAVAILABLE', message: 'cannot reach upstream SSE' } }));
    } else {
      res.destroy();
    }
    return;
  }

  if (!upstream.ok || upstream.body === null) {
    const text = await upstream.text().catch(() => '');
    log(`upstream returned ${upstream.status}: ${text.slice(0, 500)}`);
    if (!res.headersSent) {
      res.writeHead(502, { 'Content-Type': 'application/json; charset=utf-8' });
      res.end(
        JSON.stringify({
          error: { code: 'UPSTREAM_BAD_STATUS', status: upstream.status, body: text.slice(0, 1000) },
        }),
      );
    } else {
      res.destroy();
    }
    return;
  }

  writeSseHeaders(res);
  const session = new ChatStreamSession();
  const startedAt = Date.now();
  let forwardedBytes = 0;

  try {
    const upstreamStream = Readable.fromWeb(upstream.body as unknown as import('node:stream/web').ReadableStream<Uint8Array>);
    for await (const chunk of upstreamStream) {
      if (res.writableEnded || res.destroyed) {
        abortController.abort();
        break;
      }
      const out = session.push(chunk as Buffer);
      for (const diagnostic of out.diagnostics) {
        log(`session ${req.url}: ${diagnostic.code} ${diagnostic.countedBytes}/${diagnostic.limitBytes}`);
      }
      if (out.bytes.length > 0 && !res.destroyed) {
        const ok = res.write(out.bytes);
        forwardedBytes += out.bytes.length;
        if (!ok) {
          // Backpressure: wait for drain before reading more upstream.
          await new Promise<void>((resolve) => res.once('drain', () => resolve()));
        }
      }
    }
  } catch (err) {
    if (abortController.signal.aborted || res.destroyed) {
      // Client disconnect or our own abort; nothing more to write.
      return;
    }
    log(`upstream stream error: ${err instanceof Error ? err.message : String(err)}`);
    if (!res.writableEnded && !res.destroyed) {
      res.write(encodeIncompleteNotice({
        code: 'STREAM_INCOMPLETE',
        tailLineBytes: 0,
        blockBytes: 0,
        hasData: false,
        message: `Upstream stream error: ${err instanceof Error ? err.message : String(err)}`,
      }));
      res.end();
    }
    return;
  } finally {
    res.off('close', onClientClose);
  }

  const finish = session.finish();
  if (finish.incomplete && !res.writableEnded && !res.destroyed) {
    log(
      `incomplete upstream tail for ${req.url}: blockBytes=${finish.incomplete.blockBytes} ` +
        `tailLineBytes=${finish.incomplete.tailLineBytes} hasData=${finish.incomplete.hasData}`,
    );
    res.write(encodeIncompleteNotice(finish.incomplete));
  }
  if (!res.writableEnded && !res.destroyed) {
    res.end();
  }
  log(
    `done ${req.method} ${req.url} -> ${res.statusCode} ` +
      `${forwardedBytes}B ${Date.now() - startedAt}ms ` +
      `usage=${JSON.stringify(finish.usage)} cursor=${JSON.stringify(finish.lastEventId)} done=${finish.done}`,
  );
}

/** Run the server when invoked directly (e.g. `node src/gateway/server.ts`). */
function main(): void {
  const upstreamUrl = process.env.UPSTREAM_URL;
  if (!upstreamUrl) {
    process.stderr.write('missing UPSTREAM_URL, e.g. UPSTREAM_URL=http://127.0.0.1:9000/stream\n');
    process.exit(2);
  }
  const port = Number(process.env.PORT ?? 8080);
  const host = process.env.HOST ?? '0.0.0.0';
  const server = createGatewayServer({ upstreamUrl, port, host });
  server.listen(port, host, () => {
    process.stderr.write(`[sse-gateway] listening on http://${host}:${port} -> ${upstreamUrl}\n`);
  });
  const shutdown = (signal: string): void => {
    process.stderr.write(`[sse-gateway] received ${signal}, closing\n`);
    server.close(() => process.exit(0));
    setTimeout(() => process.exit(1), 5000).unref();
  };
  process.on('SIGINT', () => shutdown('SIGINT'));
  process.on('SIGTERM', () => shutdown('SIGTERM'));
}

// Only execute main() when this file is the entry point.
const entryPath = process.argv[1] ? path.resolve(process.argv[1]) : '';
if (entryPath && import.meta.url === pathToFileURL(entryPath).href) {
  main();
}

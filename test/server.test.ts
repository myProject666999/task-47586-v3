import { test } from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import { createGatewayServer } from '../src/gateway/server.ts';
import { parseSseBytes } from '../src/index.ts';

const ev = (id: string, data: string): string => `id: ${id}\ndata: ${data}\n\n`;
const delta = (text: string): string => JSON.stringify({ choices: [{ index: 0, delta: { content: text } }] });

const STREAM_1_3 =
  ev('1', delta('第一段A')) + ev('2', delta('第二段B')) + ev('3', delta('第三段C'));
const STREAM_REPLAY_NEW = ev('4', delta('第四段D')) + ev('5', delta('第五段E')) + ev('6', '[DONE]');
const HALF_4 = 'id: 4\ndata: {"choices":[{"delta":{"content":"半截D';

async function readAll(res: Response): Promise<Buffer> {
  const reader = res.body!.getReader();
  const parts: Buffer[] = [];
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    parts.push(Buffer.from(value));
  }
  return Buffer.concat(parts);
}

async function listen(server: http.Server): Promise<number> {
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', () => resolve()));
  return (server.address() as http.AddressInfo).port;
}

async function closeServer(server: http.Server): Promise<void> {
  server.closeAllConnections?.();
  await new Promise<void>((resolve) => server.close(() => resolve()));
}

test('HTTP gateway forwards canonical SSE, reports mid-stream truncation, and resumes via Last-Event-ID without duplicates', async () => {
  const receivedLastEventIds: string[] = [];

  const upstream = http.createServer((req, res) => {
    const url = req.url ?? '/';
    const lastId = req.headers['last-event-id'];
    receivedLastEventIds.push(Array.isArray(lastId) ? lastId.join(',') : String(lastId ?? ''));
    res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });

    if (url === '/complete') {
      res.end(Buffer.from(STREAM_1_3 + ev('done', '[DONE]'), 'utf8'));
      return;
    }
    if (url === '/replay') {
      // Upstream honours the resume cursor: only events after id 3.
      res.end(Buffer.from(lastId === '3' ? STREAM_REPLAY_NEW : STREAM_1_3 + ev('done', '[DONE]'), 'utf8'));
      return;
    }
    if (url === '/disconnect') {
      // Three complete events plus a half event, then a brutal socket drop.
      res.write(Buffer.from(STREAM_1_3 + HALF_4, 'utf8'));
      setTimeout(() => {
        try {
          res.socket?.destroy();
        } catch {
          /* already gone */
        }
      }, 80).unref();
      return;
    }
    res.writeHead(404).end();
  });

  const upPort = await listen(upstream);
  const gateway = createGatewayServer({
    upstreamUrl: (req) => `http://127.0.0.1:${upPort}${req.url ?? '/'}`,
    log: () => undefined,
  });
  const gwPort = await listen(gateway);

  try {
    // 1) Clean complete stream.
    const r1 = await fetch(`http://127.0.0.1:${gwPort}/complete`);
    assert.equal(r1.status, 200);
    assert.match(r1.headers.get('content-type') ?? '', /text\/event-stream/);
    const body1 = await readAll(r1);
    const parsed1 = parseSseBytes(body1);
    const datas1 = parsed1.events.map((e) => e.data);
    assert.ok(datas1.includes(delta('第一段A')));
    assert.ok(datas1.includes(delta('第三段C')));
    assert.ok(datas1.includes('[DONE]'));
    assert.equal(parsed1.events.filter((e) => e.data === '[DONE]').length, 1);

    // 2) Upstream disconnects mid-event: complete events reach the client, the
    //    half event does not, and an explicit gateway-error notice is framed.
    const r2 = await fetch(`http://127.0.0.1:${gwPort}/disconnect`);
    assert.equal(r2.status, 200);
    const body2 = (await readAll(r2)).toString('utf8');
    assert.ok(body2.includes('第一段A'), 'complete event 1 forwarded');
    assert.ok(body2.includes('第三段C'), 'complete event 3 forwarded');
    assert.ok(!body2.includes('半截D'), 'half event payload must never be forwarded as an event');
    assert.ok(body2.includes('gateway-error'), 'explicit unfinished notice frame present');
    assert.ok(body2.includes('UPSTREAM_STREAM_INCOMPLETE'), 'notice carries stable code');
    const parsed2 = parseSseBytes(Buffer.from(body2, 'utf8'));
    const chatDatas2 = parsed2.events
      .filter((e) => e.type === 'message' && e.data.startsWith('{'))
      .map((e) => e.data);
    assert.equal(chatDatas2.length, 3, 'exactly the three complete chat events were handed out');
    const lastCursor = parsed2.events[parsed2.events.length - 1]?.lastEventId;
    assert.equal(lastCursor, '3', 'browser-visible resume cursor is the last complete event id');

    // 3) Reconnect with Last-Event-ID: 3 -> gateway forwards it, upstream
    //    replays only 4..6; the client never sees 1..3 again.
    const r3 = await fetch(`http://127.0.0.1:${gwPort}/replay`, {
      headers: { 'Last-Event-ID': '3' },
    });
    const body3 = (await readAll(r3)).toString('utf8');
    assert.ok(receivedLastEventIds.includes('3'), 'gateway forwarded Last-Event-ID to upstream');
    assert.ok(body3.includes('第四段D'), 'resumed stream contains event 4');
    assert.ok(body3.includes('第五段E'), 'resumed stream contains event 5');
    assert.ok(body3.includes('[DONE]'), 'resumed stream terminates');
    assert.ok(!body3.includes('第一段A'), 'no duplicate of pre-disconnect event 1');
    assert.ok(!body3.includes('第三段C'), 'no duplicate of pre-disconnect event 3');
  } finally {
    await closeServer(gateway);
    await closeServer(upstream);
  }
});

test('gateway returns 502 when upstream is unreachable', async () => {
  // Nothing listens on this port.
  const gateway = createGatewayServer({
    upstreamUrl: 'http://127.0.0.1:1/stream',
    log: () => undefined,
  });
  const port = await listen(gateway);
  try {
    const res = await fetch(`http://127.0.0.1:${port}/stream`);
    assert.equal(res.status, 502);
    const json = (await res.json()) as { error: { code: string } };
    assert.equal(json.error.code, 'UPSTREAM_UNAVAILABLE');
  } finally {
    await closeServer(gateway);
  }
});

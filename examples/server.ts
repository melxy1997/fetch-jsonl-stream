/**
 * 示例服务端：提供 application/x-ndjson 流式接口，
 * 支持 X-Stream-Session 与 X-Last-Frame-Id 断点续传，可模拟中断以验证重连。
 */
import { createServer } from 'http';
import { randomUUID } from 'crypto';

const PORT = 3333;
const DATA_PAYLOADS = [
  { content: 'Hello' },
  { content: ' ' },
  { content: 'world' },
  { content: '!' },
];

const TOTAL_FRAMES = DATA_PAYLOADS.length + 2; // data frames + heartbeat + done

function writeFrame(
  res: import('http').ServerResponse,
  id: number,
  type: string,
  extra: Record<string, unknown> = {}
): void {
  const line = JSON.stringify({ id, type, ...extra }) + '\n';
  res.write(line);
}

const server = createServer((req, res) => {
  if (req.method !== 'POST' || !req.url?.startsWith('/stream')) {
    res.writeHead(404, { 'Content-Type': 'text/plain' });
    res.end('POST /stream or /stream?disconnect=N');
    return;
  }

  const url = new URL(req.url ?? '', `http://localhost:${PORT}`);
  const disconnectAfter = url.searchParams.get('disconnect');
  const closeAfterFrame = disconnectAfter
    ? parseInt(disconnectAfter, 10)
    : null;

  const lastFrameIdHeader = req.headers['x-last-frame-id'];
  const lastFrameId =
    lastFrameIdHeader != null ? parseInt(String(lastFrameIdHeader), 10) : 0;
  const startId = Math.min(lastFrameId + 1, TOTAL_FRAMES + 1);
  const isResume = lastFrameId > 0;

  const sessionId =
    (req.headers['x-stream-session'] as string) ?? randomUUID();

  res.writeHead(200, {
    'Content-Type': 'application/x-ndjson',
    'Cache-Control': 'no-cache, no-store',
    Connection: 'keep-alive',
    'X-Stream-Session': sessionId,
  });

  for (let id = startId; id <= TOTAL_FRAMES; id++) {
    if (id <= DATA_PAYLOADS.length) {
      writeFrame(res, id, 'data', {
        event: 'delta',
        payload: DATA_PAYLOADS[id - 1],
      });
    } else if (id === DATA_PAYLOADS.length + 1) {
      writeFrame(res, id, 'heartbeat');
    } else {
      writeFrame(res, id, 'done', {
        meta: { usage: { prompt_tokens: 0, completion_tokens: 4 } },
      });
    }
    if (
      !isResume &&
      closeAfterFrame != null &&
      id >= closeAfterFrame
    ) {
      setTimeout(() => res.destroy(), 200);
      return;
    }
  }
  res.end();
});

server.listen(PORT, () => {
  console.log(`Demo server: http://localhost:${PORT}`);
  console.log('  POST /stream             — full stream');
  console.log(
    '  POST /stream?disconnect=2 — close after frame 2 (client retries and resumes)'
  );
});

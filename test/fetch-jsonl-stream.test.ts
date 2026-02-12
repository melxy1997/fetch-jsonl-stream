import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import {
  fetchJsonlStream,
  fetchJsonlStreamLite,
  JsonlStreamError,
} from '../src/fetch-jsonl-stream.js';

describe('fetchJsonlStream', () => {
  const originalFetch = globalThis.fetch;

  beforeEach(() => {
    vi.stubGlobal('fetch', vi.fn());
  });

  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it('yields data frames and stops on done frame', async () => {
    const lines = [
      '{"id":1,"type":"data","payload":{"x":1}}\n',
      '{"id":2,"type":"data","payload":{"x":2}}\n',
      '{"id":3,"type":"done","meta":{}}\n',
    ];
    const body = new ReadableStream({
      start(controller) {
        for (const line of lines) controller.enqueue(new TextEncoder().encode(line));
        controller.close();
      },
    });
    (globalThis.fetch as ReturnType<typeof vi.fn>).mockResolvedValue({
      ok: true,
      headers: new Headers(),
      body,
    });

    const frames: unknown[] = [];
    for await (const f of fetchJsonlStream({ url: 'http://localhost/test' })) {
      frames.push(f);
    }
    expect(frames).toHaveLength(2);
    expect(frames[0]).toEqual({ id: 1, type: 'data', payload: { x: 1 } });
    expect(frames[1]).toEqual({ id: 2, type: 'data', payload: { x: 2 } });
  });

  it('throws JsonlStreamError on 4xx and does not retry', async () => {
    (globalThis.fetch as ReturnType<typeof vi.fn>).mockResolvedValue({
      ok: false,
      status: 400,
      text: () => Promise.resolve('Bad Request'),
      headers: new Headers(),
    });

    await expect(
      (async () => {
        for await (const _ of fetchJsonlStream({ url: 'http://localhost/test' })) {
          // consume
        }
      })()
    ).rejects.toThrow(JsonlStreamError);

    const err = await (async () => {
      try {
        for await (const _ of fetchJsonlStream({ url: 'http://localhost/test' })) {
          // consume
        }
      } catch (e) {
        return e;
      }
      return null;
    })();
    expect(err).toBeInstanceOf(JsonlStreamError);
    expect((err as JsonlStreamError).statusCode).toBe(400);
    expect((err as JsonlStreamError).retryable).toBe(false);
  });

  it('retries after stream error and resumes (second response yields remaining frames)', async () => {
    const firstBody = new ReadableStream({
      start(controller) {
        controller.enqueue(
          new TextEncoder().encode('{"id":1,"type":"data","payload":{}}\n')
        );
        controller.error(new Error('connection reset'));
      },
    });
    const secondBody = new ReadableStream({
      start(controller) {
        controller.enqueue(
          new TextEncoder().encode('{"id":2,"type":"data","payload":{}}\n')
        );
        controller.enqueue(
          new TextEncoder().encode('{"id":3,"type":"done"}\n')
        );
        controller.close();
      },
    });

    const fetchMock = globalThis.fetch as ReturnType<typeof vi.fn>;
    fetchMock
      .mockResolvedValueOnce({
        ok: true,
        headers: new Headers({ 'X-Stream-Session': 'sess-123' }),
        body: firstBody,
      })
      .mockResolvedValueOnce({
        ok: true,
        headers: new Headers(),
        body: secondBody,
      });

    const frames: unknown[] = [];
    for await (const f of fetchJsonlStream({
      url: 'http://localhost/test',
      maxRetries: 2,
      initialRetryDelay: 10,
      maxRetryDelay: 50,
    })) {
      frames.push(f);
    }

    expect(fetchMock).toHaveBeenCalledTimes(2);
    expect(frames).toHaveLength(1);
    expect(frames[0]).toMatchObject({ id: 2, type: 'data' });
  });
});

// ============ Lite Mode Tests ============

describe('fetchJsonlStream (lite mode)', () => {
  beforeEach(() => {
    vi.stubGlobal('fetch', vi.fn());
  });

  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it('yields raw JSON payloads directly without id/type envelope', async () => {
    const lines = [
      '{"content":"Hello"}\n',
      '{"content":" world"}\n',
      '{"content":"!"}\n',
    ];
    const body = new ReadableStream({
      start(controller) {
        for (const line of lines)
          controller.enqueue(new TextEncoder().encode(line));
        controller.close();
      },
    });
    (globalThis.fetch as ReturnType<typeof vi.fn>).mockResolvedValue({
      ok: true,
      headers: new Headers(),
      body,
    });

    const payloads: unknown[] = [];
    for await (const p of fetchJsonlStream<{ content: string }>({
      url: 'http://localhost/test',
      lite: true,
    })) {
      payloads.push(p);
    }
    expect(payloads).toEqual([
      { content: 'Hello' },
      { content: ' world' },
      { content: '!' },
    ]);
  });

  it('skips malformed JSON lines in lite mode', async () => {
    const body = new ReadableStream({
      start(controller) {
        controller.enqueue(new TextEncoder().encode('{"ok":1}\n'));
        controller.enqueue(new TextEncoder().encode('NOT JSON\n'));
        controller.enqueue(new TextEncoder().encode('{"ok":2}\n'));
        controller.close();
      },
    });
    (globalThis.fetch as ReturnType<typeof vi.fn>).mockResolvedValue({
      ok: true,
      headers: new Headers(),
      body,
    });

    const payloads: unknown[] = [];
    for await (const p of fetchJsonlStream({
      url: 'http://localhost/test',
      lite: true,
    })) {
      payloads.push(p);
    }
    expect(payloads).toEqual([{ ok: 1 }, { ok: 2 }]);
  });

  it('throws on HTTP error in lite mode (no retry)', async () => {
    (globalThis.fetch as ReturnType<typeof vi.fn>).mockResolvedValue({
      ok: false,
      status: 500,
      text: () => Promise.resolve('Internal Server Error'),
      headers: new Headers(),
    });

    await expect(
      (async () => {
        for await (const _ of fetchJsonlStream({
          url: 'http://localhost/test',
          lite: true,
        })) {
          // consume
        }
      })()
    ).rejects.toThrow(JsonlStreamError);
  });

  it('respects abort signal in lite mode', async () => {
    const ac = new AbortController();
    ac.abort(); // pre-abort

    (globalThis.fetch as ReturnType<typeof vi.fn>).mockRejectedValue(
      new DOMException('The operation was aborted.', 'AbortError')
    );

    await expect(
      (async () => {
        for await (const _ of fetchJsonlStream({
          url: 'http://localhost/test',
          lite: true,
          signal: ac.signal,
        })) {
          // should not reach
        }
      })()
    ).rejects.toThrow(JsonlStreamError);
  });

  it('fetchJsonlStreamLite works as a standalone function', async () => {
    const body = new ReadableStream({
      start(controller) {
        controller.enqueue(
          new TextEncoder().encode('{"delta":"Hi"}\n{"delta":"!"}\n')
        );
        controller.close();
      },
    });
    (globalThis.fetch as ReturnType<typeof vi.fn>).mockResolvedValue({
      ok: true,
      headers: new Headers(),
      body,
    });

    const payloads: unknown[] = [];
    for await (const p of fetchJsonlStreamLite<{ delta: string }>({
      url: 'http://localhost/test',
      lite: true,
    })) {
      payloads.push(p);
    }
    expect(payloads).toEqual([{ delta: 'Hi' }, { delta: '!' }]);
  });
});


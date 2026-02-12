import type {
  DataFrame,
  JsonlFrame,
  ErrorFrame,
  ControlFrame,
  DoneFrame,
} from './types.js';
import { LineBreakTransformer } from './line-break-transformer.js';

// ============ Lite Mode Options & Implementation ============

export interface JsonlStreamLiteOptions<T = unknown> {
  url: string;
  method?: 'GET' | 'POST';
  headers?: Record<string, string>;
  body?: unknown;

  /** 请求超时(ms)，默认 60000 */
  requestTimeout?: number;

  /** 外部取消控制 */
  signal?: AbortSignal;

  /**
   * 开启极简模式：每行 JSON 直接就是 payload，无 id/type 包装。
   * 禁用断线重连、心跳检测、session 等特性。
   * 适用于 LLM 流式输出等场景。
   */
  lite: true;
}

/**
 * 极简模式：每行 JSON 直接作为 payload yield，无任何协议开销。
 */
async function* fetchJsonlStreamLite<T = unknown>(
  options: JsonlStreamLiteOptions<T>
): AsyncGenerator<T, void, undefined> {
  const {
    url,
    method = 'POST',
    headers = {},
    body,
    requestTimeout = 60000,
    signal: externalSignal,
  } = options;

  const abortController = new AbortController();
  combineSignals(abortController, externalSignal);
  const combinedSignal = abortController.signal;

  const requestTimer = setTimeout(() => {
    abortController.abort(new Error('Request timeout'));
  }, requestTimeout);

  try {
    const requestHeaders: Record<string, string> = {
      Accept: 'application/x-ndjson',
      ...headers,
    };
    if (body != null) requestHeaders['Content-Type'] = 'application/json';

    const response = await fetch(url, {
      method,
      headers: requestHeaders,
      body: body != null ? JSON.stringify(body) : undefined,
      signal: combinedSignal,
    });

    clearTimeout(requestTimer);

    if (!response.ok) {
      const errorText = await response.text().catch(() => 'Unknown error');
      throw new JsonlStreamError(
        `HTTP ${response.status}: ${errorText}`,
        response.status,
        false
      );
    }

    if (!response.body) {
      throw new JsonlStreamError('Response has no body', 0, false);
    }

    const lineStream = response.body
      .pipeThrough(new TextDecoderStream())
      .pipeThrough(new TransformStream(new LineBreakTransformer()));
    const reader = lineStream.getReader();

    try {
      while (true) {
        const { value: line, done } = await reader.read();
        if (done) break;

        let parsed: T;
        try {
          parsed = JSON.parse(line) as T;
        } catch {
          continue; // skip malformed lines
        }
        yield parsed;
      }
    } finally {
      reader.releaseLock();
    }
  } catch (error) {
    clearTimeout(requestTimer);
    if (externalSignal?.aborted) {
      throw new JsonlStreamError('Stream cancelled by user', 0, false);
    }
    throw error;
  }
}

// Re-export lite function for direct use with clean T typing
export { fetchJsonlStreamLite };

export interface JsonlStreamFullOptions<T = unknown> {
  url: string;
  method?: 'GET' | 'POST';
  headers?: Record<string, string>;
  body?: unknown;

  /** 最大重试次数，默认 3 */
  maxRetries?: number;
  /** 初始重试延迟(ms)，默认 1000 */
  initialRetryDelay?: number;
  /** 最大重试延迟(ms)，默认 30000 */
  maxRetryDelay?: number;
  /** 退避系数，默认 2 */
  retryDelayMultiplier?: number;

  /** 心跳超时(ms)，超过视为断连，默认 30000 */
  heartbeatTimeout?: number;
  /** 请求超时(ms)，默认 60000 */
  requestTimeout?: number;

  onRetry?: (attempt: number, lastId: string | null) => void;
  onHeartbeat?: () => void;

  /** 外部取消控制 */
  signal?: AbortSignal;

  /** 设为 false 或不设则使用完整协议模式 */
  lite?: false;
}

/** 联合选项类型：通过 lite 字段区分两种模式 */
export type JsonlStreamOptions<T = unknown> =
  | JsonlStreamFullOptions<T>
  | JsonlStreamLiteOptions<T>;

/** 组合多个 AbortSignal：任一 abort 则传入的 controller 被 abort（兼容无 AbortSignal.any 的环境） */
function combineSignals(
  controller: AbortController,
  ...signals: (AbortSignal | undefined)[]
): void {
  const cleanup: (() => void)[] = [];
  for (const sig of signals) {
    if (!sig) continue;
    if (sig.aborted) {
      controller.abort(sig.reason);
      return;
    }
    const onAbort = (): void => {
      controller.abort(sig.reason);
      cleanup.forEach((fn) => fn());
    };
    sig.addEventListener('abort', onAbort, { once: true });
    cleanup.push(() => sig.removeEventListener('abort', onAbort));
  }
}

function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) return reject(signal.reason);
    const timer = setTimeout(resolve, ms);
    signal?.addEventListener(
      'abort',
      () => {
        clearTimeout(timer);
        reject(signal.reason);
      },
      { once: true }
    );
  });
}

export class JsonlStreamError extends Error {
  constructor(
    message: string,
    public readonly statusCode: number,
    public readonly retryable: boolean
  ) {
    super(message);
    this.name = 'JsonlStreamError';
  }
}

export async function* fetchJsonlStream<T = unknown>(
  options: JsonlStreamOptions<T>
): AsyncGenerator<DataFrame<T> | T, void, undefined> {
  if (options.lite) {
    yield* fetchJsonlStreamLite<T>(options);
    return;
  }
  const fullOptions = options as JsonlStreamFullOptions<T>;
  const {
    url,
    method = 'POST',
    headers = {},
    body,
    maxRetries = 3,
    initialRetryDelay = 1000,
    maxRetryDelay = 30000,
    retryDelayMultiplier = 2,
    heartbeatTimeout = 30000,
    requestTimeout = 60000,
    onRetry,
    onHeartbeat,
    signal: externalSignal,
  } = fullOptions;

  let lastId: string | null = null;
  let sessionId: string | null = null;
  let retryCount = 0;
  let serverRetryInterval: number | null = null;

  while (retryCount <= maxRetries) {
    const abortController = new AbortController();
    combineSignals(abortController, externalSignal);
    const combinedSignal = abortController.signal;

    let heartbeatTimer: ReturnType<typeof setTimeout> | null = null;
    const resetHeartbeatTimer = (): void => {
      if (heartbeatTimer) clearTimeout(heartbeatTimer);
      heartbeatTimer = setTimeout(() => {
        abortController.abort(new Error('Heartbeat timeout'));
      }, heartbeatTimeout);
    };

    const requestTimer = setTimeout(() => {
      abortController.abort(new Error('Request timeout'));
    }, requestTimeout);

    try {
      const requestHeaders: Record<string, string> = {
        Accept: 'application/x-ndjson',
        ...headers,
      };
      if (lastId != null) requestHeaders['X-Last-Frame-Id'] = lastId;
      if (sessionId != null) requestHeaders['X-Stream-Session'] = sessionId;
      if (body != null) requestHeaders['Content-Type'] = 'application/json';

      const response = await fetch(url, {
        method,
        headers: requestHeaders,
        body: body != null ? JSON.stringify(body) : undefined,
        signal: combinedSignal,
      });

      clearTimeout(requestTimer);

      if (!response.ok) {
        const errorText = await response.text().catch(() => 'Unknown error');
        if (
          response.status >= 400 &&
          response.status < 500 &&
          response.status !== 429
        ) {
          throw new JsonlStreamError(
            `HTTP ${response.status}: ${errorText}`,
            response.status,
            false
          );
        }
        if (response.status === 429) {
          const retryAfter = response.headers.get('Retry-After');
          if (retryAfter)
            serverRetryInterval = parseInt(retryAfter, 10) * 1000;
        }
        throw new JsonlStreamError(
          `HTTP ${response.status}: ${errorText}`,
          response.status,
          true
        );
      }

      if (!response.body) {
        throw new JsonlStreamError('Response has no body', 0, false);
      }

      const newSessionId = response.headers.get('X-Stream-Session');
      if (newSessionId != null) sessionId = newSessionId;

      const lineStream = response.body
        .pipeThrough(new TextDecoderStream())
        .pipeThrough(new TransformStream(new LineBreakTransformer()));
      const reader = lineStream.getReader();
      resetHeartbeatTimer();

      try {
        while (true) {
          const { value: line, done } = await reader.read();
          if (done) break;
          resetHeartbeatTimer();

          let frame: JsonlFrame<T>;
          try {
            frame = JSON.parse(line) as JsonlFrame<T>;
          } catch {
            continue;
          }
          if (frame.id != null) lastId = String(frame.id);

          switch (frame.type) {
            case 'data':
              retryCount = 0;
              yield frame as DataFrame<T>;
              break;
            case 'heartbeat':
              onHeartbeat?.();
              break;
            case 'error': {
              const err = frame as ErrorFrame;
              if (!err.retryable) {
                throw new JsonlStreamError(err.message, err.code, false);
              }
              break;
            }
            case 'retry': {
              const ctrl = frame as ControlFrame;
              serverRetryInterval = ctrl.interval;
              break;
            }
            case 'done': {
              if (heartbeatTimer) clearTimeout(heartbeatTimer);
              return;
            }
          }
        }
        if (heartbeatTimer) clearTimeout(heartbeatTimer);
        return;
      } finally {
        reader.releaseLock();
      }
    } catch (error) {
      if (heartbeatTimer) clearTimeout(heartbeatTimer);
      clearTimeout(requestTimer);

      if (externalSignal?.aborted) {
        throw new JsonlStreamError('Stream cancelled by user', 0, false);
      }
      if (error instanceof JsonlStreamError && !error.retryable) {
        throw error;
      }

      retryCount++;
      if (retryCount > maxRetries) {
        throw new JsonlStreamError(
          `Max retries (${maxRetries}) exceeded. Last error: ${(error as Error).message}`,
          0,
          false
        );
      }

      const baseDelay = serverRetryInterval ?? initialRetryDelay;
      const delay = Math.min(
        baseDelay * Math.pow(retryDelayMultiplier, retryCount - 1),
        maxRetryDelay
      );
      const jitteredDelay = delay * (0.5 + Math.random() * 0.5);
      onRetry?.(retryCount, lastId);
      await sleep(jitteredDelay, externalSignal);
      serverRetryInterval = null;
    }
  }
}

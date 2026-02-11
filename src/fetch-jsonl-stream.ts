import type {
  DataFrame,
  JsonlFrame,
  ErrorFrame,
  ControlFrame,
  DoneFrame,
} from './types.js';
import { LineBreakTransformer } from './line-break-transformer.js';

export interface JsonlStreamOptions<T = unknown> {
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
}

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
): AsyncGenerator<DataFrame<T>, void, undefined> {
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
  } = options;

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

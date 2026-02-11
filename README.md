# fetch-jsonl-stream

基于 `fetch` 的 JSONL 流式客户端，在 NDJSON 上实现类似 SSE 的可靠流语义：帧 `id`、断点续传、心跳超时与可配置重连。

- **ESM-only**，TypeScript 编写，Node ≥18 或现代浏览器可用。
- 协议：每行一个 JSON 帧，含 `id` / `type`（`data` | `heartbeat` | `error` | `retry` | `done`），HTTP 头 `X-Last-Frame-Id`、`X-Stream-Session` 用于续传与会话。

## 安装

```bash
npm install fetch-jsonl-stream
```

## 快速开始

```ts
import { fetchJsonlStream } from 'fetch-jsonl-stream';

for await (const frame of fetchJsonlStream({
  url: 'https://api.example.com/stream',
  method: 'POST',
  body: { query: '...' },
  onHeartbeat: () => console.log('ping'),
  onRetry: (attempt, lastId) => console.log('retry', attempt, lastId),
})) {
  if (frame.type === 'data') {
    console.log(frame.payload);
  }
}
```

## 协议约定（服务端需配合）

- **请求**：`Accept: application/x-ndjson`；断线重连时带 `X-Last-Frame-Id`（上一帧 id）和 `X-Stream-Session`（会话 id）。
- **响应**：`Content-Type: application/x-ndjson`，每行一个 JSON：
  - `data`：`{ "id": 1, "type": "data", "event": "delta", "payload": {...} }`
  - `heartbeat`：`{ "id": 2, "type": "heartbeat" }`
  - `done`：`{ "id": 3, "type": "done", "meta": {...} }`
  - `error`：`{ "type": "error", "code": 500, "message": "...", "retryable": true }`
  - `retry`：`{ "type": "retry", "interval": 5000 }`（建议重连间隔，毫秒）
- 服务端应在响应头返回 `X-Stream-Session`，便于客户端重连时带同一会话。

## API

- **`fetchJsonlStream<T>(options)`**  
  返回 `AsyncGenerator<DataFrame<T>>`，仅 yield `type: 'data'` 的帧；遇到 `done` 或流结束则结束迭代。

- **`JsonlStreamOptions<T>`**  
  - `url`, `method?`, `headers?`, `body?`
  - `maxRetries?`（默认 3）、`initialRetryDelay?`（默认 1000）、`maxRetryDelay?`（默认 30000）、`retryDelayMultiplier?`（默认 2）
  - `heartbeatTimeout?`（默认 30000）、`requestTimeout?`（默认 60000）
  - `onRetry?(attempt, lastId)`、`onHeartbeat?()`
  - `signal?`（`AbortSignal`，外部取消）

- **`JsonlStreamError`**  
  `message`、`statusCode`、`retryable`；4xx（除 429）为不可重试，会直接抛出。

- **`LineBreakTransformer`**  
  可按需用于将字节流按换行拆成行（库内已用于解析 NDJSON）。

## 本地演示（断线重连）

```bash
# 终端 1：启动示例服务
npm run demo:server

# 终端 2：正常流
npm run demo:client

# 模拟首次请求在帧 2 后断线，客户端自动重连并从 lastId 续传
BASE_URL="http://localhost:3333/stream?disconnect=2" npm run demo:client
```

## 常见坑

1. **背压**：若消费很慢，不要先把帧全推进数组再异步处理，否则会堆积；应 `await process(frame)` 再读下一帧。
2. **UTF-8**：库内用 `TextDecoderStream` 处理跨 chunk 的多字节字符；服务端请保证输出为合法 UTF-8。
3. **心跳**：长时间无数据会按 `heartbeatTimeout` 判定断连并 abort；服务端应定期发 `heartbeat` 帧或保证数据间隔小于该值。

## 开发

```bash
npm install
npm run build
npm run test
```

## License

MIT

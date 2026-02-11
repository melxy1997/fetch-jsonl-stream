
# SSE is NOT all you need

> **适读人群**：有一定 HTTP / Streaming 基础的前端或全栈工程师
> **核心收获**：学会从第一性原理拆解"行业默认选择"，并在工程约束下做出更优决策

## 〇、这篇文章要回答的问题

当我们为 LLM 对话、实时日志、大数据导出等场景选择"服务器→客户端流式传输"方案时，几乎所有教程都会说：

> "用 Server-Sent Events（`text/event-stream`）。"

我们要追问三个问题：

1. **为什么是 SSE？** 它解决了什么，又带来了什么束缚？
2. **NDJSON（`application/x-ndjson`）能否替代它？** 差在哪里？
3. **能否在 NDJSON 之上，重建 SSE 真正有价值的部分，同时甩掉它的包袱？**

最终我们会给出一个完整的 **Fetch-JSONL-Stream** 协议设计与实现，并解释每一个决策背后的取舍。

## 一、两位主角的身世

在比较之前，先各自摸清底细。

### 1.1 application/x-ndjson：JSON 的"流化"补丁

**问题根源**：标准 JSON 不是流式友好的格式。

一个 JSON 数组 `[{...},{...},...]` 必须等到最后的 `]` 才算完整——解析器无法在中途输出任何结果，内存必须容纳整个文档，第一条记录与最后一条同时送达。

NDJSON 的解法极其朴素——**每行一个独立的 JSON 值，用 `\n` 分隔**：

```
{"id":1,"name":"Alice"}\n
{"id":2,"name":"Bob"}\n
{"id":3,"name":"Charlie"}\n
```

规则只有三条：

- 每行是一个合法 JSON value
- 分隔符是 `\n`（`0x0A`）
- JSON value 内部不会出现未转义的换行符（JSON 规范本身保证）

这意味着任何语言只需要 `readline` + `JSON.parse` 就能增量消费，与 Unix 管道哲学完美契合。

**名称混乱的历史**：同一个想法被独立发明了多次——JSON Lines（~2009）、LDJSON（~2013）、NDJSON（~2014）。最终 `application/x-ndjson` 成为事实标准的 MIME 类型，但注意那个 **`x-` 前缀**：它至今没有完成 IANA 正式注册，标准化程度不高。

**典型使用者**：Elasticsearch Bulk API、大数据管道、日志传输。

### 1.2 text/event-stream：浏览器原生的事件推送协议

**问题根源**：Web 早期没有服务器主动推送的标准方案。

2000 年代的 "Comet" 时代，开发者用 Long Polling、隐藏 iframe、Flash Socket 等 hack 手段模拟实时通信。Ian Hickson（HTML5 规范主编）在 2004-2006 年间设计了 Server-Sent Events，目标是：

> 为 90% 的实时场景（服务器→客户端单向推送）提供一个极简的、基于 HTTP 的、浏览器原生支持的方案。

Opera 9（2006）率先实现，2009 年进入 HTML5 规范，2015 年所有主流浏览器支持（IE 除外）。

**格式示例**：

```
event: notification\n
id: 42\n
retry: 3000\n
data: {"user":"Alice","action":"login"}\n
\n
: this is a comment/keepalive\n
\n
```

| 字段 | 作用 |
|---|---|
| `data:` | 事件数据（核心载荷，可多行） |
| `event:` | 事件类型（客户端按类型监听） |
| `id:` | 事件 ID（断线重连的锚点） |
| `retry:` | 服务端控制客户端的重连等待时间 |
| `:` 开头 | 注释行（心跳/keepalive） |
| 空行 `\n\n` | 事件边界 |

浏览器提供了 `EventSource` API 来原生消费：

```javascript
const es = new EventSource('/events');
es.onmessage = (e) => console.log(e.data);
// 断线自动重连，自动发送 Last-Event-ID 头
```

**2023-2024 年的复兴**：ChatGPT、Claude 等 LLM 产品的流式输出让 SSE 重新成为热门话题。

## 二、把两者放在一起看：它们解决的是不同层次的问题

```
              NDJSON                          SSE
层次          数据序列化格式                    应用层事件推送协议
类比          "怎么编码一串数据"                "怎么推送一串事件"
自描述能力    无（只有数据本身）                 有（event/id/retry/comment）
重连恢复      无内置机制                         内置 id + Last-Event-ID
浏览器原生    无（需手动 fetch + ReadableStream） EventSource API
典型使用方向  双向皆可（请求体/响应体）          服务器→客户端
```

**关键洞察**：NDJSON 只管"格式"，SSE 管"格式 + 连接语义"。SSE 的 `data:` 字段里装的经常就是 JSON。它们不是同一层次的竞品，而是可以互补的组件。

## 三、在 LLM 场景中的批判性分析：SSE 的光环是否名副其实？

这一节是整篇文章的核心转折点。我们不再泛泛而谈，而是**锁定一个具体场景——LLM 流式对话**——逐条审视 SSE 的每个"卖点"。

### 3.1 列出 LLM 流式传输的真实需求

| # | 需求 | 重要性 |
|---|---|---|
| 1 | 逐 token 增量推送 | 必须 |
| 2 | POST 请求 + 请求体（发送 prompt） | 必须 |
| 3 | 自定义请求头（Authorization） | 几乎必须 |
| 4 | 数据格式可解析 | 必须 |
| 5 | 传输结束信号 | 必须 |
| 6 | 连接异常检测 | 很重要 |
| 7 | 断线重连 + 续传 | 场景依赖 |
| 8 | 事件类型区分 | 场景依赖 |

### 3.2 逐条审视 SSE

**需求 2 和 3——POST + 自定义头**

`EventSource` API 只支持 GET，不能自定义请求头，不能发请求体。这三条限制**直接判了 EventSource 的死刑**。

实际做法是什么？所有人都在用 `fetch()` + 手动解析 SSE 格式。OpenAI 的官方 SDK 是这样，Vercel AI SDK 是这样，`@microsoft/fetch-event-source` 也是这样。

> **一旦你放弃了 EventSource API，SSE 的大部分"内置优势"（自动重连、状态管理、事件分发）你已经拿不到了。** 你手动解析 `data:` 前缀和 `\n\n` 分隔符的工作量，与手动解析 NDJSON 的 `\n` 分隔符几乎一样。

这是一个**被广泛忽视的事实**。很多人说"用 SSE 因为它有自动重连"，但他们的代码里根本没用 `EventSource`。

**需求 7——断线重连 + 续传**

SSE 的 `id:` + `Last-Event-ID` 机制是其最精妙的设计：浏览器断线后自动重连，请求头带上最后收到的 id，服务端从该点续传。

但在 LLM 场景中：

- LLM 推理是有状态的 GPU 进程，连接断了，后端的生成过程通常已经中止
- 即使后端 buffer 了已生成的 token，重连后的续传需要后端维护每个会话的 buffer 状态
- **大多数实现的做法是：连接断了 → 整个请求重来 → 重新生成**

验证：看 OpenAI 的 SSE 响应——**它根本没使用 `id:` 字段**。

```
data: {"id":"chatcmpl-xxx","choices":[{"delta":{"content":"Hello"}}]}

data: {"id":"chatcmpl-xxx","choices":[{"delta":{"content":" world"}}]}

data: [DONE]
```

没有 `id:` 行，没有 `event:` 行，没有 `retry:` 行。SSE 格式中四个特色字段，它只用了 `data:`。换句话说，**OpenAI 实际上只是在用 SSE 当一个花哨的行分隔符**。

**需求 8——事件类型区分**

SSE 用 `event:` 字段区分事件类型，好处是客户端可以在不解析 `data:` 内容的情况下路由事件。但在 JSON 载荷的场景中，事件类型放在 JSON 的一个字段里同样简洁：

```
// SSE 方式——类型在格式层
event: delta
data: {"content":"Hello"}

// NDJSON 方式——类型在数据层
{"type":"delta","content":"Hello"}
```

后者对 TypeScript discriminated union 更友好，而且不需要"先解析 SSE 行格式，再解析 JSON"的两步过程。

### 3.3 阶段性结论

在 LLM 流式对话（以及所有"POST 请求 + JSON 载荷 + fetch 消费"的场景）中：

| SSE 的卖点 | 实际价值 |
|---|---|
| `EventSource` API | ❌ 不能用（不支持 POST/Auth） |
| 自动重连 | ❌ 拿不到（因为没用 EventSource） |
| `id:` + `Last-Event-ID` | ⚠️ 几乎没人用（LLM 场景不适合续传） |
| `event:` 事件类型 | ⚠️ JSON 字段同样能做 |
| `:` 注释行做心跳 | ✅ 有价值（协议级 keepalive） |
| 生态认知度 | ✅ 有价值（"SSE"大家都懂） |

**SSE 在这个场景下真正不可替代的价值只剩两个：生态认知度和注释行心跳。前者是惯性，后者在 NDJSON 中用一个 `{"type":"heartbeat"}` 就能替代。**

## 四、那 SSE 为什么还是被选择了？

既然技术上不是最优解，为什么 OpenAI、Anthropic 等都选了 SSE？理解这个问题很重要，因为**工程决策从来不只看技术**。

**1. 历史路径依赖**

2022 年 ChatGPT 发布时：

- SSE 是 W3C 标准，有明确的规范文档
- NDJSON 连 `x-` 前缀都还带着
- `@microsoft/fetch-event-source` 已经是成熟的开源库
- "Event Stream" 的概念对 API 消费者更直觉化

**2. 中间件兼容性**

`text/event-stream` 作为标准化的 Content-Type，会触发中间件的特殊处理——很多代理和负载均衡器看到这个类型会自动关闭响应缓冲，确保流式传输的即时性。`application/x-ndjson` 可能需要额外的 `X-Accel-Buffering: no` 头才能达到相同效果。

**3. 防御性的格式设计**

SSE 的解析器对格式错误的行直接忽略——不认识的前缀跳过就好。NDJSON 中如果某行不是合法 JSON，`JSON.parse` 会抛异常，需要 `try-catch` 保护。

**4. 面向第三方开发者的 API**

公共 API 需要最大的普适性和最低的解释成本。说"这是 SSE"比说"这是我们自定义的 JSONL 流协议"要省力得多。

这些都是合理的工程理由。但它们是**情境性的**，不是**本质性的**。当情境变了——比如你做的是内部系统、全栈 TypeScript 项目、或者你愿意投资一个小型 SDK——天平就可能倒向另一边。

## 五、第三条路：在 NDJSON 之上重建可靠流语义

这是我们思考的关键跳跃：

> SSE 的价值不在 `text/event-stream` 这个格式本身，而在它定义的**可靠流语义**——id、重连、心跳、事件类型。这套语义完全可以在 NDJSON 之上重建，而且可以做得更好。

用协议分层的视角看：

```
SSE 把两件事耦合在了一起：

┌──────────────────────────────────────┐
│ 可靠流语义（id / 重连 / 心跳 / 事件类型）│  ← 有价值
├──────────────────────────────────────┤
│ text/event-stream 格式                   │  ← 束缚你
│ (data: 前缀、\n\n 分隔、注释行 …)       │
└──────────────────────────────────────┘

我们要做的是解耦：

┌──────────────────────────────────────┐
│ 可靠流语义（id / 重连 / 心跳 / 事件类型）│  ← 保留
├──────────────────────────────────────┤
│ NDJSON 格式                              │  ← 替换为更好的载体
│ (每行一个完整 JSON，天然强类型)           │
└──────────────────────────────────────┘
```

这不是异想天开。gRPC streaming、GraphQL Subscriptions、Socket.IO 都在做类似的事——在某种传输格式之上叠加可靠流语义。我们只是用最轻量的方式做同样的事。

### 5.1 协议设计：JSONL-Stream 帧格式

每一行是一个 JSON 对象，包含**元数据**（帧头）和**载荷**（帧体）：

```typescript
// 所有帧共享的基础字段
interface BaseFrame {
  id?: string;    // 单调递增的帧序列号，用于断点续传
  ts?: number;    // 服务端时间戳（可选，用于延迟监控）
}

// 数据帧：承载业务数据
interface DataFrame<T = unknown> extends BaseFrame {
  type: 'data';
  event?: string;   // 等价于 SSE 的 event: 字段
  payload: T;
}

// 心跳帧
interface HeartbeatFrame extends BaseFrame {
  type: 'heartbeat';
}

// 错误帧：服务端主动报告错误
interface ErrorFrame extends BaseFrame {
  type: 'error';
  code: number;
  message: string;
  retryable: boolean;   // 告诉客户端是否值得重试
}

// 控制帧：流控
interface ControlFrame extends BaseFrame {
  type: 'retry';
  interval: number;     // 建议的重连等待时间（ms）
}

// 结束帧：优雅关闭
interface DoneFrame extends BaseFrame {
  type: 'done';
  meta?: Record<string, unknown>;
}

// 联合类型
type JsonlFrame<T = unknown> =
  | DataFrame<T>
  | HeartbeatFrame
  | ErrorFrame
  | ControlFrame
  | DoneFrame;
```

**对比 SSE 的"类型系统"**：

```
SSE：                               JSONL-Stream：

event: 自由字符串，无约束            type: discriminated union，编译期校验
data: 纯文本，结构未定义             payload: 泛型 T，完整类型推断
没有标准的错误帧                     ErrorFrame 是一等公民
没有标准的结束帧                     DoneFrame 明确定义
  (OpenAI 的 data:[DONE]            
   是约定不是规范)
retry: 只能设置间隔                  retryable 字段还能表达"是否应该重试"
```

传输示例：

```
{"id":"1","type":"data","event":"delta","payload":{"content":"Hello"}}\n
{"id":"2","type":"data","event":"delta","payload":{"content":" world"}}\n
{"id":"3","type":"heartbeat"}\n
{"id":"4","type":"data","event":"tool_call","payload":{"name":"search","args":"{\"q\":\"weather\"}"}}\n
{"id":"5","type":"done","meta":{"usage":{"prompt_tokens":50,"completion_tokens":12}}}\n
```

### 5.2 HTTP 层契约

除帧格式外，还需定义 HTTP 层面的交互约定：

```
首次请求：

POST /api/chat/stream
Content-Type: application/json
Accept: application/x-ndjson
Authorization: Bearer xxx

{"messages": [...], "stream": true}

断线重连请求：

POST /api/chat/stream
Content-Type: application/json
Accept: application/x-ndjson
Authorization: Bearer xxx
X-Last-Frame-Id: 3                     ← 等价于 SSE 的 Last-Event-ID
X-Stream-Session: sess_abc123          ← 会话标识

{"messages": [...], "stream": true}

响应：

HTTP/1.1 200 OK
Content-Type: application/x-ndjson
Cache-Control: no-cache, no-store
Connection: keep-alive
Transfer-Encoding: chunked
X-Accel-Buffering: no                 ← 防止 Nginx 缓冲
X-Stream-Session: sess_abc123         ← 会话标识（客户端需保存）

{"id":"1","type":"data","event":"delta","payload":{"content":"Hello"}}
...
```

### 5.3 为什么比 SSE 强？逐条对比

| 维度 | SSE（手动 fetch 解析） | JSONL-Stream |
|---|---|---|
| 解析逻辑 | 需处理 `data:` 前缀、多行 data、`\n\n` 分隔、注释行 | `JSON.parse` 一行就是一个原子对象 |
| 类型安全 | `data` 是 string，需手动 `JSON.parse`，event 是 `string \| undefined` | 每行直接解析为强类型 discriminated union |
| 二进制友好 | 不支持 | payload 可放 Base64，或扩展协议支持 MessagePack |
| 错误帧 | 无标准，各自约定 | 协议一等公民 |
| 结束帧 | `data:[DONE]`（非标准约定） | `{"type":"done"}` 有标准定义 |
| 心跳 | `: comment\n\n`（轻量） | `{"type":"heartbeat"}`（稍重，但统一） |
| 断线续传 | 需 EventSource API 或手动实现 | 手动实现，但有明确的 `X-Last-Frame-Id` 契约 |
| 中间件穿透 | `text/event-stream` 被广泛识别 | 需 `X-Accel-Buffering: no` 等额外配置 |
| 调试体验 | 浏览器 DevTools 有 EventStream 面板 | 看 Response 原始文本，每行都可读 |

## 六、完整实现：从协议到代码

我们已经定义了协议。现在需要证明它不只是纸上谈兵——下面给出生产可用的 TypeScript 实现，包含客户端和服务端两侧。

### 6.1 客户端：Fetch-JSONL-Stream SDK

#### 6.1.1 核心解析器：ReadableStream → AsyncIterable\<JsonlFrame\>

```typescript
/**
 * 将 ReadableStream<Uint8Array> 转换为异步迭代器，逐行 yield JsonlFrame。
 * 
 * 关键设计决策：
 * - 使用 TextDecoderStream 而非手动 buffer 拼接：浏览器原生、处理 UTF-8 边界
 * - 逐字符扫描 \n 而非 split('\n')：避免一次性 split 产生大量临时字符串
 * - try-catch 包裹 JSON.parse：单行解析失败不应中断整个流
 */
async function* parseJsonlStream<T = unknown>(
  body: ReadableStream<Uint8Array>,
  options?: { onParseError?: (line: string, error: Error) => void }
): AsyncGenerator<JsonlFrame<T>, void, undefined> {
  const reader = body
    .pipeThrough(new TextDecoderStream())
    .getReader();

  let buffer = '';

  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;

      buffer += value;

      // 逐行提取
      let newlineIdx: number;
      while ((newlineIdx = buffer.indexOf('\n')) !== -1) {
        const line = buffer.slice(0, newlineIdx).trim();
        buffer = buffer.slice(newlineIdx + 1);

        if (line.length === 0) continue; // 跳过空行

        try {
          const frame = JSON.parse(line) as JsonlFrame<T>;
          yield frame;
        } catch (err) {
          options?.onParseError?.(line, err as Error);
          // 设计决策：解析失败的行被跳过，不中断流
          // 这等价于 SSE 解析器对不认识的行的处理方式
        }
      }
    }

    // 流结束后，buffer 中可能还有不以 \n 结尾的最后一行
    const remaining = buffer.trim();
    if (remaining.length > 0) {
      try {
        yield JSON.parse(remaining) as JsonlFrame<T>;
      } catch (err) {
        options?.onParseError?.(remaining, err as Error);
      }
    }
  } finally {
    reader.releaseLock();
  }
}
```

#### 6.1.2 高级客户端：封装重连、心跳超时、事件分发

```typescript
interface JsonlStreamOptions<T = unknown> {
  /** fetch 请求参数 */
  url: string;
  method?: string;
  headers?: Record<string, string>;
  body?: unknown;

  /** 重连策略 */
  retry?: {
    enabled: boolean;
    maxAttempts?: number;           // 默认 3
    baseInterval?: number;          // 默认 1000ms
    backoffMultiplier?: number;     // 默认 2（指数退避）
    maxInterval?: number;           // 默认 30000ms
  };

  /** 心跳超时（ms），超时则认为连接已断 */
  heartbeatTimeout?: number;        // 默认 30000ms

  /** 事件回调 */
  onData?: (payload: T, event?: string, id?: string) => void;
  onError?: (frame: ErrorFrame) => void;
  onDone?: (meta?: Record<string, unknown>) => void;
  onHeartbeat?: () => void;
  onRetry?: (attempt: number, interval: number) => void;
  onConnectionError?: (error: Error, willRetry: boolean) => void;
  onParseError?: (line: string, error: Error) => void;
}

class JsonlStreamClient<T = unknown> {
  private abortController: AbortController | null = null;
  private lastFrameId: string | null = null;
  private sessionId: string | null = null;
  private retryCount = 0;
  private heartbeatTimer: ReturnType<typeof setTimeout> | null = null;
  private disposed = false;

  constructor(private options: JsonlStreamOptions<T>) {}

  async start(): Promise<void> {
    this.disposed = false;
    this.retryCount = 0;
    await this.connect();
  }

  abort(): void {
    this.disposed = true;
    this.abortController?.abort();
    this.clearHeartbeatTimer();
  }

  private async connect(): Promise<void> {
    if (this.disposed) return;

    this.abortController = new AbortController();

    const headers: Record<string, string> = {
      'Content-Type': 'application/json',
      'Accept': 'application/x-ndjson',
      ...this.options.headers,
    };

    // 断线重连时附加续传信息
    if (this.lastFrameId) {
      headers['X-Last-Frame-Id'] = this.lastFrameId;
    }
    if (this.sessionId) {
      headers['X-Stream-Session'] = this.sessionId;
    }

    try {
      const response = await fetch(this.options.url, {
        method: this.options.method ?? 'POST',
        headers,
        body: this.options.body ? JSON.stringify(this.options.body) : undefined,
        signal: this.abortController.signal,
      });

      if (!response.ok) {
        throw new Error(`HTTP ${response.status}: ${response.statusText}`);
      }

      // 保存会话 ID
      const newSessionId = response.headers.get('X-Stream-Session');
      if (newSessionId) this.sessionId = newSessionId;

      if (!response.body) {
        throw new Error('Response body is null');
      }

      // 重连成功，重置计数器
      this.retryCount = 0;
      this.resetHeartbeatTimer();

      // 消费流
      for await (const frame of parseJsonlStream<T>(response.body, {
        onParseError: this.options.onParseError,
      })) {
        if (this.disposed) return;

        // 更新最后帧 ID
        if (frame.id) this.lastFrameId = frame.id;

        // 每收到一帧就重置心跳计时器
        this.resetHeartbeatTimer();

        // 按类型分发
        switch (frame.type) {
          case 'data':
            this.options.onData?.(frame.payload, frame.event, frame.id);
            break;
          case 'heartbeat':
            this.options.onHeartbeat?.();
            break;
          case 'error':
            this.options.onError?.(frame);
            if (frame.retryable) {
              await this.scheduleRetry();
              return;
            }
            break;
          case 'retry':
            // 服务端指定下次重连间隔
            if (this.options.retry) {
              this.options.retry.baseInterval = frame.interval;
            }
            break;
          case 'done':
            this.options.onDone?.(frame.meta);
            this.clearHeartbeatTimer();
            return; // 正常结束
        }
      }

      // 流正常读完但没收到 done 帧——异常结束
      // 尝试重连
      await this.scheduleRetry();

    } catch (error) {
      if (this.disposed) return;
      if ((error as DOMException).name === 'AbortError') return;

      const willRetry = this.canRetry();
      this.options.onConnectionError?.(error as Error, willRetry);

      if (willRetry) {
        await this.scheduleRetry();
      }
    }
  }

  private canRetry(): boolean {
    const retry = this.options.retry;
    if (!retry?.enabled) return false;
    return this.retryCount < (retry.maxAttempts ?? 3);
  }

  private async scheduleRetry(): Promise<void> {
    if (!this.canRetry()) return;

    const retry = this.options.retry!;
    const base = retry.baseInterval ?? 1000;
    const multiplier = retry.backoffMultiplier ?? 2;
    const max = retry.maxInterval ?? 30_000;

    // 指数退避 + 抖动
    const interval = Math.min(
      base * Math.pow(multiplier, this.retryCount) * (0.5 + Math.random() * 0.5),
      max
    );

    this.retryCount++;
    this.options.onRetry?.(this.retryCount, interval);

    await new Promise((resolve) => setTimeout(resolve, interval));

    if (!this.disposed) {
      await this.connect();
    }
  }

  private resetHeartbeatTimer(): void {
    this.clearHeartbeatTimer();
    const timeout = this.options.heartbeatTimeout ?? 30_000;

    this.heartbeatTimer = setTimeout(() => {
      // 心跳超时，认为连接断开，尝试重连
      this.abortController?.abort();
      this.scheduleRetry();
    }, timeout);
  }

  private clearHeartbeatTimer(): void {
    if (this.heartbeatTimer !== null) {
      clearTimeout(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }
  }
}
```

#### 6.1.3 使用示例

```typescript
// LLM 流式对话
const client = new JsonlStreamClient<{ content: string }>({
  url: '/api/chat/stream',
  headers: { Authorization: `Bearer ${token}` },
  body: {
    model: 'gpt-4',
    messages: [{ role: 'user', content: 'Explain quantum computing' }],
    stream: true,
  },
  retry: { enabled: true, maxAttempts: 3 },
  heartbeatTimeout: 15_000,

  onData(payload, event) {
    if (event === 'delta') {
      process.stdout.write(payload.content);
    }
  },
  onError(frame) {
    console.error(`Server error [${frame.code}]: ${frame.message}`);
  },
  onDone(meta) {
    console.log('\nDone.', meta);
  },
  onRetry(attempt, interval) {
    console.log(`Retrying (${attempt}), waiting ${interval}ms...`);
  },
});

await client.start();
```

### 6.2 服务端：Express / Node.js 实现

```typescript
import { Request, Response } from 'express';

/**
 * JSONL-Stream 响应助手。
 *
 * 设计决策：
 * - 封装为 class 而非函数：管理帧序号、心跳定时器等状态
 * - 序号使用单调递增整数：比 UUID 更适合断点续传
 * - flush 方法暴露但默认自动调用：适配不同 Node 版本行为
 */
class JsonlStreamResponse<T = unknown> {
  private seq = 0;
  private heartbeatInterval: ReturnType<typeof setInterval> | null = null;
  private closed = false;

  constructor(
    private res: Response,
    options?: {
      heartbeatIntervalMs?: number;  // 默认 15000
      sessionId?: string;
    }
  ) {
    // 设置响应头
    res.writeHead(200, {
      'Content-Type': 'application/x-ndjson',
      'Cache-Control': 'no-cache, no-store',
      'Connection': 'keep-alive',
      'Transfer-Encoding': 'chunked',
      'X-Accel-Buffering': 'no',
      ...(options?.sessionId && {
        'X-Stream-Session': options.sessionId,
      }),
    });

    // 启动心跳
    const hbInterval = options?.heartbeatIntervalMs ?? 15_000;
    this.heartbeatInterval = setInterval(() => {
      this.sendFrame({ type: 'heartbeat' });
    }, hbInterval);

    // 监听连接关闭
    res.on('close', () => {
      this.closed = true;
      this.stopHeartbeat();
    });
  }

  /** 发送数据帧 */
  data(payload: T, event?: string): boolean {
    return this.sendFrame({
      type: 'data',
      event,
      payload,
    });
  }

  /** 发送错误帧 */
  error(code: number, message: string, retryable = false): boolean {
    return this.sendFrame({
      type: 'error',
      code,
      message,
      retryable,
    });
  }

  /** 发送结束帧并关闭连接 */
  done(meta?: Record<string, unknown>): void {
    this.sendFrame({ type: 'done', meta });
    this.stopHeartbeat();
    this.res.end();
    this.closed = true;
  }

  /** 发送重连建议 */
  retryAdvice(interval: number): boolean {
    return this.sendFrame({
      type: 'retry',
      interval,
    });
  }

  private sendFrame(frame: Omit<JsonlFrame<T>, 'id'>): boolean {
    if (this.closed) return false;

    const fullFrame = {
      ...frame,
      id: String(++this.seq),
    };

    try {
      this.res.write(JSON.stringify(fullFrame) + '\n');
      return true;
    } catch {
      this.closed = true;
      this.stopHeartbeat();
      return false;
    }
  }

  private stopHeartbeat(): void {
    if (this.heartbeatInterval) {
      clearInterval(this.heartbeatInterval);
      this.heartbeatInterval = null;
    }
  }
}
```

#### 使用示例（Express 路由）

```typescript
app.post('/api/chat/stream', async (req: Request, res: Response) => {
  const { messages } = req.body;
  const lastFrameId = req.headers['x-last-frame-id'] as string | undefined;
  const sessionId = req.headers['x-stream-session'] as string || generateSessionId();

  const stream = new JsonlStreamResponse<{ content: string }>(res, {
    sessionId,
    heartbeatIntervalMs: 10_000,
  });

  try {
    // 调用 LLM（这里以伪代码表示）
    const llmStream = await callLLM({ messages });

    for await (const token of llmStream) {
      // 如果客户端已断开，提前终止
      if (!stream.data({ content: token }, 'delta')) {
        break;
      }
    }

    // 发送使用统计
    stream.done({
      usage: {
        prompt_tokens: llmStream.usage.prompt,
        completion_tokens: llmStream.usage.completion,
      },
    });
  } catch (err) {
    stream.error(500, (err as Error).message, true);
  }
});
```

## 七、严谨的公平性：JSONL-Stream 的不足与应对

任何协议选择都有 trade-off，我们不能只说优点。

### 7.1 每帧开销更大

**问题**：SSE 的 `data: Hello\n\n` 是 14 字节。JSONL-Stream 的 `{"id":"1","type":"data","payload":"Hello"}\n` 是 42 字节。

**评估**：在 LLM 场景中，payload 本身通常是 JSON 对象（几十到几百字节），帧头开销占比不超过 30%。而且 HTTP 级别的 `gzip` / `br` 压缩对这种重复结构极其有效——实测压缩后差异通常小于 5%。

**如果你真的在意带宽**：可以引入帧头压缩——约定简短的字段名（`i`/`t`/`e`/`p`），甚至切换到 MessagePack。但在绝大多数场景下，这是过度优化。

### 7.2 缺少浏览器 DevTools 原生支持

**问题**：Chrome DevTools 的 Network 面板对 `text/event-stream` 有专门的 EventStream 标签页，可以逐事件查看。对 NDJSON 没有这个待遇。

**应对**：

- Response 面板中 NDJSON 依然可读（每行一个 JSON）
- 开发阶段可以用浏览器扩展或自建 debug panel
- 这是 DX 问题，不是功能问题

### 7.3 中间件默认缓冲

**问题**：某些代理（Nginx、Cloudflare）对非 `text/event-stream` 的响应可能启用缓冲。

**应对**：

- `X-Accel-Buffering: no` 解决 Nginx
- `Cache-Control: no-cache, no-store` 解决大部分 CDN
- 如果你控制基础设施，这是一次性配置
- 如果你在 Cloudflare Workers / Vercel Edge 上，流式传输是默认行为

### 7.4 没有 W3C 规范的"权威性"

**问题**：SSE 有 HTML Living Standard 的加持，在 API 设计评审中更容易通过。

**应对**：

- 如果你做的是公共 API，SSE 的认知度优势值得尊重
- 如果你做的是内部系统或全栈项目，务实比权威更重要
- 我们的协议本身并不复杂，一页文档就能说清

## 八、决策框架：什么时候选什么？

我们不应该给出"永远用 X"的结论——工程决策永远是情境性的。以下是一个决策矩阵：

```
你的场景 →                          推荐方案
──────────────────────────────────────────────────
简单通知推送（服务器→浏览器，GET）    SSE + EventSource API
  理由：原生 API，零依赖，自动重连

面向公共第三方的流式 API              SSE（text/event-stream）
  理由：认知度高，解释成本低

LLM 流式对话（内部系统 / 全栈项目）   JSONL-Stream
  理由：POST 友好，类型安全，统一解析

大批量数据导出流                      JSONL-Stream
  理由：双向皆可，与数据管道生态一致

需要双向通信                          WebSocket / gRPC-Web
  理由：SSE 和 NDJSON 都是单向的

极端低延迟 + 二进制                    WebSocket + 自定义二进制协议
  理由：文本协议的解析开销不可接受时
```

## 九、总结：协议选择的元思考

这篇文章的目的不只是推销 JSONL-Stream。它试图示范一种**思考方式**：

1. **分解**：把一个"行业默认选择"拆成它的组成部分（格式 vs. 语义 vs. 生态）
2. **审视**：逐条检验每个部分在你的具体场景中是否真的有价值
3. **重组**：保留有价值的部分，用更合适的组件替换其余部分
4. **诚实**：承认新方案的不足，给出清晰的适用边界

SSE 是一个优秀的设计——在它被设计的那个时代、为了它被设计的那个场景。但当我们在 2024 年用 `fetch()` 手动解析 `text/event-stream`，用 `data: [DONE]` 这种非标准约定来标记结束，用 `data:` 前缀包裹一个完整的 JSON 对象——我们是不是应该停下来问一句：

> 我真的需要 SSE 格式，还是只需要 SSE 的**理念**？

如果答案是后者，NDJSON 就是那个更干净的容器。

*"The best protocol is the one that gets out of your way." — 不是谁的名言，但应该是。*

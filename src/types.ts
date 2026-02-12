/**
 * JSONL-plus 协议帧类型定义
 * 基于 NDJSON，每行一个完整 JSON，带 id/type 等元数据
 */

/** 基础帧：所有帧共享的元数据 */
export interface BaseFrame {
  /** 单调递增的序列号（可 string 防溢出），用于断点续传 */
  id?: string | number;
  /** 服务端时间戳（可选，用于延迟监控） */
  ts?: number;
}

/** 数据帧：承载业务数据 */
export interface DataFrame<T = unknown> extends BaseFrame {
  type: 'data';
  /** 等价于 SSE 的 event 字段 */
  event?: string;
  payload: T;
}

/** 心跳帧：保活 */
export interface HeartbeatFrame extends BaseFrame {
  type: 'heartbeat';
}

/** 错误帧：服务端主动报告错误 */
export interface ErrorFrame extends BaseFrame {
  type: 'error';
  code: number;
  message: string;
  /** 告诉客户端是否值得重试 */
  retryable: boolean;
}

/** 控制帧：流控相关 */
export interface ControlFrame extends BaseFrame {
  type: 'retry';
  /** 服务端建议的重连间隔（毫秒） */
  interval: number;
}

/** 结束帧：优雅关闭 */
export interface DoneFrame extends BaseFrame {
  type: 'done';
  /** 如 usage 统计 */
  meta?: Record<string, unknown>;
}

/** 联合类型：协议中可能出现的任意帧 */
export type JsonlFrame<T = unknown> =
  | DataFrame<T>
  | HeartbeatFrame
  | ErrorFrame
  | ControlFrame
  | DoneFrame;

/**
 * 极简模式（Lite Mode）：每行 JSON 直接就是 payload，无需 id/type 包装。
 * 适用于 LLM 流式输出等无需断点续传的场景。
 *
 * 例如服务端直接输出：
 *   {"content": "Hello"}
 *   {"content": " world"}
 *   {"content": "!"}
 */
export type LiteFrame<T = unknown> = T;

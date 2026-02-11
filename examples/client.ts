/**
 * 示例客户端：消费 fetchJsonlStream，打印 data/heartbeat/done 与重试日志。
 * 先启动服务端：npm run demo:server
 * 再运行：npm run demo:client
 * 可用 BASE_URL="http://localhost:3333/stream?disconnect=2" 验证断线重连与 lastId 续传。
 */
import {
  fetchJsonlStream,
  type DataFrame,
} from '../src/index.js';

const BASE =
  process.env.BASE_URL ?? 'http://localhost:3333/stream';

async function main() {
  console.log('Connecting to', BASE);
  const frames: DataFrame<{ content?: string }>[] = [];

  try {
    for await (const frame of fetchJsonlStream<{ content?: string }>({
      url: BASE,
      method: 'POST',
      body: { stream: true },
      maxRetries: 3,
      onRetry: (attempt, lastId) => {
        console.log('[retry] attempt=%s lastId=%s', attempt, lastId);
      },
      onHeartbeat: () => {
        console.log('[heartbeat]');
      },
    })) {
      if (frame.type === 'data' && frame.payload?.content != null) {
        process.stdout.write(frame.payload.content);
        frames.push(frame);
      }
    }
    console.log('\n[done] total data frames:', frames.length);
  } catch (err) {
    console.error('Error:', err);
    process.exitCode = 1;
  }
}

main();

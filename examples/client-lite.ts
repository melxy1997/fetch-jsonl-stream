/**
 * 极简模式示例客户端：适用于 LLM 流式输出场景。
 * 每行 JSON 直接就是 payload，无需 id/type 包装。
 * 无断线重连、心跳检测等协议开销。
 *
 * 先启动服务端：npm run demo:server:lite
 * 再运行：npm run demo:client:lite
 */
import { fetchJsonlStreamLite } from '../src/index.js';

const BASE =
    process.env.BASE_URL ?? 'http://localhost:3334/chat';

interface ChatDelta {
    content?: string;
    finish_reason?: string | null;
}

async function main() {
    console.log('Connecting to', BASE, '(lite mode)');
    let fullContent = '';

    try {
        for await (const delta of fetchJsonlStreamLite<ChatDelta>({
            url: BASE,
            method: 'POST',
            body: { messages: [{ role: 'user', content: 'Hello!' }] },
            lite: true,
        })) {
            if (delta.content != null) {
                process.stdout.write(delta.content);
                fullContent += delta.content;
            }
            if (delta.finish_reason === 'stop') {
                console.log('\n[done] finish_reason: stop');
            }
        }
        console.log('\n[stream closed] total length:', fullContent.length);
    } catch (err) {
        console.error('Error:', err);
        process.exitCode = 1;
    }
}

main();

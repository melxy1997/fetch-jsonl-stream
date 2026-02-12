/**
 * 极简模式示例服务端：模拟 LLM 流式输出。
 * 每行 JSON 直接就是 payload 内容，无 id/type/done 等协议帧。
 * 与 OpenAI Chat Completion Streaming 的格式类似（去掉 SSE 包装后的裸 JSONL）。
 */
import { createServer } from 'http';

const PORT = 3334;

const TOKENS = ['Hello', '!', ' I', "'m", ' an', ' AI', ' assistant', '.', ' How', ' can', ' I', ' help', ' you', '?'];

const server = createServer((req, res) => {
    if (req.method !== 'POST' || !req.url?.startsWith('/chat')) {
        res.writeHead(404, { 'Content-Type': 'text/plain' });
        res.end('POST /chat');
        return;
    }

    res.writeHead(200, {
        'Content-Type': 'application/x-ndjson',
        'Cache-Control': 'no-cache, no-store',
        Connection: 'keep-alive',
    });

    let i = 0;
    const timer = setInterval(() => {
        if (i < TOKENS.length) {
            // 直接输出 payload JSON，无 id/type 包装
            const line = JSON.stringify({ content: TOKENS[i], finish_reason: null }) + '\n';
            res.write(line);
            i++;
        } else {
            // 最后一行标记结束
            const line = JSON.stringify({ content: '', finish_reason: 'stop' }) + '\n';
            res.write(line);
            clearInterval(timer);
            res.end();
        }
    }, 100);

    // 客户端提前断开时清理
    req.on('close', () => {
        clearInterval(timer);
    });
});

server.listen(PORT, () => {
    console.log(`Lite demo server: http://localhost:${PORT}`);
    console.log('  POST /chat — LLM-style streaming (lite mode, no id/type)');
});

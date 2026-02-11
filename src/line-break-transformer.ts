/**
 * TransformStream：将字节流解码后的文本按换行符切割为独立的行
 *
 * 不能简单 split('\n') 的原因：
 * 1. chunk 边界可能在一行的中间
 * 2. 一个 chunk 可能包含多行
 * 3. 最后一行可能没有 \n 结尾
 * 4. 空行根据协议可过滤
 */
export class LineBreakTransformer implements Transformer<string, string> {
  private buffer = '';

  transform(
    chunk: string,
    controller: TransformStreamDefaultController<string>
  ): void {
    this.buffer += chunk;
    const lines = this.buffer.split('\n');
    // 最后一个元素是下一个不完整行的开头（可能是空字符串）
    this.buffer = lines.pop() ?? '';

    for (const line of lines) {
      const trimmed = line.trim();
      if (trimmed) {
        controller.enqueue(trimmed);
      }
    }
  }

  flush(controller: TransformStreamDefaultController<string>): void {
    const trimmed = this.buffer.trim();
    if (trimmed) {
      controller.enqueue(trimmed);
    }
  }
}

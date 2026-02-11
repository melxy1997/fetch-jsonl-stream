import { describe, it, expect } from 'vitest';
import { LineBreakTransformer } from '../src/line-break-transformer.js';

async function transform(input: string[]): Promise<string[]> {
  const out: string[] = [];
  const transformer = new LineBreakTransformer();
  const stream = new ReadableStream<string>({
    start(controller) {
      for (const chunk of input) controller.enqueue(chunk);
      controller.close();
    },
  }).pipeThrough(new TransformStream(transformer));
  const reader = stream.getReader();
  while (true) {
    const { value, done } = await reader.read();
    if (done) return out;
    if (value != null) out.push(value);
  }
}

describe('LineBreakTransformer', () => {
  it('splits single chunk by newlines', async () => {
    const result = await transform(['a\nb\nc']);
    expect(result).toEqual(['a', 'b', 'c']);
  });

  it('handles chunk boundary in the middle of a line', async () => {
    const result = await transform(['hel', 'lo\nworld']);
    expect(result).toEqual(['hello', 'world']);
  });

  it('handles last line without trailing newline (flush)', async () => {
    const result = await transform(['a\nb\nc']);
    expect(result).toEqual(['a', 'b', 'c']);
    const noNewline = await transform(['x\ny']);
    expect(noNewline).toEqual(['x', 'y']);
  });

  it('skips empty lines', async () => {
    const result = await transform(['a\n\nb\n\nc']);
    expect(result).toEqual(['a', 'b', 'c']);
  });

  it('trims lines', async () => {
    const result = await transform(['  a  \n  b  \n']);
    expect(result).toEqual(['a', 'b']);
  });
});

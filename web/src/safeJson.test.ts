import { describe, expect, it } from 'vitest';
import { safeFormatJSON } from './safeJson';

describe('safeFormatJSON', () => {
  it('formats a normal object', () => {
    expect(safeFormatJSON({ a: 1 })).toBe('{\n  "a": 1\n}');
  });

  it('falls back on deeply nested values instead of throwing', () => {
    let deep: unknown = 'leaf';
    for (let i = 0; i < 200_000; i++) deep = [deep];
    expect(() => safeFormatJSON(deep)).not.toThrow();
    expect(safeFormatJSON(deep)).toMatch(/^\[unrenderable value: /);
  });

  it('falls back on circular and BigInt values', () => {
    const loop: Record<string, unknown> = {};
    loop.self = loop;
    expect(safeFormatJSON(loop)).toMatch(/^\[unrenderable value: /);
    expect(safeFormatJSON({ n: 1n })).toMatch(/^\[unrenderable value: /);
  });

  it('handles undefined and truncates long output', () => {
    expect(safeFormatJSON(undefined)).toBe('undefined');
    const out = safeFormatJSON({ s: 'x'.repeat(100) }, 20);
    expect(out.startsWith('{\n  "s": "xxxxxxxxxx')).toBe(true);
    expect(out).toContain('[truncated');
  });
});

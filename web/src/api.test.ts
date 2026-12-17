import { describe, expect, it } from 'vitest';
import { parseSSEFrame } from './api';

describe('parseSSEFrame', () => {
  it('parses id and envelope JSON from SSE frames', () => {
    const frame = [
      'id: 42',
      'event: msg',
      'data: {"id":"evt_42","ts":"2026-12-16T12:00:00.000Z","ws":"web_ui","from":"pi_fe","kind":"event","state":"idle"}',
    ].join('\n');
    const res = parseSSEFrame(frame);
    expect(res.id).toBe('42');
    expect(res.env?.id).toBe('evt_42');
    expect(res.env?.state).toBe('idle');
  });

  it('ignores comment heartbeats and malformed JSON safely', () => {
    expect(parseSSEFrame(': ping')).toEqual({ id: '', env: null });
    expect(parseSSEFrame('id: 9\ndata: {bad json')).toEqual({ id: '9', env: null });
  });
});

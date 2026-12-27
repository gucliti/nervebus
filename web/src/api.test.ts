import { describe, expect, it } from 'vitest';
import {
  dispatchSSEFrame,
  parseSSEFrame,
  PostEventResponse,
  StreamResetInfo,
} from './api';
import { PresenceSnapshot } from './types';
import apiContract from '../../internal/api/testdata/api_contract.json';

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

  it('parses event: reset frames, validates shape, and skips unknown event types', () => {
    const reset = parseSSEFrame('event: reset\ndata: {"reason":"evicted","requested_since":2,"first_seq":10,"last_seq":25}');
    expect(reset.env).toBeNull();
    expect(reset.reset).toEqual({ reason: 'evicted', requested_since: 2, first_seq: 10, last_seq: 25 });
    expect(parseSSEFrame('event: reset\ndata: {"reason":"bad"}')).toEqual({ id: '', env: null });
    expect(parseSSEFrame('event: notice\ndata: {"id":"ignored"}')).toEqual({ id: '', env: null });

    let lastId = '5';
    let resets = 0;
    let msgs = 0;
    dispatchSSEFrame(reset, (id) => { lastId = id; }, () => { msgs += 1; }, () => { resets += 1; });
    expect(lastId).toBe('');
    expect(resets).toBe(1);
    expect(msgs).toBe(0);

    const msg = parseSSEFrame('id: 12\nevent: msg\ndata: {"id":"evt_12","ts":"2026-12-16T12:00:00.000Z","ws":"web_ui","from":"pi_fe","kind":"event","state":"idle"}');
    dispatchSSEFrame(msg, (id) => { lastId = id; }, () => { msgs += 1; }, () => { resets += 1; });
    expect(lastId).toBe('12');
    expect(resets).toBe(1);
    expect(msgs).toBe(1);
  });

  it('matches shared internal/api contract fixtures', () => {
    const resetFrame = parseSSEFrame(`event: reset\ndata: ${JSON.stringify(apiContract.stream_reset)}`);
    const expectedReset: StreamResetInfo = apiContract.stream_reset as StreamResetInfo;
    expect(resetFrame.reset).toEqual(expectedReset);

    const presence: PresenceSnapshot = apiContract.presence;
    expect(presence.ttl_seconds).toBe(180);
    expect(presence.agents).toHaveLength(1);

    const pub: PostEventResponse = apiContract.publish;
    expect(pub.seq).toBe(10);
    expect(apiContract.review_approve.approved_by).toBe('human_ops');
    expect(apiContract.review_reject.rejected_by).toBe('human_ops');
    expect(apiContract.reviews.reviews).toHaveLength(2);

    const sseMsg = parseSSEFrame(`id: 10\nevent: msg\ndata: ${JSON.stringify(apiContract.sse_envelope)}`);
    expect(sseMsg.env?.received_at).toBe('2026-12-22T15:00:00.050Z');

    // CRLF line endings and multi-line data: frames parse cleanly.
    const crlf = parseSSEFrame('id: 77\r\nevent: msg\r\ndata: {"id":"evt_77",\r\ndata: "ts":"2026-12-22T15:00:00Z","ws":"w","from":"a","kind":"event","state":"idle"}');
    expect(crlf.id).toBe('77');
    expect(crlf.env?.id).toBe('evt_77');
  });
});

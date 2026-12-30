// Shared review-draft fixture for the review tests.
import type { ReviewRecord } from './types';

export function reviewRec(id: string, extra: Partial<ReviewRecord> = {}, draft: Record<string, unknown> = {}): ReviewRecord {
  return {
    draftId: id,
    status: 'pending',
    draft: { id, ts: '2026-01-01T00:00:00Z', team: 'a', ws: 'w1', to_team: 'b', from: 'x', kind: 'artifact', summary: id, ...draft },
    ...extra,
  } as ReviewRecord;
}

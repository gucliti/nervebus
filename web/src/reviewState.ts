// Per-draft UI state of the review queue. Busy flags and reject feedback are keyed by draft id,
// so acting on one draft never disables or overwrites another.
export type BusySet = ReadonlySet<string>;
export type FeedbackMap = Readonly<Record<string, string>>;

export function withBusy(busy: BusySet, id: string, on: boolean): BusySet {
  const next = new Set(busy);
  if (on) next.add(id);
  else next.delete(id);
  return next;
}

export function withFeedback(map: FeedbackMap, id: string, text: string): FeedbackMap {
  return { ...map, [id]: text };
}

export function withoutFeedback(map: FeedbackMap, id: string): FeedbackMap {
  const { [id]: _dropped, ...rest } = map;
  return rest;
}

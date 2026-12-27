import React, { useEffect, useMemo, useSyncExternalStore } from 'react';
import { RefreshCw } from 'lucide-react';
import type { Envelope } from '../types';
import { DeliveryController, DeliveryLookup, describeReceipt } from '../deliveryController';

// DeliveryRow is the compact receipt line under the selected event. It fetches once when the
// event is selected and again on Refresh; it never polls and never touches the Board store.
export const DeliveryRow: React.FC<{
  event: Envelope;
  token?: string;
  enabled: boolean;
  lookup?: DeliveryLookup;
}> = ({ event, token, enabled, lookup }) => {
  const ctl = useMemo(
    () => new DeliveryController(event, token, enabled, lookup),
    [event.id, event.kind, event.state, event.delivery, token, enabled, lookup],
  );
  const view = useSyncExternalStore(ctl.subscribe, ctl.getView, ctl.getView);
  useEffect(() => {
    ctl.start();
    return () => ctl.stop();
  }, [ctl]);
  if (view.phase === 'hidden') return null;

  let text: string;
  switch (view.phase) {
    case 'loading':
      text = 'Checking delivery…';
      break;
    case 'broadcast':
      text = 'no ack · broadcast is fanned out without per-agent acks';
      break;
    case 'ready':
      text = describeReceipt(view.receipt);
      break;
    case 'unavailable':
      text = 'Delivery status unavailable (not visible to this token, or no longer tracked)';
      break;
    default:
      text = `Delivery check failed: ${view.message}`;
  }
  return (
    <div role="status" className="mt-2 flex shrink-0 items-center gap-2 text-xs text-slate-600">
      <span className="font-semibold text-slate-500">Delivery</span>
      <span className="min-w-0 truncate" title={text}>
        {text}
      </span>
      {view.phase === 'ready' && <span className="shrink-0 text-slate-400">{view.receipt.observed_at}</span>}
      {view.phase !== 'broadcast' && (
        <button
          type="button"
          onClick={() => void ctl.refresh()}
          className="ml-auto flex shrink-0 items-center gap-1 rounded border border-slate-300 px-1.5 py-0.5 hover:bg-slate-100"
        >
          <RefreshCw className="h-3 w-3" /> Refresh
        </button>
      )}
    </div>
  );
};

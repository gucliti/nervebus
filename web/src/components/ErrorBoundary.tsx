import React from 'react';

type Props = {
  /** Short label shown in the fallback, e.g. the panel name. */
  label?: string;
  children: React.ReactNode;
};

type State = { error: Error | null };

/** Keeps a render error inside its subtree so the rest of the Board stays mounted. */
export class ErrorBoundary extends React.Component<Props, State> {
  state: State = { error: null };

  static getDerivedStateFromError(error: unknown): State {
    return { error: error instanceof Error ? error : new Error(String(error)) };
  }

  componentDidCatch(error: unknown, info: React.ErrorInfo) {
    console.error('Board render error', error, info.componentStack);
  }

  render() {
    if (!this.state.error) return this.props.children;
    return (
      <div role="alert" className="m-2 rounded-lg border border-rose-200 bg-rose-50 p-3 text-xs text-rose-800">
        <div className="font-semibold">{this.props.label ?? 'This panel'} failed to render.</div>
        <div className="mt-1 break-words font-mono">{this.state.error.message.slice(0, 300)}</div>
        <button
          type="button"
          onClick={() => this.setState({ error: null })}
          className="mt-2 rounded border border-rose-300 bg-white px-2 py-1 font-medium"
        >
          Retry
        </button>
      </div>
    );
  }
}

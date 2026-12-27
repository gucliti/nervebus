import React from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { describe, expect, it } from 'vitest';
import { ErrorBoundary } from './ErrorBoundary';

describe('ErrorBoundary', () => {
  it('captures a thrown error as state', () => {
    expect(ErrorBoundary.getDerivedStateFromError(new Error('boom')).error?.message).toBe('boom');
    expect(ErrorBoundary.getDerivedStateFromError('plain').error?.message).toBe('plain');
  });

  it('renders children when healthy and the fallback when errored', () => {
    expect(renderToStaticMarkup(<ErrorBoundary><b>ok</b></ErrorBoundary>)).toBe('<b>ok</b>');
    const errored = new ErrorBoundary({ label: 'Inspector', children: null });
    errored.state = { error: new Error('boom') };
    const html = renderToStaticMarkup(errored.render() as React.ReactElement);
    expect(html).toContain('Inspector failed to render.');
    expect(html).toContain('boom');
  });
});

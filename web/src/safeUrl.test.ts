import { describe, expect, it } from 'vitest';
import { safeHref } from './safeUrl';

describe('safeHref', () => {
  it('allows http and https URIs', () => {
    expect(safeHref('https://intranet.local/spec.yaml')).toBe('https://intranet.local/spec.yaml');
    expect(safeHref('http://127.0.0.1:8080/report.html')).toBe('http://127.0.0.1:8080/report.html');
  });

  it('rejects dangerous or non-browser URI schemes', () => {
    expect(safeHref('javascript:alert(1)')).toBeUndefined();
    expect(safeHref('JaVaScRiPt:alert(1)')).toBeUndefined();
    expect(safeHref('data:text/html,<script>alert(1)</script>')).toBeUndefined();
    expect(safeHref('vbscript:msgbox(1)')).toBeUndefined();
    expect(safeHref('file:///etc/passwd')).toBeUndefined();
    expect(safeHref('s3://bucket/artifact')).toBeUndefined();
    expect(safeHref('//evil.example/x')).toBeUndefined();
    expect(safeHref('not a url')).toBeUndefined();
  });
});

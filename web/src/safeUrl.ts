/**
 * Returns the URI only when its scheme is safe for clickable browser links.
 * Rejects javascript:, data:, vbscript:, file:, and malformed values.
 */
export function safeHref(uri: string): string | undefined {
  try {
    const parsed = new URL(uri);
    if (parsed.protocol === 'http:' || parsed.protocol === 'https:') {
      return uri;
    }
    return undefined;
  } catch {
    return undefined;
  }
}

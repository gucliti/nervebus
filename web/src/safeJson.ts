/** Pretty-print any value for display without ever throwing; long output is truncated. */
export function safeFormatJSON(value: unknown, maxChars = 16384): string {
  let text: string;
  try {
    text = JSON.stringify(value, null, 2) ?? String(value);
  } catch (err) {
    const reason = err instanceof Error ? err.message : String(err);
    return `[unrenderable value: ${reason.slice(0, 200)}]`;
  }
  if (text.length <= maxChars) return text;
  return `${text.slice(0, maxChars)}\n… [truncated ${text.length - maxChars} chars]`;
}

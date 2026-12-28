export function formatLinkUnderstandingBody(
  body: string | undefined,
  outputs: readonly string[],
): string {
  const suffix = outputs.join("\n");
  const base = (body ?? "").trim();
  return base ? `${base}\n\n${suffix}` : suffix;
}

export function readBodyBeforePreparedLinks(
  body: string,
  outputs: readonly string[],
): string | undefined {
  if (!outputs.length) {
    return body;
  }
  const suffix = formatLinkUnderstandingBody(undefined, outputs);
  if (!suffix || suffix.includes("\n\n")) {
    return undefined;
  }
  if (body === suffix) {
    return "";
  }
  const boundary = `\n\n${suffix}`;
  return body.endsWith(boundary) ? body.slice(0, -boundary.length) : undefined;
}

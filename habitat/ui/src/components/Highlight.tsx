import type { ReactNode } from "react";

/** Marks every case-insensitive occurrence of `search` in `text`. */
export function Highlight({
  text,
  search,
}: {
  text: string;
  search: string;
}): ReactNode {
  const needle = search.trim().toLowerCase();
  if (!needle) return text;
  const lower = text.toLowerCase();
  const parts: ReactNode[] = [];
  let index = 0;
  let found = lower.indexOf(needle);
  while (found !== -1) {
    if (found > index) parts.push(text.slice(index, found));
    parts.push(
      <mark key={found}>{text.slice(found, found + needle.length)}</mark>,
    );
    index = found + needle.length;
    found = lower.indexOf(needle, index);
  }
  if (index === 0) return text;
  parts.push(text.slice(index));
  return <>{parts}</>;
}

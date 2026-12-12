import { CopyButton, Tooltip } from "@earendil-works/elanor-react";
import { shortId } from "@/lib/format";

/* Hovering an ID highlights every occurrence of the same ID on the page, so
 * the runs of one task stand out in a list.  One style rule does it; no
 * component rerenders on hover. */
let hoverStyle: HTMLStyleElement | null = null;

function highlight(id: string | null) {
  if (!hoverStyle) {
    hoverStyle = document.createElement("style");
    document.head.appendChild(hoverStyle);
  }
  hoverStyle.textContent = id
    ? `.id[data-id="${CSS.escape(id)}"]{background:var(--semantic-color-background-fill-secondary-information);color:var(--semantic-color-text-on-secondary-fill-information)}`
    : "";
}

/** FNV-1a, to give each ID a stable color from the categorical palette. */
function hue(id: string): number {
  let h = 0x811c9dc5;
  for (let i = 0; i < id.length; i++) {
    h ^= id.charCodeAt(i);
    h = Math.imul(h, 0x01000193);
  }
  return ((h >>> 0) % 10) + 1;
}

interface IdTextProps {
  id: string;
  /** Show the whole ID instead of its distinctive tail. */
  full?: boolean;
  copy?: boolean;
  label?: string;
}

export function IdText({
  id,
  full = false,
  copy = false,
  label = "ID",
}: IdTextProps) {
  const text = full ? id : shortId(id);
  const chip = (
    <span
      className="id"
      data-id={id}
      style={
        {
          "--id-color": `var(--semantic-color-background-fill-data-viz-${hue(id)}00)`,
        } as React.CSSProperties
      }
      onMouseEnter={() => highlight(id)}
      onMouseLeave={() => highlight(null)}
    >
      {full ? null : <span className="id-dot" aria-hidden="true" />}
      {text}
    </span>
  );
  return (
    <span className="id-wrap">
      {full ? (
        chip
      ) : (
        <Tooltip.Root>
          <Tooltip.Trigger
            render={<span tabIndex={0} aria-label={`${label} ${id}`} />}
          >
            {chip}
          </Tooltip.Trigger>
          <Tooltip.Portal>
            <Tooltip.Positioner>
              <Tooltip.Popup>
                <span className="mono">{id}</span>
              </Tooltip.Popup>
            </Tooltip.Positioner>
          </Tooltip.Portal>
        </Tooltip.Root>
      )}
      {copy ? (
        <CopyButton value={id} aria-label={`Copy ${label.toLowerCase()}`} />
      ) : null}
    </span>
  );
}

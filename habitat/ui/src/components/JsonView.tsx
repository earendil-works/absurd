import { useMemo, useState, type ReactNode } from "react";
import {
  Button,
  CopyButton,
  SegmentedControl,
} from "@earendil-works/elanor-react";
import {
  KeyboardArrowDownIcon,
  KeyboardArrowRightIcon,
} from "@/components/icons";
import { formatBytes } from "@/lib/format";

/*
 * A JSON viewer that stays fast on large payloads: collapsed nodes render
 * nothing below them, long objects and arrays show their entries a hundred at
 * a time, and long strings are cut until asked for.
 */

const PAGE = 100;
const STRING_PREVIEW = 400;
const RAW_PREVIEW = 200_000;

type Mode = "tree" | "raw";

interface JsonViewProps {
  value: unknown;
  label?: ReactNode;
  /** Levels expanded initially; deeper nodes start collapsed. */
  expandDepth?: number;
  /** Shown when the value is too large to be included and loaded on demand. */
  actions?: ReactNode;
  compact?: boolean;
}

export function JsonView({
  value,
  label,
  expandDepth = 2,
  actions,
  compact = false,
}: JsonViewProps) {
  const [mode, setMode] = useState<Mode>("tree");
  // Changing the generation remounts the tree with a new initial depth.
  const [depth, setDepth] = useState({ depth: expandDepth, generation: 0 });
  const raw = useMemo(() => safeStringify(value), [value]);
  const size = useMemo(() => new Blob([safeStringify(value, 0)]).size, [value]);
  const error = useMemo(() => asErrorLike(value), [value]);

  return (
    <div className={compact ? "json json-compact" : "json"}>
      <div className="json-head">
        {label ? <span className="json-label">{label}</span> : null}
        <span className="json-size">{formatBytes(size)}</span>
        <span className="json-actions">
          {actions}
          {mode === "tree" && isContainer(value) && raw.length > 600 ? (
            <>
              <Button
                hierarchy="tertiary"
                density="compact"
                onClick={() =>
                  setDepth((d) => ({ depth: 64, generation: d.generation + 1 }))
                }
              >
                Expand all
              </Button>
              <Button
                hierarchy="tertiary"
                density="compact"
                onClick={() =>
                  setDepth((d) => ({ depth: 0, generation: d.generation + 1 }))
                }
              >
                Collapse
              </Button>
            </>
          ) : null}
          <SegmentedControl.Root
            density="compact"
            aria-label="Display"
            value={[mode]}
            onValueChange={(next: Mode[]) => next[0] && setMode(next[0])}
          >
            <SegmentedControl.Item value="tree">Tree</SegmentedControl.Item>
            <SegmentedControl.Item value="raw">Raw</SegmentedControl.Item>
          </SegmentedControl.Root>
          <CopyButton value={() => raw} aria-label="Copy JSON" />
        </span>
      </div>
      {error && mode === "tree" ? <ErrorLike error={error} /> : null}
      {mode === "raw" ? (
        <RawJson text={raw} />
      ) : error && !error.rest ? null : (
        <div className="json-tree" role="tree" key={depth.generation}>
          <JsonNode
            value={error ? error.rest : value}
            depth={0}
            expandDepth={depth.depth}
            isLast
          />
        </div>
      )}
    </div>
  );
}

function RawJson({ text }: { text: string }) {
  const [all, setAll] = useState(false);
  const shown = all ? text : text.slice(0, RAW_PREVIEW);
  return (
    <div className="json-raw">
      <pre>{shown}</pre>
      {shown.length < text.length ? (
        <Button
          hierarchy="tertiary"
          density="compact"
          onClick={() => setAll(true)}
        >
          Show all {formatBytes(text.length)}
        </Button>
      ) : null}
    </div>
  );
}

interface NodeProps {
  name?: string | number;
  value: unknown;
  depth: number;
  expandDepth: number;
  isLast: boolean;
}

function JsonNode({ name, value, depth, expandDepth, isLast }: NodeProps) {
  const comma = isLast ? null : <span className="j-punct">,</span>;
  const key =
    name === undefined ? null : typeof name === "number" ? null : (
      <>
        <span className="j-key">{JSON.stringify(name)}</span>
        <span className="j-punct">: </span>
      </>
    );

  if (!isContainer(value)) {
    return (
      <div
        className="j-row"
        role="treeitem"
        style={{ "--depth": depth } as React.CSSProperties}
      >
        <span className="j-toggle-space" />
        {key}
        <Scalar value={value} />
        {comma}
      </div>
    );
  }
  return (
    <Container
      name={key}
      value={value}
      depth={depth}
      expandDepth={expandDepth}
      comma={comma}
    />
  );
}

function Container({
  name,
  value,
  depth,
  expandDepth,
  comma,
}: {
  name: ReactNode;
  value: object;
  depth: number;
  expandDepth: number;
  comma: ReactNode;
}) {
  const isArray = Array.isArray(value);
  const entries = useMemo(
    () =>
      isArray
        ? (value as unknown[]).map((v, i) => [i, v] as const)
        : Object.entries(value),
    [value, isArray],
  );
  const [open, setOpen] = useState(depth < expandDepth && entries.length > 0);
  const [limit, setLimit] = useState(PAGE);
  const [openBrace, closeBrace] = isArray ? ["[", "]"] : ["{", "}"];

  if (entries.length === 0) {
    return (
      <div
        className="j-row"
        style={{ "--depth": depth } as React.CSSProperties}
      >
        <span className="j-toggle-space" />
        {name}
        <span className="j-punct">
          {openBrace}
          {closeBrace}
        </span>
        {comma}
      </div>
    );
  }

  const summary = isArray
    ? `${entries.length} ${entries.length === 1 ? "item" : "items"}`
    : previewKeys(entries.map(([k]) => String(k)));

  return (
    <div role="treeitem" aria-expanded={open}>
      <div
        className="j-row"
        style={{ "--depth": depth } as React.CSSProperties}
      >
        <button
          type="button"
          className="j-toggle"
          aria-label={open ? "Collapse" : "Expand"}
          onClick={() => setOpen(!open)}
        >
          {open ? (
            <KeyboardArrowDownIcon size={16} />
          ) : (
            <KeyboardArrowRightIcon size={16} />
          )}
        </button>
        {name}
        <span className="j-punct">{openBrace}</span>
        {open ? null : (
          <button
            type="button"
            className="j-summary"
            onClick={() => setOpen(true)}
          >
            {summary}
          </button>
        )}
        {open ? null : (
          <>
            <span className="j-punct">{closeBrace}</span>
            {comma}
          </>
        )}
      </div>
      {open ? (
        <>
          <div role="group">
            {entries.slice(0, limit).map(([k, v], i) => (
              <JsonNode
                key={k}
                name={k}
                value={v}
                depth={depth + 1}
                expandDepth={expandDepth}
                isLast={i === entries.length - 1}
              />
            ))}
            {entries.length > limit ? (
              <div
                className="j-row"
                style={{ "--depth": depth + 1 } as React.CSSProperties}
              >
                <span className="j-toggle-space" />
                <button
                  type="button"
                  className="j-more"
                  onClick={() => setLimit(limit + PAGE * 5)}
                >
                  Show {Math.min(entries.length - limit, PAGE * 5)} more of{" "}
                  {entries.length - limit} remaining
                </button>
              </div>
            ) : null}
          </div>
          <div
            className="j-row"
            style={{ "--depth": depth } as React.CSSProperties}
          >
            <span className="j-toggle-space" />
            <span className="j-punct">{closeBrace}</span>
            {comma}
          </div>
        </>
      ) : null}
    </div>
  );
}

function Scalar({ value }: { value: unknown }) {
  const [all, setAll] = useState(false);
  if (value === null) return <span className="j-literal">null</span>;
  if (typeof value === "boolean")
    return <span className="j-literal">{String(value)}</span>;
  if (typeof value === "number")
    return <span className="j-number">{String(value)}</span>;
  if (typeof value === "string") {
    const long = value.length > STRING_PREVIEW;
    const shown = all || !long ? value : value.slice(0, STRING_PREVIEW);
    // Multi-line strings (stack traces, logs) read better unescaped.
    if (value.includes("\n")) {
      return (
        <span className="j-string j-multiline">
          <span className="j-punct">"</span>
          {shown}
          {long && !all ? (
            <MoreButton onClick={() => setAll(true)} length={value.length} />
          ) : null}
          <span className="j-punct">"</span>
        </span>
      );
    }
    return (
      <span className="j-string">
        {JSON.stringify(shown).slice(0, long && !all ? -1 : undefined)}
        {long && !all ? (
          <>
            <MoreButton onClick={() => setAll(true)} length={value.length} />
            <span>"</span>
          </>
        ) : null}
      </span>
    );
  }
  return <span className="j-string">{JSON.stringify(String(value))}</span>;
}

function MoreButton({
  onClick,
  length,
}: {
  onClick: () => void;
  length: number;
}) {
  return (
    <button type="button" className="j-more" onClick={onClick}>
      … {length.toLocaleString()} characters, show all
    </button>
  );
}

function previewKeys(keys: string[]): string {
  const shown = keys.slice(0, 4).join(", ");
  return keys.length > 4 ? `${shown}, … ${keys.length - 4} more` : shown;
}

function isContainer(value: unknown): value is object {
  return typeof value === "object" && value !== null;
}

function safeStringify(value: unknown, indent = 2): string {
  try {
    return JSON.stringify(value, null, indent) ?? "undefined";
  } catch {
    return String(value);
  }
}

interface ErrorLikeValue {
  name?: string;
  message: string;
  stack?: string;
  rest: Record<string, unknown> | undefined;
}

/** Failure reasons recorded by the SDKs: {name, message, stack, …}. */
export function asErrorLike(value: unknown): ErrorLikeValue | null {
  if (!isContainer(value) || Array.isArray(value)) return null;
  const record = value as Record<string, unknown>;
  if (typeof record.message !== "string") return null;
  if (typeof record.stack !== "string" && typeof record.name !== "string")
    return null;
  const { name, message, stack, ...rest } = record;
  return {
    name: typeof name === "string" ? name : undefined,
    message,
    stack: typeof stack === "string" ? stack : undefined,
    rest: Object.keys(rest).length ? rest : undefined,
  };
}

function ErrorLike({ error }: { error: ErrorLikeValue }) {
  return (
    <div className="json-error">
      <p className="json-error-message">
        {error.name ? <strong>{error.name}: </strong> : null}
        {error.message}
      </p>
      {error.stack ? (
        <pre className="json-error-stack">{trimStack(error.stack, error)}</pre>
      ) : null}
    </div>
  );
}

/** Stacks usually repeat "Name: message" on their first line. */
function trimStack(stack: string, error: ErrorLikeValue): string {
  const firstLine = stack.split("\n", 1)[0];
  if (firstLine.includes(error.message)) {
    return stack.slice(firstLine.length + 1);
  }
  return stack;
}

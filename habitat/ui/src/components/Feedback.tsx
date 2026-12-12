import type { ReactNode } from "react";
import { EmptyState, Notice } from "@earendil-works/elanor-react";
import { APIError, errorMessage } from "@/lib/api";

export function ErrorNotice({
  error,
  title,
  onRetry,
}: {
  error: unknown;
  title?: string;
  onRetry?: () => void;
}) {
  const message = errorMessage(error);
  const timeout = error instanceof APIError && error.status === 504;
  return (
    <Notice.Root semantic={timeout ? "warning" : "negative"}>
      <Notice.Icon />
      <Notice.Title>
        {title ? `${title}: ` : ""}
        {message}
      </Notice.Title>
      {onRetry ? (
        <Notice.Actions>
          <Notice.Action onClick={onRetry}>Try again</Notice.Action>
        </Notice.Actions>
      ) : null}
    </Notice.Root>
  );
}

export function Empty({
  title,
  children,
  actions,
  level = 2,
}: {
  title: string;
  children?: ReactNode;
  actions?: ReactNode;
  level?: 2 | 3;
}) {
  return (
    <EmptyState.Root className="empty">
      <EmptyState.Body>
        <EmptyState.Copy>
          <EmptyState.Title level={level}>{title}</EmptyState.Title>
          {children ? (
            <EmptyState.Description>{children}</EmptyState.Description>
          ) : null}
        </EmptyState.Copy>
        {actions ? <EmptyState.Actions>{actions}</EmptyState.Actions> : null}
      </EmptyState.Body>
    </EmptyState.Root>
  );
}

/** Dims content while newer data loads in its place. */
export function Stale({
  stale,
  children,
}: {
  stale: boolean;
  children: ReactNode;
}) {
  return (
    <div
      className="stale-wrap"
      data-stale={stale || undefined}
      aria-busy={stale || undefined}
    >
      {children}
    </div>
  );
}

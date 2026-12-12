import type { MouseEvent, ReactNode } from "react";
import { useHref, useNavigate } from "react-router";
import { ButtonLink, Link } from "@earendil-works/elanor-react";

/**
 * Props that make a plain anchor navigate inside the app: a real href (so
 * middle-click and "open in new tab" work) and a click handler that routes
 * on the client for plain clicks.
 */
export function useLinkProps(to: string, onNavigate?: () => void) {
  const href = useHref(to);
  const navigate = useNavigate();
  return {
    href,
    onClick(event: MouseEvent<HTMLAnchorElement>) {
      if (
        event.defaultPrevented ||
        event.button !== 0 ||
        event.metaKey ||
        event.ctrlKey ||
        event.shiftKey ||
        event.altKey ||
        event.currentTarget.target === "_blank"
      ) {
        return;
      }
      event.preventDefault();
      onNavigate?.();
      navigate(to);
    },
  };
}

interface RouterLinkProps {
  to: string;
  children: ReactNode;
  className?: string;
  variant?: "default" | "inherit";
  title?: string;
  "aria-label"?: string;
}

export function RouterLink({ to, children, ...props }: RouterLinkProps) {
  const linkProps = useLinkProps(to);
  return (
    <Link {...props} {...linkProps}>
      {children}
    </Link>
  );
}

interface RouterButtonLinkProps {
  to: string;
  children: ReactNode;
  hierarchy?: "primary" | "secondary" | "tertiary";
  density?: "compact" | "default";
  iconStart?: ReactNode;
  iconEnd?: ReactNode;
  className?: string;
}

export function RouterButtonLink({
  to,
  children,
  ...props
}: RouterButtonLinkProps) {
  const linkProps = useLinkProps(to);
  return (
    <ButtonLink {...props} {...linkProps}>
      {children}
    </ButtonLink>
  );
}

/** Builds an app path with a query string, skipping empty values. */
export function pathWithQuery(
  path: string,
  params: Record<string, string | number | undefined | null>,
) {
  const search = new URLSearchParams();
  for (const [key, value] of Object.entries(params)) {
    if (value !== undefined && value !== null && value !== "")
      search.set(key, String(value));
  }
  const query = search.toString();
  return query ? `${path}?${query}` : path;
}

import { Pagination } from "@earendil-works/elanor-react";
import { useLocation } from "react-router";
import { useLinkProps } from "@/components/RouterLink";

function PagerLink({
  to,
  disabled,
  children,
}: {
  to: string;
  disabled: boolean;
  children: string;
}) {
  const props = useLinkProps(to);
  return disabled ? (
    <Pagination.Link disabled>{children}</Pagination.Link>
  ) : (
    <Pagination.Link {...props}>{children}</Pagination.Link>
  );
}

/** Newer / older links for keyset-paginated lists.  The cursor lives in the
 * URL, so every page can be bookmarked and the back button works. */
export function CursorPager({
  newerCursor,
  olderCursor,
  hasNewer,
  hasOlder,
  summary,
  label,
}: {
  newerCursor?: string;
  olderCursor?: string;
  hasNewer: boolean;
  hasOlder: boolean;
  summary: string;
  label: string;
}) {
  const location = useLocation();
  const withCursor = (cursor: string | undefined, direction?: "newer") => {
    const params = new URLSearchParams(location.search);
    params.delete("cursor");
    params.delete("direction");
    if (cursor) params.set("cursor", cursor);
    if (direction) params.set("direction", direction);
    const query = params.toString();
    return query ? `${location.pathname}?${query}` : location.pathname;
  };
  const first = withCursor(undefined);
  return (
    <Pagination.Root summary={summary} aria-label={label} className="pager">
      <PagerLink to={first} disabled={!hasNewer}>
        Newest
      </PagerLink>
      <Pagination.Separator />
      <PagerLink
        to={withCursor(newerCursor, "newer")}
        disabled={!hasNewer || !newerCursor}
      >
        Newer
      </PagerLink>
      <Pagination.Separator />
      <PagerLink
        to={withCursor(olderCursor)}
        disabled={!hasOlder || !olderCursor}
      >
        Older
      </PagerLink>
    </Pagination.Root>
  );
}

import {
  lazy,
  Suspense,
  useEffect,
  useRef,
  useState,
  type ReactNode,
} from "react";
import {
  Navigate,
  Route,
  Routes,
  useLocation,
  useNavigate,
} from "react-router";
import { useQuery } from "@tanstack/react-query";
import {
  Drawer,
  Dropdown,
  IconButton,
  type DrawerRootActions,
  Layout,
  Search,
  SideNavigation,
  Sidebar,
  SkeletonText,
  Tooltip,
} from "@earendil-works/elanor-react";

import {
  CloseIcon,
  MenuIcon,
  DarkModeIcon,
  DashboardIcon,
  EventListIcon,
  LightModeAutoIcon,
  LightModeIcon,
  ListAltIcon,
} from "@/components/icons";
import { useLinkProps } from "@/components/RouterLink";
import { api, errorMessage, looksLikeUUID, type QueueStats } from "@/lib/api";
import {
  REFRESH_OPTIONS,
  useColorScheme,
  useRefreshInterval,
  useRefreshSetting,
  type RefreshOption,
} from "@/lib/hooks";
import { queueHealth } from "@/lib/health";
import markOnLight from "@/assets/earendil-logo-on-light.svg";
import markOnDark from "@/assets/earendil-logo-on-dark.svg";

const Overview = lazy(() => import("@/views/Overview"));
const QueueDetail = lazy(() => import("@/views/QueueDetail"));
const Tasks = lazy(() => import("@/views/Tasks"));
const TaskDetail = lazy(() => import("@/views/TaskDetail"));
const Events = lazy(() => import("@/views/Events"));
const NotFound = lazy(() => import("@/views/NotFound"));

export default function App() {
  useGlobalShortcuts();
  const location = useLocation();
  const drawer = useRef<DrawerRootActions>(null);
  const closeDrawer = () => drawer.current?.close();

  // The drawer is the narrow-screen navigation: close it when the window
  // grows past the breakpoint, rather than hiding it with CSS.
  useEffect(() => {
    const breakpoint =
      getComputedStyle(document.documentElement)
        .getPropertyValue("--semantic-dimension-breakpoint-medium")
        .trim() || "64rem";
    const desktop = window.matchMedia(`(min-width: ${breakpoint})`);
    const onChange = () => desktop.matches && drawer.current?.close();
    desktop.addEventListener("change", onChange);
    return () => desktop.removeEventListener("change", onChange);
  }, []);

  // Move focus to the page on navigation, so keyboard and screen reader
  // users start at the new content.
  useEffect(() => {
    document
      .querySelector<HTMLElement>("main h1")
      ?.focus({ preventScroll: true });
    window.scrollTo({ top: 0 });
  }, [location.pathname]);

  return (
    <Drawer.Root actionsRef={drawer} swipeDirection="left">
      <Layout.Root>
        <Layout.Body>
          <AppSidebar />
          <Layout.Main className="app-main" tabIndex={-1}>
            <Toolbar />
            <div className="app-content">
              <Suspense fallback={<PageFallback />}>
                <Routes>
                  <Route path="/" element={<Overview />} />
                  <Route path="/queues" element={<Navigate to="/" replace />} />
                  <Route path="/queues/:queue" element={<QueueDetail />} />
                  <Route path="/tasks" element={<Tasks />} />
                  <Route path="/tasks/:taskId" element={<TaskDetail />} />
                  <Route path="/events" element={<Events />} />
                  <Route path="*" element={<NotFound />} />
                </Routes>
              </Suspense>
            </div>
          </Layout.Main>
        </Layout.Body>
      </Layout.Root>
      <Drawer.Portal>
        <Drawer.Backdrop />
        <Drawer.Viewport>
          <Drawer.Popup>
            <Drawer.Content>
              <div className="drawer-nav">
                <div className="drawer-head">
                  <Drawer.Title>Habitat</Drawer.Title>
                  <Drawer.Close
                    render={<IconButton aria-label="Close navigation" />}
                  >
                    <CloseIcon />
                  </Drawer.Close>
                </div>
                <Destinations onNavigate={closeDrawer} />
              </div>
            </Drawer.Content>
          </Drawer.Popup>
        </Drawer.Viewport>
      </Drawer.Portal>
    </Drawer.Root>
  );
}

function PageFallback() {
  return (
    <div className="page" aria-busy="true">
      <SkeletonText lines={3} />
    </div>
  );
}

/** "/" focuses the page's search field, or the jump box if there is none. */
function useGlobalShortcuts() {
  useEffect(() => {
    const onKey = (event: KeyboardEvent) => {
      if (event.key !== "/" || event.metaKey || event.ctrlKey || event.altKey)
        return;
      const target = event.target as HTMLElement | null;
      if (
        target &&
        (target.isContentEditable ||
          /^(INPUT|TEXTAREA|SELECT)$/.test(target.tagName))
      ) {
        return;
      }
      const input =
        document.querySelector<HTMLInputElement>("input[data-page-search]") ??
        document.querySelector<HTMLInputElement>("#jump-to");
      if (input) {
        event.preventDefault();
        input.focus();
        input.select();
      }
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, []);
}

function NavLink({
  to,
  icon,
  children,
  end,
  compactContent,
  iconEnd,
  title,
  onNavigate,
}: {
  onNavigate?: () => void;
  to: string;
  icon?: ReactNode;
  children: ReactNode;
  end?: boolean;
  compactContent?: ReactNode;
  iconEnd?: ReactNode;
  title?: string;
}) {
  const location = useLocation();
  const linkProps = useLinkProps(to, onNavigate);
  const active = end
    ? location.pathname === to
    : location.pathname === to || location.pathname.startsWith(`${to}/`);
  return (
    <SideNavigation.Item>
      <SideNavigation.Link
        {...linkProps}
        active={active}
        iconStart={icon}
        iconEnd={iconEnd}
        compactContent={compactContent}
        title={title}
      >
        {children}
      </SideNavigation.Link>
    </SideNavigation.Item>
  );
}

const SIDEBAR_QUEUE_LIMIT = 30;

/** The app's destinations, shared by the sidebar and the narrow-screen drawer. */
function Destinations({
  collapsed = false,
  onNavigate,
}: {
  collapsed?: boolean;
  onNavigate?: () => void;
}) {
  const refreshInterval = useRefreshInterval();
  const queues = useQuery({
    queryKey: ["queues"],
    queryFn: ({ signal }) => api.queues(signal),
    refetchInterval: refreshInterval,
  });
  const items = queues.data?.queues ?? [];
  return (
    <SideNavigation.Root
      aria-label="Main"
      variant={collapsed ? "compact" : "default"}
    >
      <SideNavigation.List>
        <NavLink onNavigate={onNavigate} to="/" end icon={<DashboardIcon />}>
          Overview
        </NavLink>
        <NavLink onNavigate={onNavigate} to="/tasks" icon={<ListAltIcon />}>
          Tasks
        </NavLink>
        <NavLink onNavigate={onNavigate} to="/events" icon={<EventListIcon />}>
          Events
        </NavLink>
      </SideNavigation.List>
      <SideNavigation.Group>
        <SideNavigation.GroupLabel>Queues</SideNavigation.GroupLabel>
        <SideNavigation.List>
          {queues.isPending ? (
            <li className="sidebar-note">
              <SkeletonText lines={3} />
            </li>
          ) : queues.isError ? (
            <li className="sidebar-note" title={errorMessage(queues.error)}>
              Unavailable
            </li>
          ) : items.length === 0 ? (
            <li className="sidebar-note">No queues yet</li>
          ) : (
            items
              .slice(0, SIDEBAR_QUEUE_LIMIT)
              .map((queue) => (
                <QueueNavLink
                  key={queue.queueName}
                  queue={queue}
                  onNavigate={onNavigate}
                />
              ))
          )}
          {items.length > SIDEBAR_QUEUE_LIMIT ? (
            <NavLink onNavigate={onNavigate} to="/" compactContent="…">
              All {items.length} queues
            </NavLink>
          ) : null}
        </SideNavigation.List>
      </SideNavigation.Group>
    </SideNavigation.Root>
  );
}

function AppSidebar() {
  const [collapsed, setCollapsed] = useState(
    () => localStorage.getItem("habitat.sidebar") === "collapsed",
  );
  const identity = useLinkProps("/");

  return (
    <Sidebar.Root
      collapsed={collapsed}
      onCollapsedChange={(next) => {
        setCollapsed(next);
        localStorage.setItem(
          "habitat.sidebar",
          next ? "collapsed" : "expanded",
        );
      }}
      className="app-sidebar desktop-only"
      render={<Layout.Aside aria-label="Habitat" />}
    >
      {({ collapsed }) => (
        <>
          <Sidebar.Header>
            <div
              className={collapsed ? "identity identity-collapsed" : "identity"}
            >
              <a
                className="identity-link"
                {...identity}
                aria-label="Habitat overview"
              >
                <span className="mark" aria-hidden="true">
                  <img className="on-light" src={markOnLight} alt="" />
                  <img className="on-dark" src={markOnDark} alt="" />
                </span>
                {collapsed ? null : (
                  <span className="identity-name">
                    <b>Habitat</b>
                    <span>Absurd</span>
                  </span>
                )}
              </a>
              <Sidebar.Trigger />
            </div>
          </Sidebar.Header>
          <Sidebar.Content>
            <Destinations collapsed={collapsed} />
          </Sidebar.Content>
        </>
      )}
    </Sidebar.Root>
  );
}

function QueueNavLink({
  queue,
  onNavigate,
}: {
  queue: QueueStats;
  onNavigate?: () => void;
}) {
  const health = queueHealth(queue);
  return (
    <NavLink
      onNavigate={onNavigate}
      to={`/queues/${encodeURIComponent(queue.queueName)}`}
      compactContent={queue.queueName.slice(0, 2).toUpperCase()}
      iconEnd={
        health.level === "ok" ? undefined : (
          <span className={`health-dot health-${health.level}`} />
        )
      }
      title={
        health.level === "ok"
          ? queue.queueName
          : `${queue.queueName}: ${health.summary}`
      }
    >
      {queue.queueName}
    </NavLink>
  );
}

function Toolbar() {
  return (
    <div className="app-toolbar">
      <Drawer.Trigger
        className="mobile-only"
        render={<IconButton aria-label="Open navigation" />}
      >
        <MenuIcon />
      </Drawer.Trigger>
      <JumpTo />
      <div className="toolbar-actions">
        <RefreshControl />
        <ThemeToggle />
      </div>
    </div>
  );
}

/** Paste a task or run ID to open it, or type anything to search tasks. */
function JumpTo() {
  const navigate = useNavigate();
  const [value, setValue] = useState("");
  const [status, setStatus] = useState<string | null>(null);
  const [pending, setPending] = useState(false);

  const submit = async () => {
    const query = value.trim();
    if (!query) return;
    if (!looksLikeUUID(query)) {
      navigate(`/tasks?q=${encodeURIComponent(query)}`);
      setValue("");
      return;
    }
    setPending(true);
    setStatus(null);
    try {
      const { matches } = await api.lookup(query);
      const match = matches[0];
      if (!match) {
        setStatus("No task or run has this ID.");
        return;
      }
      const params = new URLSearchParams({ queue: match.queueName });
      if (match.runId) params.set("run", match.runId);
      navigate(`/tasks/${match.taskId}?${params}`);
      setValue("");
    } catch (error) {
      setStatus(errorMessage(error));
    } finally {
      setPending(false);
    }
  };

  return (
    <form
      className="jump-to"
      role="search"
      onSubmit={(event) => {
        event.preventDefault();
        void submit();
      }}
    >
      <Search
        id="jump-to"
        rootClassName="jump-to-root"
        density="compact"
        aria-label="Go to a task or run ID, or search tasks"
        placeholder="Go to task or run ID, or search tasks…"
        value={value}
        aria-busy={pending}
        onValueChange={(next: string) => {
          setValue(next);
          setStatus(null);
        }}
        endAdornment={
          <kbd className="kbd-hint" aria-hidden="true">
            /
          </kbd>
        }
      />
      {status ? (
        <span className="jump-status" role="status">
          {status}
        </span>
      ) : null}
    </form>
  );
}

const REFRESH_LABELS: Record<RefreshOption, string> = {
  off: "Paused",
  "5s": "Every 5s",
  "15s": "Every 15s",
  "60s": "Every minute",
};

function RefreshControl() {
  const [value, setValue] = useRefreshSetting();
  const items = REFRESH_OPTIONS.map((option) => ({
    value: option,
    label: REFRESH_LABELS[option],
  }));
  return (
    <Dropdown.Root
      items={items}
      value={value}
      onValueChange={(next: RefreshOption | null) => next && setValue(next)}
    >
      <Dropdown.Trigger
        variant="ghost"
        density="compact"
        className="refresh-trigger"
      >
        <span
          className={value === "off" ? "live-dot live-dot-off" : "live-dot"}
          aria-hidden="true"
        />
        <Dropdown.Prefix>Refresh</Dropdown.Prefix>
        <Dropdown.Value />
        <Dropdown.Icon />
      </Dropdown.Trigger>
      <Dropdown.Portal>
        <Dropdown.Positioner align="end">
          <Dropdown.Popup>
            <Dropdown.List>
              {items.map((item) => (
                <Dropdown.Item key={item.value} value={item.value}>
                  <Dropdown.ItemText>{item.label}</Dropdown.ItemText>
                  <Dropdown.ItemIndicator />
                </Dropdown.Item>
              ))}
            </Dropdown.List>
          </Dropdown.Popup>
        </Dropdown.Positioner>
      </Dropdown.Portal>
    </Dropdown.Root>
  );
}

function ThemeToggle() {
  const [scheme, setScheme] = useColorScheme();
  const next =
    scheme === "system" ? "light" : scheme === "light" ? "dark" : "system";
  const label = `Color scheme: ${scheme}. Switch to ${next}.`;
  const icon =
    scheme === "system" ? (
      <LightModeAutoIcon />
    ) : scheme === "light" ? (
      <LightModeIcon />
    ) : (
      <DarkModeIcon />
    );
  return (
    <Tooltip.Root>
      <Tooltip.Trigger
        render={
          <IconButton aria-label={label} onClick={() => setScheme(next)} />
        }
      >
        {icon}
      </Tooltip.Trigger>
      <Tooltip.Portal>
        <Tooltip.Positioner>
          <Tooltip.Popup>{label}</Tooltip.Popup>
        </Tooltip.Positioner>
      </Tooltip.Portal>
    </Tooltip.Root>
  );
}

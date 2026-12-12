import {
  useCallback,
  useEffect,
  useMemo,
  useState,
  useSyncExternalStore,
} from "react";
import { useSearchParams } from "react-router";

/* ------------------------------------------------------------------ */
/* One shared clock for every relative timestamp on the page, instead   */
/* of a timer per cell.                                                 */
/* ------------------------------------------------------------------ */

let now = Date.now();
const clockListeners = new Set<() => void>();
let clockTimer: number | undefined;

function subscribeClock(listener: () => void) {
  clockListeners.add(listener);
  if (clockTimer === undefined) {
    clockTimer = window.setInterval(() => {
      now = Date.now();
      clockListeners.forEach((l) => l());
    }, 5_000);
  }
  return () => {
    clockListeners.delete(listener);
    if (clockListeners.size === 0 && clockTimer !== undefined) {
      window.clearInterval(clockTimer);
      clockTimer = undefined;
    }
  };
}

export function useNow(): number {
  return useSyncExternalStore(subscribeClock, () => now);
}

/* ------------------------------------------------------------------ */
/* Small persisted settings.                                            */
/* ------------------------------------------------------------------ */

function createSetting<T extends string>(
  key: string,
  fallback: T,
  valid: readonly T[],
) {
  const listeners = new Set<() => void>();
  let value: T = fallback;
  try {
    const stored = localStorage.getItem(key) as T | null;
    if (stored && valid.includes(stored)) value = stored;
  } catch {
    // storage unavailable
  }
  const subscribe = (l: () => void) => {
    listeners.add(l);
    return () => listeners.delete(l);
  };
  const set = (next: T) => {
    value = next;
    try {
      localStorage.setItem(key, next);
    } catch {
      // storage unavailable
    }
    listeners.forEach((l) => l());
  };
  return {
    use(): [T, (next: T) => void] {
      return [useSyncExternalStore(subscribe, () => value), set];
    },
    get: () => value,
  };
}

export const REFRESH_OPTIONS = ["off", "5s", "15s", "60s"] as const;
export type RefreshOption = (typeof REFRESH_OPTIONS)[number];
const refreshSetting = createSetting<RefreshOption>(
  "habitat.refresh",
  "15s",
  REFRESH_OPTIONS,
);

export const useRefreshSetting = refreshSetting.use;

/** The refetch interval for live data, or false while paused. */
export function useRefreshInterval(): number | false {
  const [value] = refreshSetting.use();
  return value === "off" ? false : Number.parseInt(value, 10) * 1000;
}

export const COLOR_SCHEMES = ["system", "light", "dark"] as const;
export type ColorScheme = (typeof COLOR_SCHEMES)[number];
const schemeSetting = createSetting<ColorScheme>(
  "habitat.color-scheme",
  "system",
  COLOR_SCHEMES,
);

export function applyColorScheme(scheme: ColorScheme = schemeSetting.get()) {
  const root = document.documentElement;
  if (scheme === "system") {
    delete root.dataset.colorScheme;
  } else {
    root.dataset.colorScheme = scheme;
  }
}

export function useColorScheme(): [ColorScheme, (next: ColorScheme) => void] {
  const [scheme, set] = schemeSetting.use();
  const setAndApply = useCallback(
    (next: ColorScheme) => {
      set(next);
      applyColorScheme(next);
    },
    [set],
  );
  return [scheme, setAndApply];
}

/* ------------------------------------------------------------------ */
/* URL state: filters live in the query string so that views can be     */
/* bookmarked, shared, and navigated with the back button.              */
/* ------------------------------------------------------------------ */

export function useUrlState<K extends string>(keys: readonly K[]) {
  const [params, setParams] = useSearchParams();
  const values = useMemo(() => {
    const out = {} as Record<K, string | undefined>;
    for (const key of keys) {
      const v = params.get(key);
      out[key] = v === null || v === "" ? undefined : v;
    }
    return out;
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [params, keys.join(",")]);

  const update = useCallback(
    (
      changes: Partial<
        Record<K | "cursor" | "direction", string | undefined | null>
      >,
      options?: { replace?: boolean; keepPage?: boolean },
    ) => {
      setParams(
        (prev) => {
          const next = new URLSearchParams(prev);
          for (const [key, value] of Object.entries(changes)) {
            if (value === undefined || value === null || value === "") {
              next.delete(key);
            } else {
              next.set(key, String(value));
            }
          }
          if (!options?.keepPage) {
            next.delete("cursor");
            next.delete("direction");
          }
          return next;
        },
        { replace: options?.replace },
      );
    },
    [setParams],
  );

  return [values, update] as const;
}

/** A value that follows its input after it stops changing for `delay` ms. */
export function useDebounced<T>(value: T, delay: number): T {
  const [debounced, setDebounced] = useState(value);
  useEffect(() => {
    const timer = window.setTimeout(() => setDebounced(value), delay);
    return () => window.clearTimeout(timer);
  }, [value, delay]);
  return debounced;
}

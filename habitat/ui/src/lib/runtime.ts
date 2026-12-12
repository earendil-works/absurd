export interface RuntimeConfig {
  basePath: string;
  apiBasePath: string;
  staticBasePath: string;
}

declare global {
  interface Window {
    __HABITAT_RUNTIME_CONFIG__?: Partial<RuntimeConfig>;
  }
}

function normalizePrefix(value: string | undefined | null): string {
  const trimmed = (value ?? "").trim();
  if (trimmed === "" || trimmed === "/") {
    return "";
  }
  const path = trimmed.startsWith("/") ? trimmed : `/${trimmed}`;
  return path.replace(/\/+$/, "");
}

let cached: RuntimeConfig | null = null;

/** The URL prefixes the server injected into index.html. */
export function getRuntimeConfig(): RuntimeConfig {
  if (cached) return cached;
  const raw = window.__HABITAT_RUNTIME_CONFIG__;
  const basePath = normalizePrefix(raw?.basePath);
  cached = {
    basePath,
    apiBasePath: normalizePrefix(raw?.apiBasePath) || `${basePath}/api`,
    staticBasePath:
      normalizePrefix(raw?.staticBasePath) || `${basePath}/_static`,
  };
  return cached;
}

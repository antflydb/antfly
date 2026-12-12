export interface AntfarmRuntimeConfig {
  basePath?: string;
  apiUrl?: string;
  inferenceApiUrl?: string;
  authMode?: "local" | "external";
  sourceDiagnostics?: boolean;
  /** The name of this instance in Antfly Cloud, when the console was opened from it. */
  instanceName?: string;
  /** The address of this instance's page in Antfly Cloud. */
  cloudInstanceUrl?: string;
}

declare global {
  interface Window {
    __ANTFARM_CONFIG__?: AntfarmRuntimeConfig;
  }
}

export function getAntfarmRuntimeConfig(): AntfarmRuntimeConfig {
  if (typeof window === "undefined") {
    return {};
  }
  return window.__ANTFARM_CONFIG__ ?? {};
}

export function getAntfarmBasePath(): string {
  const configured = getAntfarmRuntimeConfig().basePath?.trim();
  if (!configured || configured === "/") {
    return "";
  }
  return configured.replace(/\/$/, "");
}

export function isExternalAuthMode(): boolean {
  return getAntfarmRuntimeConfig().authMode === "external";
}

/**
 * The instance this console was opened for from Antfly Cloud: its name and the
 * address of its page there. Null unless the configuration carries both, and
 * the address is a web address.
 */
export function getCloudInstance(): { name: string; url: string } | null {
  const { instanceName, cloudInstanceUrl } = getAntfarmRuntimeConfig();
  const name = instanceName?.trim();
  const url = cloudInstanceUrl?.trim();
  if (!name || !url || !/^https?:\/\//i.test(url)) return null;
  return { name, url };
}

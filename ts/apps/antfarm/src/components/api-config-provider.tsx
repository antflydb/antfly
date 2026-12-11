import { AntflyClient } from "@antfly/sdk";
import type { ReactNode } from "react";
import { useCallback, useMemo, useState } from "react";
import { ApiConfigContext } from "@/contexts/api-config-context";
import { sessionFetchFor } from "@/lib/api-request";
import { getAntfarmRuntimeConfig } from "@/runtime-config";

const getDefaultApiUrl = () => {
  const configured = getAntfarmRuntimeConfig().apiUrl;
  if (configured) return configured;
  return "/db/v1";
};

const getDefaultInferenceApiUrl = () => {
  const configured = getAntfarmRuntimeConfig().inferenceApiUrl;
  if (configured) return configured;
  // Antfly inference is served same-origin at /ai/v1 in bundled and local dev builds.
  return "";
};

const STORAGE_KEY = "antfarm-api-url";
const INFERENCE_STORAGE_KEY = "antfarm-inference-api-url";
const INFERENCE_CONNECTION_STORAGE_KEY = "antfarm-inference-connection";

export function ApiConfigProvider({ children }: { children: ReactNode }) {
  const runtimeConfig = getAntfarmRuntimeConfig();
  const hasRuntimeApiUrl = Boolean(runtimeConfig.apiUrl);
  const hasRuntimeInferenceApiUrl = Boolean(runtimeConfig.inferenceApiUrl);

  // Try to load from localStorage, fallback to default
  const [apiUrl, setApiUrlState] = useState<string>(() => {
    if (hasRuntimeApiUrl) return getDefaultApiUrl();
    const stored = localStorage.getItem(STORAGE_KEY);
    return stored || getDefaultApiUrl();
  });

  const [inferenceApiUrl, setInferenceApiUrlState] = useState<string>(() => {
    if (hasRuntimeInferenceApiUrl) return getDefaultInferenceApiUrl();
    const stored = localStorage.getItem(INFERENCE_STORAGE_KEY);
    return stored || getDefaultInferenceApiUrl();
  });
  const [inferenceConnectionId, setInferenceConnectionIdState] = useState(
    () => localStorage.getItem(INFERENCE_CONNECTION_STORAGE_KEY) || "local-inference"
  );

  // The shared client is made again when the address or the signed-in person changes.
  const [auth, setClientAuth] = useState<{ username: string; password: string } | null>(null);
  const username = auth?.username;
  const password = auth?.password;
  const client = useMemo(
    () =>
      new AntflyClient({
        baseUrl: apiUrl,
        fetch: sessionFetchFor(apiUrl),
        ...(username && password ? { auth: { username, password } } : {}),
      }),
    [apiUrl, username, password]
  );

  const setApiUrl = (url: string) => {
    if (hasRuntimeApiUrl) return;
    const trimmedUrl = url.trim();
    setApiUrlState(trimmedUrl);
    localStorage.setItem(STORAGE_KEY, trimmedUrl);
  };

  const resetToDefault = () => {
    const defaultUrl = getDefaultApiUrl();
    setApiUrlState(defaultUrl);
    localStorage.removeItem(STORAGE_KEY);
  };

  const setInferenceApiUrl = (url: string) => {
    if (hasRuntimeInferenceApiUrl) return;
    const trimmedUrl = url.trim();
    setInferenceApiUrlState(trimmedUrl);
    localStorage.setItem(INFERENCE_STORAGE_KEY, trimmedUrl);
  };

  const resetInferenceApiUrl = () => {
    const defaultUrl = getDefaultInferenceApiUrl();
    setInferenceApiUrlState(defaultUrl);
    localStorage.removeItem(INFERENCE_STORAGE_KEY);
  };

  const setInferenceConnectionId = useCallback((id: string) => {
    setInferenceConnectionIdState(id);
    localStorage.setItem(INFERENCE_CONNECTION_STORAGE_KEY, id);
  }, []);

  const inferenceUrl = useCallback(
    (operation: string) =>
      inferenceConnectionId === "named-inference"
        ? `${apiUrl.replace(/\/db\/v1\/?$/, "")}/ai/v1/${operation}`
        : inferenceConnectionId === "local-inference"
          ? `${inferenceApiUrl}/ai/v1/${operation}`
          : `${apiUrl}/connections/${encodeURIComponent(inferenceConnectionId)}/inference/${operation}`,
    [apiUrl, inferenceApiUrl, inferenceConnectionId]
  );

  return (
    <ApiConfigContext.Provider
      value={{
        apiUrl,
        setApiUrl,
        client,
        setClientAuth,
        resetToDefault,
        inferenceApiUrl,
        setInferenceApiUrl,
        resetInferenceApiUrl,
        inferenceConnectionId,
        setInferenceConnectionId,
        inferenceUrl,
      }}
    >
      {children}
    </ApiConfigContext.Provider>
  );
}

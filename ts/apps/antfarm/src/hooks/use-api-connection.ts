import { useMemo } from "react";
import { useApiConfig } from "@/hooks/use-api-config";
import { useAuth } from "@/hooks/use-auth";
import { type ApiConnection, apiRoot } from "@/lib/api-request";

/**
 * Where a data module sends its requests and who they are from: the data API
 * address in use, and the signed-in person's credentials when sign-in is on.
 * Query keys start with `apiUrl`, so data from one server is never shown for
 * another.
 */
export function useApiConnection(): ApiConnection {
  const { apiUrl } = useApiConfig();
  const { credentials } = useAuth();
  const username = credentials?.username;
  const password = credentials?.password;
  return useMemo(
    () => ({
      apiUrl,
      authorization: username && password ? `Basic ${btoa(`${username}:${password}`)}` : undefined,
    }),
    [apiUrl, username, password]
  );
}

/**
 * Where a model is run: the inference address in use, as a connection a data
 * module gives to `apiRequest`. A path follows it: `/rerank`. The signed-in
 * person's credentials go with a request to the server the data API is on,
 * and never to another server.
 */
export function useInferenceConnection(): ApiConnection {
  const { apiUrl, inferenceUrl } = useApiConfig();
  const { authorization } = useApiConnection();
  const address = inferenceUrl("").replace(/\/+$/, "");
  return useMemo(() => {
    const root = apiRoot(apiUrl);
    const sameServer = root === "" ? address.startsWith("/") : address.startsWith(`${root}/`);
    return { apiUrl: address, authorization: sameServer ? authorization : undefined };
  }, [apiUrl, address, authorization]);
}

/**
 * The inference server of this instance: the address its models are listed
 * at and its instances are loaded at, whichever connection runs the tools.
 */
export function useLocalInferenceConnection(): ApiConnection {
  const { apiUrl, inferenceApiUrl } = useApiConfig();
  const { authorization } = useApiConnection();
  return useMemo(() => {
    const address = `${inferenceApiUrl.replace(/\/+$/, "")}/ai/v1`;
    const root = apiRoot(apiUrl);
    const sameServer = root === "" ? address.startsWith("/") : address.startsWith(`${root}/`);
    return { apiUrl: address, authorization: sameServer ? authorization : undefined };
  }, [apiUrl, inferenceApiUrl, authorization]);
}

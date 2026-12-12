import { useMemo } from "react";
import { useApiConfig } from "@/hooks/use-api-config";
import { useAuth } from "@/hooks/use-auth";
import { type ApiConnection, credentialsMayGoTo } from "@/lib/api-request";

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
 * A connection to an inference address. The credentials go with it only when
 * `credentialsMayGoTo` allows the address, and `apiRequest` asks again for
 * each request it sends.
 */
export function inferenceConnection(
  address: string,
  dataApiUrl: string,
  authorization: string | undefined
): ApiConnection {
  return {
    apiUrl: address,
    authorization:
      authorization && credentialsMayGoTo(`${address}/`, dataApiUrl) ? authorization : undefined,
    credentialScope: dataApiUrl,
  };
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
  return useMemo(
    () => inferenceConnection(address, apiUrl, authorization),
    [apiUrl, address, authorization]
  );
}

/**
 * The inference server of this instance: the address its models are listed
 * at and its instances are loaded at, whichever connection runs the model playground.
 */
export function useLocalInferenceConnection(): ApiConnection {
  const { apiUrl, inferenceApiUrl } = useApiConfig();
  const { authorization } = useApiConnection();
  return useMemo(
    () =>
      inferenceConnection(`${inferenceApiUrl.replace(/\/+$/, "")}/ai/v1`, apiUrl, authorization),
    [apiUrl, inferenceApiUrl, authorization]
  );
}

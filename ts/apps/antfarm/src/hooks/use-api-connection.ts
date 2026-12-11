import { useMemo } from "react";
import { useApiConfig } from "@/hooks/use-api-config";
import { useAuth } from "@/hooks/use-auth";
import type { ApiConnection } from "@/lib/api-request";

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

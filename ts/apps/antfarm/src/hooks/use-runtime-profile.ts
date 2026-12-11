/**
 * The runtime profile this browser keeps for one connection, behind query
 * hooks. A change is written to the browser's storage and read again.
 */

import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useApiConfig } from "@/hooks/use-api-config";
import {
  loadRuntimeProfile,
  type RuntimeProfile,
  runtimeProfileQueryKey,
  runtimeProfileStorageKey,
  storeRuntimeProfile,
} from "@/lib/runtime-profile";

/** The key the profile of a connection is kept under, for the addresses in use. */
export function useRuntimeProfileKey(connection: string): string {
  const { apiUrl, inferenceApiUrl } = useApiConfig();
  return runtimeProfileStorageKey(apiUrl, inferenceApiUrl, connection);
}

/** The profile of one connection. Reading storage does not wait. */
export function useRuntimeProfile(connection: string): RuntimeProfile {
  const key = useRuntimeProfileKey(connection);
  const query = useQuery({
    queryKey: runtimeProfileQueryKey(key),
    queryFn: () => loadRuntimeProfile(key),
    initialData: () => loadRuntimeProfile(key),
    // Another tab can change the profile, so a page that is opened reads it again.
    staleTime: 0,
  });
  return query.data;
}

/** Replaces the profile of one connection. It fails when the browser's storage cannot be written. */
export function useSaveRuntimeProfile(connection: string) {
  const key = useRuntimeProfileKey(connection);
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: async (profile: RuntimeProfile) => storeRuntimeProfile(key, profile),
    onSettled: () => queryClient.invalidateQueries({ queryKey: runtimeProfileQueryKey(key) }),
  });
}

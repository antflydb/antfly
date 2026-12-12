/**
 * Every request the Secrets, Add secret, Secret and Secret settings pages
 * make. A refusal is thrown as an ApiRequestError, which carries the HTTP
 * status the page's sentence is chosen by.
 */

import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useApiConnection } from "@/hooks/use-api-connection";
import { isDenied } from "@/lib/api-request";
import {
  deleteSecret,
  listSecrets,
  putSecret,
  type Secret,
  type SecretList,
  secretsQueryKey,
} from "@/lib/secrets";

/** What a page needs to know about a list it loads, whatever the noun. */
export interface LoadedList {
  /** True while the list loads for the first time. */
  isLoading: boolean;
  isError: boolean;
  error: unknown;
  /** True when the server refused to show the list to this person. */
  denied: boolean;
  /** True while a request is on its way, the first or a retry. */
  isFetching: boolean;
  refetch: () => void;
}

/**
 * The secrets this server knows of, and whether it has a store of its own to
 * write to. Pass `enabled: false` to load nothing, for a person who may not
 * read secrets.
 */
export function useSecrets(
  options: { enabled?: boolean } = {}
): LoadedList & { secrets: Secret[]; writable: boolean } {
  const connection = useApiConnection();
  const query = useQuery({
    queryKey: secretsQueryKey(connection.apiUrl),
    queryFn: ({ signal }) => listSecrets(connection, signal),
    enabled: options.enabled ?? true,
  });
  const denied = query.isError && isDenied(query.error);
  return {
    secrets: query.data?.secrets ?? [],
    writable: query.data?.writable === true,
    isLoading: query.isLoading,
    isError: query.isError && !denied,
    error: query.error,
    denied,
    isFetching: query.isFetching,
    refetch: () => void query.refetch(),
  };
}

/**
 * One secret, by key. The API has no request for one secret, so this reads
 * the list and picks it. `secret` is null when the list has no such key.
 */
export function useSecret(
  key: string,
  options: { enabled?: boolean } = {}
): LoadedList & { secret: Secret | null; writable: boolean } {
  const { secrets, ...list } = useSecrets(options);
  return { secret: secrets.find((secret) => secret.key === key) ?? null, ...list };
}

/**
 * Stores a value for a key in this server's secret store. Adding a secret and
 * replacing its value are the same request.
 */
export function usePutSecret() {
  const connection = useApiConnection();
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (input: { key: string; value: string }) =>
      putSecret(connection, input.key, input.value),
    onSuccess: (stored) => {
      const queryKey = secretsQueryKey(connection.apiUrl);
      // The secret's page shows what was stored at once, before the list has loaded again.
      queryClient.setQueryData<SecretList>(queryKey, (list) =>
        list && stored?.key
          ? {
              ...list,
              secrets: [...list.secrets.filter((secret) => secret.key !== stored.key), stored].sort(
                (a, b) => a.key.localeCompare(b.key)
              ),
            }
          : list
      );
      return queryClient.invalidateQueries({ queryKey });
    },
  });
}

/** Removes the value this server stores for a key. */
export function useDeleteSecret() {
  const connection = useApiConnection();
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (key: string) => deleteSecret(connection, key),
    onSuccess: () =>
      queryClient.invalidateQueries({ queryKey: secretsQueryKey(connection.apiUrl) }),
  });
}

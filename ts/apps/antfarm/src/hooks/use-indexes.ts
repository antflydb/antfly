/**
 * Every request the Indexes, Create index and Index pages make. A refusal is
 * thrown with the HTTP status the page's sentence is chosen by.
 */

import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useCallback } from "react";
import type { LoadedList } from "@/hooks/use-secrets";
import { useTablesApi } from "@/hooks/use-tables";
import { isDenied, isOutcomeUnknown } from "@/lib/api-request";
import {
  type CreateIndexRequest,
  createIndex,
  dropIndex,
  getArtifactSources,
  getIndex,
  type Index,
  indexCapabilitiesQueryKey,
  indexesQueryKey,
  indexQueryKey,
  listIndexes,
} from "@/lib/indexes";
import { tableQueryKey, tablesQueryKey } from "@/lib/tables";

function loaded(query: {
  isLoading: boolean;
  isError: boolean;
  error: unknown;
  isFetching: boolean;
  refetch: () => unknown;
}): LoadedList {
  const denied = query.isError && isDenied(query.error);
  return {
    isLoading: query.isLoading,
    isError: query.isError && !denied,
    error: query.error,
    denied,
    isFetching: query.isFetching,
    refetch: () => void query.refetch(),
  };
}

/** The indexes of a table. Pass `enabled: false` to load nothing. */
export function useIndexes(
  table: string,
  options: { enabled?: boolean } = {}
): LoadedList & { indexes: Index[] } {
  const api = useTablesApi();
  const query = useQuery({
    queryKey: indexesQueryKey(api.connection.apiUrl, table),
    queryFn: () => listIndexes(api, table),
    enabled: (options.enabled ?? true) && table !== "",
  });
  return { indexes: query.data ?? [], ...loaded(query) };
}

/** One index of a table, by name. `index` is null when the table has no such index. */
export function useIndex(
  table: string,
  name: string,
  options: { enabled?: boolean } = {}
): LoadedList & { index: Index | null } {
  const api = useTablesApi();
  const query = useQuery({
    queryKey: indexQueryKey(api.connection.apiUrl, table, name),
    queryFn: () => getIndex(api, table, name),
    enabled: (options.enabled ?? true) && table !== "" && name !== "",
  });
  return { index: query.data ?? null, ...loaded(query) };
}

/**
 * Whether this server builds indexes from artifacts. `artifactSources` is
 * undefined while it is not known, which is while it loads and when the
 * server could not be asked.
 */
export function useArtifactSources() {
  const api = useTablesApi();
  const query = useQuery({
    queryKey: indexCapabilitiesQueryKey(api.connection.apiUrl),
    queryFn: () => getArtifactSources(api),
  });
  return {
    artifactSources: query.data,
    isError: query.isError,
    isFetching: query.isFetching,
    refetch: () => void query.refetch(),
  };
}

/** An index changes what its table can do, so every list that shows the table is asked for again. */
function useInvalidateTable(table: string) {
  const api = useTablesApi();
  const queryClient = useQueryClient();
  return () =>
    Promise.all([
      queryClient.invalidateQueries({
        queryKey: tablesQueryKey(api.connection.apiUrl),
        exact: true,
      }),
      queryClient.invalidateQueries({
        queryKey: tableQueryKey(api.connection.apiUrl, table),
        exact: true,
      }),
      queryClient.invalidateQueries({
        queryKey: indexesQueryKey(api.connection.apiUrl, table),
        exact: true,
      }),
    ]);
}

export function useCreateIndex(table: string) {
  const api = useTablesApi();
  const invalidate = useInvalidateTable(table);
  return useMutation({
    mutationFn: (input: { name: string; request: CreateIndexRequest }) =>
      createIndex(api, table, input.name, input.request),
    onSuccess: invalidate,
  });
}

export function useDropIndex(table: string) {
  const api = useTablesApi();
  const invalidate = useInvalidateTable(table);
  return useMutation({
    mutationFn: (index: string) => dropIndex(api, table, index),
    // The lists are asked for again. The dropped index's own page would answer "not found".
    onSuccess: invalidate,
    // An index that may have been dropped may be gone from the lists. The
    // index itself is read again when the person asks.
    onError: (error) => (isOutcomeUnknown(error) ? invalidate() : undefined),
  });
}

/**
 * Reads one index again, for a change whose outcome is not known. Resolves
 * once the answer is in, and the page shows the index or that it is gone.
 */
export function useRecheckIndex(table: string, index: string): () => Promise<void> {
  const api = useTablesApi();
  const queryClient = useQueryClient();
  const apiUrl = api.connection.apiUrl;
  return useCallback(async () => {
    await queryClient.refetchQueries({
      queryKey: indexQueryKey(apiUrl, table, index),
      exact: true,
    });
  }, [apiUrl, queryClient, table, index]);
}

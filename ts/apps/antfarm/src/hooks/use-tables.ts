/**
 * Every request the Tables, Create table, Overview and Table settings pages
 * make. A refusal is thrown with the HTTP status the page's sentence is
 * chosen by.
 */

import { useMutation, useQueries, useQuery, useQueryClient } from "@tanstack/react-query";
import { useCallback, useMemo } from "react";
import { useApi } from "@/hooks/use-api-config";
import { useApiConnection } from "@/hooks/use-api-connection";
import type { LoadedList } from "@/hooks/use-secrets";
import { isDenied, isOutcomeUnknown } from "@/lib/api-request";
import {
  type CreateTableRequest,
  countTableDocuments,
  createTable,
  dropTable,
  getTable,
  listTables,
  replaceTableSchema,
  sampleTableDocuments,
  type Table,
  type TableSchema,
  type TablesApi,
  tableDocumentsQueryKey,
  tableQueryKey,
  tablesQueryKey,
} from "@/lib/tables";

/** What a request about tables is sent with: the shared client and the connection. */
export function useTablesApi(): TablesApi {
  const client = useApi();
  const connection = useApiConnection();
  return useMemo(() => ({ client, connection }), [client, connection]);
}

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

/** The tables of this instance. Pass `enabled: false` to load nothing. */
export function useTables(options: { enabled?: boolean } = {}): LoadedList & { tables: Table[] } {
  const api = useTablesApi();
  const query = useQuery({
    queryKey: tablesQueryKey(api.connection.apiUrl),
    queryFn: () => listTables(api),
    enabled: options.enabled ?? true,
  });
  return { tables: query.data ?? [], ...loaded(query) };
}

/** One table, by name. `table` is null when the instance has no such table. */
export function useTable(
  name: string,
  options: { enabled?: boolean } = {}
): LoadedList & { table: Table | null } {
  const api = useTablesApi();
  const query = useQuery({
    queryKey: tableQueryKey(api.connection.apiUrl, name),
    queryFn: () => getTable(api, name),
    enabled: (options.enabled ?? true) && name !== "",
  });
  return { table: query.data ?? null, ...loaded(query) };
}

/**
 * How many documents each of the given tables holds, by name. The list of
 * tables holds no counts, so the Tables page asks for those of the rows it
 * shows. A table whose count has not loaded has no entry, and one whose count
 * could not be worked out has null.
 */
export function useDocumentCounts(tables: Table[]): Map<string, number | null> {
  const api = useTablesApi();
  const results = useQueries({
    queries: tables.map((table) => ({
      queryKey: tableDocumentsQueryKey(api.connection.apiUrl, table.name),
      queryFn: ({ signal }: { signal: AbortSignal }) => countTableDocuments(api, table, signal),
      // A count that fails is shown as unknown, and is not asked for again at once.
      retry: false,
    })),
  });
  const counts = new Map<string, number | null>();
  tables.forEach((table, index) => {
    const result = results[index];
    if (result?.isSuccess) counts.set(table.name, result.data);
    else if (result?.isError) counts.set(table.name, null);
  });
  return counts;
}

/** How many documents one table holds. `undefined` while it loads, null when it is not known. */
export function useDocumentCount(table: Table | null): number | null | undefined {
  const counts = useDocumentCounts(table ? [table] : []);
  return table ? counts.get(table.name) : undefined;
}

export function useCreateTable() {
  const api = useTablesApi();
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (input: { name: string; request: CreateTableRequest }) =>
      createTable(api, input.name, input.request),
    onSuccess: () =>
      queryClient.invalidateQueries({ queryKey: tablesQueryKey(api.connection.apiUrl) }),
  });
}

export function useReplaceTableSchema(table: string) {
  const api = useTablesApi();
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (schema: TableSchema) => replaceTableSchema(api, table, schema),
    // The list shows the table's status, which a new schema changes.
    onSuccess: () =>
      queryClient.invalidateQueries({ queryKey: tablesQueryKey(api.connection.apiUrl) }),
    // A schema that may have been saved changes the list's status too. The
    // table itself is read again when the person asks.
    onError: (error) => {
      if (!isOutcomeUnknown(error)) return;
      return queryClient.invalidateQueries({
        queryKey: tablesQueryKey(api.connection.apiUrl),
        exact: true,
      });
    },
  });
}

/**
 * Reads one table again, for a change whose outcome is not known. Resolves
 * with the table as the server now holds it, null when there is no such
 * table, or undefined when it could not be read.
 */
export function useRecheckTable(table: string): () => Promise<Table | null | undefined> {
  const api = useTablesApi();
  const queryClient = useQueryClient();
  const apiUrl = api.connection.apiUrl;
  return useCallback(async () => {
    const queryKey = tableQueryKey(apiUrl, table);
    await queryClient.refetchQueries({ queryKey, exact: true });
    if (queryClient.getQueryState(queryKey)?.status !== "success") return undefined;
    return queryClient.getQueryData<Table | null>(queryKey);
  }, [apiUrl, queryClient, table]);
}

/** Reads a few of a table's documents, when "Detect from data" is pressed. */
export function useSampleTableDocuments(table: string) {
  const api = useTablesApi();
  return useMutation({ mutationFn: () => sampleTableDocuments(api, table) });
}

export function useDropTable() {
  const api = useTablesApi();
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (table: string) => dropTable(api, table),
    // Only the list is asked for again: the dropped table's own pages would answer "not found".
    onSuccess: () =>
      queryClient.invalidateQueries({
        queryKey: tablesQueryKey(api.connection.apiUrl),
        exact: true,
      }),
    // A table that may have been dropped may be gone from the list. The
    // table itself is read again when the person asks.
    onError: (error) => {
      if (!isOutcomeUnknown(error)) return;
      return queryClient.invalidateQueries({
        queryKey: tablesQueryKey(api.connection.apiUrl),
        exact: true,
      });
    },
  });
}

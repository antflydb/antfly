/**
 * Every request the Search page makes. A refusal is thrown with the HTTP
 * status the page's sentence is chosen by.
 */

import type { GeneratorConfig } from "@antfly/sdk";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useTablesApi } from "@/hooks/use-tables";
import {
  describeSearch,
  runSearch,
  type SearchRequest,
  type SearchResult,
  searchOnlyReadsServer,
  searchQueryKey,
} from "@/lib/search";

/**
 * The result of one search. Nothing is asked until a request is given: the
 * request the address holds. `result` is undefined until the answer arrives,
 * and null when the server answered with no result.
 */
export function useSearch(
  table: string,
  request: SearchRequest | null
): {
  result: SearchResult | null | undefined;
  isFetching: boolean;
  isError: boolean;
  error: unknown;
  refetch: () => void;
  cancel: () => void;
} {
  const api = useTablesApi();
  const queryClient = useQueryClient();
  const queryKey = searchQueryKey(
    api.connection.apiUrl,
    table,
    request ? JSON.stringify(request) : ""
  );
  const query = useQuery({
    queryKey,
    queryFn: ({ signal }) => runSearch(api, table, request as SearchRequest, signal),
    enabled: table !== "" && request !== null,
    // A search answers once. It is asked again when the person runs it again.
    staleTime: Number.POSITIVE_INFINITY,
    // A request that waits for the person is let go once no page shows it,
    // so a run after the history returns to it is asked again. A request that
    // only reads the table keeps its result, which the history shows again.
    ...(request && !searchOnlyReadsServer(request) ? { gcTime: 0 } : {}),
    retry: false,
  });
  return {
    result: request ? query.data : undefined,
    isFetching: query.isFetching,
    isError: query.isError,
    error: query.error,
    refetch: () => void query.refetch(),
    cancel: () => void queryClient.cancelQueries({ queryKey }),
  };
}

/** Asks a model to write the filter for a search described in words. */
export function useDescribeSearch(table: string) {
  const api = useTablesApi();
  return useMutation({
    mutationFn: (input: {
      description: string;
      fields: string[];
      generator: GeneratorConfig | null;
    }) => describeSearch(api, { table, ...input }),
  });
}

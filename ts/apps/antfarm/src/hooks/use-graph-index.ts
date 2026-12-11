/**
 * Every request the Graph index page makes. A refusal is thrown with the
 * HTTP status the page's sentence is chosen by.
 */

import type { GraphQuery, GraphResult } from "@antfly/sdk";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useTablesApi } from "@/hooks/use-tables";
import { graphQueryKey, runGraphQuery, sampleKeys } from "@/lib/graph-index";

/**
 * The result of one query to a graph index. Nothing is asked until a request
 * is given: the request the address holds. `result` is undefined until the
 * answer arrives, and null when the server answered with no result.
 */
export function useGraphQuery(
  table: string,
  request: GraphQuery | null
): {
  result: GraphResult | null | undefined;
  isFetching: boolean;
  isError: boolean;
  error: unknown;
  refetch: () => void;
  cancel: () => void;
} {
  const api = useTablesApi();
  const queryClient = useQueryClient();
  const queryKey = graphQueryKey(
    api.connection.apiUrl,
    table,
    request ? JSON.stringify(request) : ""
  );
  const query = useQuery({
    queryKey,
    queryFn: ({ signal }) => runGraphQuery(api, table, request as GraphQuery, signal),
    enabled: table !== "" && request !== null,
    // A query answers once. It is asked again when the person runs it again.
    staleTime: Number.POSITIVE_INFINITY,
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

/** Loads a few keys of the table's documents, to start a query from. */
export function useSampleKeys(table: string) {
  const api = useTablesApi();
  return useMutation({ mutationFn: () => sampleKeys(api, table) });
}

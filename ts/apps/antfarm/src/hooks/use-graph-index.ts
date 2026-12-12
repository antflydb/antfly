/**
 * Every request the Graph index page makes. A refusal is thrown with the
 * HTTP status the page's sentence is chosen by.
 */

import type { GraphQuery } from "@antfly/sdk";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useTablesApi } from "@/hooks/use-tables";
import {
  type GraphAnswer,
  graphQueryKey,
  runGraphQuery,
  type SampleDocument,
  sampleDocuments,
} from "@/lib/graph-index";

/**
 * The result of one query to a graph index. Nothing is asked until a request
 * is given: the request the address holds. `answer` is undefined until it
 * arrives.
 */
export function useGraphQuery(
  table: string,
  request: GraphQuery | null
): {
  answer: GraphAnswer | undefined;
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
    // A result no page shows is let go, so a request the person runs again
    // after the history returns to it is asked again.
    gcTime: 0,
    retry: false,
  });
  return {
    answer: request ? query.data : undefined,
    isFetching: query.isFetching,
    isError: query.isError,
    error: query.error,
    refetch: () => void query.refetch(),
    cancel: () => void queryClient.cancelQueries({ queryKey }),
  };
}

/**
 * The first few documents of the table, offered under "Load sample". A table
 * whose documents cannot be read offers none.
 */
export function useSampleDocuments(table: string): SampleDocument[] {
  const api = useTablesApi();
  const query = useQuery({
    queryKey: [api.connection.apiUrl, "tables", table, "graph-index", "samples"],
    queryFn: ({ signal }) => sampleDocuments(api, table, signal),
    enabled: table !== "",
    staleTime: Number.POSITIVE_INFINITY,
    retry: false,
  });
  return query.data ?? [];
}

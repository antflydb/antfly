/**
 * The requests the three explorers of a table make. A refusal is thrown with
 * the HTTP status the page's sentence is chosen by.
 */

import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useMemo } from "react";
import { useInferenceConnection } from "@/hooks/use-api-connection";
import { useTablesApi } from "@/hooks/use-tables";
import {
  type ChunkingRequest,
  type ChunkingResult,
  type ExplorerApi,
  explorerQueryKey,
  type RerankingRequest,
  type RerankingResult,
  runChunking,
  runReranking,
} from "@/lib/explorers";

/** What an explorer sends its requests with. */
export function useExplorerApi(): ExplorerApi {
  const api = useTablesApi();
  const inference = useInferenceConnection();
  return useMemo(() => ({ ...api, inference }), [api, inference]);
}

export interface ExplorerRun<Result> {
  /** Undefined until the answer to the request arrives. */
  result: Result | undefined;
  isFetching: boolean;
  isError: boolean;
  error: unknown;
  refetch: () => void;
  cancel: () => void;
}

/**
 * The result of one request of an explorer. Nothing is asked until a request
 * is given: the request the address holds.
 */
function useExplorerRun<Request, Result>(
  explorer: "reranking" | "chunking",
  table: string,
  request: Request | null,
  run: (api: ExplorerApi, table: string, request: Request, signal: AbortSignal) => Promise<Result>
): ExplorerRun<Result> {
  const api = useExplorerApi();
  const queryClient = useQueryClient();
  const queryKey = [
    ...explorerQueryKey(
      api.connection.apiUrl,
      table,
      explorer,
      request ? JSON.stringify(request) : ""
    ),
    api.inference.apiUrl,
  ];
  const query = useQuery({
    queryKey,
    queryFn: ({ signal }) => run(api, table, request as Request, signal),
    enabled: table !== "" && request !== null,
    // A request answers once. It is asked again when the person runs it again.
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

/** A search of the table, reranked by a model. */
export function useReranking(
  table: string,
  request: RerankingRequest | null
): ExplorerRun<RerankingResult> {
  return useExplorerRun("reranking", table, request, runReranking);
}

/** Documents of the table, cut into chunks. */
export function useChunking(
  table: string,
  request: ChunkingRequest | null
): ExplorerRun<ChunkingResult> {
  return useExplorerRun("chunking", table, request, runChunking);
}

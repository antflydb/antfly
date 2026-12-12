/**
 * The requests the three explorers of a table make. A refusal is thrown with
 * the HTTP status the page's sentence is chosen by.
 */

import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useMemo } from "react";
import { useInferenceConnection } from "@/hooks/use-api-connection";
import { useTablesApi } from "@/hooks/use-tables";
import {
  type ChunkerSettings,
  type ChunkingResult,
  chunkTexts,
  type ExplorerApi,
  explorerQueryKey,
  type FindRequest,
  type FoundDocuments,
  findDocuments,
  type RerankAnswer,
  type RerankStep,
  runRerank,
} from "@/lib/explorers";
import type { SearchHit } from "@/lib/search";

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
  explorer: "rerank" | "find" | "chunk",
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
    // A result no page shows is let go, so a request the person runs again
    // after the history returns to it is asked again.
    gcTime: 0,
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

/**
 * The documents a search found, scored by a reranking model. Nothing is asked
 * until the step and the documents are given.
 */
export function useRerank(
  table: string,
  hits: SearchHit[] | null,
  step: RerankStep | null
): ExplorerRun<RerankAnswer> {
  // The same model, query and documents answer the same, so the documents' keys name them.
  const request = useMemo(
    () =>
      hits && hits.length > 0 && step ? { step, keys: hits.map((hit) => hit._id ?? "") } : null,
    [hits, step]
  );
  return useExplorerRun("rerank", table, request, (api, _table, _request, signal) =>
    runRerank(api, hits ?? [], step as RerankStep, signal)
  );
}

/** The documents of the table to chunk, found by a search or by key. */
export function useFind(table: string, request: FindRequest | null): ExplorerRun<FoundDocuments> {
  return useExplorerRun("find", table, request, findDocuments);
}

/** Texts cut into chunks by one chunker. Nothing is asked until both are given. */
export function useChunk(
  table: string,
  texts: Array<{ key: string; text: string }> | null,
  settings: ChunkerSettings | null
): ExplorerRun<ChunkingResult> {
  const request = useMemo(
    () => (texts && texts.length > 0 && settings ? { texts, settings } : null),
    [texts, settings]
  );
  return useExplorerRun("chunk", table, request, (api, _table, held, signal) =>
    chunkTexts(api, held.texts, held.settings, signal)
  );
}

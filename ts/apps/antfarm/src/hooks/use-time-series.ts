/**
 * The request the Time series page makes. A refusal is thrown with the HTTP
 * status the page's sentence is chosen by.
 */

import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useTablesApi } from "@/hooks/use-tables";
import {
  REFRESH_EVERY,
  runSeries,
  type SeriesRequest,
  type SeriesResult,
  timeSeriesQueryKey,
} from "@/lib/time-series";

/**
 * The result of one time-series query. Nothing is asked until a request is
 * given: the request the address holds. With `refresh`, it is asked again
 * every ten seconds.
 */
export function useTimeSeries(
  table: string,
  request: SeriesRequest | null,
  refresh: boolean
): {
  result: SeriesResult | undefined;
  /** When the result shown arrived, in milliseconds since the epoch. */
  answeredAt: number;
  isFetching: boolean;
  /** True while the first answer to this request is on its way. */
  isLoading: boolean;
  isError: boolean;
  error: unknown;
  refetch: () => void;
  cancel: () => void;
} {
  const api = useTablesApi();
  const queryClient = useQueryClient();
  const queryKey = timeSeriesQueryKey(
    api.connection.apiUrl,
    table,
    request ? JSON.stringify(request) : ""
  );
  const query = useQuery({
    queryKey,
    queryFn: ({ signal }) => runSeries(api, request as SeriesRequest, signal),
    enabled: table !== "" && request !== null,
    // A query answers once. It is asked again when it is run again, or by the refresh.
    staleTime: Number.POSITIVE_INFINITY,
    // A result no page shows is let go, so a request the person runs again
    // after the history returns to it is asked again.
    gcTime: 0,
    retry: false,
    refetchInterval: refresh && request !== null ? REFRESH_EVERY : false,
  });
  return {
    result: request ? query.data : undefined,
    answeredAt: query.dataUpdatedAt,
    isFetching: query.isFetching,
    isLoading: query.isLoading,
    isError: query.isError,
    error: query.error,
    refetch: () => void query.refetch(),
    cancel: () => void queryClient.cancelQueries({ queryKey }),
  };
}

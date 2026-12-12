/**
 * The request the Cluster pages make. A refusal is thrown with the HTTP
 * status the page's sentence is chosen by.
 */

import { useQuery } from "@tanstack/react-query";
import { useState } from "react";
import { useApiConnection } from "@/hooks/use-api-connection";
import { isDenied } from "@/lib/api-request";
import { CLUSTER_REFRESH_MS, type Cluster, clusterQueryKey, getCluster } from "@/lib/cluster";

/**
 * The cluster, read again every 10 seconds while a page shows it, or at the
 * interval given, or never for false. `refresh` reads it now, and
 * `isRefreshing` is true only for a read the person asked for.
 */
export function useCluster(interval: number | false = CLUSTER_REFRESH_MS): {
  cluster: Cluster | undefined;
  isLoading: boolean;
  /** True when loading failed for a reason other than a refusal. */
  isError: boolean;
  error: unknown;
  /** True when the server refused this person. */
  denied: boolean;
  isFetching: boolean;
  isRefreshing: boolean;
  refresh: () => void;
} {
  const connection = useApiConnection();
  const [asked, setAsked] = useState(false);
  const query = useQuery({
    queryKey: clusterQueryKey(connection.apiUrl),
    queryFn: ({ signal }) => getCluster(connection, signal),
    refetchInterval: interval,
  });
  const denied = query.isError && isDenied(query.error);
  return {
    cluster: query.data,
    isLoading: query.isLoading,
    isError: query.isError && !denied,
    error: query.error,
    denied,
    isFetching: query.isFetching,
    isRefreshing: asked && query.isFetching,
    refresh: () => {
      setAsked(true);
      void query.refetch().finally(() => setAsked(false));
    },
  };
}

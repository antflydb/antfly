/**
 * Every request about connections: the list, the list with each provider's
 * models, and the models of the inference server alone. A refusal is thrown
 * with the HTTP status the page's sentence is chosen by.
 */

import type { ConnectedModelType, Connection } from "@antfly/sdk";
import { useQuery } from "@tanstack/react-query";
import { useCallback, useMemo, useRef } from "react";
import { isProductEnabled } from "@/config/products";
import { useApiConfig } from "@/hooks/use-api-config";
import { useApiConnection, useLocalInferenceConnection } from "@/hooks/use-api-connection";
import { isDenied } from "@/lib/api-request";
import {
  CONNECTIONS_STALE_MS,
  connectionErrorMessage,
  connectionsQueryKey,
  directModelsQueryKey,
  listConnections,
  listDirectModels,
} from "@/lib/connections";
import { inferenceModelGroups } from "@/lib/inference-model-tasks";

export { liveModelSuggestions } from "@/lib/connections";

export interface ConnectionsState {
  connections: Connection[];
  /** False for a server that has no list of connections. */
  supported: boolean;
  /** True until the first answer, and while a failed load is asked again. */
  loading: boolean;
  /** The sentence for a load that failed with nothing to show, or null. */
  error: string | null;
  /** True when the server refused this person. */
  denied: boolean;
  /** True while the list is being asked, the first time or again. */
  isFetching: boolean;
  /** Asks again, and has the server ask every provider again. */
  retry: () => void;
}

export interface ConnectedModelsState {
  providers: Connection[];
  supported: boolean;
  loading: boolean;
  error: string | null;
  retry: () => void;
}

/** What a query reads as: a load that failed is an error only when there is nothing to show. */
function readState(query: {
  data: unknown;
  isLoading: boolean;
  isError: boolean;
  isFetching: boolean;
  error: unknown;
}) {
  const failed = query.isError && query.data === undefined;
  const denied = failed && isDenied(query.error);
  return {
    loading: query.isLoading || (failed && query.isFetching),
    error: failed && !denied && !query.isFetching ? connectionErrorMessage(query.error) : null,
    denied,
    isFetching: query.isFetching,
  };
}

/**
 * The list of connections. With models it is asked again every 30 seconds
 * while a page shows it, since a model can be downloaded from the command
 * line at any time. A list that could not be asked again stays as it was.
 */
function useConnectionsList(includeModels: boolean, enabled = true): ConnectionsState {
  const connection = useApiConnection();
  // A retry has the server ask every provider again. The next request alone carries it.
  const refresh = useRef(false);
  const query = useQuery({
    queryKey: connectionsQueryKey(connection.apiUrl, includeModels),
    queryFn: ({ signal }) => {
      const forced = refresh.current;
      refresh.current = false;
      return listConnections(connection, { models: includeModels, refresh: forced }, signal);
    },
    enabled,
    staleTime: CONNECTIONS_STALE_MS,
    refetchInterval: includeModels ? CONNECTIONS_STALE_MS : false,
  });
  const { refetch } = query;
  const retry = useCallback(() => {
    refresh.current = true;
    void refetch();
  }, [refetch]);
  const state = readState(query);
  return {
    connections: enabled ? (query.data?.connections ?? []) : [],
    supported: enabled ? (query.data?.supported ?? true) : false,
    ...state,
    loading: enabled && state.loading,
    retry,
  };
}

/** Every connection of this instance. */
export function useConnections(): ConnectionsState {
  return useConnectionsList(false);
}

/** Every connection of this instance, with the models each inference provider lists. */
export function useConnectionsWithModels(): ConnectionsState {
  return useConnectionsList(true);
}

/** The models the inference server of this instance lists by itself, as one connection. */
function useDirectModels(enabled: boolean): ConnectedModelsState {
  const inference = useLocalInferenceConnection();
  const query = useQuery({
    queryKey: directModelsQueryKey(inference.apiUrl),
    queryFn: ({ signal }) => listDirectModels(inference, signal),
    enabled,
    staleTime: CONNECTIONS_STALE_MS,
    refetchInterval: CONNECTIONS_STALE_MS,
  });
  const { refetch } = query;
  const state = readState(query);
  return {
    providers: enabled ? (query.data ?? []) : [],
    supported: true,
    loading: enabled && state.loading,
    error: state.error,
    retry: useCallback(() => void refetch(), [refetch]),
  };
}

/**
 * The inference connections with the models they list. A server that has no
 * list of connections, and a build that holds the model pages alone, read
 * the models of the inference server in its place.
 */
export function useConnectedModels(): ConnectedModelsState {
  const inferenceOnly = isProductEnabled("inference") && !isProductEnabled("antfly");
  const state = useConnectionsList(true, !inferenceOnly);
  const useDirect = inferenceOnly || !state.supported;
  const direct = useDirectModels(useDirect);
  const providers = useMemo(
    () => state.connections.filter((connection) => connection.kind === "inference"),
    [state.connections]
  );
  if (useDirect) return direct;
  return {
    providers,
    supported: state.supported,
    loading: state.loading,
    error: state.error,
    retry: state.retry,
  };
}

/** A model of the inference connection the model tools run on. */
export interface SelectedInferenceModel {
  audio_read?: { forced_language?: boolean };
  name: string;
  display_name?: string;
  dimensions?: number;
  configured?: boolean;
  capabilities?: string[];
  inputs?: string[];
}

/** The models of one kind that the inference connection in use lists. */
export function useSelectedInferenceModels(kind: ConnectedModelType): {
  models: SelectedInferenceModel[];
  loading: boolean;
} {
  const { inferenceConnectionId } = useApiConfig();
  const { providers, loading } = useConnectedModels();
  const selected = providers.find((connection) => connection.id === inferenceConnectionId);
  const listed = selected?.inference?.models;
  const models = useMemo<SelectedInferenceModel[]>(
    () =>
      [
        ...inferenceModelGroups(kind).flatMap((group) => listed?.[group] ?? []),
        ...(kind === "generator" ? (listed?.other ?? []) : []),
      ] as SelectedInferenceModel[],
    [kind, listed]
  );
  return {
    models: useMemo(
      () => [...new Map(models.map((model) => [model.name, model])).values()],
      [models]
    ),
    loading,
  };
}

/** The names of the models of one kind that the inference connection in use lists. */
export function useSelectedInferenceModelNames(kind: ConnectedModelType): {
  models: string[];
  loading: boolean;
} {
  const { models, loading } = useSelectedInferenceModels(kind);
  return { models: useMemo(() => models.map((model) => model.name), [models]), loading };
}

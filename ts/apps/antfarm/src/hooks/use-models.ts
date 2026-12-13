/**
 * Every request the Models pages make. A refusal is thrown with the HTTP
 * status the page's sentence is chosen by.
 */

import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useMemo } from "react";
import { useLocalInferenceConnection } from "@/hooks/use-api-connection";
import { useConnectedModels } from "@/hooks/use-connections";
import {
  getHuggingFaceStats,
  type HuggingFaceStats,
  huggingFaceStatsQueryKey,
  listModelInstances,
  loadModelInstance,
  type Model,
  type ModelInstance,
  modelInstancesQueryKey,
  modelsOfConnections,
  unloadModelInstance,
} from "@/lib/models";

/** The models the inference connections of this instance list. */
export function useModels(): {
  models: Model[];
  isLoading: boolean;
  isError: boolean;
  refetch: () => void;
} {
  const { providers, loading, error, retry } = useConnectedModels();
  const models = useMemo(() => modelsOfConnections(providers), [providers]);
  return { models, isLoading: loading, isError: error !== null, refetch: retry };
}

/** How often the instances are read again while a page shows them. */
const INSTANCES_REFRESH_MS = 5_000;

/**
 * The instances the inference server of this instance has loaded. `supported`
 * is false for a server with no instance controls, which loads a model when a
 * request first uses it.
 */
export function useModelInstances(enabled = true): {
  instances: ModelInstance[];
  supported: boolean;
  isLoading: boolean;
  isError: boolean;
  error: unknown;
  isFetching: boolean;
  refetch: () => void;
} {
  const inference = useLocalInferenceConnection();
  const query = useQuery({
    queryKey: modelInstancesQueryKey(inference.apiUrl),
    queryFn: ({ signal }) => listModelInstances(inference, signal),
    enabled,
    // A model is loaded and unloaded by other people and by the server itself.
    refetchInterval: (current) => (current.state.data === null ? false : INSTANCES_REFRESH_MS),
  });
  return {
    instances: query.data ?? [],
    supported: query.data !== null,
    isLoading: enabled && query.isLoading,
    isError: query.isError,
    error: query.error,
    isFetching: query.isFetching,
    refetch: () => void query.refetch(),
  };
}

/** A change to the loaded instances. They are read again after it. */
function useInstanceChange<Input>(
  change: (inference: ReturnType<typeof useLocalInferenceConnection>, input: Input) => Promise<void>
) {
  const inference = useLocalInferenceConnection();
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (input: Input) => change(inference, input),
    onSettled: () =>
      queryClient.invalidateQueries({ queryKey: modelInstancesQueryKey(inference.apiUrl) }),
  });
}

export function useLoadModel() {
  return useInstanceChange((inference, model: Pick<Model, "type" | "source">) =>
    loadModelInstance(inference, model)
  );
}

export function useUnloadInstance() {
  return useInstanceChange((inference, id: string) => unloadModelInstance(inference, id));
}

/**
 * What Hugging Face says about a model, or null when it lists none by that
 * name or could not be asked. The page shows the model without it.
 */
export function useHuggingFaceStats(repo: string | null): HuggingFaceStats | null {
  const query = useQuery({
    queryKey: huggingFaceStatsQueryKey(repo ?? ""),
    queryFn: ({ signal }) => getHuggingFaceStats(repo ?? "", signal),
    enabled: repo !== null,
    staleTime: 60 * 60 * 1000,
    retry: false,
  });
  return query.data ?? null;
}

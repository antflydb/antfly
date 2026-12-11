/**
 * The inference gateway's data on its page: the server's list of models, and
 * the run of one request, whose text is kept as it arrives.
 */

import type { InferenceGatewayModel, InferenceGatewayOperation } from "@antfly/sdk";
import { useMutation, useQuery } from "@tanstack/react-query";
import { useCallback, useEffect, useRef, useState } from "react";
import { useApiConfig } from "@/hooks/use-api-config";
import { type GatewayResponse, runGateway } from "@/lib/tools/gateway";

const NO_MODELS: InferenceGatewayModel[] = [];

/** The models the gateway names, and whether this server runs them for the console. */
export function useGatewayCatalog() {
  const { apiUrl, client } = useApiConfig();
  const query = useQuery({
    queryKey: [apiUrl, "gateway", "models"] as const,
    queryFn: ({ signal }) => client.inference.models(signal),
    retry: false,
  });
  return {
    models: query.data?.data ?? NO_MODELS,
    /** False when public inference is off; null until the list has answered. */
    enabled: query.data ? query.data.public_inference_enabled !== false : null,
    loading: query.isPending,
    failed: query.isError,
    retry: () => void query.refetch(),
  };
}

export interface GatewayRunInput {
  operation: InferenceGatewayOperation;
  body: Record<string, unknown>;
  model: string;
}

/**
 * The run of one request. The text that has arrived is kept while it runs.
 * The response of the last run that ended stays until the next one ends.
 */
export function useGatewayRun() {
  const { client } = useApiConfig();
  const controller = useRef<AbortController | null>(null);
  const [arriving, setArriving] = useState<string | null>(null);
  const [response, setResponse] = useState<GatewayResponse | null>(null);

  const mutation = useMutation({
    mutationFn: async ({ operation, body, model }: GatewayRunInput) => {
      controller.current?.abort();
      const request = new AbortController();
      controller.current = request;
      setArriving(null);
      try {
        const answer = await runGateway(client, operation, body, model, request.signal, (text) => {
          if (controller.current === request) setArriving(text);
        });
        if (controller.current === request) {
          setResponse(answer);
          setArriving(null);
        }
        return answer;
      } finally {
        // Text that arrived before a failure stays on the page under it.
        if (controller.current === request) controller.current = null;
      }
    },
  });
  const { mutate, reset } = mutation;

  const run = useCallback((input: GatewayRunInput) => mutate(input), [mutate]);
  const cancel = useCallback(() => controller.current?.abort(), []);
  const clear = useCallback(() => {
    controller.current?.abort();
    controller.current = null;
    setArriving(null);
    setResponse(null);
    reset();
  }, [reset]);

  // A request still running when the page is left is stopped.
  useEffect(() => () => controller.current?.abort(), []);

  const aborted = mutation.error instanceof DOMException && mutation.error.name === "AbortError";
  return {
    response,
    /** The text of the running request that has arrived, or of the last one that failed, or null. */
    arriving,
    running: mutation.isPending,
    error: mutation.isError && !aborted ? mutation.error : null,
    run,
    cancel,
    clear,
  };
}

/** An address for an audio response, let go when the response is. */
export function useAudioAddress(audio: Blob | null): string | null {
  const [address, setAddress] = useState<string | null>(null);
  useEffect(() => {
    if (!audio) {
      setAddress(null);
      return;
    }
    const url = URL.createObjectURL(audio);
    setAddress(url);
    return () => URL.revokeObjectURL(url);
  }, [audio]);
  return address;
}

import { useQuery } from "@tanstack/react-query";
import { useApiConfig } from "@/hooks/use-api-config";
import { useLocalInferenceConnection } from "@/hooks/use-api-connection";
import { apiRequest } from "@/lib/api-request";

/** The connection every server has: its own inference server. */
const LOCAL_INFERENCE = "local-inference";

/**
 * Whether the inference server of this instance offers Apple Vision OCR. It
 * is the server's answer, never the browser's platform, and it is asked only
 * while the model playground runs on that server's own connection: another connection
 * does not pass its readers on. A server that does not answer offers none.
 */
export function useAppleOcr(): { available: boolean; loading: boolean } {
  const { inferenceConnectionId } = useApiConfig();
  const inference = useLocalInferenceConnection();
  const local = inferenceConnectionId === LOCAL_INFERENCE;
  const query = useQuery({
    queryKey: [inference.apiUrl, "playground", "read", "readers"] as const,
    queryFn: ({ signal }) =>
      apiRequest<{ apple_ocr?: { available?: boolean } }>(
        inference,
        "GET",
        "/_antfarm/readers",
        undefined,
        signal
      ),
    enabled: local,
    retry: false,
    staleTime: 60_000,
  });
  if (!local) return { available: false, loading: false };
  return {
    available: query.data?.apple_ocr?.available === true,
    loading: query.isPending && !query.isError,
  };
}

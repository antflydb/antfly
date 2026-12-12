/**
 * Every request the Artifacts, Artifact and Reprocess table pages make. A
 * refusal is thrown with the HTTP status the page's sentence is chosen by.
 */

import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import type { LoadedList } from "@/hooks/use-secrets";
import { useTablesApi } from "@/hooks/use-tables";
import { isDenied } from "@/lib/api-request";
import {
  type Artifact,
  type ArtifactList,
  advanceReprocessJob,
  artifactQueryKey,
  artifactsQueryKey,
  cancelReprocessJob,
  getArtifact,
  getReprocessJob,
  isJobDone,
  listArtifacts,
  type ReprocessJob,
  type ReprocessRange,
  reprocessArtifact,
  reprocessJobQueryKey,
  runReprocessPass,
  startReprocessJob,
} from "@/lib/artifacts";

function loaded(query: {
  isLoading: boolean;
  isError: boolean;
  error: unknown;
  isFetching: boolean;
  refetch: () => unknown;
}): LoadedList {
  const denied = query.isError && isDenied(query.error);
  return {
    isLoading: query.isLoading,
    isError: query.isError && !denied,
    error: query.error,
    denied,
    isFetching: query.isFetching,
    refetch: () => void query.refetch(),
  };
}

/**
 * The artifacts built from one document. Nothing is asked until a key is
 * given. `found` is undefined until the answer arrives.
 */
export function useArtifacts(
  table: string,
  key: string
): LoadedList & { found: ArtifactList | undefined; cancel: () => void } {
  const api = useTablesApi();
  const queryClient = useQueryClient();
  const queryKey = artifactsQueryKey(api.connection.apiUrl, table, key);
  const query = useQuery({
    queryKey,
    // "Cancel request" cancels the query, which aborts the request on the network.
    queryFn: ({ signal }) => listArtifacts(api, table, key, signal),
    enabled: table !== "" && key !== "",
    // A look-up answers once. It is asked again when the person runs it again.
    staleTime: Number.POSITIVE_INFINITY,
    // A result no page shows is let go, so a request the person runs again
    // after the history returns to it is asked again.
    gcTime: 0,
    retry: false,
  });
  return {
    found: query.data,
    ...loaded(query),
    cancel: () => void queryClient.cancelQueries({ queryKey }),
  };
}

/** One artifact of one document. `artifact` is null when the document has no such artifact. */
export function useArtifact(
  table: string,
  key: string,
  name: string,
  raw: boolean
): LoadedList & { artifact: Artifact | null } {
  const api = useTablesApi();
  const query = useQuery({
    queryKey: [...artifactQueryKey(api.connection.apiUrl, table, key, name), raw],
    queryFn: ({ signal }) => getArtifact(api, table, key, name, raw, signal),
    enabled: table !== "" && key !== "" && name !== "",
  });
  return { artifact: query.data ?? null, ...loaded(query) };
}

/** Builds one artifact of one document again, and reads the artifact again after. */
export function useReprocessArtifact(table: string, key: string, name: string) {
  const api = useTablesApi();
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: () => reprocessArtifact(api, table, key, name),
    onSuccess: () =>
      queryClient.invalidateQueries({
        queryKey: artifactsQueryKey(api.connection.apiUrl, table, key),
      }),
  });
}

/** Runs one pass over a range of a table. */
export function useRunReprocessPass(table: string) {
  const api = useTablesApi();
  return useMutation({
    mutationFn: (input: { artifact: string; range: ReprocessRange }) =>
      runReprocessPass(api, table, input.artifact, input.range),
  });
}

/** Starts a reprocess job, and keeps its first answer for the page that shows the job. */
export function useStartReprocessJob(table: string) {
  const api = useTablesApi();
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (input: { artifact: string; range: ReprocessRange }) =>
      startReprocessJob(api, table, input.artifact, input.range),
    onSuccess: (job, input) => {
      queryClient.setQueryData(
        reprocessJobQueryKey(api.connection.apiUrl, table, input.artifact, String(job.job_id)),
        job
      );
    },
  });
}

/**
 * The reprocess job the address names. `job` is null when the server has no
 * such job. A job that is still open is read again every few seconds.
 */
export function useReprocessJob(
  table: string,
  artifact: string,
  id: string
): LoadedList & { job: ReprocessJob | null } {
  const api = useTablesApi();
  const query = useQuery({
    queryKey: reprocessJobQueryKey(api.connection.apiUrl, table, artifact, id),
    queryFn: ({ signal }) => getReprocessJob(api, table, artifact, id, signal),
    enabled: table !== "" && artifact !== "" && id !== "",
    refetchInterval: (state) => (state.state.data && !isJobDone(state.state.data) ? 5000 : false),
  });
  return { job: query.data ?? null, ...loaded(query) };
}

/** Runs the next pass of a job, or stops it, and shows the job as the server answers. */
export function useChangeReprocessJob(table: string, artifact: string, id: string) {
  const api = useTablesApi();
  const queryClient = useQueryClient();
  const keep = (job: ReprocessJob) =>
    queryClient.setQueryData(reprocessJobQueryKey(api.connection.apiUrl, table, artifact, id), job);
  const advance = useMutation({
    mutationFn: () => advanceReprocessJob(api, table, artifact, id),
    onSuccess: keep,
  });
  const cancel = useMutation({
    mutationFn: () => cancelReprocessJob(api, table, artifact, id),
    onSuccess: keep,
  });
  return { advance, cancel };
}

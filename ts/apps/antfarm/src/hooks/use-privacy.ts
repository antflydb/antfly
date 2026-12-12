/**
 * Every request the Privacy, Privacy findings and Privacy settings pages
 * make. A refusal is thrown with the HTTP status the page's sentence is
 * chosen by.
 */

import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import type { LoadedList } from "@/hooks/use-secrets";
import { useTablesApi } from "@/hooks/use-tables";
import { isDenied } from "@/lib/api-request";
import {
  type FindingFilters,
  getPrivacy,
  getPrivacyScan,
  isScanOpen,
  listPrivacyFindings,
  type Privacy,
  type PrivacyFindingsPage,
  type PrivacyPolicy,
  type PrivacyScan,
  previewPrivacyPolicy,
  privacyFindingsQueryKey,
  privacyQueryKey,
  privacyScanQueryKey,
  savePrivacyPolicy,
  startPrivacyScan,
} from "@/lib/privacy";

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

/** How often privacy is read again: quickly while a scan reads the table, slowly otherwise. */
const WHILE_SCANNING = 2500;
const AT_REST = 10000;

/**
 * A table's privacy: its policy, how much of the table is inspected, and the
 * tag a save must carry. `watch` reads it again as it changes, for the page
 * that shows a scan's progress.
 */
export function usePrivacy(
  table: string,
  options: { enabled?: boolean; watch?: boolean } = {}
): LoadedList & { privacy: Privacy | null; reload: () => Promise<Privacy> } {
  const api = useTablesApi();
  const query = useQuery({
    queryKey: privacyQueryKey(api.connection.apiUrl, table),
    queryFn: ({ signal }) => getPrivacy(api, table, signal),
    enabled: (options.enabled ?? true) && table !== "",
    refetchInterval: (state) => {
      if (!options.watch || !state.state.data?.status.configured) return false;
      return state.state.data.status.coverage?.refreshing ? WHILE_SCANNING : AT_REST;
    },
  });
  return {
    privacy: query.data ?? null,
    ...loaded(query),
    /** Reads the privacy again now, and gives what the server holds or throws why it could not. */
    reload: async () => {
      const result = await query.refetch();
      if (result.error || !result.data) throw result.error;
      return result.data;
    },
  };
}

/** The scan the table's privacy names, read again every few seconds while it is open. */
export function usePrivacyScan(
  table: string,
  scan: string | undefined
): { scan: PrivacyScan | null; isError: boolean; error: unknown } {
  const api = useTablesApi();
  const query = useQuery({
    queryKey: privacyScanQueryKey(api.connection.apiUrl, table, scan ?? ""),
    queryFn: ({ signal }) => getPrivacyScan(api, table, scan ?? "", signal),
    enabled: table !== "" && !!scan,
    refetchInterval: (state) => (isScanOpen(state.state.data) ? WHILE_SCANNING : AT_REST),
  });
  return { scan: query.data ?? null, isError: query.isError, error: query.error };
}

/** Starts a scan of the whole table, and shows it at once. */
export function useStartPrivacyScan(table: string) {
  const api = useTablesApi();
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: () => startPrivacyScan(api, table),
    onSuccess: (scan) => {
      const { apiUrl } = api.connection;
      queryClient.setQueryData(privacyScanQueryKey(apiUrl, table, scan.scan_id), scan);
      queryClient.setQueryData<Privacy>(privacyQueryKey(apiUrl, table), (held) =>
        held ? { ...held, status: { ...held.status, scan_id: scan.scan_id } } : held
      );
      return queryClient.invalidateQueries({
        queryKey: privacyQueryKey(apiUrl, table),
        exact: true,
      });
    },
  });
}

/** Saves the policy, and keeps what the server answered: the new policy and its tag. */
export function useSavePrivacyPolicy(table: string) {
  const api = useTablesApi();
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (input: { policy: PrivacyPolicy; etag: string | undefined }) =>
      savePrivacyPolicy(api, table, input.policy, input.etag),
    onSuccess: (privacy) => {
      const { apiUrl } = api.connection;
      // The findings of the earlier policy are no longer the table's findings.
      queryClient.removeQueries({ queryKey: [...privacyQueryKey(apiUrl, table), "findings"] });
      queryClient.setQueryData(privacyQueryKey(apiUrl, table), privacy);
    },
  });
}

/** Scans a few documents with a policy that is not saved. Nothing is changed. */
export function usePreviewPrivacyPolicy(table: string) {
  const api = useTablesApi();
  return useMutation({
    mutationFn: (input: { policy: PrivacyPolicy; keys: string[] }) =>
      previewPrivacyPolicy(api, table, input.policy, input.keys),
  });
}

/**
 * One page of the table's findings. The server pages with a cursor, so a page
 * is reached through the pages before it, which are kept once read.
 */
export function usePrivacyFindings(
  table: string,
  filters: FindingFilters,
  size: number,
  page: number,
  options: { enabled?: boolean } = {}
): LoadedList & { findings: PrivacyFindingsPage | null; outOfRange: boolean } {
  const api = useTablesApi();
  const queryClient = useQueryClient();
  const { apiUrl } = api.connection;
  const pageOf = async (
    number: number,
    signal?: AbortSignal
  ): Promise<PrivacyFindingsPage | null> => {
    let cursor: string | undefined;
    if (number > 1) {
      const before = await queryClient.fetchQuery({
        queryKey: privacyFindingsQueryKey(apiUrl, table, filters, size, number - 1),
        queryFn: () => pageOf(number - 1),
        staleTime: AT_REST,
      });
      // The list ends before this page.
      if (!before?.next_cursor) return null;
      cursor = before.next_cursor;
    }
    return listPrivacyFindings(api, table, filters, size, cursor, signal);
  };
  const query = useQuery({
    queryKey: privacyFindingsQueryKey(apiUrl, table, filters, size, page),
    queryFn: ({ signal }) => pageOf(page, signal),
    enabled: (options.enabled ?? true) && table !== "",
  });
  return {
    findings: query.data ?? null,
    outOfRange: query.isSuccess && query.data === null,
    ...loaded(query),
  };
}

/**
 * What every query does unless its hook says otherwise. The app's query
 * client is made with these, and so is the client of a test that checks them.
 */

import { QueryClient } from "@tanstack/react-query";
import { retryByDefault } from "@/lib/api-request";

export const QUERY_DEFAULTS = {
  // A console is looked at while the data behind it changes, so a page that
  // is opened again asks again. Within a few seconds it reuses what it has.
  staleTime: 10 * 1000,
  gcTime: 5 * 60 * 1000,
  refetchOnWindowFocus: false,
  // An answer the API gave with a 4xx status is final. See retryByDefault.
  retry: retryByDefault,
} as const;

export function createQueryClient(): QueryClient {
  return new QueryClient({
    defaultOptions: {
      queries: QUERY_DEFAULTS,
      // A mutation is never sent twice by itself: it may have applied.
      mutations: { retry: false },
    },
  });
}

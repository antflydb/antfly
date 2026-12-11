import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { type RenderResult, render } from "@testing-library/react";
import type { ReactNode } from "react";
import { MemoryRouter, Route, Routes, useLocation } from "react-router-dom";
import { vi } from "vitest";
import { Console } from "@/components/layout/console";
import { QUERY_DEFAULTS } from "@/lib/query-client";

/**
 * A query client for tests. It has the app's defaults, keeps data nothing is
 * watching so a test can read the cache, and asks again without waiting.
 */
export function testQueryClient(): QueryClient {
  return new QueryClient({
    defaultOptions: {
      queries: { ...QUERY_DEFAULTS, gcTime: Number.POSITIVE_INFINITY, retryDelay: 0 },
      mutations: { retry: false },
    },
  });
}

function Address() {
  const { pathname, search } = useLocation();
  return <output data-testid="address">{`${pathname}${search}`}</output>;
}

/**
 * Renders pages as the app does: under the router, the console provider and a
 * query client. `routes` maps route patterns to pages, and `at` is the address
 * to start from. The current address is in the element with test id "address".
 */
export function renderConsole(
  routes: Record<string, ReactNode>,
  at: string,
  client: QueryClient = testQueryClient()
): RenderResult & { client: QueryClient } {
  const view = render(
    <QueryClientProvider client={client}>
      <MemoryRouter initialEntries={[at]}>
        <Console>
          <Routes>
            {Object.entries(routes).map(([path, element]) => (
              <Route key={path} path={path} element={element} />
            ))}
            <Route path="*" element={null} />
          </Routes>
          <Address />
        </Console>
      </MemoryRouter>
    </QueryClientProvider>
  );
  return { ...view, client };
}

export interface FakeAnswer {
  status: number;
  body?: unknown;
}

/**
 * Replaces `fetch` with a function that answers from `respond`, and records
 * every request. A request `respond` returns nothing for gets a 404.
 */
export function stubApi(
  respond: (request: { method: string; path: string; body: unknown }) => FakeAnswer | undefined
) {
  const requests: Array<{ method: string; path: string; body: unknown }> = [];
  const fetch = vi.fn(async (url: string, init?: RequestInit) => {
    const request = {
      method: init?.method ?? "GET",
      path: url,
      body: typeof init?.body === "string" ? JSON.parse(init.body) : undefined,
    };
    requests.push(request);
    const answer = respond(request) ?? { status: 404, body: { error: "not found" } };
    return {
      ok: answer.status >= 200 && answer.status < 300,
      status: answer.status,
      text: async () => (answer.body === undefined ? "" : JSON.stringify(answer.body)),
    };
  });
  vi.stubGlobal("fetch", fetch);
  return { fetch, requests };
}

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
  /** Headers of the answer, beside the content type of a body. */
  headers?: Record<string, string>;
}

/**
 * Replaces `fetch` with a function that answers from `respond`, and records
 * every request. A request `respond` returns nothing for gets a 404. A request
 * sent by `apiRequest` is recorded with the address it was given, and one sent
 * by the client of `@antfly/sdk` with the path and query of its address.
 */
export function stubApi(
  respond: (request: { method: string; path: string; body: unknown }) => FakeAnswer | undefined
) {
  const requests: Array<{ method: string; path: string; body: unknown }> = [];
  const fetch = vi.fn(async (input: string | URL | Request, init?: RequestInit) => {
    let method = init?.method ?? "GET";
    let path = String(input);
    let text = typeof init?.body === "string" ? init.body : "";
    if (typeof input === "object" && "method" in input) {
      const url = new URL(input.url);
      method = input.method;
      path = `${url.pathname}${url.search}`;
      text = await input.clone().text();
    }
    const request = { method, path, body: text ? JSON.parse(text) : undefined };
    requests.push(request);
    const answer = respond(request) ?? { status: 404, body: { error: "not found" } };
    const empty = answer.body === undefined || answer.status === 204;
    return new Response(empty ? null : JSON.stringify(answer.body), {
      status: answer.status,
      headers: {
        ...(empty ? {} : { "Content-Type": "application/json" }),
        ...answer.headers,
      },
    });
  });
  vi.stubGlobal("fetch", fetch);
  return { fetch, requests };
}

/**
 * A create page's button that would refuse to create: it stays pressable, and
 * the sentence beside it says what is still needed.
 */
export function expectHeld(button: HTMLElement): void {
  if (button.matches(":disabled") && button.getAttribute("aria-busy") === "true") {
    throw new Error("The button is pending, not held.");
  }
  const described = (button.getAttribute("aria-describedby") ?? "")
    .split(/\s+/)
    .filter(Boolean)
    .map((id) => document.getElementById(id)?.textContent?.trim() ?? "")
    .join(" ");
  if (!described)
    throw new Error(`"${button.textContent}" is not held: nothing says what is needed.`);
}

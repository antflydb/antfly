import { test as base, expect } from "@playwright/test";

/** A request to one of Antfly's APIs, or to the health check. */
function isApiRequest(url: URL): boolean {
  return /^\/(db|ai|ml|auth)\/v1(\/|$)/.test(url.pathname) || url.pathname.endsWith("/healthz");
}

/**
 * The specs' `test`. A request to the API that no mock of the test answers is
 * answered with 501, and fails the test with its method and path. A mock that
 * answers only some requests passes the others on with `route.fallback()`.
 */
export const test = base.extend<{ unansweredRequests: string[] }>({
  unansweredRequests: [
    async ({ context }, use) => {
      const unanswered: string[] = [];
      await context.route(isApiRequest, (route) => {
        const request = route.request();
        const url = new URL(request.url());
        const line = `${request.method()} ${url.pathname}${url.search}`;
        unanswered.push(line);
        return route.fulfill({ status: 501, json: { error: `No mock answers ${line}` } });
      });
      await use(unanswered);
      expect(unanswered, "API requests that no mock answered").toEqual([]);
    },
    { auto: true },
  ],
});

export { expect };

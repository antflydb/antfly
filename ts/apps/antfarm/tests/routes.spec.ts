import type { Page } from "@playwright/test";
import { expect, test } from "./fixtures";

/**
 * The shell: every moved address answers with a redirect to its new route, the
 * removed routes land on Tables, and the sidebar and breadcrumb follow the
 * address. The API is mocked, as in the other suites.
 */

async function installApiMocks(page: Page) {
  await page.addInitScript(() => {
    window.__ANTFARM_CONFIG__ = { authMode: "external" };
  });
  await page.route("**/healthz", (route) => route.fulfill({ json: { status: "ok" } }));
  await page.route("**/ai/v1/models", (route) =>
    route.fulfill({ json: { allow_downloads: false } })
  );
  await page.route("**/ai/v1/_antfarm/readers", (route) =>
    route.fulfill({ json: { apple_ocr: { available: false } } })
  );
  await page.route("**/db/v1/**", async (route) => {
    const url = new URL(route.request().url());
    if (url.pathname === "/db/v1/status") {
      await route.fulfill({ json: { health: "healthy", auth_enabled: false } });
    } else if (url.pathname === "/db/v1/tables") {
      await route.fulfill({ json: [{ name: "docs" }, { name: "archive" }] });
    } else if (/\/db\/v1\/tables\/[^/]+\/indexes$/.test(url.pathname)) {
      await route.fulfill({ json: [] });
    } else if (/^\/db\/v1\/tables\/[^/]+$/.test(url.pathname)) {
      await route.fulfill({
        json: { name: decodeURIComponent(url.pathname.split("/").pop() ?? "") },
      });
    } else if (/^\/db\/v1\/tables\/[^/]+\/query$/.test(url.pathname)) {
      await route.fulfill({
        json: { responses: [{ hits: { total: { value: 0, relation: "exact" }, hits: [] } }] },
      });
    } else if (/^\/db\/v1\/tables\/[^/]+\/privacy$/.test(url.pathname)) {
      await route.fulfill({ json: { configured: false } });
    } else if (url.pathname === "/db/v1/connections") {
      await route.fulfill({ json: { connections: [] } });
    } else if (url.pathname === "/db/v1/connections/chatgpt/accounts") {
      await route.fulfill({ json: { accounts: [] } });
    } else {
      await route.fallback();
    }
  });
}

function address(page: Page): string {
  const url = new URL(page.url());
  return `${url.pathname}${url.search}`;
}

/**
 * True when `url` is at the path of `expected` and its query string holds
 * everything `expected` has. A page may add its own defaults to the query.
 */
function isAt(url: URL, expected: string): boolean {
  const want = new URL(expected, url.origin);
  if (url.pathname !== want.pathname) return false;
  return [...want.searchParams].every(([name, value]) => url.searchParams.get(name) === value);
}

const moved = [
  ["/create", "/tables/new"],
  ["/tables/docs?section=overview", "/tables/docs"],
  ["/tables/docs?section=indexes", "/tables/docs/indexes"],
  ["/tables/docs?section=schema", "/tables/docs/settings"],
  ["/tables/docs?section=semantic", "/tables/docs/search"],
  ["/tables/docs?section=faceted", "/tables/docs/search/component"],
  ["/tables/docs?section=graph", "/tables/docs/graph-index"],
  ["/tables/docs?section=time-series", "/tables/docs/time-series"],
  ["/tables/docs?section=bulk", "/tables/docs/documents/upload"],
  ["/tables/docs?section=document-builder", "/tables/docs/documents/new"],
  ["/tables/docs?section=artifacts", "/tables/docs/artifacts"],
  ["/tables/docs?section=privacy", "/tables/docs/privacy"],
  ["/tables/docs?section=reprocess", "/tables/docs/reprocess/new"],
  ["/tables/docs?section=nothing", "/tables/docs"],
  ["/data/playground/chat?table=docs", "/tables/docs/ask"],
  ["/data/playground/rag?table=docs", "/tables/docs/ask/pipeline"],
  ["/data/playground/evals?table=docs", "/tables/docs/evals"],
  ["/data/playground/embed?table=docs", "/tables/docs/explore/embeddings"],
  ["/data/playground/rerank?table=docs", "/tables/docs/explore/reranking"],
  ["/data/playground/chunk?table=docs", "/tables/docs/explore/chunking"],
  ["/data/playground/chat", "/"],
  ["/inference/models", "/models"],
  ["/inference/gateway?model=embedders%2Fnew", "/gateway?model=embedders%2Fnew"],
  ["/inference/playground/chunk", "/playground/chunk"],
  ["/inference/playground/extract", "/playground/extract"],
  ["/inference/playground/rerank", "/playground/rerank"],
  ["/inference/playground/kg", "/playground/knowledge-graph"],
  ["/inference/playground/embed", "/playground/embed"],
  ["/inference/playground/read?model=a&connection=b", "/playground/read?model=a&connection=b"],
  ["/inference/playground/transcribe", "/playground/transcribe"],
  ["/inference/playground/rewrite", "/models"],
  ["/retrieval", "/?open=search"],
  ["/retrieval/search", "/?open=search"],
  ["/retrieval/ask", "/?open=ask"],
  ["/retrieval/evaluate", "/?open=evals"],
  ["/retrieval/graph", "/?open=graphIndex"],
  ["/retrieval/graph?table=docs", "/tables/docs/graph-index"],
  ["/ingest", "/?open=uploadDocuments"],
  ["/ingest/upload", "/?open=uploadDocuments"],
  ["/ingest/manual", "/?open=addDocument"],
  ["/ingest/artifacts", "/?open=artifacts"],
  ["/ingest/reprocess", "/?open=reprocess"],
  ["/ingest/reprocess?table=docs", "/tables/docs/reprocess/new"],
  ["/sql?statement=SELECT+1", "/sql?statement=SELECT+1"],
] as const;

const removed = ["/data/playground/unknown"] as const;

test.describe("addresses", () => {
  test.beforeEach(async ({ page }) => {
    await installApiMocks(page);
  });

  // Each address loads the app afresh, so each is a test of its own, with a test's time to load.
  for (const [from, to] of moved) {
    test(`the moved address ${from} redirects to ${to}`, async ({ page }) => {
      await page.goto(from);
      await expect(page, `${from} leads to ${to}`).toHaveURL((url) => isAt(url, to));
    });
  }

  test("a removed route lands on Tables", async ({ page }) => {
    for (const from of removed) {
      await page.goto(from);
      await expect.poll(() => address(page), { message: `${from} lands on Tables` }).toBe("/");
      expect(new URL(page.url()).search).toBe("");
    }
    await expect(page.getByRole("heading", { name: "Tables" })).toBeVisible();
  });
});

test.describe("the shell", () => {
  test.beforeEach(async ({ page }) => {
    await installApiMocks(page);
  });

  test("the sidebar is scoped to the instance or to one table", async ({ page }) => {
    await page.goto("/");
    const sidebar = page.locator('[data-sidebar="sidebar"]').first();
    await expect(sidebar.getByRole("link", { name: "Graph query" })).toBeVisible();
    await expect(sidebar.getByRole("link", { name: "Runtime profile" })).toBeVisible();
    await expect(sidebar.getByRole("link", { name: "Overview" })).toHaveCount(0);

    await page.goto("/tables/docs/search");
    await expect(sidebar.getByRole("link", { name: "All tables" })).toBeVisible();
    await expect(sidebar.getByRole("link", { name: "Search", exact: true })).toHaveAttribute(
      "aria-current",
      "page"
    );
    await expect(sidebar.getByRole("link", { name: "Graph query" })).toHaveCount(0);
    await expect(page.getByRole("navigation", { name: "breadcrumb" })).toHaveText(
      /Tables.*docs.*Search/
    );

    await sidebar.getByRole("link", { name: "Answer pipeline" }).click();
    await expect.poll(() => address(page)).toBe("/tables/docs/ask/pipeline");
    await sidebar.getByRole("link", { name: "All tables" }).click();
    await expect.poll(() => address(page)).toBe("/");
  });

  test("the table switcher keeps the current page", async ({ page }) => {
    await page.goto("/tables/docs/indexes");
    await page.locator('[data-sidebar="sidebar"]').first().getByRole("combobox").click();
    await page.getByRole("option", { name: "archive" }).click();
    await expect.poll(() => address(page)).toBe("/tables/archive/indexes");
  });

  test("at phone width the sidebar closes when a link in it is followed", async ({ page }) => {
    await page.setViewportSize({ width: 390, height: 844 });
    await page.goto("/");
    await page.getByRole("button", { name: "Toggle Sidebar" }).click();
    const sheet = page.getByRole("dialog");
    await expect(sheet.getByRole("link", { name: "SQL" })).toBeVisible();
    await sheet.getByRole("link", { name: "SQL" }).click();
    await expect.poll(() => address(page)).toBe("/sql");
    await expect(page.getByRole("dialog")).toHaveCount(0);

    // The table switcher changes the page from code, and closes the sheet too.
    await page.goto("/tables/docs/indexes");
    await page.getByRole("button", { name: "Toggle Sidebar" }).click();
    await page.getByRole("dialog").getByRole("combobox").click();
    await page.getByRole("option", { name: "archive" }).click();
    await expect.poll(() => address(page)).toBe("/tables/archive/indexes");
    await expect(page.locator('[data-sidebar="sidebar"][data-mobile="true"]')).toHaveCount(0);
  });

  test("the command palette opens a page by its own route", async ({ page }) => {
    await page.goto("/tables/docs");
    await page.getByRole("button", { name: "Open the command palette" }).click();
    const palette = page.getByRole("dialog");
    await expect(palette.getByRole("option", { name: "Upload documents" })).toBeVisible();
    await expect(palette.getByRole("option", { name: "Graph Retrieval" })).toHaveCount(0);
    await palette.getByRole("option", { name: "Eval sets" }).click();
    await expect.poll(() => address(page)).toBe("/tables/docs/evals");
  });

  test("the command palette finds pages by their sidebar group's name", async ({ page }) => {
    await page.goto("/tables/docs");
    await page.getByRole("button", { name: "Open the command palette" }).click();
    const palette = page.getByRole("dialog");
    const input = palette.getByRole("combobox");

    await input.fill("playground");
    await expect(palette.getByRole("option")).toHaveText([
      "Chunk text",
      "Extract",
      "Rerank",
      "Knowledge graph",
      "Embed",
      "Read image",
      "Transcribe",
    ]);

    // An entry named with the text comes before the pages of the group "Table".
    await input.fill("table");
    const currentTable = palette.locator("[cmdk-group]", { hasText: "Current table: docs" });
    await expect(currentTable.getByRole("option")).toHaveText([
      "Reprocess table",
      "Overview",
      "Indexes",
      "Artifacts",
      "Privacy",
      "Settings",
    ]);

    await input.fill("playground");
    await palette.getByRole("option", { name: "Embed" }).click();
    await expect.poll(() => address(page)).toBe("/playground/embed");
  });
});

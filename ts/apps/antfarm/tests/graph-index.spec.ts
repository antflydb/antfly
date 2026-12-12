import type { Page } from "@playwright/test";
import { expect, test } from "./fixtures";
import { breadcrumb, content, installTablesApi } from "./tables-api";

/**
 * Graph index, end to end. The API is mocked: it answers a traversal with the
 * documents below, and keeps every request it was sent.
 */

const PAPERS = {
  documents: 3,
  indexes: {
    full_text_index_v0: { type: "full_text" },
    citations: { type: "graph", edge_types: [{ name: "cites" }] },
  },
};

const FIRST = {
  from: { key: "paper-a" },
  to: { key: "paper-b" },
  direction: "out",
  type: "cites",
  weight: 0.9,
};
const SECOND = {
  from: { key: "paper-b" },
  to: { key: "paper-d" },
  direction: "out",
  type: "cites",
  weight: 0.8,
};

const TRAVERSAL = {
  kind: "nodes",
  nodes: [
    {
      key: "paper-b",
      depth: 1,
      document: { title: "Snow melt and flow" },
      path: [{ key: "paper-a" }, { key: "paper-b" }],
      path_edges: [FIRST],
    },
    {
      key: "paper-d",
      depth: 2,
      document: { title: "A history of the port" },
      path: [{ key: "paper-a" }, { key: "paper-b" }, { key: "paper-d" }],
      path_edges: [FIRST, SECOND],
    },
  ],
  stats: { returned_items: 2, truncated: false },
};

async function install(page: Page) {
  const api = await installTablesApi(page, {
    papers: structuredClone(PAPERS),
    docs: { documents: 1, indexes: { full_text_index_v0: { type: "full_text" } } },
  });
  const asked: Array<Record<string, unknown>> = [];
  await page.route("**/db/v1/tables/papers/query", (route) => {
    const body = route.request().postDataJSON() as {
      count?: boolean;
      graph_queries?: Record<string, Record<string, unknown>>;
    };
    if (body.count === true) return route.fallback();
    if (!body.graph_queries) {
      return route.fulfill({
        json: {
          responses: [
            {
              status: 200,
              hits: {
                total: { value: 2, relation: "exact" },
                hits: [
                  { _id: "paper-a", _score: 1, _source: { title: "Rivers of the north" } },
                  { _id: "paper-b", _score: 1, _source: {} },
                ],
              },
            },
          ],
        },
      });
    }
    const query = body.graph_queries.explorer ?? {};
    asked.push(query);
    return route.fulfill({
      json: { responses: [{ status: 200, graph_results: { explorer: TRAVERSAL } }] },
    });
  });
  return { ...api, asked };
}

test("a graph index is traversed from a sample and read as a graph and as tables", async ({
  page,
}) => {
  const api = await install(page);
  await page.goto("/tables/papers/graph-index");
  await expect(breadcrumb(page)).toHaveText(/Tables.*papers.*Graph index/);
  await expect(content(page).getByRole("heading", { level: 1, name: "Graph index" })).toBeVisible();
  const run = content(page).getByRole("button", { name: "Run query" });
  await expect(run).toBeDisabled();

  // The first documents of the table are offered as samples; one fills Start key.
  await content(page).getByRole("button", { name: "Load sample: Rivers of the north" }).click();
  await expect(content(page).getByLabel("Start key")).toHaveValue("paper-a");
  await content(page).getByLabel("Start key").press("ControlOrMeta+Enter");

  // The first view is the drawn graph with what is known about a document and the edges.
  await expect(content(page).locator('[data-slot="graph-view"]')).toBeVisible();
  await expect(content(page).locator(".react-flow__node")).toHaveCount(3);
  const edges = content(page).getByRole("list", { name: "Edges" });
  await expect(edges.getByRole("listitem")).toHaveCount(2);
  await expect(edges).toContainText("Snow melt and flow to A history of the port");
  await expect(content(page).getByText("3 nodes and 2 edges.").first()).toBeVisible();
  await expect(page).toHaveURL(/\/tables\/papers\/graph-index\?index=citations&start=paper-a$/);
  expect(api.asked[0]).toMatchObject({
    index: "citations",
    traverse: { start: { keys: ["paper-a"] }, max_depth: 2, limit: 100, include_paths: true },
  });

  await content(page).locator(".react-flow__node").filter({ hasText: "A history" }).click();
  await expect(content(page).getByRole("heading", { name: "A history of the port" })).toBeVisible();

  await content(page).getByRole("radio", { name: "Table" }).click();
  await expect(page).toHaveURL(/start=paper-a&view=table$/);
  const nodes = content(page).getByRole("table", { name: "Nodes" });
  await expect(nodes.getByRole("row")).toHaveCount(4);
  await expect(nodes).toContainText("Snow melt and flow");
  await expect(content(page).getByRole("table", { name: "Edges" }).getByRole("row")).toHaveCount(3);

  // The address holds the request and the view. Opening it fills the form in
  // and sends nothing until the person runs the query.
  await page.reload();
  await expect(content(page).getByLabel("Start key")).toHaveValue("paper-a");
  await page.waitForTimeout(400);
  expect(api.asked).toHaveLength(1);
  await content(page).getByRole("button", { name: "Run query" }).click();
  await expect(content(page).getByRole("table", { name: "Nodes" })).toBeVisible();
  expect(api.asked).toHaveLength(2);
  expect(api.errors).toEqual([]);
});

test("running a graph again keeps the pan and zoom the person chose", async ({ page }) => {
  const api = await install(page);
  await page.goto("/tables/papers/graph-index?index=citations&start=paper-a");
  await content(page).getByRole("button", { name: "Run query" }).click();
  const viewport = content(page).locator(".react-flow__viewport");
  await expect(content(page).locator(".react-flow__node")).toHaveCount(3);
  // The first graph is fitted to the frame once.
  await page.waitForTimeout(600);
  const fitted = await viewport.getAttribute("style");
  const pane = content(page).locator(".react-flow__pane");
  const box = await pane.boundingBox();
  if (!box) throw new Error("the graph has no pane");
  await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2);
  await page.mouse.wheel(0, -400);
  await page.waitForTimeout(400);
  const zoomed = await viewport.getAttribute("style");
  expect(zoomed).not.toBe(fitted);

  await content(page).locator(".react-flow__node").first().click();
  await content(page).getByRole("button", { name: "Run query" }).click();
  await expect.poll(() => api.asked.length).toBe(2);
  await page.waitForTimeout(600);
  expect(await viewport.getAttribute("style")).toBe(zoomed);
  expect(api.errors).toEqual([]);
});

test("a table with no graph index says so and offers Create index", async ({ page }) => {
  const api = await install(page);
  await page.goto("/tables/docs/graph-index");
  await expect(
    content(page).getByText(
      "This table has no graph index. A graph index holds the edges between documents."
    )
  ).toBeVisible();
  await expect(content(page).getByRole("button", { name: "Run query" })).toHaveCount(0);
  await content(page).getByRole("link", { name: "Create index" }).click();
  await expect(page).toHaveURL(/\/tables\/docs\/indexes\/new$/);
  expect(api.errors).toEqual([]);
});

test("Graph index fits a phone in every view", async ({ page }) => {
  const api = await install(page);
  await page.setViewportSize({ width: 390, height: 844 });
  for (const view of ["", "&view=table", "&view=raw"]) {
    await page.goto(`/tables/papers/graph-index?index=citations&start=paper-a${view}`);
    await content(page).getByRole("button", { name: "Run query" }).click();
    await expect(content(page).getByRole("radio", { name: "Raw" })).toBeVisible();
    const overflow = await page.evaluate(
      () => document.documentElement.scrollWidth - document.documentElement.clientWidth
    );
    expect(overflow, `view ${view || "graph"}`).toBeLessThanOrEqual(1);
  }
  expect(api.errors).toEqual([]);
});

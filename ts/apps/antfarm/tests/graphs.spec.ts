import type { Page } from "@playwright/test";
import { expect, test } from "./fixtures";
import { breadcrumb, content, installTablesApi } from "./tables-api";

/**
 * Graphs and Graph query, end to end. The API is mocked: it keeps the graphs in
 * the test, answers a query with one row that holds a relationship, refuses a
 * statement that contains "LIMT" with a diagnostic, and keeps every query it
 * was sent.
 */

const DEFINITION = {
  labels: [{ name: "Paper", table: "papers" }],
  relationships: [
    {
      name: "CITES",
      index: "citations",
      source_label: "Paper",
      target_label: "Paper",
      stored_type: "cites",
    },
  ],
};

const node = (key: string) => ({
  type: "node",
  value: {
    identity: { table: "papers", key },
    labels: ["Paper"],
    properties: { type: "map", value: { title: { type: "string", value: `Title ${key}` } } },
  },
});

async function install(page: Page, initial: Record<string, unknown> = { citations: DEFINITION }) {
  const api = await installTablesApi(page, {
    papers: {
      documents: 2,
      indexes: {
        full_text_index_v0: { type: "full_text" },
        citations: { type: "graph", edge_types: [{ name: "cites" }] },
      },
    },
  });
  const graphs = new Map(
    Object.entries(initial).map(([name, definition], at) => [
      name,
      { graph_id: `${at + 1}`, revision: "1", name, definition },
    ])
  );
  const asked: Array<{ graph: string; query: string }> = [];
  await page.route("**/db/v1/graphs", (route) => route.fulfill({ json: [...graphs.values()] }));
  await page.route("**/db/v1/graphs/*/query", (route) => {
    const graph = decodeURIComponent(new URL(route.request().url()).pathname.split("/")[4] ?? "");
    const body = route.request().postDataJSON() as { query: string };
    asked.push({ graph, query: body.query });
    if (/LIMT/.test(body.query)) {
      return route.fulfill({
        status: 400,
        json: {
          code: "InvalidCypherSyntax",
          message: "unexpected Cypher token",
          span: { start: body.query.indexOf("LIMT"), end: body.query.indexOf("LIMT") + 4 },
          write_outcome: "not_started",
        },
      });
    }
    const explain = /^(EXPLAIN|PROFILE)/i.test(body.query);
    return route.fulfill({
      json: {
        wire_version: 1,
        columns: explain ? [] : ["a", "b"],
        rows: explain ? [] : [[node("paper-a"), node("paper-b")]],
        plan: [{ operation: "match" }],
        read_only: true,
        stats: { explored_edges: 1, mutations: 0 },
        graph_incarnation: "1",
        graph_revision: "1",
        complete: true,
      },
    });
  });
  await page.route("**/db/v1/graphs/*", async (route) => {
    const request = route.request();
    const name = decodeURIComponent(new URL(request.url()).pathname.split("/")[4] ?? "");
    const held = graphs.get(name);
    if (request.method() === "GET") {
      return held ? route.fulfill({ json: held }) : route.fulfill({ status: 404, json: {} });
    }
    if (request.method() === "POST") {
      const created = { graph_id: "9", revision: "1", name, definition: request.postDataJSON() };
      graphs.set(name, created);
      return route.fulfill({ status: 201, json: created });
    }
    if (request.method() === "PUT" && held) {
      const next = {
        ...held,
        revision: String(Number(held.revision) + 1),
        definition: (request.postDataJSON() as { definition: unknown }).definition,
      };
      graphs.set(name, next);
      return route.fulfill({ json: next });
    }
    if (request.method() === "DELETE") {
      graphs.delete(name);
      return route.fulfill({ status: 204, body: "" });
    }
    return route.fallback();
  });
  return { ...api, graphs, asked };
}

test("a graph is created, read, changed and dropped", async ({ page }) => {
  const api = await install(page, {});
  await page.goto("/graphs");
  await expect(breadcrumb(page)).toHaveText(/Graphs/);
  await expect(content(page).getByText(/No graphs yet\./)).toBeVisible();
  await content(page).getByRole("link", { name: "Create graph" }).click();
  await expect(page).toHaveURL(/\/graphs\/new$/);

  await content(page).getByLabel("Graph name").fill("citations");
  await content(page).getByLabel("Label", { exact: true }).fill("Paper");
  await content(page).getByLabel("Document table").fill("papers");
  await content(page).getByRole("button", { name: "Create graph" }).click();
  await expect(page).toHaveURL(/\/graphs\/citations$/);
  await expect(content(page).getByRole("heading", { level: 1, name: "citations" })).toBeVisible();
  await expect(content(page).getByRole("table", { name: "Node labels" })).toContainText("Paper");

  await content(page).getByRole("button", { name: "Check graph" }).click();
  await expect(content(page).getByText(/Ready at revision 1/)).toBeVisible();

  await content(page).getByRole("link", { name: "Settings" }).click();
  await expect(page).toHaveURL(/\/graphs\/citations\/settings$/);
  await content(page).getByLabel("Label", { exact: true }).fill("Article");
  await content(page).getByRole("button", { name: "Save definition" }).click();
  await expect.poll(() => api.graphs.get("citations")?.revision).toBe("2");

  await content(page).getByRole("button", { name: "Drop graph" }).click();
  const dialog = page.getByRole("alertdialog");
  await expect(dialog).toContainText("Drop graph citations?");
  await dialog.getByRole("button", { name: "Drop graph" }).click();
  await expect(page).toHaveURL(/\/graphs$/);
  await expect(content(page).getByText(/No graphs yet\./)).toBeVisible();
  expect(api.errors).toEqual([]);
});

test("a query is run with Cmd or Ctrl+Enter and read as a table, a graph, Raw and a plan", async ({
  page,
}) => {
  const api = await install(page);
  await page.goto("/graphs/citations");
  await content(page).getByRole("link", { name: "Query graph" }).click();
  await expect(page).toHaveURL(/\/graph-query\?graph=citations$/);
  await expect(content(page).getByRole("heading", { level: 1, name: "Graph query" })).toBeVisible();
  await expect(content(page).getByRole("table", { name: "Relationship types" })).toContainText(
    "CITES"
  );
  expect(api.asked).toEqual([]);

  await content(page).getByLabel("Statement").fill("MATCH (a)-[:CITES]->(b) RETURN a, b");
  await content(page).getByLabel("Statement").press("ControlOrMeta+Enter");
  const rows = content(page).getByRole("table", { name: "Rows" });
  await expect(rows.getByRole("row")).toHaveCount(2);
  expect(api.asked.map((sent) => sent.query)).toEqual([
    "EXPLAIN MATCH (a)-[:CITES]->(b) RETURN a, b",
    "MATCH (a)-[:CITES]->(b) RETURN a, b",
  ]);
  await expect(content(page).getByText("Edges explored")).toBeVisible();

  await rows.getByRole("button", { name: ":Paper paper-a" }).click();
  await expect(content(page).getByRole("heading", { name: "Node paper-a" })).toBeVisible();

  await content(page).getByRole("radio", { name: "Graph" }).click();
  await expect(page).toHaveURL(/view=graph/);
  // Expanding adds to the drawing in place: it keeps where the drawing was moved to.
  const drawing = content(page).getByRole("img", { name: "Graph of the result" });
  await content(page).getByRole("button", { name: "Move right" }).click();
  const moved = await drawing.getAttribute("viewBox");
  await content(page).getByRole("button", { name: "Expand neighbors" }).click();
  await expect(content(page).getByText(/Up to 50 rows of neighbors were added/)).toBeVisible();
  expect(await drawing.getAttribute("viewBox")).toBe(moved);

  await content(page).getByRole("radio", { name: "Raw" }).click();
  await expect(page).toHaveURL(/view=raw/);
  await expect(content(page).getByRole("group", { name: "Response" })).toContainText(
    '"graph_revision": "1"'
  );

  await content(page).getByRole("button", { name: "Explain statement" }).click();
  await expect(page).toHaveURL(/view=plan/);
  await expect(content(page).getByText('"operation": "match"')).toBeVisible();
  expect(api.asked.at(-1)?.query).toBe("EXPLAIN MATCH (a)-[:CITES]->(b) RETURN a, b");
  expect(api.errors).toEqual([]);
});

test("a sample statement of the graph is loaded and run", async ({ page }) => {
  const api = await install(page);
  await page.goto("/graph-query?graph=citations");
  await content(page).getByRole("button", { name: "Load sample", exact: true }).click();
  await page.getByRole("menuitem", { name: /Relationships of type CITES/ }).click();
  await expect(content(page).getByLabel("Statement")).toHaveValue(
    "MATCH (a:`Paper`)-[r:`CITES`]->(b:`Paper`) RETURN a, r, b LIMIT 25"
  );
  expect(api.asked).toEqual([]);
  await content(page).getByRole("button", { name: "Run query" }).click();
  await expect(content(page).getByRole("table", { name: "Rows" })).toBeVisible();
  expect(api.asked.at(-1)?.query).toBe(
    "MATCH (a:`Paper`)-[r:`CITES`]->(b:`Paper`) RETURN a, r, b LIMIT 25"
  );
});

test("a refused statement shows the server's diagnostic as data", async ({ page }) => {
  const api = await install(page);
  await page.goto("/graph-query?graph=citations");
  await content(page).getByLabel("Statement").fill("MATCH (n) RETURN n LIMT 2");
  await content(page).getByRole("button", { name: "Run query" }).click();
  await expect(content(page).getByRole("alert")).toContainText("Unable to run this query");
  await expect(content(page).getByRole("group", { name: "Server diagnostic" })).toContainText(
    "At line 1, column 20 of the statement."
  );
  expect(api.errors.filter((error) => !/400/.test(error))).toEqual([]);
});

test("with no graphs, Graph query offers Create graph in place of the request", async ({
  page,
}) => {
  await install(page, {});
  await page.goto("/graph-query");
  await expect(content(page).getByText(/This instance has no graphs to query/)).toBeVisible();
  await expect(content(page).getByRole("link", { name: "Create graph" })).toBeVisible();
  await expect(content(page).getByRole("button", { name: "Run query" })).toHaveCount(0);
});

for (const viewport of [
  { width: 1440, height: 900 },
  { width: 390, height: 844 },
]) {
  test(`the graph pages do not overflow at ${viewport.width}`, async ({ page }) => {
    await install(page);
    await page.setViewportSize(viewport);
    for (const path of [
      "/graphs",
      "/graphs/new",
      "/graphs/citations",
      "/graphs/citations/settings",
      "/graph-query?graph=citations",
    ]) {
      await page.goto(path);
      await expect(content(page).getByRole("heading", { level: 1 })).toBeVisible();
      const overflow = await page.evaluate(
        () => document.documentElement.scrollWidth - document.documentElement.clientWidth
      );
      expect(overflow, path).toBeLessThanOrEqual(0);
    }
  });
}

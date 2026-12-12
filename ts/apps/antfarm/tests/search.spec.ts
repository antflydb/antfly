import type { Page } from "@playwright/test";
import { expect, test } from "./fixtures";
import { breadcrumb, content, installTablesApi } from "./tables-api";

/**
 * Search and Search component, end to end. The API is mocked: it answers a
 * search with the documents below, and keeps every request it was sent.
 */

const DOCS = {
  documents: 3,
  schema: {
    version: 1,
    default_type: "article",
    document_schemas: {
      article: {
        schema: {
          type: "object",
          properties: {
            title: { type: "string" },
            category: { type: "string" },
            words: { type: "integer" },
          },
        },
      },
    },
  },
  indexes: {
    full_text_index_v1: { type: "full_text" },
    by_meaning: { type: "embeddings", embedder: { provider: "ollama", model: "all-minilm" } },
  },
};

const HITS = [
  { _id: "river-1", _score: 2.5, _source: { title: "Cold river", category: "river", words: 120 } },
  { _id: "hill-2", _score: 1.25, _source: { title: "Green hill", category: "hill", words: 80 } },
  { _id: "river-3", _score: 0.5, _source: { title: "Wide river", category: "river", words: 95 } },
];

async function install(page: Page) {
  const api = await installTablesApi(page, { docs: structuredClone(DOCS) });
  const searches: Array<Record<string, unknown>> = [];
  const described: Array<Record<string, unknown>> = [];
  const state = { refuse: false, hold: null as null | Promise<void> };
  await page.route("**/db/v1/tables/docs/query", async (route) => {
    const body = route.request().postDataJSON() as Record<string, unknown>;
    // Tables counts a table's documents with a query that returns none.
    if (body.count === true) return route.fallback();
    searches.push(body);
    if (state.hold) await state.hold;
    if (state.refuse) {
      return route.fulfill({
        status: 422,
        json: { status: 422, error: "unsupported_query_request", message: "unsupported filter" },
      });
    }
    const text = JSON.stringify(body);
    const hits = text.includes("nothing") ? [] : HITS.slice(0, (body.limit as number) ?? 10);
    return route.fulfill({
      json: {
        responses: [
          {
            hits: { total: { value: hits.length, relation: "exact" }, hits },
            took: 3,
            status: 200,
            ...(body.aggregations
              ? {
                  aggregations: {
                    by_category: {
                      buckets: [
                        { key: "river", doc_count: 2 },
                        { key: "hill", doc_count: 1 },
                      ],
                    },
                  },
                }
              : {}),
            ...(body.profile ? { profile: { shards: { total: 1, successful: 1 } } } : {}),
          },
        ],
      },
    });
  });
  // The working component of Search component asks for its results and its facets together.
  const componentQueries: Array<Record<string, unknown>> = [];
  await page.route("**/db/v1/query", (route) => {
    const lines = (route.request().postData() ?? "")
      .split("\n")
      .filter(Boolean)
      .map((line) => JSON.parse(line) as Record<string, unknown>);
    componentQueries.push(...lines);
    return route.fulfill({
      json: {
        responses: lines.map(() => ({
          hits: { total: { value: HITS.length, relation: "exact" }, hits: HITS },
          took: 2,
          status: 200,
        })),
      },
    });
  });
  await page.route("**/db/v1/agents/query-builder", (route) => {
    described.push(route.request().postDataJSON() as Record<string, unknown>);
    return route.fulfill({
      json: {
        query: { term: "river", field: "category" },
        explanation: "Keeps the documents whose category is river.",
        confidence: 0.9,
        warnings: [],
      },
    });
  });
  return { ...api, searches, described, componentQueries, state };
}

function results(page: Page) {
  return content(page).getByRole("list", { name: "Results" });
}

test("a search is filled in, run, read in every view and exported", async ({ page }) => {
  const api = await install(page);
  await page.goto("/tables/docs/search");
  await expect(breadcrumb(page)).toHaveText(/Tables.*docs.*Search/);
  await expect(content(page).getByRole("heading", { level: 1, name: "Search" })).toBeVisible();
  await expect(
    content(page).getByText("Run the search to see the documents it matches.")
  ).toBeVisible();
  // The run button is the page's one solid button.
  await expect(content(page).locator('button[type="submit"]')).toHaveText("Run search");

  await content(page).getByLabel("Query", { exact: true }).fill("river");
  const must = content(page).getByRole("group", { name: "Must match" });
  await must.getByRole("button", { name: "Add condition" }).click();
  await expect(content(page).getByText("Enter a value for every filter condition.")).toBeVisible();
  await must.getByLabel("Text").fill("river");
  // The fields of the schema are offered, each with its type on hover.
  const chip = must.getByRole("button", { name: "Test field category" });
  await expect(chip).toHaveAttribute("title", "string");
  await chip.click();
  await expect(must.getByLabel("Field", { exact: true })).toHaveValue("category");
  await content(page).getByRole("button", { name: "Add aggregation" }).click();
  const aggregations = content(page).getByRole("list", { name: "Aggregations" });
  await aggregations.getByLabel("Name").fill("by_category");
  await aggregations.getByLabel("Field", { exact: true }).fill("category");
  await content(page).getByLabel("Include a trace of how the search was run").check();

  // Cmd or Ctrl with Enter, anywhere in the request, runs it.
  await must.getByLabel("Text").press("ControlOrMeta+Enter");
  await expect(results(page).getByRole("listitem")).toHaveCount(3);
  expect(api.searches).toEqual([
    {
      full_text_search: { query: "river" },
      filter_query: { must: { conjuncts: [{ match: "river", field: "category" }] } },
      aggregations: { by_category: { type: "terms", field: "category", size: 10 } },
      limit: 10,
      profile: true,
    },
  ]);
  await expect(
    content(page).getByText("3 of 3 matching documents, in 3 ms.").first()
  ).toBeVisible();
  await expect(content(page).getByRole("heading", { name: "by_category" })).toBeVisible();
  // The aggregations, the documents and the trace are shown together.
  await expect(content(page).getByRole("group", { name: "Trace" })).toContainText('"successful"');
  // The condition that was typed into keeps the focus through the run.
  await expect(must.getByLabel("Text")).toBeFocused();

  const url = new URL(page.url());
  expect(url.searchParams.get("q")).toBe("river");
  expect(url.searchParams.get("trace")).toBe("1");

  await results(page).getByText("Fields of river-1").click();
  await expect(results(page).getByText("Cold river").first()).toBeVisible();

  const view = content(page).getByRole("radiogroup", { name: "Results view" });
  await view.getByRole("radio", { name: "Table" }).click();
  await expect(content(page).getByRole("table", { name: "Results" })).toBeVisible();
  await expect(page).toHaveURL(/view=table/);
  const download = page.waitForEvent("download");
  await content(page).getByRole("button", { name: "Export results as CSV" }).click();
  expect((await download).suggestedFilename()).toMatch(/^search-results-\d+\.csv$/);

  await view.getByRole("radio", { name: "Raw" }).click();
  await expect(content(page).getByRole("group", { name: "Response" })).toContainText('"river-1"');
  await expect(content(page).getByRole("group", { name: "Request" })).toContainText('"profile"');
  await expect(page).toHaveURL(/view=raw/);
  // Changing the view asks the server nothing.
  expect(api.searches).toHaveLength(1);

  // The page loaded again fills the request in from the address, and sends
  // nothing until the person runs it.
  await page.reload();
  await expect(content(page).getByLabel("Query", { exact: true })).toHaveValue("river");
  await expect(
    content(page).getByRole("group", { name: "Must match" }).getByLabel("Text")
  ).toHaveValue("river");
  await expect(
    content(page).getByRole("list", { name: "Aggregations" }).getByLabel("Name")
  ).toHaveValue("by_category");
  await page.waitForTimeout(400);
  expect(api.searches).toHaveLength(1);
  await content(page).getByRole("button", { name: "Run search" }).click();
  await expect(content(page).getByRole("group", { name: "Response" })).toContainText(
    '"successful"'
  );
  expect(api.searches).toHaveLength(2);
  expect(api.searches[1]).toEqual(api.searches[0]);
  expect(api.errors).toEqual([]);
});

test("a request is edited as JSON and taken back into the form", async ({ page }) => {
  const api = await install(page);
  await page.goto("/tables/docs/search?q=river&limit=2");
  await expect(content(page).getByLabel("Query", { exact: true })).toHaveValue("river");
  await page.waitForTimeout(400);
  expect(api.searches).toEqual([]);
  await content(page).getByRole("button", { name: "Run search" }).click();
  await expect(results(page).getByRole("listitem")).toHaveCount(2);
  await content(page).getByRole("switch", { name: "Edit as JSON" }).click();
  const editor = content(page).getByLabel("Search request as JSON");
  await expect(editor).toHaveValue(/"full_text_search"/);
  await editor.fill('{"limit": 1, "search_effort": 0.5}');
  await content(page).getByRole("switch", { name: "Edit as JSON" }).click();
  await expect(content(page).getByRole("alert")).toContainText(
    "The form has no fields for part of this request"
  );
  await content(page).getByRole("button", { name: "Run search" }).click();
  await expect(results(page).getByRole("listitem")).toHaveCount(1);
  expect(api.searches.at(-1)).toEqual({ limit: 1, search_effort: 0.5 });
  // The address names a JSON request and never holds its JSON.
  await expect(page).toHaveURL(/mode=json/);
  expect(new URL(page.url()).searchParams.has("request")).toBe(false);
  expect(page.url()).not.toContain("search_effort");

  await editor.fill('{"full_text_search": {"query": "hill"}, "limit": 3}');
  await content(page).getByRole("switch", { name: "Edit as JSON" }).click();
  await expect(content(page).getByLabel("Query", { exact: true })).toHaveValue("hill");
  await expect(content(page).getByLabel("Limit")).toHaveValue("3");
  expect(api.errors).toEqual([]);
});

test("an older address that holds a request's JSON is opened, ignored and taken out", async ({
  page,
}) => {
  const api = await install(page);
  await page.goto("/tables/docs/search?request=%7B%22limit%22%3A1%7D");
  await expect(page).not.toHaveURL(/request=/);
  expect(api.searches).toEqual([]);
  expect(api.errors).toEqual([]);
});

test("a search with no results, a refused search and a canceled search", async ({ page }) => {
  const api = await install(page);
  await page.goto("/tables/docs/search?q=nothing");
  await content(page).getByRole("button", { name: "Run search" }).click();
  await expect(content(page).getByText("No documents match this search.")).toBeVisible();

  api.state.refuse = true;
  await content(page).getByLabel("Query", { exact: true }).fill("river");
  await content(page).getByRole("button", { name: "Run search" }).click();
  await expect(content(page).getByText("Unable to run this search")).toBeVisible();
  await expect(
    content(page).getByText(
      "The server did not accept this search. Check the query, the filters, the order and the aggregations."
    )
  ).toBeVisible();
  // The sentence is the page's own, and what the server said is data under it.
  await expect(content(page).getByRole("alert")).not.toContainText("unsupported filter");
  await expect(content(page).getByRole("group", { name: "Server message" })).toContainText(
    "unsupported filter"
  );
  // The result of the run before stays under the alert.
  await expect(content(page).getByText("No documents match this search.")).toBeVisible();
  await expect(content(page).getByLabel("Query", { exact: true })).toHaveValue("river");
  api.state.refuse = false;
  await content(page).getByRole("button", { name: "Retry" }).click();
  await expect(results(page).getByRole("listitem")).toHaveCount(3);

  // A search that is running can be canceled, and the request stays as it was filled in.
  let release = () => {};
  api.state.hold = new Promise<void>((resolve) => {
    release = resolve;
  });
  await content(page).getByLabel("Query", { exact: true }).fill("wide");
  await content(page).getByRole("button", { name: "Run search" }).click();
  await content(page).getByRole("button", { name: "Cancel request" }).click();
  await expect(content(page).getByRole("button", { name: "Run search" })).toBeVisible();
  await expect(content(page).getByLabel("Query", { exact: true })).toHaveValue("wide");
  release();
  api.state.hold = null;
  // The only errors are the answer that refused the search and the request that was canceled.
  expect(
    api.errors.filter((error) => !error.includes("422") && !error.includes("ERR_ABORTED"))
  ).toEqual([]);
});

test("a semantic search and filters a model wrote, with mocked answers", async ({ page }) => {
  const api = await install(page);
  await page.goto("/tables/docs/search");
  await content(page).getByLabel("Vector indexes").click();
  await page.getByRole("option", { name: "by_meaning (all-minilm)" }).click();
  await page.keyboard.press("Escape");
  await content(page).getByLabel("Query", { exact: true }).fill("moving water");
  await expect(content(page).getByText("This runs a semantic search.")).toBeVisible();
  await expect(content(page).getByLabel("Offset")).toBeDisabled();

  await content(page).getByLabel("Describe a search").fill("articles about rivers");
  await content(page).getByRole("button", { name: "Write filters" }).click();
  await expect(
    content(page).getByText("Keeps the documents whose category is river.")
  ).toBeVisible();
  await expect(content(page).getByText(/High confidence \(90%\)/)).toBeVisible();
  expect(api.described).toEqual([
    {
      intent: "articles about rivers",
      table: "docs",
      schema_fields: ["category", "title", "words"],
    },
  ]);
  await content(page).getByRole("button", { name: "Use filters and run" }).click();
  await expect(
    content(page).getByRole("group", { name: "Must match" }).getByLabel("Term")
  ).toHaveValue("river");
  await expect(results(page).getByRole("listitem")).toHaveCount(3);
  // The model that embedded the query is a fact of the run.
  await expect(content(page).getByText("all-minilm", { exact: true })).toBeVisible();
  expect(api.searches).toEqual([
    {
      semantic_search: "moving water",
      indexes: ["by_meaning"],
      filter_query: { term: "river", field: "category" },
      limit: 10,
    },
  ]);
  expect(new URL(page.url()).searchParams.getAll("index")).toEqual(["by_meaning"]);
  expect(api.errors).toEqual([]);
});

test("Search fits a phone", async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await install(page);
  const filter = JSON.stringify({
    must: { conjuncts: [{ must: { conjuncts: [{ term: "river", field: "category" }] } }] },
  });
  await page.goto(
    `/tables/docs/search?q=river&filter=${encodeURIComponent(filter)}&aggregations=${encodeURIComponent(
      JSON.stringify({ by_category: { type: "terms", field: "category", size: 10 } })
    )}`
  );
  await content(page).getByRole("button", { name: "Run search" }).click();
  await expect(results(page).getByRole("listitem")).toHaveCount(3);
  const overflow = () =>
    page.evaluate(
      () => document.documentElement.scrollWidth - document.documentElement.clientWidth
    );
  expect(await overflow()).toBe(0);
  await content(page).getByRole("radio", { name: "Table" }).click();
  await expect(content(page).getByRole("table", { name: "Results" })).toBeVisible();
  expect(await overflow()).toBe(0);
});

test("a search component follows the form, is tried and copied as code", async ({ page }) => {
  const api = await install(page);
  await page.goto("/tables/docs/search/component");
  await expect(breadcrumb(page)).toHaveText(/Tables.*docs.*Search component/);
  // The page runs when a field changes: there is no build button.
  await expect(content(page).getByRole("button", { name: "Build component" })).toHaveCount(0);
  await expect(content(page).getByText("Enter a field to search.")).toBeVisible();

  await content(page).getByRole("button", { name: "Add title to Search fields" }).click();
  const preview = content(page).locator('[data-slot="component-preview"]');
  await expect(preview).toBeVisible();
  await expect(page).toHaveURL(/component=/);
  // The working component searches the table as a person types.
  await expect(preview.getByText("Cold river").first()).toBeVisible();
  await preview.getByRole("textbox").first().fill("river");
  await expect
    .poll(() => api.componentQueries.some((query) => JSON.stringify(query).includes("river")))
    .toBe(true);
  expect(api.componentQueries[0]).toMatchObject({ table: "docs", fields: ["title"] });

  // A change to the form builds the component again, with the query that was typed.
  await content(page).getByRole("button", { name: "Add facet" }).click();
  await content(page).getByLabel("Facet title").fill("Category");
  await content(page).getByRole("button", { name: "Facet on field category" }).click();
  await content(page).getByLabel("Title field").fill("title");
  await expect(preview.getByRole("textbox").nth(1)).toHaveValue("river");

  await content(page).getByRole("radio", { name: "Code" }).click();
  const code = content(page).getByRole("group", { name: "React code" });
  await expect(code).toContainText('fields={["title"]}');
  await expect(code).toContainText('placeholder={"Filter Category..."}');
  await expect(content(page).getByRole("button", { name: "Copy code" })).toBeVisible();

  await content(page).getByRole("radio", { name: "Raw" }).click();
  await expect(content(page).getByRole("group", { name: "Request" })).toContainText(
    '"table": "docs"'
  );
  await content(page).getByRole("radio", { name: "Code" }).click();

  // The page loaded again fills the form in from the address, and builds
  // nothing until the person changes something.
  const asked = api.componentQueries.length;
  await page.reload();
  await expect(content(page).getByLabel("Search fields", { exact: true })).toHaveValue("title");
  await expect(content(page).getByLabel("Facet title")).toHaveValue("Category");
  await page.waitForTimeout(600);
  await expect(content(page).getByRole("group", { name: "React code" })).toHaveCount(0);
  expect(api.componentQueries).toHaveLength(asked);
  await content(page).getByLabel("Facet title").fill("Categories");
  await expect(content(page).getByRole("group", { name: "React code" })).toContainText(
    'placeholder={"Filter Categories..."}'
  );
  await expect(content(page).getByRole("group", { name: "React code" })).toContainText(
    'fields={["title"]}'
  );
  expect(api.errors).toEqual([]);
});

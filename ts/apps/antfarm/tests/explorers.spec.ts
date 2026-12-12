import type { Page } from "@playwright/test";
import { expect, test } from "./fixtures";
import { breadcrumb, content, installTablesApi } from "./tables-api";

/**
 * The three explorers of a table, end to end. The API is mocked: a search
 * answers with three documents, the reranking model scores them in reverse,
 * and the chunker cuts each text in two.
 */

const HITS = ["Ants build nests.", "Bees make honey.", "Wasps chew wood."].map((body, at) => ({
  _id: `doc-${at}`,
  _score: 0.9 - at * 0.1,
  _source: { title: `Note ${at}`, body },
}));

async function install(page: Page, vector = true) {
  const api = await installTablesApi(page, {
    docs: {
      documents: 3,
      indexes: {
        full_text_index_v0: { type: "full_text" },
        ...(vector
          ? { by_meaning: { type: "embeddings", embedder: { provider: "antfly", model: "mini" } } }
          : {}),
      },
    },
  });
  const searches: Array<Record<string, unknown>> = [];
  const inference: Array<{ path: string; body: Record<string, unknown> }> = [];
  const state = { inferenceOff: false };
  await page.route("**/db/v1/tables/docs/query", (route) => {
    const body = route.request().postDataJSON() as Record<string, unknown>;
    // The sidebar counts the table's documents at the same address.
    if (body.count === true) {
      return route.fulfill({ json: { responses: [{ status: 200, hits: { total: 3 } }] } });
    }
    searches.push(body);
    return route.fulfill({
      json: { responses: [{ status: 200, took: 2, hits: { hits: HITS } }] },
    });
  });
  await page.route("**/ai/v1/rerank", (route) => {
    const body = route.request().postDataJSON() as { documents: string[] };
    inference.push({ path: "rerank", body });
    if (state.inferenceOff) {
      return route.fulfill({
        status: 403,
        json: { error: { code: "PublicInferenceDisabled", message: "set public_inference" } },
      });
    }
    return route.fulfill({
      json: {
        model: "mock-rerank",
        data: body.documents.map((_, index) => ({ index, score: 0.1 + index * 0.4 })),
      },
    });
  });
  await page.route("**/ai/v1/chunk", (route) => {
    const body = route.request().postDataJSON() as { input: string };
    inference.push({ path: "chunk", body });
    const half = Math.floor(body.input.length / 2);
    return route.fulfill({
      json: {
        model: "fixed",
        data: [
          { id: 0, text: body.input.slice(0, half), start_char: 0, end_char: half },
          { id: 1, text: body.input.slice(half), start_char: half, end_char: body.input.length },
        ],
      },
    });
  });
  return { ...api, searches, inference, state };
}

test("the embedding explorer ranks the documents nearest a query", async ({ page }) => {
  const api = await install(page);
  await page.goto("/tables/docs/explore/embeddings");
  await expect(breadcrumb(page)).toHaveText(/Tables.*docs.*Embedding explorer/);
  await expect(
    content(page).getByRole("heading", { level: 1, name: "Embedding explorer" })
  ).toBeVisible();
  await expect(content(page).getByRole("button", { name: "Run search" })).toBeDisabled();
  expect(api.searches).toEqual([]);

  await content(page).getByRole("textbox", { name: "Query" }).fill("insects");
  await content(page).getByRole("textbox", { name: "Query" }).press("ControlOrMeta+Enter");
  const table = content(page).getByRole("table", { name: "Documents nearest the query" });
  await expect(table.getByRole("row")).toHaveCount(4);
  await expect(page).toHaveURL(/explore\/embeddings\?q=insects&index=by_meaning&limit=10$/);
  expect(api.searches).toEqual([
    { semantic_search: "insects", indexes: ["by_meaning"], limit: 10 },
  ]);

  await expect(table.getByRole("progressbar").first()).toHaveAttribute(
    "aria-label",
    "Score, 100% of the highest"
  );
  await content(page).getByRole("switch", { name: "Show raw scores" }).click();
  await expect(content(page).getByRole("group", { name: "Raw scores of doc-0" })).toContainText(
    '"_score":0.9'
  );

  // A run started from a focused select runs, and the select stays closed.
  await content(page).getByRole("combobox", { name: "Index" }).focus();
  await page.keyboard.press("ControlOrMeta+Enter");
  await expect.poll(() => api.searches.length).toBe(2);
  await expect(page.getByRole("listbox")).toHaveCount(0);

  await content(page).getByRole("radio", { name: "Raw" }).click();
  await expect(page).toHaveURL(/view=raw$/);
  await expect(content(page).getByRole("group", { name: "Response" })).toContainText("doc-2");

  // The address holds the request and the view. Opening it fills the form in
  // and sends nothing until the person runs the search.
  await page.reload();
  await expect(content(page).getByRole("textbox", { name: "Query" })).toHaveValue("insects");
  await page.waitForTimeout(400);
  expect(api.searches).toHaveLength(2);
  await content(page).getByRole("button", { name: "Run search" }).click();
  await expect(content(page).getByRole("group", { name: "Response" })).toContainText("doc-2");
  expect(api.searches).toHaveLength(3);
  await content(page).getByRole("radio", { name: "Table" }).click();
  await expect(content(page).getByRole("button", { name: "Copy documents" })).toBeVisible();
  expect(api.errors).toEqual([]);
});

test("the embedding explorer offers Create index on a table with no vector index", async ({
  page,
}) => {
  const api = await install(page, false);
  await page.goto("/tables/docs/explore/embeddings");
  await expect(content(page).getByText(/This table has no vector index/)).toBeVisible();
  await content(page).getByRole("link", { name: "Create index" }).click();
  await expect(page).toHaveURL(/\/tables\/docs\/indexes\/new$/);
  expect(api.errors).toEqual([]);
});

test("the reranking explorer searches, then reranks beside the search order", async ({ page }) => {
  const api = await install(page);
  await page.goto("/tables/docs/explore/reranking");
  await expect(breadcrumb(page)).toHaveText(/Tables.*docs.*Reranking explorer/);
  const rerank = content(page).getByRole("button", { name: "Rerank results" });
  await expect(rerank).toBeDisabled();
  await content(page).getByRole("textbox", { name: "Query" }).fill("insects");
  await content(page).getByLabel("Reranking model").fill("mock-rerank");
  await content(page).getByLabel("Field to rerank on").fill("body");
  await content(page).getByRole("button", { name: "Search documents" }).click();

  const searchOrder = content(page).getByRole("region", { name: "Search order" });
  await expect(searchOrder.getByRole("listitem")).toHaveCount(3);
  await expect(content(page).getByRole("region", { name: "Reranked order" })).toHaveCount(0);
  expect(api.inference).toEqual([]);

  await rerank.click();
  const reranked = content(page).getByRole("region", { name: "Reranked order" });
  await expect(reranked.getByRole("listitem")).toHaveCount(3);
  await expect(reranked.getByRole("listitem").first()).toContainText("doc-2");
  await expect(reranked.getByRole("listitem").first()).toContainText("Up 2");
  await expect(reranked.getByRole("listitem").last()).toContainText("Down 2");
  await expect(searchOrder.getByRole("listitem")).toHaveCount(3);
  expect(api.inference).toEqual([
    {
      path: "rerank",
      body: {
        model: "mock-rerank",
        query: "insects",
        documents: ["Ants build nests.", "Bees make honey.", "Wasps chew wood."],
      },
    },
  ]);
  await expect(page).toHaveURL(
    /q=insects&index=by_meaning&model=mock-rerank&field=body&limit=10&step=rerank$/
  );

  // The address holds both steps. Opening it fills the form in and sends
  // nothing until the person runs each step.
  await page.reload();
  await expect(content(page).getByRole("textbox", { name: "Query" })).toHaveValue("insects");
  await page.waitForTimeout(400);
  expect(api.searches).toHaveLength(1);
  expect(api.inference).toHaveLength(1);
  await content(page).getByRole("button", { name: "Search documents" }).click();
  await expect(searchOrder.getByRole("listitem")).toHaveCount(3);
  await rerank.click();
  await expect(
    content(page).getByRole("region", { name: "Reranked order" }).getByRole("listitem")
  ).toHaveCount(3);
  await content(page).getByRole("radio", { name: "Table" }).click();
  const table = content(page).getByRole("table", { name: "Reranked documents" });
  await expect(table.getByRole("row").nth(1)).toContainText("Up 2");
  await expect(content(page).getByRole("button", { name: "Copy documents" })).toBeVisible();
  expect(api.errors).toEqual([]);
});

test("the reranking explorer says when the server runs no models for the console", async ({
  page,
}) => {
  const api = await install(page, false);
  api.state.inferenceOff = true;
  await page.goto(
    "/tables/docs/explore/reranking?q=insects&model=mock-rerank&limit=10&step=rerank"
  );
  await content(page).getByRole("button", { name: "Search documents" }).click();
  await content(page).getByRole("button", { name: "Rerank results" }).click();
  await expect(content(page).getByText("Unable to rerank these results")).toBeVisible();
  await expect(content(page).getByText(/public inference is turned off/)).toBeVisible();
  // Without a vector index the search is a full-text search.
  expect(api.searches[0]).toEqual({ full_text_search: { query: "insects" }, limit: 10 });
  api.state.inferenceOff = false;
  await content(page).getByRole("button", { name: "Retry" }).click();
  await expect(content(page).getByRole("region", { name: "Reranked order" })).toBeVisible();
  expect(api.searches).toHaveLength(1);
});

test("the chunking explorer finds documents, chunks the ones picked, and chunks typed text", async ({
  page,
}) => {
  const api = await install(page);
  await page.goto("/tables/docs/explore/chunking");
  await expect(breadcrumb(page)).toHaveText(/Tables.*docs.*Chunking explorer/);
  // The configuration is copied from the form before anything runs.
  await content(page).getByRole("button", { name: "Copy chunker configuration" }).click();
  await expect(page.getByText("Chunker configuration copied.")).toBeVisible();

  await content(page).getByRole("textbox", { name: "Query" }).fill("insects");
  await content(page).getByText("Options", { exact: true }).click();
  await content(page).getByLabel("Documents to find").fill("2");
  await content(page).getByRole("button", { name: "Find documents" }).click();
  await expect(
    content(page).getByRole("list", { name: "Documents found" }).getByRole("listitem")
  ).toHaveCount(3);
  expect(api.searches[0]).toEqual({ full_text_search: { query: "insects" }, limit: 2 });
  expect(api.inference).toEqual([]);

  const picks = content(page).getByRole("group", { name: "Documents to chunk" });
  await picks.getByRole("checkbox").nth(2).click();
  await content(page).getByRole("button", { name: "Chunk documents" }).click();
  await expect(content(page).getByRole("list", { name: "Chunks of doc-0" })).toBeVisible();
  await expect(content(page).getByRole("list", { name: "Chunks of doc-1" })).toBeVisible();
  await expect(content(page).getByRole("list", { name: "Chunks of doc-2" })).toHaveCount(0);
  expect(api.inference.map((request) => request.path)).toEqual(["chunk", "chunk"]);
  await expect(content(page).locator("mark").first()).toContainText("Ants");
  await expect(page).toHaveURL(/step=chunk&pick=doc-0&pick=doc-1$/);

  await content(page).getByRole("radio", { name: "Configuration" }).click();
  await expect(page).toHaveURL(/view=configuration$/);
  await expect(content(page).getByText('"strategy": "fixed"')).toBeVisible();

  // A document's text goes into the form, where it is changed and chunked.
  await content(page).getByRole("button", { name: "Edit the text of doc-1" }).click();
  const text = content(page).getByRole("textbox", { name: "Text" });
  await expect(text).toHaveValue(/Bees make honey/);
  await text.fill("Ants build nests. Bees make honey.");
  await expect(content(page).getByText("34 characters, about 9 tokens.")).toBeVisible();
  await text.press("ControlOrMeta+Enter");
  await expect(page).toHaveURL(/source=text/);
  // The typed text stays in the form and its draft, never in the address.
  expect(new URL(page.url()).searchParams.has("text")).toBe(false);
  expect(page.url()).not.toContain("Bees");
  await content(page).getByRole("radio", { name: "Text", exact: true }).click();
  await expect(content(page).getByRole("list", { name: "Chunks of the text" })).toBeVisible();
  expect(api.inference.at(-1)?.body).toMatchObject({ input: "Ants build nests. Bees make honey." });
  expect(api.errors).toEqual([]);
});

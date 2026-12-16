import type { Route } from "@playwright/test";
import { expect, test } from "./fixtures";
import { installPlaygroundApi } from "./playground-api";
import { content } from "./tables-api";

/**
 * Embed, end to end. The API is mocked: the query is the vector [1, 0], and
 * each document leans further from it the later it was entered.
 */

const embedders = [
  { name: "mock-embed", inputs: ["text"] },
  { name: "mock-embed-second", inputs: ["text"] },
];

function leanAway(body: Record<string, unknown>, route: Route) {
  const input = body.input as string[];
  return route.fulfill({
    json: {
      object: "list",
      model: body.model,
      data: input.map((_, index) => ({
        index,
        embedding: index === 0 ? [1, 0, 0.5] : [1 / index, 1 - 1 / index, -0.25],
      })),
    },
  });
}

/** Fills in the query and the documents, a document to each field. */
async function fillRequest(
  page: Parameters<typeof content>[0],
  query: string,
  documents: string[]
) {
  await content(page).getByRole("textbox", { name: "Query" }).fill(query);
  for (const [at, text] of documents.entries()) {
    if (at > 0) await content(page).getByRole("button", { name: "Add document" }).click();
    await content(page)
      .getByRole("textbox", { name: `Document ${at + 1}` })
      .fill(text);
  }
}

const table = (page: Parameters<typeof content>[0]) =>
  content(page).getByRole("table", { name: "Documents by similarity to the query" });

test("Embed ranks the sample by similarity and keeps its choices in the address", async ({
  page,
}) => {
  const api = await installPlaygroundApi(page, {
    models: { embedders },
    operations: { embed: leanAway },
  });
  await page.goto("/playground/embed");
  await expect(content(page).getByRole("heading", { level: 1, name: "Embed" })).toBeVisible();
  await expect(content(page).getByRole("button", { name: "Embed documents" })).toBeDisabled();

  await content(page).getByRole("button", { name: "Load sample", exact: true }).click();
  await expect(content(page).getByRole("textbox", { name: "Query" })).not.toHaveValue("");
  await content(page).getByRole("button", { name: "Embed documents" }).click();

  await expect(table(page).getByRole("row")).toHaveCount(7);
  await expect(table(page).getByRole("row").nth(1)).toContainText("Photosynthesis is the process");
  expect(api.sent).toHaveLength(1);
  expect(api.sent[0]?.body.model).toBe("mock-embed");
  expect(api.sent[0]?.body.input).toHaveLength(7);
  await expect(page).toHaveURL(/model=mock-embed/);
  await expect(page).toHaveURL(/connection=local-inference/);
  // The documents stay in the form and its draft, never in the address.
  expect(new URL(page.url()).searchParams.has("doc")).toBe(false);
  expect(page.url()).not.toContain("chlorophyll");
  await expect(content(page).getByRole("definition").filter({ hasText: /^3$/ })).toBeVisible();

  // The vectors, as sparklines that say what they draw, shown and hidden.
  await expect(
    content(page).getByRole("img", { name: /^Query vector: the first 3 of 3/ })
  ).toBeVisible();
  await expect(content(page).getByRole("img", { name: /^Vector of document 1/ })).toBeVisible();
  await content(page).getByRole("switch", { name: "Show vectors" }).click();
  await expect(content(page).getByRole("img", { name: /Vector of document/ })).toHaveCount(0);
  await expect(table(page).getByRole("columnheader", { name: "Vector" })).toHaveCount(0);
  await expect(page).toHaveURL(/vectors=hidden/);

  // Raw shows the request and every value of the response.
  await content(page).getByRole("radio", { name: "Raw" }).click();
  await expect(content(page).getByRole("group", { name: "Response" })).toContainText('"embedding"');
  await expect(page).toHaveURL(/view=raw/);

  // Opening the address again shows the request from the draft kept for this
  // connection and model, and sends nothing until the person runs it.
  const sent = api.sent.length;
  await page.reload();
  await expect(content(page).getByRole("textbox", { name: "Query" })).not.toHaveValue("");
  await expect(content(page).getByRole("textbox", { name: "Document 6" })).not.toHaveValue("");
  await page.waitForTimeout(400);
  expect(api.sent).toHaveLength(sent);
  await content(page).getByRole("button", { name: "Embed documents" }).click();
  await expect(content(page).getByRole("group", { name: "Response" })).toContainText('"embedding"');
  expect(api.sent.length).toBeGreaterThan(sent);
  await content(page).getByRole("radio", { name: "Table" }).click();
  await expect(content(page).getByRole("button", { name: "Copy documents" })).toBeVisible();

  // Reset empties the request and the address.
  await content(page).getByRole("button", { name: "Reset request" }).click();
  await expect(content(page).getByRole("textbox", { name: "Query" })).toHaveValue("");
  expect(api.errors).toEqual([]);
});

test("Embed keeps the last result under a failure and shows the server's message", async ({
  page,
}) => {
  const state = { fail: false };
  const api = await installPlaygroundApi(page, {
    models: { embedders },
    operations: {
      embed: (body, route) =>
        state.fail
          ? route.fulfill({ status: 404, json: { error: "model not found: no-such-embedder" } })
          : leanAway(body, route),
    },
  });
  await page.goto("/playground/embed?model=mock-embed");
  await fillRequest(page, "plants", ["leaves", "roots"]);
  await content(page).getByRole("button", { name: "Embed documents" }).click();
  await expect(table(page).getByRole("row")).toHaveCount(3);

  state.fail = true;
  await content(page).getByRole("textbox", { name: "Query" }).fill("flowers");
  await content(page).getByRole("button", { name: "Embed documents" }).click();
  await expect(
    content(page).getByText("The model the request names was not found on this connection.")
  ).toBeVisible();
  await expect(content(page).getByText("model not found: no-such-embedder")).toBeVisible();
  await expect(table(page).getByRole("row")).toHaveCount(3);
  expect(api.errors.filter((error) => !error.includes("404"))).toEqual([]);
});

test("Embed runs on the connection and model the address names", async ({ page }) => {
  const api = await installPlaygroundApi(page, {
    models: { embedders },
    lab: { embedders: [{ name: "lab-embed", inputs: ["text"] }] },
    operations: { embed: leanAway },
  });
  await page.goto("/playground/embed?model=lab-embed&connection=lab");
  await fillRequest(page, "plants", ["leaves"]);
  await content(page).getByRole("button", { name: "Embed documents" }).click();
  await expect(table(page).getByRole("row")).toHaveCount(2);
  expect(api.sent.map((sent) => [sent.connection, sent.body.model])).toEqual([
    ["lab", "lab-embed"],
  ]);

  // Another connection takes the result away.
  await content(page).getByRole("combobox", { name: "Connection" }).click();
  await page.getByRole("option", { name: "Local inference" }).click();
  await expect(table(page)).toHaveCount(0);
  expect(api.errors).toEqual([]);
});

test("Embed opens an older address that holds documents, ignores them, and takes them out", async ({
  page,
}) => {
  const api = await installPlaygroundApi(page, {
    models: { embedders },
    operations: { embed: leanAway },
  });
  await page.goto("/playground/embed?q=plants&doc=secret-leaves&doc-length=9999&model=mock-embed");
  await expect(page).not.toHaveURL(/doc=/);
  await expect(page).toHaveURL(/q=plants/);
  await expect(content(page).getByRole("textbox", { name: "Document 1" })).toHaveValue("");
  expect(api.sent).toEqual([]);
  expect(api.errors).toEqual([]);
});

test("Embed with no embedding model offers models to download and runs a typed one", async ({
  page,
}) => {
  const api = await installPlaygroundApi(page, {
    models: {},
    operations: { embed: leanAway },
  });
  await page.goto("/playground/embed");
  await expect(content(page).getByText(/lists no embedding model/)).toBeVisible();
  await expect(content(page).getByRole("link", { name: "Browse models" })).toBeVisible();
  await content(page).getByRole("textbox", { name: "Embedding model" }).fill("typed-embedder");
  await content(page).getByRole("textbox", { name: "Query" }).fill("plants");
  await content(page).getByRole("textbox", { name: "Document 1" }).fill("leaves");
  await content(page).getByRole("button", { name: "Embed documents" }).click();
  await expect.poll(() => api.sent.length).toBe(1);
  expect(api.sent[0]?.body.model).toBe("typed-embedder");
  expect(api.errors).toEqual([]);
});

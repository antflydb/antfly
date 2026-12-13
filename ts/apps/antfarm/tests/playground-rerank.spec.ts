import type { Page } from "@playwright/test";
import { expect, test } from "./fixtures";
import { installPlaygroundApi } from "./playground-api";
import { content } from "./tables-api";

/**
 * Rerank, end to end. The API is mocked: the reranking model scores the
 * documents in reverse of the order they were entered in.
 */

const rerankers = [
  { name: "mock-rerank", inputs: ["text"] },
  { name: "mock-rerank-second", inputs: ["text"] },
];

/** Fills in the query and the documents, a document to each field. */
async function fillRequest(page: Page, query: string, documents: string[]) {
  await content(page).getByRole("textbox", { name: "Query" }).fill(query);
  for (const [at, text] of documents.entries()) {
    if (at > 0) await content(page).getByRole("button", { name: "Add document" }).click();
    await content(page)
      .getByRole("textbox", { name: `Document ${at + 1}` })
      .fill(text);
  }
}

function scoreInReverse(body: Record<string, unknown>) {
  const documents = body.documents as string[];
  return {
    model: body.model,
    data: documents.map((_, index) => ({ index, score: 0.1 + index * 0.2 })),
  };
}

test("Rerank scores the sample against its query and keeps its choices in the address", async ({
  page,
}) => {
  const api = await installPlaygroundApi(page, {
    models: { rerankers },
    operations: { rerank: (body, route) => route.fulfill({ json: scoreInReverse(body) }) },
  });
  await page.goto("/playground/rerank");
  await expect(content(page).getByRole("heading", { level: 1, name: "Rerank" })).toBeVisible();
  await expect(content(page).getByRole("button", { name: "Rerank documents" })).toBeDisabled();

  await content(page).getByRole("button", { name: "Load sample", exact: true }).click();
  await expect(content(page).getByRole("textbox", { name: "Query" })).not.toHaveValue("");
  await content(page).getByRole("button", { name: "Rerank documents" }).click();

  const table = content(page).getByRole("table", { name: "Documents in the model's order" });
  await expect(table.getByRole("row")).toHaveCount(7);
  await expect(table.getByRole("row").nth(1)).toContainText("6");
  expect(api.sent).toHaveLength(1);
  expect(api.sent[0]?.body.model).toBe("mock-rerank");
  expect(api.sent[0]?.body.documents).toHaveLength(6);
  await expect(page).toHaveURL(/model=mock-rerank/);
  await expect(page).toHaveURL(/connection=local-inference/);
  // The documents stay in the form and its draft, never in the address.
  expect(new URL(page.url()).searchParams.has("doc")).toBe(false);
  expect(page.url()).not.toContain("chlorophyll");
  await expect(content(page).getByText("mock-rerank").first()).toBeVisible();

  // Raw shows the request and the response; the address keeps the view.
  await content(page).getByRole("radio", { name: "Raw" }).click();
  await expect(content(page).getByRole("group", { name: "Response" })).toContainText('"score"');
  await expect(page).toHaveURL(/view=raw/);

  // Opening the address again shows the request from the draft kept for this
  // connection and model, and sends nothing until the person runs it.
  await page.reload();
  await expect(content(page).getByRole("textbox", { name: "Query" })).not.toHaveValue("");
  await expect(content(page).getByRole("textbox", { name: "Document 6" })).not.toHaveValue("");
  await page.waitForTimeout(400);
  expect(api.sent).toHaveLength(1);
  await content(page).getByRole("button", { name: "Rerank documents" }).click();
  await expect(content(page).getByRole("group", { name: "Response" })).toContainText('"score"');
  expect(api.sent).toHaveLength(2);
  await content(page).getByRole("radio", { name: "Table" }).click();
  await expect(content(page).getByRole("button", { name: "Copy documents" })).toBeVisible();

  // Reset empties the request and the address.
  await content(page).getByRole("button", { name: "Reset request" }).click();
  await expect(content(page).getByRole("textbox", { name: "Query" })).toHaveValue("");
  expect(api.errors).toEqual([]);
});

test("Rerank keeps the last result under a failure and shows the server's message", async ({
  page,
}) => {
  const state = { fail: false };
  const api = await installPlaygroundApi(page, {
    models: { rerankers },
    operations: {
      rerank: (body, route) =>
        state.fail
          ? route.fulfill({ status: 400, json: { error: "query too long for this model" } })
          : route.fulfill({ json: scoreInReverse(body) }),
    },
  });
  await page.goto("/playground/rerank?model=mock-rerank");
  await fillRequest(page, "plants", ["leaves", "roots"]);
  await content(page).getByRole("button", { name: "Rerank documents" }).click();
  const table = content(page).getByRole("table", { name: "Documents in the model's order" });
  await expect(table.getByRole("row")).toHaveCount(3);

  state.fail = true;
  await content(page).getByRole("textbox", { name: "Query" }).fill("flowers");
  await content(page).getByRole("button", { name: "Rerank documents" }).click();
  await expect(
    content(page).getByText("The server did not accept this request. Check the query")
  ).toBeVisible();
  await expect(content(page).getByText("query too long for this model")).toBeVisible();
  await expect(table.getByRole("row")).toHaveCount(3);
  expect(api.errors.filter((error) => !error.includes("400"))).toEqual([]);
});

test("Rerank retries a busy model once without a word to the person", async ({ page }) => {
  let calls = 0;
  const api = await installPlaygroundApi(page, {
    models: { rerankers },
    operations: {
      rerank: (body, route) => {
        calls += 1;
        return calls === 1
          ? route.fulfill({
              status: 503,
              json: { error: "MODEL_RESOURCE_BUSY", retryable: true, retry_after_ms: 50 },
            })
          : route.fulfill({ json: scoreInReverse(body) });
      },
    },
  });
  await page.goto("/playground/rerank?model=mock-rerank");
  await fillRequest(page, "plants", ["leaves", "roots"]);
  await content(page).getByRole("button", { name: "Rerank documents" }).click();
  await expect(
    content(page).getByRole("table", { name: "Documents in the model's order" }).getByRole("row")
  ).toHaveCount(3);
  expect(calls).toBe(2);
  expect(api.errors.filter((error) => !error.includes("503"))).toEqual([]);
});

test("Rerank runs on the connection and model the address names", async ({ page }) => {
  const api = await installPlaygroundApi(page, {
    models: { rerankers },
    lab: { rerankers: [{ name: "lab-rerank", inputs: ["text"] }] },
    operations: { rerank: (body, route) => route.fulfill({ json: scoreInReverse(body) }) },
  });
  await page.goto("/playground/rerank?model=lab-rerank&connection=lab");
  await fillRequest(page, "plants", ["leaves"]);
  await content(page).getByRole("button", { name: "Rerank documents" }).click();
  await expect(
    content(page).getByRole("table", { name: "Documents in the model's order" }).getByRole("row")
  ).toHaveCount(2);
  expect(api.sent.map((sent) => [sent.connection, sent.body.model])).toEqual([
    ["lab", "lab-rerank"],
  ]);

  // Another connection takes the result away.
  await content(page).getByRole("combobox", { name: "Connection" }).click();
  await page.getByRole("option", { name: "Local inference" }).click();
  await expect(
    content(page).getByRole("table", { name: "Documents in the model's order" })
  ).toHaveCount(0);
  expect(api.errors).toEqual([]);
});

test("Rerank fills in a draft only for the connection and model it was entered for", async ({
  page,
}) => {
  const api = await installPlaygroundApi(page, {
    models: { rerankers },
    lab: { rerankers: [{ name: "lab-rerank", inputs: ["text"] }] },
    operations: { rerank: (body, route) => route.fulfill({ json: scoreInReverse(body) }) },
  });
  await page.goto("/playground/rerank?model=mock-rerank&connection=local-inference");
  await fillRequest(page, "plants", ["leaves"]);

  // An address that names another connection opens without the draft, and sends nothing.
  await page.goto("/playground/rerank?model=lab-rerank&connection=lab");
  await expect(content(page).getByRole("combobox", { name: "Connection" })).toContainText("Lab");
  await expect(content(page).getByRole("textbox", { name: "Document 1" })).toHaveValue("");
  await expect(content(page).getByRole("textbox", { name: "Query" })).toHaveValue("");

  // The address of the connection and model it was entered for fills it in, and runs nothing until asked.
  await page.goto("/playground/rerank?model=mock-rerank&connection=local-inference");
  await expect(content(page).getByRole("textbox", { name: "Document 1" })).toHaveValue("leaves");
  await expect(content(page).getByRole("textbox", { name: "Query" })).toHaveValue("plants");
  await page.waitForTimeout(400);
  expect(api.sent).toEqual([]);
  await content(page).getByRole("button", { name: "Rerank documents" }).click();
  await expect(
    content(page).getByRole("table", { name: "Documents in the model's order" }).getByRole("row")
  ).toHaveCount(2);
  expect(api.sent.map((sent) => [sent.connection, sent.body.model])).toEqual([
    ["local-inference", "mock-rerank"],
  ]);
  expect(api.errors).toEqual([]);
});

test("Rerank opens an older address that holds documents, ignores them, and takes them out", async ({
  page,
}) => {
  const api = await installPlaygroundApi(page, {
    models: { rerankers },
    operations: { rerank: (body, route) => route.fulfill({ json: scoreInReverse(body) }) },
  });
  await page.goto(
    "/playground/rerank?q=plants&doc=secret-leaves&doc-length=9999&model=mock-rerank"
  );
  await expect(page).not.toHaveURL(/doc=/);
  await expect(page).toHaveURL(/q=plants/);
  await expect(content(page).getByRole("textbox", { name: "Document 1" })).toHaveValue("");
  expect(api.sent).toEqual([]);
  expect(api.errors).toEqual([]);
});

test("Rerank with no reranking model offers models to download and still runs", async ({
  page,
}) => {
  const api = await installPlaygroundApi(page, {
    models: {},
    operations: { rerank: (body, route) => route.fulfill({ json: scoreInReverse(body) }) },
  });
  await page.goto("/playground/rerank");
  await expect(content(page).getByText(/lists no reranking model/)).toBeVisible();
  await expect(content(page).getByRole("link", { name: "Browse models" })).toBeVisible();
  await content(page).getByRole("textbox", { name: "Reranking model" }).fill("typed-reranker");
  await content(page).getByRole("textbox", { name: "Query" }).fill("plants");
  await content(page).getByRole("textbox", { name: "Document 1" }).fill("leaves");
  await content(page).getByRole("button", { name: "Rerank documents" }).click();
  await expect.poll(() => api.sent.length).toBe(1);
  expect(api.sent[0]?.body.model).toBe("typed-reranker");
  expect(api.errors).toEqual([]);
});

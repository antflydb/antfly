import type { Route } from "@playwright/test";
import { expect, test } from "./fixtures";
import { installPlaygroundApi } from "./playground-api";
import { content } from "./tables-api";

/**
 * Chunk text, end to end. The API is mocked: every chunker cuts the text at
 * each blank line.
 */

const chunkers = [
  { name: "mock-semantic-chunker", inputs: ["text"] },
  { name: "mock-semantic-chunker-second", inputs: ["text"] },
];

function cutAtBlankLines(body: Record<string, unknown>, route: Route) {
  const input = body.input as string;
  const config = body.config as { model: string };
  const data: Array<{ id: number; text: string; start_char: number; end_char: number }> = [];
  let start = 0;
  for (const part of input.split("\n\n")) {
    data.push({ id: data.length, text: part, start_char: start, end_char: start + part.length });
    start += part.length + 2;
  }
  return route.fulfill({ json: { model: config.model, cache_hit: true, data } });
}

test("Chunk text cuts a sample with the fixed chunker and keeps it in the address", async ({
  page,
}) => {
  const api = await installPlaygroundApi(page, {
    models: { chunkers },
    operations: { chunk: cutAtBlankLines },
  });
  await page.goto("/playground/chunk");
  await expect(content(page).getByRole("heading", { level: 1, name: "Chunk text" })).toBeVisible();
  await expect(content(page).getByRole("button", { name: "Chunk text" })).toBeDisabled();
  await expect(content(page).getByRole("combobox", { name: "Chunking model" })).toHaveText(
    "Fixed token size"
  );

  await content(page).getByRole("button", { name: "Load sample", exact: true }).click();
  await page.getByRole("menuitem", { name: /Legal contract/ }).click();
  await expect(content(page).getByText(/characters, about \d+ tokens\./)).toBeVisible();
  await content(page).getByRole("button", { name: "Chunk text" }).click();

  // Text: the text with each chunk marked, and the chunks listed in the same view.
  const list = content(page).getByRole("list", { name: "Chunks of the text" });
  await expect(list.getByRole("listitem")).toHaveCount(5);
  await expect(content(page).locator('[data-slot="highlighted-span"]')).toHaveCount(5);
  await expect(list.getByRole("listitem").first()).toContainText("Characters 0 to");
  await expect(content(page).getByText("Hit", { exact: true })).toBeVisible();
  expect(api.sent).toHaveLength(1);
  expect(api.sent[0]?.body.config).toMatchObject({
    model: "fixed",
    text: { target_tokens: 500, overlap_tokens: 50, separator: "\n\n" },
    max_chunks: 50,
  });
  await expect(page).toHaveURL(/model=fixed/);
  await expect(page).toHaveURL(/separator=paragraph/);
  await expect(page).toHaveURL(/connection=local-inference/);

  // Table, then Raw; the address keeps the view.
  await content(page).getByRole("radio", { name: "Table" }).click();
  await expect(
    content(page).getByRole("table", { name: "Chunks of the text" }).getByRole("row")
  ).toHaveCount(6);
  await content(page).getByRole("radio", { name: "Raw" }).click();
  await expect(content(page).getByRole("group", { name: "Response" })).toContainText(
    '"start_char"'
  );
  await expect(page).toHaveURL(/view=raw/);

  // Opening the address again runs the request again.
  await page.reload();
  await expect(content(page).getByRole("group", { name: "Response" })).toContainText(
    '"start_char"'
  );
  expect(api.sent.length).toBeGreaterThan(1);
  await content(page).getByRole("radio", { name: "Text" }).click();
  await expect(content(page).getByRole("button", { name: "Copy chunks" })).toBeVisible();

  // Reset empties the request and the address.
  await content(page).getByRole("button", { name: "Reset request" }).click();
  await expect(content(page).getByRole("textbox", { name: "Text" })).toHaveValue("");
  await expect(page).toHaveURL(/\/playground\/chunk$/);
  expect(api.errors).toEqual([]);
});

test("Chunk text sends a chunking model's threshold, on the connection the address names", async ({
  page,
}) => {
  const api = await installPlaygroundApi(page, {
    models: { chunkers },
    lab: { chunkers: [{ name: "lab-chunker", inputs: ["text"] }] },
    operations: { chunk: cutAtBlankLines },
  });
  await page.goto(
    "/playground/chunk?model=lab-chunker&connection=lab&text=one%0A%0Atwo&threshold=0.7"
  );
  await expect(
    content(page).getByRole("list", { name: "Chunks of the text" }).getByRole("listitem")
  ).toHaveCount(2);
  expect(api.sent.map((sent) => [sent.connection, sent.body.config])).toEqual([
    ["lab", expect.objectContaining({ model: "lab-chunker", threshold: 0.7 })],
  ]);
  await expect(content(page).getByRole("textbox", { name: "Threshold" })).toHaveValue("0.7");
  await expect(content(page).getByRole("textbox", { name: "Overlap tokens" })).toHaveCount(0);

  // Another model cancels nothing finished: the result stays, named by the model that ran.
  await content(page).getByRole("combobox", { name: "Chunking model" }).click();
  await page.getByRole("option", { name: "Fixed token size" }).click();
  await expect(content(page).getByRole("textbox", { name: "Overlap tokens" })).toBeVisible();
  await expect(
    content(page).getByRole("definition").filter({ hasText: "lab-chunker" })
  ).toBeVisible();
  await expect(content(page).getByRole("list", { name: "Chunks of the text" })).toBeVisible();

  // Another connection takes the result away.
  await content(page).getByRole("combobox", { name: "Connection" }).click();
  await page.getByRole("option", { name: "Local inference" }).click();
  await expect(content(page).getByRole("list", { name: "Chunks of the text" })).toHaveCount(0);
  expect(api.errors).toEqual([]);
});

test("Chunk text keeps the last result under a failure and shows the server's message", async ({
  page,
}) => {
  const state = { fail: false };
  const api = await installPlaygroundApi(page, {
    models: { chunkers },
    operations: {
      chunk: (body, route) =>
        state.fail
          ? route.fulfill({ status: 400, json: { error: "target_tokens out of range" } })
          : cutAtBlankLines(body, route),
    },
  });
  await page.goto("/playground/chunk?model=fixed&text=one%0A%0Atwo");
  const list = content(page).getByRole("list", { name: "Chunks of the text" });
  await expect(list.getByRole("listitem")).toHaveCount(2);

  state.fail = true;
  await content(page).getByRole("textbox", { name: "Most chunks" }).fill("20");
  await content(page).getByRole("button", { name: "Chunk text" }).click();
  await expect(
    content(page).getByText("The server did not accept this request. Check the text")
  ).toBeVisible();
  await expect(content(page).getByText("target_tokens out of range")).toBeVisible();
  await expect(list.getByRole("listitem")).toHaveCount(2);
  expect(api.errors.filter((error) => !error.includes("400"))).toEqual([]);
});

test("Chunk text retries a busy model once without a word to the person", async ({ page }) => {
  let calls = 0;
  const api = await installPlaygroundApi(page, {
    models: { chunkers },
    operations: {
      chunk: (body, route) => {
        calls += 1;
        return calls === 1
          ? route.fulfill({
              status: 503,
              json: { error: "MODEL_RESOURCE_BUSY", retryable: true, retry_after_ms: 50 },
            })
          : cutAtBlankLines(body, route);
      },
    },
  });
  await page.goto("/playground/chunk?model=fixed&text=one%0A%0Atwo");
  await expect(
    content(page).getByRole("list", { name: "Chunks of the text" }).getByRole("listitem")
  ).toHaveCount(2);
  expect(calls).toBeGreaterThanOrEqual(2);
  expect(api.errors.filter((error) => !error.includes("503"))).toEqual([]);
});

test("Chunk text keeps a long text in the browser and the start of it in the address", async ({
  page,
}) => {
  const api = await installPlaygroundApi(page, {
    models: { chunkers },
    operations: { chunk: cutAtBlankLines },
  });
  const long = `${"a".repeat(1500)}\n\n${"b".repeat(1500)}`;
  await page.goto("/playground/chunk");
  await content(page).getByRole("textbox", { name: "Text" }).fill(long);
  await content(page).getByRole("button", { name: "Chunk text" }).click();
  await expect(
    content(page).getByRole("list", { name: "Chunks of the text" }).getByRole("listitem")
  ).toHaveCount(2);
  await expect(page).toHaveURL(/text-length=3002/);
  expect(new URL(page.url()).searchParams.get("text")?.length).toBe(2000);

  await page.reload();
  await expect(
    content(page).getByRole("list", { name: "Chunks of the text" }).getByRole("listitem")
  ).toHaveCount(2);
  expect(api.sent.at(-1)?.body.input).toBe(long);
  expect(api.errors).toEqual([]);
});

test("Chunk text with no chunking model offers models and still runs the fixed chunker", async ({
  page,
}) => {
  const api = await installPlaygroundApi(page, {
    // The server lists its fixed token size chunker as a model, and no chunking model.
    models: { chunkers: [{ name: "fixed", inputs: ["text"] }] },
    operations: { chunk: cutAtBlankLines },
  });
  await page.goto("/playground/chunk");
  await expect(
    content(page).getByText(
      "The connection in use lists no chunking model. The fixed token size chunker still cuts text by length."
    )
  ).toBeVisible();
  await expect(content(page).getByRole("link", { name: "Browse models" })).toBeVisible();
  // The fixed token size chunker is not suggested as a model to download.
  await expect(content(page).getByRole("list", { name: "Suggested models" })).toHaveCount(0);
  await content(page).getByRole("textbox", { name: "Text" }).fill("one\n\ntwo");
  await content(page).getByRole("button", { name: "Chunk text" }).click();
  await expect.poll(() => api.sent.length).toBeGreaterThan(0);
  expect(api.sent[0]?.body.config).toMatchObject({ model: "fixed" });
  expect(api.errors).toEqual([]);
});

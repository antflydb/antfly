import type { Page, Route } from "@playwright/test";
import { expect, test } from "./fixtures";
import { content, installTablesApi } from "./tables-api";

/**
 * Inference gateway, end to end. The API is mocked: the server lists the
 * models given, and each spec answers the operations itself.
 */

const catalog = {
  object: "list",
  data: [
    {
      id: "connections/local-inference/models/embedder",
      object: "model",
      task: "embed",
      availability: "connected",
      freshness: "cached",
    },
    {
      id: "generators/chat",
      object: "model",
      task: "generate",
      gateway_capabilities: { streaming: "supported" },
    },
    { id: "speakers/voice", object: "model", task: "synthesize" },
  ],
};

async function installGatewayApi(
  page: Page,
  answer: (operation: string, body: Record<string, unknown>, route: Route) => Promise<void>,
  models: unknown = catalog
) {
  const api = await installTablesApi(page);
  const sent: Array<{ operation: string; body: Record<string, unknown> }> = [];
  await page.route("**/ai/v1/models", (route) => route.fulfill({ json: models }));
  await page.route(/\/(ai|ml)\/v1\/(?!models$).+$/, (route) => {
    const path = new URL(route.request().url()).pathname;
    const operation = path.replace(/^.*\/(ai|ml)\/v1\//, "");
    const body = (route.request().postDataJSON() ?? {}) as Record<string, unknown>;
    sent.push({ operation, body });
    return answer(operation, body, route);
  });
  return { ...api, sent };
}

test("Inference gateway runs a model the address names and keeps its choices in the address", async ({
  page,
}) => {
  const api = await installGatewayApi(page, (_operation, body, route) =>
    route.fulfill({
      json: { model: body.model, data: [{ embedding: [0.1, 0.2] }] },
      headers: { "x-request-id": "req-42" },
    })
  );
  await page.goto("/gateway?model=connections%2Flocal-inference%2Fmodels%2Fembedder");
  await expect(
    content(page).getByRole("heading", { level: 1, name: "Inference gateway" })
  ).toBeVisible();
  await expect(content(page).getByRole("combobox", { name: "Operation" })).toHaveText("embeddings");
  await expect(content(page).getByText("Availability: connected. Catalog: cached.")).toBeVisible();
  await content(page).getByRole("button", { name: "Run request" }).click();
  await expect(content(page).getByText("req-42")).toBeVisible();
  await expect(content(page).getByText('"embedding"')).toBeVisible();
  expect(api.sent).toEqual([
    {
      operation: "embeddings",
      body: { input: ["Hello world"], model: "connections/local-inference/models/embedder" },
    },
  ]);
  await expect(page).toHaveURL(/op=embeddings/);
  // The request's JSON stays in the form and its draft, never in the address.
  expect(new URL(page.url()).searchParams.has("body")).toBe(false);
  expect(page.url()).not.toContain("Hello");

  // Raw shows the request and the response; the address keeps the view.
  await content(page).getByRole("radio", { name: "Raw" }).click();
  await expect(content(page).getByRole("group", { name: "Response" })).toContainText('"embedding"');
  await expect(page).toHaveURL(/view=raw/);

  // Opening the address again fills the form and sends nothing until the person runs it.
  await page.reload();
  await expect(content(page).getByRole("combobox", { name: "Operation" })).toHaveText("embeddings");
  await expect(content(page).getByRole("group", { name: "Request" })).toContainText("Hello world");
  await page.waitForTimeout(400);
  expect(api.sent).toHaveLength(1);
  await content(page).getByRole("button", { name: "Run request" }).click();
  await expect(content(page).getByRole("group", { name: "Response" })).toContainText('"embedding"');
  expect(api.sent).toHaveLength(2);

  await content(page).getByRole("button", { name: "Reset request" }).click();
  await expect(content(page).getByLabel("Model")).toHaveValue("");
  await expect(page).toHaveURL(/\/gateway$/);
  expect(api.errors).toEqual([]);
});

test("Inference gateway keeps an edited request for the visit, and never in the browser's storage", async ({
  page,
}) => {
  const api = await installGatewayApi(page, (_operation, _body, route) =>
    route.fulfill({ json: {} })
  );
  await page.goto("/gateway?model=generators%2Fchat");
  const editor = content(page).getByLabel("JSON request");
  await expect(content(page).getByRole("combobox", { name: "Operation" })).toHaveText(
    "chat/completions"
  );
  const body = '{"messages":[{"role":"user","content":"hi"}],"api_key":"marker-gateway-key"}';
  await editor.fill(body);
  const stored = () =>
    page.evaluate(() =>
      [localStorage, sessionStorage]
        .flatMap((storage) => Object.keys(storage).map((key) => `${key}=${storage.getItem(key)}`))
        .join("\n")
    );
  // Another view and back keeps the request.
  await content(page).getByRole("radio", { name: "Raw" }).click();
  await expect(page).toHaveURL(/view=raw/);
  await content(page).getByRole("radio", { name: "Response" }).click();
  await expect(page).not.toHaveURL(/view=raw/);
  await expect(editor).toHaveValue(body);
  expect(await stored()).not.toContain("marker-gateway-key");

  // A request body an earlier build kept in the browser's storage is removed when the console starts.
  await page.evaluate(() =>
    localStorage.setItem(
      'antfarm.drafts:["/db/v1",null]:playground.gateway.draft',
      JSON.stringify({ model: "generators/chat", request: '{"api_key":"marker-old-key"}' })
    )
  );
  await page.reload();
  await expect(content(page).getByRole("combobox", { name: "Operation" })).toHaveText(
    "chat/completions"
  );
  await expect(editor).not.toHaveValue(/marker-/);
  expect(await stored()).not.toContain("marker-");
  expect(api.sent).toEqual([]);
  expect(api.errors).toEqual([]);
});

test("Inference gateway opens an older address that holds a request's JSON, ignores it, and takes it out", async ({
  page,
}) => {
  const api = await installGatewayApi(page, (_operation, _body, route) =>
    route.fulfill({ json: {} })
  );
  await page.goto("/gateway?op=embeddings&body=%7B%22input%22%3A%5B%22secret%22%5D%7D");
  await expect(page).not.toHaveURL(/body=/);
  await expect(page).toHaveURL(/op=embeddings/);
  expect(page.url()).not.toContain("secret");
  expect(api.sent).toEqual([]);
  expect(api.errors).toEqual([]);
});

test("Inference gateway shows a streamed response, and the server's message under a failure", async ({
  page,
}) => {
  const state = { fail: false };
  const api = await installGatewayApi(page, (_operation, _body, route) =>
    state.fail
      ? route.fulfill({ status: 400, json: { error: { message: "messages must not be empty" } } })
      : route.fulfill({
          body: 'data: {"delta":"Hello"}\n\ndata: {"delta":" there"}\n\ndata: [DONE]\n\n',
          headers: { "content-type": "text/event-stream" },
        })
  );
  await page.goto("/gateway?model=generators%2Fchat");
  await expect(content(page).getByLabel("JSON request")).toContainText('"stream": true');
  await content(page).getByRole("button", { name: "Run request" }).click();
  await expect(content(page).getByText(/\[DONE\]/)).toBeVisible();

  state.fail = true;
  await content(page).getByRole("button", { name: "Run request" }).click();
  await expect(
    content(page).getByText("The server did not accept this request. Check the operation")
  ).toBeVisible();
  await expect(content(page).getByText(/messages must not be empty/)).toBeVisible();
  // The previous response stays under the failure.
  await expect(content(page).getByText(/\[DONE\]/)).toBeVisible();
  expect(api.sent).toHaveLength(2);
  expect(api.errors.filter((error) => !error.includes("400"))).toEqual([]);
});

test("Inference gateway plays an audio response", async ({ page }) => {
  const api = await installGatewayApi(page, (_operation, _body, route) =>
    route.fulfill({ body: Buffer.from([1, 2, 3, 4]), headers: { "content-type": "audio/mpeg" } })
  );
  await page.goto("/gateway?model=speakers%2Fvoice");
  await expect(content(page).getByRole("combobox", { name: "Operation" })).toHaveText("synthesize");
  await content(page).getByRole("button", { name: "Run request" }).click();
  await expect(content(page).locator('audio[aria-label="Audio response"]')).toBeVisible();
  await expect(content(page).getByText("4 B")).toBeVisible();
  expect(api.errors.filter((error) => !error.includes("Media"))).toEqual([]);
});

test("Inference gateway retries a busy model once without a word to the person", async ({
  page,
}) => {
  let calls = 0;
  await installGatewayApi(page, (_operation, _body, route) => {
    calls += 1;
    return calls === 1
      ? route.fulfill({
          status: 503,
          json: { error: "MODEL_RESOURCE_BUSY", retryable: true, retry_after_ms: 50 },
        })
      : route.fulfill({ json: { data: [] } });
  });
  await page.goto("/gateway?model=connections%2Flocal-inference%2Fmodels%2Fembedder");
  await content(page).getByRole("button", { name: "Run request" }).click();
  await expect(content(page).getByText('"data"')).toBeVisible();
  expect(calls).toBe(2);
});

test("Inference gateway shows one sentence and the installed models when public inference is off", async ({
  page,
}) => {
  const api = await installGatewayApi(
    page,
    (_operation, _body, route) =>
      route.fulfill({ status: 403, json: { error: { code: "PublicInferenceDisabled" } } }),
    {
      object: "list",
      public_inference_enabled: false,
      data: [{ id: "acme/demo", object: "model", task: "generate", invocable: false }],
    }
  );
  await page.goto("/gateway");
  await expect(content(page).getByText(/public inference is turned off/)).toBeVisible();
  await expect(
    content(page).getByRole("table", { name: "Installed models" }).getByText("acme/demo")
  ).toBeVisible();
  await expect(content(page).getByRole("button", { name: "Run request" })).toHaveCount(0);
  expect(api.sent).toEqual([]);
});

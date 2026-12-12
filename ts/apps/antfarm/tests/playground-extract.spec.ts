import { expect, test } from "./fixtures";
import { installPlaygroundApi } from "./playground-api";
import { content } from "./tables-api";

/**
 * Extract, end to end. The API is mocked: the extraction model finds each
 * label it is asked for where that label's word first stands in the text,
 * with a confidence that falls by label, and fills structures from fixed
 * values.
 */

const extractors = [
  { name: "mock-extractor", inputs: ["text"] },
  { name: "mock-extractor-second", inputs: ["text"] },
];

type Body = Record<string, unknown>;

function answer(body: Body) {
  const text = ((body.inputs as Array<{ content: string }>)[0]?.content ?? "") as string;
  const schema = body.schema as { entities?: string[]; structures?: Record<string, unknown> };
  if (schema.entities) {
    const words = [...text.matchAll(/[A-Z][a-zA-Z]+/g)];
    return {
      object: "extraction",
      model: body.model,
      data: [
        {
          entities: schema.entities.flatMap((label, at) => {
            const word = words[at];
            if (!word || word.index === undefined) return [];
            return [
              {
                label,
                text: word[0],
                start: word.index,
                end: word.index + word[0].length,
                score: 0.95 - at * 0.2,
              },
            ];
          }),
        },
      ],
    };
  }
  return {
    object: "extraction",
    model: body.model,
    data: [
      {
        structures: {
          person: [
            {
              name: { value: "John Smith", score: 0.99 },
              company: { value: "Google", score: 0.9 },
            },
            { name: { value: "Jane Doe", score: 0.97 }, company: { value: "Google", score: 0.8 } },
          ],
        },
      },
    ],
  };
}

test("Extract marks the entities of a sample, filters them without a run, and keeps its choices in the address", async ({
  page,
}) => {
  const api = await installPlaygroundApi(page, {
    models: { extractors },
    operations: { extract: (body, route) => route.fulfill({ json: answer(body) }) },
  });
  await page.goto("/playground/extract");
  await expect(content(page).getByRole("heading", { level: 1, name: "Extract" })).toBeVisible();
  await expect(content(page).getByRole("button", { name: "Extract entities" })).toBeDisabled();

  await content(page).getByRole("button", { name: "Load sample", exact: true }).click();
  await page.getByRole("menuitem", { name: /Tech news/ }).click();
  await expect(content(page).getByRole("textbox", { name: "Text" })).not.toHaveValue("");
  await content(page).getByRole("button", { name: "Extract entities" }).click();

  const table = content(page).getByRole("table", { name: "Entities found" });
  // The model found five; three reach the lowest confidence shown at first, 50%.
  await expect(table.getByRole("row")).toHaveCount(4);
  await expect(content(page).getByRole("list", { name: "Legend" })).toContainText("location");
  expect(api.sent).toHaveLength(1);
  expect(api.sent[0]?.body).toMatchObject({
    model: "mock-extractor",
    schema: { entities: ["person", "organization", "location", "product", "date"] },
    options: { include_confidence: true, include_spans: true },
  });
  await expect(page).toHaveURL(/model=mock-extractor/);
  await expect(page).toHaveURL(/connection=local-inference/);
  await expect(page).toHaveURL(/label=product/);
  // The text stays in the form and its draft, never in the address.
  expect(new URL(page.url()).searchParams.has("text")).toBe(false);
  expect(page.url()).not.toContain("Cupertino");

  // The lowest confidence filters what is shown, and nothing is sent.
  const lowest = content(page).getByRole("spinbutton", { name: "Lowest confidence shown" });
  await lowest.fill("0");
  await expect(table.getByRole("row")).toHaveCount(6);
  await expect(content(page).getByRole("list", { name: "Legend" })).toContainText("date");
  await lowest.fill("70");
  await expect(table.getByRole("row")).toHaveCount(3);
  await expect(page).toHaveURL(/lowest=70/);
  expect(api.sent).toHaveLength(1);

  // Table and JSON views, and Raw, are kept in the address.
  await content(page).getByRole("radio", { name: "JSON" }).click();
  await expect(page).toHaveURL(/view=json/);
  // The entities as JSON carry one copy button, the result's own.
  await expect(content(page).getByRole("group", { name: "Entities as JSON" })).toContainText(
    '"label"'
  );
  await expect(content(page).getByRole("button", { name: "Copy entities" })).toHaveCount(1);
  await content(page).getByRole("radio", { name: "Raw" }).click();
  await expect(content(page).getByRole("group", { name: "Response" })).toContainText('"label"');

  // Opening the address again shows the text from the draft kept for this
  // connection and model, and sends nothing until the person runs it.
  const sent = api.sent.length;
  await page.reload();
  await expect(content(page).getByRole("textbox", { name: "Text" })).toHaveValue(/Cupertino/);
  await page.waitForTimeout(400);
  expect(api.sent).toHaveLength(sent);
  await content(page).getByRole("button", { name: "Extract entities" }).click();
  await expect(content(page).getByRole("group", { name: "Response" })).toContainText('"label"');
  expect(api.sent.length).toBeGreaterThan(sent);

  // A label is added and removed with the keyboard and buttons.
  await content(page).getByRole("textbox", { name: "New label" }).fill("Event");
  await content(page).getByRole("textbox", { name: "New label" }).press("Enter");
  await expect(content(page).getByRole("button", { name: "Remove label event" })).toBeVisible();
  await content(page).getByRole("button", { name: "Remove label event" }).click();
  await expect(content(page).getByRole("button", { name: "Remove label event" })).toHaveCount(0);

  await content(page).getByRole("button", { name: "Reset request" }).click();
  await expect(content(page).getByRole("textbox", { name: "Text" })).toHaveValue("");
  expect(api.errors).toEqual([]);
});

test("Extract fills a schema from the structured sample", async ({ page }) => {
  const api = await installPlaygroundApi(page, {
    models: { extractors },
    operations: { extract: (body, route) => route.fulfill({ json: answer(body) }) },
  });
  await page.goto("/playground/extract");
  await content(page).getByRole("button", { name: "Load sample", exact: true }).click();
  await page.getByRole("menuitem", { name: /People and companies/ }).click();
  await expect(content(page).getByRole("radio", { name: "Structured data" })).toBeChecked();
  await content(page).getByRole("switch", { name: "Include confidence" }).click();
  await content(page).getByRole("button", { name: "Extract data" }).click();

  await expect(content(page).getByRole("listitem", { name: "person 2" })).toContainText("Jane Doe");
  expect(api.sent[0]?.body).toMatchObject({
    schema: {
      structures: { person: { fields: { name: "str", age: "str", company: "str", role: "str" } } },
    },
    options: { threshold: 0.3, include_confidence: true, include_spans: false },
  });
  await content(page).getByRole("radio", { name: "Table" }).click();
  await expect(
    content(page).getByRole("table", { name: "Values found" }).getByRole("row")
  ).toHaveCount(5);
  await expect(content(page).getByRole("button", { name: "Copy data" })).toBeVisible();

  // The schema needs a name for each field before it runs.
  await content(page).getByRole("button", { name: "Add field" }).click();
  await expect(content(page).getByText("Name every field of person.")).toBeVisible();
  await expect(content(page).getByRole("button", { name: "Extract data" })).toBeDisabled();
  expect(api.errors).toEqual([]);
});

test("Extract keeps the last result under a failure and shows the server's message", async ({
  page,
}) => {
  const state = { fail: false };
  const api = await installPlaygroundApi(page, {
    models: { extractors },
    operations: {
      extract: (body, route) =>
        state.fail
          ? route.fulfill({
              status: 404,
              json: { error: "MODEL_NOT_FOUND", message: "model not found" },
            })
          : route.fulfill({ json: answer(body) }),
    },
  });
  await page.goto("/playground/extract?label=person&model=mock-extractor");
  await content(page).getByRole("textbox", { name: "Text" }).fill("Alice met Bob");
  await content(page).getByRole("button", { name: "Extract entities" }).click();
  const table = content(page).getByRole("table", { name: "Entities found" });
  await expect(table.getByRole("row")).toHaveCount(2);

  state.fail = true;
  await content(page)
    .getByRole("combobox", { name: "Extraction model" })
    .fill("not-listed-extractor");
  await content(page).getByRole("button", { name: "Extract entities" }).click();
  await expect(
    content(page).getByText("The model the request names was not found on this connection.")
  ).toBeVisible();
  await expect(content(page).getByText("MODEL_NOT_FOUND")).toBeVisible();
  await expect(table.getByRole("row")).toHaveCount(2);
  expect(api.errors.filter((error) => !error.includes("404"))).toEqual([]);
});

test("Extract retries a busy model once without a word to the person", async ({ page }) => {
  let calls = 0;
  const api = await installPlaygroundApi(page, {
    models: { extractors },
    operations: {
      extract: (body, route) => {
        calls += 1;
        return calls === 1
          ? route.fulfill({
              status: 503,
              json: { error: "MODEL_RESOURCE_BUSY", retryable: true, retry_after_ms: 50 },
            })
          : route.fulfill({ json: answer(body) });
      },
    },
  });
  await page.goto("/playground/extract?label=person&model=mock-extractor");
  await content(page).getByRole("textbox", { name: "Text" }).fill("Alice met Bob");
  await content(page).getByRole("button", { name: "Extract entities" }).click();
  await expect(
    content(page).getByRole("table", { name: "Entities found" }).getByRole("row")
  ).toHaveCount(2);
  expect(calls).toBe(2);
  expect(api.errors.filter((error) => !error.includes("503"))).toEqual([]);
});

test("Extract runs on the connection and model the address names", async ({ page }) => {
  const api = await installPlaygroundApi(page, {
    models: { extractors },
    lab: { extractors: [{ name: "lab-extractor", inputs: ["text"] }] },
    operations: { extract: (body, route) => route.fulfill({ json: answer(body) }) },
  });
  await page.goto("/playground/extract?model=lab-extractor&connection=lab&label=person");
  await content(page).getByRole("textbox", { name: "Text" }).fill("Alice");
  await content(page).getByRole("button", { name: "Extract entities" }).click();
  await expect(
    content(page).getByRole("table", { name: "Entities found" }).getByRole("row")
  ).toHaveCount(2);
  expect(api.sent.map((sent) => [sent.connection, sent.body.model])).toEqual([
    ["lab", "lab-extractor"],
  ]);

  // Another connection takes the result away.
  await content(page).getByRole("combobox", { name: "Connection" }).click();
  await page.getByRole("option", { name: "Local inference" }).click();
  await expect(content(page).getByRole("table", { name: "Entities found" })).toHaveCount(0);
  expect(api.errors).toEqual([]);
});

test("Extract opens an older address that holds the text, ignores it, and takes it out", async ({
  page,
}) => {
  const api = await installPlaygroundApi(page, {
    models: { extractors },
    operations: { extract: (body, route) => route.fulfill({ json: answer(body) }) },
  });
  await page.goto("/playground/extract?text=Secret+Alice&label=person&model=mock-extractor");
  await expect(page).not.toHaveURL(/text=/);
  await expect(page).toHaveURL(/label=person/);
  await expect(content(page).getByRole("textbox", { name: "Text" })).toHaveValue("");
  expect(api.sent).toEqual([]);
  expect(api.errors).toEqual([]);
});

test("Extract with no extraction model offers models to download and runs a typed one", async ({
  page,
}) => {
  const api = await installPlaygroundApi(page, {
    models: {},
    operations: { extract: (body, route) => route.fulfill({ json: answer(body) }) },
  });
  await page.goto("/playground/extract");
  await expect(content(page).getByText(/lists no extraction model/)).toBeVisible();
  await expect(content(page).getByRole("link", { name: "Browse models" })).toBeVisible();
  await content(page).getByRole("textbox", { name: "Extraction model" }).fill("typed-extractor");
  await content(page).getByRole("textbox", { name: "Text" }).fill("Alice met Bob");
  await content(page).getByRole("button", { name: "Extract entities" }).click();
  await expect.poll(() => api.sent.length).toBe(1);
  expect(api.sent[0]?.body.model).toBe("typed-extractor");
  expect(api.errors).toEqual([]);
});

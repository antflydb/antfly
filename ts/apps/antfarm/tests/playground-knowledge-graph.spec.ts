import { expect, test } from "./fixtures";
import { installPlaygroundApi } from "./playground-api";
import { content } from "./tables-api";

/**
 * Knowledge graph, end to end. The API is mocked: the model finds the first
 * two capitalized words of each document, a person and an organization, and
 * the first relation label from one to the other.
 */

const extractors = [
  { name: "mock-relations", inputs: ["text"], capabilities: ["relations"] },
  { name: "mock-relations-second", inputs: ["text"], capabilities: ["relations"] },
  { name: "mock-entities-only", inputs: ["text"], capabilities: ["named_entity_recognition"] },
];

function extract(body: Record<string, unknown>) {
  const inputs = body.inputs as Array<{ content: string }>;
  const schema = body.schema as { relations: Array<{ type: string }>; entities: string[] };
  return {
    object: "extraction",
    model: body.model,
    data: inputs.map(({ content: text }) => {
      const names = text.match(/[A-Z][a-zA-Z]+/g) ?? [];
      const entities = names.slice(0, 2).map((name, at) => ({
        text: name,
        label: schema.entities[at] ?? schema.entities[0],
        start: text.indexOf(name),
        end: text.indexOf(name) + name.length,
        score: 0.9 - at * 0.1,
      }));
      const relation = schema.relations[0]?.type;
      return {
        entities,
        relations:
          entities.length === 2 && relation
            ? [
                {
                  type: relation,
                  source: { entity_index: 0 },
                  target: { entity_index: 1 },
                  score: 0.75,
                },
              ]
            : [],
      };
    }),
  };
}

test("Knowledge graph builds the sample, draws it, and keeps its choices in the address", async ({
  page,
}) => {
  const api = await installPlaygroundApi(page, {
    models: { extractors },
    operations: { extract: (body, route) => route.fulfill({ json: extract(body) }) },
  });
  await page.goto("/playground/knowledge-graph");
  await expect(
    content(page).getByRole("heading", { level: 1, name: "Knowledge graph" })
  ).toBeVisible();
  await expect(content(page).getByRole("button", { name: "Build graph" })).toBeDisabled();
  // Only the extractors that find relations are offered as the name is typed.
  await expect(content(page).getByRole("combobox", { name: "Model" })).toHaveValue(
    "mock-relations"
  );
  await expect(content(page).locator("datalist option")).toHaveCount(2);
  await expect(content(page).locator('datalist option[value="mock-entities-only"]')).toHaveCount(0);

  await content(page).getByRole("button", { name: "Load sample", exact: true }).click();
  await expect(content(page).getByText("3 documents,")).toBeVisible();
  await content(page).getByRole("button", { name: "Build graph" }).click();

  const drawing = content(page).getByRole("img", { name: "Knowledge graph" });
  await expect(drawing).toBeVisible();
  expect(api.sent).toHaveLength(1);
  const sent = api.sent[0]?.body as {
    model: string;
    inputs: unknown[];
    schema: { entities: string[]; relations: Array<{ type: string }> };
    options: { resolver: { similarity_threshold: number } };
  };
  expect(sent.model).toBe("mock-relations");
  expect(sent.inputs).toHaveLength(3);
  expect(sent.schema.entities).toEqual(["person", "organization", "location", "date"]);
  expect(sent.options.resolver.similarity_threshold).toBe(0.85);
  await expect(page).toHaveURL(/model=mock-relations/);
  await expect(page).toHaveURL(/connection=local-inference/);
  // The text stays in the form and its draft, never in the address.
  expect(new URL(page.url()).searchParams.has("text")).toBe(false);
  expect(page.url()).not.toContain("Hawthorne");

  // A node and an edge show what they hold.
  await content(page).getByRole("button", { name: "Choose entity SpaceX, person" }).click();
  await expect(content(page).getByRole("heading", { name: "SpaceX" })).toBeVisible();
  await expect(content(page).getByText("SpaceX founded Hawthorne", { exact: true })).toBeVisible();
  await content(page).getByRole("button", { name: "Choose relation Elon founded Musk" }).click();
  await expect(content(page).getByRole("heading", { name: "Elon founded Musk" })).toBeVisible();

  // The Table view lists the nodes and the edges; Raw shows the request and the response.
  await content(page).getByRole("radio", { name: "Table" }).click();
  await expect(page).toHaveURL(/view=table/);
  await expect(content(page).getByRole("table", { name: "Nodes" }).getByRole("row")).toHaveCount(7);
  await expect(content(page).getByRole("table", { name: "Edges" }).getByRole("row")).toHaveCount(4);
  await content(page).getByRole("radio", { name: "Raw" }).click();
  await expect(content(page).getByRole("group", { name: "Response" })).toContainText('"relations"');

  // A change to a label, run again: the request takes it.
  await content(page).getByRole("button", { name: "Remove relation label founded" }).click();
  await content(page).getByRole("textbox", { name: "New relation label" }).fill("Leads");
  await content(page).getByRole("textbox", { name: "New relation label" }).press("Enter");
  await expect(
    content(page).getByRole("button", { name: "Remove relation label leads" })
  ).toBeVisible();
  await content(page).getByRole("switch", { name: "Track provenance" }).click();
  await content(page).getByRole("button", { name: "Build graph" }).click();
  await expect.poll(() => api.sent.length).toBe(2);
  const again = api.sent[1]?.body as {
    schema: { relations: Array<{ type: string }> };
    options: { resolver: { track_provenance: boolean } };
  };
  expect(again.schema.relations.map((relation) => relation.type)).toEqual([
    "works_at",
    "located_in",
    "ceo_of",
    "acquired",
    "leads",
  ]);
  expect(again.options.resolver.track_provenance).toBe(false);
  await expect(page).toHaveURL(/provenance=no/);

  // Opening the address again shows the text from the draft kept for this
  // connection and model, and sends nothing until the person runs it.
  const asked = api.sent.length;
  await page.reload();
  await expect(content(page).getByRole("textbox", { name: "Text" })).toHaveValue(/Hawthorne/);
  await page.waitForTimeout(400);
  expect(api.sent).toHaveLength(asked);
  await content(page).getByRole("button", { name: "Build graph" }).click();
  await expect(content(page).getByRole("group", { name: "Response" })).toContainText('"works_at"');
  await content(page).getByRole("radio", { name: "Graph" }).click();
  await expect(content(page).getByRole("button", { name: "Copy graph" })).toBeVisible();

  // Reset empties the request and the address.
  await content(page).getByRole("button", { name: "Reset request" }).click();
  await expect(content(page).getByRole("textbox", { name: "Text" })).toHaveValue("");
  await expect(
    content(page).getByRole("button", { name: "Remove relation label founded" })
  ).toBeVisible();
  expect(api.errors).toEqual([]);
});

test("Knowledge graph keeps the last graph under a failure and shows the server's message", async ({
  page,
}) => {
  const state = { fail: false };
  const api = await installPlaygroundApi(page, {
    models: { extractors },
    operations: {
      extract: (body, route) =>
        state.fail
          ? route.fulfill({ status: 400, json: { error: "relation label too long" } })
          : route.fulfill({ json: extract(body) }),
    },
  });
  await page.goto("/playground/knowledge-graph?model=mock-relations&view=table");
  await content(page).getByRole("textbox", { name: "Text" }).fill("Ada met Charles");
  await content(page).getByRole("button", { name: "Build graph" }).click();
  const nodes = content(page).getByRole("table", { name: "Nodes" });
  await expect(nodes.getByRole("row")).toHaveCount(3);

  state.fail = true;
  await content(page).getByRole("textbox", { name: "Text" }).fill("Grace met Alan");
  await content(page).getByRole("button", { name: "Build graph" }).click();
  await expect(
    content(page).getByText("The server did not accept this request. Check the text")
  ).toBeVisible();
  await expect(content(page).getByText("relation label too long")).toBeVisible();
  await expect(nodes.getByRole("row")).toHaveCount(3);
  expect(api.errors.filter((error) => !error.includes("400"))).toEqual([]);
});

test("Knowledge graph retries a busy model once without a word to the person", async ({ page }) => {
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
          : route.fulfill({ json: extract(body) });
      },
    },
  });
  await page.goto("/playground/knowledge-graph?model=mock-relations");
  await content(page).getByRole("textbox", { name: "Text" }).fill("Ada met Charles");
  await content(page).getByRole("button", { name: "Build graph" }).click();
  await expect(content(page).getByRole("img", { name: "Knowledge graph" })).toBeVisible();
  expect(calls).toBe(2);
  expect(api.errors.filter((error) => !error.includes("503"))).toEqual([]);
});

test("Knowledge graph runs on the connection and model the address names", async ({ page }) => {
  const api = await installPlaygroundApi(page, {
    models: { extractors },
    lab: { extractors: [{ name: "lab-relations", inputs: ["text"], capabilities: ["relations"] }] },
    operations: { extract: (body, route) => route.fulfill({ json: extract(body) }) },
  });
  await page.goto("/playground/knowledge-graph?model=lab-relations&connection=lab");
  await content(page).getByRole("textbox", { name: "Text" }).fill("Ada met Charles");
  await content(page).getByRole("button", { name: "Build graph" }).click();
  await expect(content(page).getByRole("img", { name: "Knowledge graph" })).toBeVisible();
  expect(api.sent.map((sent) => [sent.connection, sent.body.model])).toEqual([
    ["lab", "lab-relations"],
  ]);

  // Another connection takes the result away.
  await content(page).getByRole("combobox", { name: "Connection" }).click();
  await page.getByRole("option", { name: "Local inference" }).click();
  await expect(content(page).getByRole("img", { name: "Knowledge graph" })).toHaveCount(0);
  expect(api.errors).toEqual([]);
});

test("Knowledge graph opens an older address that holds the text, ignores it, and takes it out", async ({
  page,
}) => {
  const api = await installPlaygroundApi(page, {
    models: { extractors },
    operations: { extract: (body, route) => route.fulfill({ json: extract(body) }) },
  });
  await page.goto("/playground/knowledge-graph?text=Secret+Ada&model=mock-relations&threshold=0.7");
  await expect(page).not.toHaveURL(/text=/);
  await expect(page).toHaveURL(/threshold=0\.7/);
  await expect(content(page).getByRole("textbox", { name: "Text" })).toHaveValue("");
  expect(api.sent).toEqual([]);
  expect(api.errors).toEqual([]);
});

test("Knowledge graph runs a model the connection does not list and shows the server's refusal", async ({
  page,
}) => {
  const api = await installPlaygroundApi(page, {
    models: { extractors },
    operations: {
      extract: (body, route) =>
        body.model === "typed-relations"
          ? route.fulfill({
              status: 404,
              json: { error: "MODEL_NOT_FOUND", message: "model not found" },
            })
          : route.fulfill({ json: extract(body) }),
    },
  });
  await page.goto("/playground/knowledge-graph");
  await content(page).getByRole("combobox", { name: "Model" }).fill("typed-relations");
  await content(page).getByRole("textbox", { name: "Text" }).fill("Ada met Charles");
  await content(page).getByRole("button", { name: "Build graph" }).click();
  await expect.poll(() => api.sent.length).toBe(1);
  expect(api.sent[0]?.body.model).toBe("typed-relations");
  await expect(content(page).getByText("MODEL_NOT_FOUND")).toBeVisible();
  expect(api.errors.filter((error) => !error.includes("404"))).toEqual([]);
});

test("Knowledge graph sends a model that finds untyped entities the type ENTITY", async ({
  page,
}) => {
  const api = await installPlaygroundApi(page, {
    models: {
      extractors: [
        {
          name: "custom/renamed",
          inputs: ["text"],
          capabilities: ["relations", "untyped_entities"],
        },
      ],
    },
    operations: { extract: (body, route) => route.fulfill({ json: extract(body) }) },
  });
  await page.goto("/playground/knowledge-graph");
  await expect(
    content(page)
      .getByRole("group", { name: "Entity labels", exact: true })
      .getByText(/finds entities without types/)
  ).toBeVisible();
  await content(page)
    .getByRole("textbox", { name: "New relation label" })
    .fill("person::works_for::organization");
  await content(page).getByRole("button", { name: "Add relation label" }).click();
  await content(page).getByRole("textbox", { name: "Text" }).fill("Ada works for Acme");
  await content(page).getByRole("button", { name: "Build graph" }).click();
  await expect.poll(() => api.sent.length).toBe(1);
  const schema = api.sent[0]?.body.schema as {
    entities: string[];
    relations: Array<{ type: string }>;
  };
  expect(schema.entities).toEqual(["ENTITY"]);
  expect(schema.relations.at(-1)).toEqual({ type: "works_for" });
  expect(api.errors).toEqual([]);
});

test("Knowledge graph with no model that finds relations offers models to download and still runs", async ({
  page,
}) => {
  const api = await installPlaygroundApi(page, {
    models: { extractors: [extractors[2] as (typeof extractors)[number]] },
    operations: { extract: (body, route) => route.fulfill({ json: extract(body) }) },
  });
  await page.goto("/playground/knowledge-graph");
  await expect(content(page).getByText(/lists no relation extraction model/)).toBeVisible();
  await expect(content(page).getByRole("link", { name: "Browse models" })).toBeVisible();
  await content(page).getByRole("textbox", { name: "Model" }).fill("typed-relations");
  await content(page).getByRole("textbox", { name: "Text" }).fill("Ada met Charles");
  await content(page).getByRole("button", { name: "Build graph" }).click();
  await expect.poll(() => api.sent.length).toBe(1);
  expect(api.sent[0]?.body.model).toBe("typed-relations");
  expect(api.errors).toEqual([]);
});

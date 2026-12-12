import type { Page } from "@playwright/test";
import { expect, test } from "./fixtures";
import { breadcrumb, content, installTablesApi } from "./tables-api";

/**
 * Ask and Answer pipeline, end to end. The API is mocked: it answers a
 * question with the event stream below, and keeps every request it was sent.
 */

const DOCS = {
  documents: 3,
  indexes: {
    full_text_index_v1: { type: "full_text" },
    by_meaning: { type: "embeddings", embedder: { provider: "ollama", model: "all-minilm" } },
    titles: { type: "embeddings" },
  },
};

const HITS = [
  {
    _id: "river-1",
    _score: 0.91,
    _source: { title: "Cold river", url: "https://rivers.example/cold" },
  },
  { _id: "hill-2", _score: 0.64, _source: { title: "Green hill" } },
];

function frames(events: Array<[string, unknown]>): string {
  return events
    .map(([event, data]) => `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`)
    .join("");
}

async function install(page: Page, { generator = true } = {}) {
  await page.addInitScript((withGenerator) => {
    if (withGenerator) {
      localStorage.setItem(
        "antfarm-dashboard-generator",
        JSON.stringify({ provider: "ollama", model: "llama3" })
      );
    }
  }, generator);
  const api = await installTablesApi(page, { docs: structuredClone(DOCS) });
  const asked: Array<Record<string, unknown>> = [];
  const state = { refuse: false };
  await page.route("**/db/v1/agents/retrieval", (route) => {
    const body = route.request().postDataJSON() as {
      query: string;
      steps?: Record<string, unknown>;
    };
    asked.push(body);
    if (state.refuse) {
      return route.fulfill({ status: 400, json: { error: "generator is not configured" } });
    }
    return route.fulfill({
      contentType: "text/event-stream",
      body: frames([
        ...(body.steps?.classification
          ? ([["classification", { strategy: "simple", semantic_mode: "rewrite" }]] as Array<
              [string, unknown]
            >)
          : []),
        ...HITS.map((hit): [string, unknown] => ["hit", hit]),
        ["generation", `Answer to "${body.query}": `],
        ["generation", "the Cold river."],
        [
          "done",
          {
            status: "completed",
            hits: HITS,
            ...(body.steps?.followup ? { followup_questions: ["Which hills are green?"] } : {}),
            ...(body.steps?.confidence
              ? { generation_confidence: 0.82, context_relevance: 0.7 }
              : {}),
          },
        ],
      ]),
    });
  });
  return { ...api, asked, state };
}

function question(page: Page) {
  return content(page).getByLabel("Question", { exact: true });
}

/** The turns of the conversation, as the template draws them. */
function turns(page: Page) {
  return content(page).locator('[data-slot="workbench-turn"]');
}

test("a question is asked, answered with its sources, followed up and cleared", async ({
  page,
}) => {
  const api = await install(page);
  await page.goto("/tables/docs/ask");
  await expect(breadcrumb(page)).toHaveText(/Tables.*docs.*Ask/);
  await expect(content(page).getByRole("heading", { level: 1, name: "Ask" })).toBeVisible();
  await expect(
    content(page).getByText("Ask a question to see the answer and the documents it came from.")
  ).toBeVisible();
  const run = content(page).getByRole("button", { name: "Ask question" });
  await expect(run).toBeDisabled();

  // The steps of the pipeline are set beside the question, not under Options.
  await content(page).getByLabel("Suggest follow-up questions").click();
  await content(page).getByLabel("Rate confidence in the answer").click();
  await question(page).fill("Which rivers are cold?");
  // Enter in the question sends it.
  await question(page).press("Enter");

  const first = turns(page).filter({ hasText: "Which rivers are cold?" });
  await expect(
    first.getByText('Answer to "Which rivers are cold?": the Cold river.')
  ).toBeVisible();
  await expect(first.getByText("Answered by ollama/llama3", { exact: false })).toBeVisible();
  await expect(first.getByRole("progressbar", { name: "Confidence in the answer" })).toBeVisible();
  await expect(first.getByText("82%")).toBeVisible();
  await first.getByText("2 sources").click();
  await expect(first.getByText("river-1")).toBeVisible();
  await expect(first.getByRole("link", { name: "Cold river" })).toHaveAttribute(
    "href",
    "https://rivers.example/cold"
  );
  await expect(question(page)).toHaveValue("");
  expect(api.asked[0]).toMatchObject({
    query: "Which rivers are cold?",
    generator: { provider: "ollama", model: "llama3" },
    queries: [{ table: "docs", retrievers: { by_meaning: { semantic: { index: "by_meaning" } } } }],
  });

  // A follow-up question is asked with the conversation so far.
  await content(page).getByRole("button", { name: "Which hills are green?" }).click();
  await expect(turns(page)).toHaveCount(2);
  expect(api.asked[1]).toMatchObject({
    query: "Which hills are green?",
    messages: [
      { role: "user", content: "Which rivers are cold?" },
      { role: "assistant", content: 'Answer to "Which rivers are cold?": the Cold river.' },
    ],
  });

  await content(page).getByRole("button", { name: "Clear conversation" }).click();
  await expect(turns(page)).toHaveCount(0);
  expect(api.errors).toEqual([]);
});

test("the index a question is searched in is kept in the address", async ({ page }) => {
  const api = await install(page);
  await page.goto("/tables/docs/ask?index=titles");
  await question(page).fill("Which rivers?");
  await content(page).getByRole("button", { name: "Ask question" }).click();
  await expect(turns(page)).toHaveCount(1);
  expect(api.asked[0]).toMatchObject({
    queries: [{ retrievers: { titles: { semantic: { index: "titles" } } } }],
  });

  await content(page).getByLabel("Index", { exact: true }).click();
  await page.getByRole("option", { name: /No vector index/ }).click();
  await expect(page).toHaveURL(/\/tables\/docs\/ask\?retrieval=planned$/);
  // The conversation stays when the index changes, until the person clears it.
  await expect(turns(page)).toHaveCount(1);
  expect(api.errors).toEqual([]);
});

test("a refused question says so, keeps the question, and is asked again on retry", async ({
  page,
}) => {
  const api = await install(page);
  api.state.refuse = true;
  await page.goto("/tables/docs/ask");
  await question(page).fill("Which rivers are cold?");
  await content(page).getByRole("button", { name: "Ask question" }).click();
  await expect(content(page).getByText("Unable to answer this question")).toBeVisible();
  await expect(
    content(page).getByText(
      "The server did not accept this question. Check the generator and the options, then retry."
    )
  ).toBeVisible();
  // What the server said is shown as data under the sentence.
  await expect(content(page).getByText("generator is not configured")).toBeVisible();
  await expect(question(page)).toHaveValue("Which rivers are cold?");

  api.state.refuse = false;
  await content(page).getByRole("button", { name: "Retry" }).click();
  await expect(turns(page)).toHaveCount(1);
  await expect(content(page).getByRole("alert")).toHaveCount(0);
});

test("the run button is held until a generator is chosen", async ({ page }) => {
  const api = await install(page, { generator: false });
  await page.goto("/tables/docs/ask");
  await question(page).fill("Which rivers are cold?");
  await expect(content(page).getByRole("button", { name: "Ask question" })).toBeDisabled();
  await expect(
    content(page).getByText(
      "No generator is chosen. Choose one under Generator, or set a default generator in Preferences."
    )
  ).toBeVisible();
  await expect(content(page).getByRole("link", { name: "Open Preferences" })).toBeVisible();
  expect(api.asked).toEqual([]);
  expect(api.errors).toEqual([]);
});

test("the answer pipeline lists its steps, draws them, and keeps the view in the address", async ({
  page,
}) => {
  const api = await install(page);
  await page.goto("/tables/docs/ask/pipeline");
  await expect(breadcrumb(page)).toHaveText(/Tables.*docs.*Answer pipeline/);
  await expect(
    content(page).getByText("Run the pipeline to see the steps that answer the question.")
  ).toBeVisible();
  await content(page).getByLabel("Classify the question").click();
  await content(page).getByLabel("Suggest follow-up questions").click();
  await question(page).fill("Which rivers are cold?");
  await content(page).getByRole("button", { name: "Run pipeline" }).click();

  // The first view reads the trace from top to bottom.
  const answer = content(page).locator('[data-slot="pipeline-answer"]');
  await expect(answer.getByRole("heading", { name: "Retrieved documents" })).toBeVisible();
  await expect(answer.getByRole("link", { name: "Cold river" })).toBeVisible();
  await expect(content(page).getByRole("link", { name: "Open Ask" })).toHaveAttribute(
    "href",
    "/tables/docs/ask"
  );

  await content(page).getByRole("radio", { name: "Steps" }).click();
  await expect(page).toHaveURL(/\/tables\/docs\/ask\/pipeline\?view=steps$/);
  const steps = content(page).getByRole("table", { name: "Pipeline steps" });
  await expect(steps.getByRole("row")).toHaveCount(5);
  await expect(steps.getByRole("row", { name: /Search/ })).toContainText("2 documents");
  await expect(steps.getByRole("row", { name: /Generation/ })).toContainText("ollama/llama3");
  await expect(
    content(page).getByText('Answer to "Which rivers are cold?": the Cold river.')
  ).toBeVisible();
  expect(api.asked[0]).toMatchObject({
    steps: { generation: {}, classification: {}, followup: { count: 3 } },
  });

  // At phone width the table keeps the step and its status, and each step's section says the rest.
  await page.setViewportSize({ width: 390, height: 844 });
  await expect(steps.getByRole("columnheader")).toHaveCount(2);
  const searchStep = content(page).getByRole("region", { name: "Search" });
  await expect(searchStep).toContainText("2 documents");
  const fits = await steps.evaluate((table) => {
    const frame = table.parentElement as HTMLElement;
    return frame.scrollWidth <= frame.clientWidth + 1;
  });
  expect(fits).toBe(true);
  await page.setViewportSize({ width: 1280, height: 720 });
  await expect(steps.getByRole("columnheader")).toHaveCount(4);

  await content(page).getByRole("radio", { name: "Diagram" }).click();
  await expect(page).toHaveURL(/\/tables\/docs\/ask\/pipeline\?view=diagram$/);
  const diagram = content(page).getByRole("group", { name: "Pipeline diagram" });
  await diagram.getByRole("button", { name: /Classification/ }).click();
  await expect(content(page).getByText("simple")).toBeVisible();

  // A follow-up question is put in the request, and is not run by itself.
  await diagram.getByRole("button", { name: /Follow-up/ }).click();
  await content(page).getByRole("button", { name: "Which hills are green?" }).click();
  await expect(question(page)).toHaveValue("Which hills are green?");
  expect(api.asked).toHaveLength(1);

  // The view is read from the address when the page is opened again.
  await page.reload();
  await expect(content(page).getByRole("button", { name: "Run pipeline" })).toBeVisible();
  expect(api.errors).toEqual([]);
});

test("Ask and Answer pipeline fit a phone", async ({ page }) => {
  const api = await install(page);
  await page.setViewportSize({ width: 390, height: 844 });
  for (const [path, run] of [
    ["/tables/docs/ask", "Ask question"],
    ["/tables/docs/ask/pipeline?view=diagram", "Run pipeline"],
  ] as const) {
    await page.goto(path);
    await content(page).getByLabel("Classify the question").click();
    await content(page).getByLabel("Rate confidence in the answer").click();
    await question(page).fill("Which rivers are cold?");
    const before = api.asked.length;
    await content(page).getByRole("button", { name: run }).click();
    // The answer has arrived when the request is no longer running.
    await expect.poll(() => api.asked.length).toBeGreaterThan(before);
    await expect(content(page).getByRole("button", { name: "Cancel request" })).toHaveCount(0);
    await expect(content(page).getByRole("button", { name: run })).toBeVisible();
    const overflow = await page.evaluate(
      () => document.documentElement.scrollWidth - document.documentElement.clientWidth
    );
    expect(overflow, `${path} horizontal overflow`).toBeLessThanOrEqual(1);
  }
  expect(api.errors).toEqual([]);
});

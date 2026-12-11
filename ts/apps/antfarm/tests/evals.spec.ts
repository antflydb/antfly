import type { Page } from "@playwright/test";
import { expect, test } from "./fixtures";
import { breadcrumb, content, installTablesApi } from "./tables-api";

/**
 * Eval sets, end to end. The sets are kept in the browser. The API is mocked:
 * the retrieval agent answers each question and scores the first as passed
 * and the rest as failed.
 */

async function install(page: Page) {
  const api = await installTablesApi(page, {
    docs: { documents: 3, indexes: { full_text_index_v0: { type: "full_text" } } },
    archive: { documents: 0, indexes: { full_text_index_v0: { type: "full_text" } } },
  });
  const asked: Array<Record<string, unknown>> = [];
  const state = { refuse: false };
  await page.route("**/db/v1/agents/retrieval", (route) => {
    const body = route.request().postDataJSON() as Record<string, unknown>;
    asked.push(body);
    if (state.refuse) {
      return route.fulfill({
        status: 400,
        json: { error: "steps.generation requires a generator" },
      });
    }
    const pass = String(body.query).includes("France");
    return route.fulfill({
      json: {
        generation: `Answer ${asked.length}`,
        eval_result: {
          scores: {
            generation: {
              correctness: {
                score: pass ? 1 : 0.25,
                pass,
                reason: pass ? "It agrees." : "It differs.",
              },
            },
          },
        },
      },
    });
  });
  return { ...api, asked, state };
}

test("an eval set is created, filled, evaluated, exported and deleted", async ({ page }) => {
  const api = await install(page);
  await page.goto("/tables/docs/evals");
  await expect(breadcrumb(page)).toHaveText(/Tables.*docs.*Eval sets/);
  await expect(content(page).getByText(/No eval sets yet\./)).toBeVisible();
  await content(page).getByRole("link", { name: "Create eval set" }).click();

  await expect(page).toHaveURL(/\/tables\/docs\/evals\/new$/);
  await content(page).getByLabel("Eval set name").fill("Capitals");
  await content(page).getByRole("button", { name: "Create eval set" }).click();
  await expect(page).toHaveURL(/\/tables\/docs\/evals\/Capitals$/);
  await expect(breadcrumb(page)).toHaveText(/Tables.*docs.*Eval sets.*Capitals/);
  await expect(content(page).getByText(/This eval set has no items yet/)).toBeVisible();

  for (const [question, answer] of [
    ["What is the capital of France?", "Paris."],
    ["What is the capital of Peru?", "Lima."],
  ]) {
    await content(page).getByRole("link", { name: "Add item" }).click();
    await content(page)
      .getByLabel("Question")
      .fill(question as string);
    await content(page)
      .getByLabel("Expected answer")
      .fill(answer as string);
    await content(page).getByRole("button", { name: "Add item" }).click();
    await expect(page).toHaveURL(/\/tables\/docs\/evals\/Capitals$/);
  }
  await expect(content(page).getByRole("table", { name: "Items" }).getByRole("row")).toHaveCount(3);

  // Export saves a file that Import reads.
  const download = page.waitForEvent("download");
  await content(page).getByRole("button", { name: "Export eval set" }).click();
  expect((await download).suggestedFilename()).toBe("Capitals.json");

  await content(page).getByRole("link", { name: "Run evaluation" }).click();
  await expect(page).toHaveURL(/\/tables\/docs\/evals\/Capitals\/run$/);
  await expect(breadcrumb(page)).toHaveText(/Eval sets.*Capitals.*Evaluate/);
  // The set's items are shown beside the request.
  await expect(
    content(page).getByRole("region", { name: "Items" }).getByText("What is the capital of Peru?")
  ).toBeVisible();
  await content(page).getByRole("button", { name: "Run evaluation" }).click();

  // The first view lists each result, which opens to the answer and what the judge said.
  const results = content(page).getByRole("list", { name: "Evaluated questions" });
  await expect(results.getByRole("listitem")).toHaveCount(2);
  await results.getByRole("button", { name: /What is the capital of Peru\?/ }).click();
  await expect(content(page).getByText("It differs.")).toBeVisible();
  await expect(content(page).getByText("Answer 2")).toBeVisible();
  await expect(content(page).getByRole("button", { name: "Copy results" })).toBeVisible();

  await content(page).getByRole("radio", { name: "Table", exact: true }).click();
  await expect(page).toHaveURL(/view=table$/);
  const rows = content(page).getByRole("table", { name: "Evaluated questions" });
  await expect(rows.getByRole("row")).toHaveCount(3);
  await expect(rows.getByRole("row").nth(1)).toContainText("Passed");
  await expect(rows.getByRole("row").nth(2)).toContainText("Failed");
  await expect(
    content(page).getByRole("table", { name: "Summary" }).getByRole("row").nth(1)
  ).toContainText("63%");
  expect(api.asked).toHaveLength(2);
  expect(api.asked[0]).toMatchObject({
    query: "What is the capital of France?",
    steps: { eval: { ground_truth: { expectations: "Paris." } } },
  });

  await content(page).getByRole("radio", { name: "Raw", exact: true }).click();
  await expect(page).toHaveURL(/view=raw$/);
  await expect(content(page).getByRole("group", { name: "Response" })).toContainText("It differs.");

  // The same set is listed under another table: sets belong to the browser.
  await page.goto("/tables/archive/evals");
  await content(page).getByRole("link", { name: "Capitals" }).click();
  await content(page).getByRole("button", { name: "Delete eval set" }).click();
  const dialog = page.getByRole("alertdialog");
  await expect(dialog).toContainText("Delete eval set Capitals?");
  await dialog.getByRole("button", { name: "Delete eval set" }).click();
  await expect(page).toHaveURL(/\/tables\/archive\/evals$/);
  await expect(content(page).getByText(/No eval sets yet\./)).toBeVisible();
  expect(api.errors).toEqual([]);
});

test("an eval set is imported from a promptfoo file, and an item is removed", async ({ page }) => {
  const api = await install(page);
  await page.goto("/tables/docs/evals");
  await content(page).getByRole("button", { name: "More actions" }).click();
  await page.getByRole("menuitem", { name: "Import eval set" }).click();
  await expect(page).toHaveURL(/\/tables\/docs\/evals\/import$/);
  await expect(
    content(page).getByRole("button", { name: "Import eval set" })
  ).toHaveAccessibleDescription(/\S/);

  await content(page)
    .getByLabel("JSON file")
    .setInputFiles({
      name: "geography.json",
      mimeType: "application/json",
      buffer: Buffer.from(
        JSON.stringify([
          { vars: { question: "Capital of Chile?", reference_answer: "Santiago." } },
          { vars: { question: "Capital of Kenya?", reference_answer: "Nairobi." } },
          { vars: { question: "No expected answer" } },
        ])
      ),
    });
  await expect(content(page).getByText(/A promptfoo test file, with 2 items\./)).toBeVisible();
  await expect(content(page).getByLabel("Eval set name")).toHaveValue("geography");
  await content(page).getByRole("button", { name: "Import eval set" }).click();
  await expect(page).toHaveURL(/\/tables\/docs\/evals\/geography$/);

  await content(page).getByRole("button", { name: "Remove item: Capital of Chile?" }).click();
  const dialog = page.getByRole("alertdialog");
  await dialog.getByRole("button", { name: "Remove item" }).click();
  await expect(content(page).getByRole("table", { name: "Items" }).getByRole("row")).toHaveCount(2);
  expect(api.errors).toEqual([]);
});

test("an evaluation shows a refused question as an error row and can be run again", async ({
  page,
}) => {
  const api = await install(page);
  api.state.refuse = true;
  await page.goto("/tables/docs/evals");
  await content(page).getByRole("button", { name: "More actions" }).click();
  await page.getByRole("menuitem", { name: "Add sample eval set" }).click();
  await content(page).getByRole("link", { name: "Run evaluation" }).click();
  await content(page).getByRole("button", { name: "Run evaluation" }).press("Enter");
  const results = content(page).getByRole("list", { name: "Evaluated questions" });
  await expect(results.getByRole("listitem")).toHaveCount(3);
  const first = results.getByRole("listitem").first();
  await expect(first).toContainText("Error");
  // The row opens to the page's sentence and what the server said.
  await first.getByRole("button").click();
  await expect(first).toContainText("did not accept this request");
  await expect(first.getByRole("group", { name: "Server message" })).toContainText(
    "steps.generation requires a generator"
  );

  api.state.refuse = false;
  await content(page).getByRole("button", { name: "Run evaluation" }).click();
  await expect(results.getByRole("listitem").first()).toContainText("Passed");
});

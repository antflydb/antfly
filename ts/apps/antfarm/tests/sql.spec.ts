import type { Page, Route } from "@playwright/test";
import { expect, test } from "./fixtures";
import { breadcrumb, content, installTablesApi } from "./tables-api";

/**
 * SQL, end to end. The API is mocked: it answers a SELECT with two rows,
 * BEGIN with a session, refuses a statement that names "missing" with a
 * diagnostic, and keeps every request it was sent.
 */

async function install(page: Page) {
  const api = await installTablesApi(page, {
    docs: { documents: 2, indexes: { full_text_index_v0: { type: "full_text" } } },
  });
  const asked: Array<Record<string, unknown>> = [];
  await page.route("**/db/v1/sql", (route) => {
    const body = route.request().postDataJSON() as { statement: string; session_id?: string };
    asked.push(body);
    const statement = body.statement.trim();
    const done = (tag: string, more: Record<string, unknown> = {}) =>
      route.fulfill({
        json: {
          columns: [],
          rows: [],
          rows_affected: 0,
          command_tag: tag,
          transaction_status: "idle",
          ...more,
        },
      });
    if (/missing/.test(statement)) {
      return route.fulfill({
        status: 400,
        json: { code: "42P01", message: "relation missing does not exist", position: 15 },
      });
    }
    if (statement.startsWith("BEGIN")) {
      return done("BEGIN", { session_id: "session-1", transaction_status: "in_transaction" });
    }
    if (statement === "COMMIT") return done("COMMIT", { transaction_id: "receipt-1" });
    if (statement === "ROLLBACK") return done("ROLLBACK");
    return done("SELECT", {
      columns: [
        { name: "id", type: "integer" },
        { name: "title", type: "string" },
      ],
      rows: [
        ["9007199254740993", "First"],
        ["2", null],
      ],
      sql_nulls: [
        [false, false],
        [false, true],
      ],
      ...(body.session_id
        ? { session_id: body.session_id, transaction_status: "in_transaction" }
        : {}),
    });
  });
  return { ...api, asked };
}

test("a statement is run with Cmd or Ctrl+Enter and read as a table and as Raw", async ({
  page,
}) => {
  const api = await install(page);
  await page.goto("/sql");
  await expect(breadcrumb(page)).toHaveText(/SQL/);
  await expect(content(page).getByRole("heading", { level: 1, name: "SQL" })).toBeVisible();
  await expect(
    content(page).getByText("Run the statement to see the rows it returns.")
  ).toBeVisible();
  expect(api.asked).toEqual([]);

  await content(page).getByLabel("Statement").fill("SELECT id, title FROM docs WHERE id > $1");
  await content(page).getByLabel("Positional parameters").fill("[1]");
  // A link with the focus keeps the key: the browser opens the link in a new
  // tab, which this test closes unloaded, and nothing runs.
  const elsewhere = (route: Route) =>
    route.request().frame().page() === page ? route.fallback() : route.abort();
  await page.context().route("**/*", elsewhere);
  const link = page.locator('[data-sidebar="sidebar"]').getByRole("link").first();
  await link.focus();
  const opened = page.context().waitForEvent("page");
  await link.press("ControlOrMeta+Enter");
  await (await opened).close();
  await page.context().unroute("**/*", elsewhere);
  await expect(page).toHaveURL(/\/sql$/);
  expect(api.asked).toEqual([]);
  await content(page).getByLabel("Statement").press("ControlOrMeta+Enter");
  const rows = content(page).getByRole("table", { name: "Rows" });
  await expect(rows.getByRole("row")).toHaveCount(3);
  await expect(rows.getByRole("row").nth(0)).toContainText("id (integer)");
  await expect(rows.getByRole("row").nth(1)).toContainText("9007199254740993");
  await expect(rows.getByRole("row").nth(2)).toContainText("NULL");
  expect(api.asked).toEqual([
    {
      statement: "SELECT id, title FROM docs WHERE id > $1",
      parameters: [1],
      database: "default",
      namespace: "public",
      limit: 128,
    },
  ]);
  await expect(page).toHaveURL(/\/sql\?statement=SELECT\+id/);

  await expect(content(page).getByRole("button", { name: "Copy rows" })).toBeVisible();
  await content(page).getByRole("radio", { name: "Raw" }).click();
  await expect(page).toHaveURL(/view=raw$/);
  await expect(content(page).getByRole("group", { name: "Request" })).toContainText(
    '"statement": "SELECT id, title FROM docs WHERE id > $1"'
  );
  await expect(content(page).getByRole("group", { name: "Response" })).toContainText(
    '"command_tag": "SELECT"'
  );

  // The address keeps the statement and the view, and never runs the statement.
  await page.reload();
  await expect(content(page).getByLabel("Statement")).toHaveValue(
    "SELECT id, title FROM docs WHERE id > $1"
  );
  await expect(content(page).getByRole("radio", { name: "Raw" })).toBeChecked();
  await expect(content(page).getByRole("group", { name: "Request" })).toContainText(
    '"statement": "SELECT id, title FROM docs WHERE id > $1"'
  );
  await expect(content(page).getByRole("group", { name: "Response" })).toHaveCount(0);
  await content(page).getByRole("radio", { name: "Table" }).click();
  await expect(
    content(page).getByText("Run the statement to see the rows it returns.")
  ).toBeVisible();
  expect(api.asked).toHaveLength(1);
  expect(api.errors).toEqual([]);
});

test("a transaction is begun, used and committed from the header", async ({ page }) => {
  const api = await install(page);
  await page.goto("/sql");
  await content(page).getByRole("button", { name: "Begin transaction" }).click();
  await expect(content(page).getByText(/A transaction is open in session session-1/)).toBeVisible();
  await expect(content(page).getByLabel("Database")).toBeDisabled();

  await content(page).getByRole("button", { name: "Run statement" }).click();
  await expect(content(page).getByRole("table", { name: "Rows" })).toBeVisible();
  // The ways to end the transaction stand in the header, without a menu.
  await expect(content(page).getByRole("button", { name: "Roll back session" })).toBeVisible();
  await content(page).getByRole("button", { name: "Commit session" }).click();
  await expect(content(page).getByText("receipt-1")).toBeVisible();
  await expect(content(page).getByText(/A transaction is open/)).toHaveCount(0);
  await expect(content(page).getByLabel("Database")).toBeEnabled();
  expect(api.asked.map((request) => [request.statement, request.session_id])).toEqual([
    ["BEGIN ISOLATION LEVEL READ COMMITTED", undefined],
    ["SELECT 1", "session-1"],
    ["COMMIT", "session-1"],
  ]);
  expect(api.errors).toEqual([]);
});

test("a result with no rows keeps its column names and types", async ({ page }) => {
  const api = await install(page);
  await page.route("**/db/v1/sql", (route) => {
    api.asked.push(route.request().postDataJSON() as Record<string, unknown>);
    return route.fulfill({
      json: {
        columns: [
          { name: "id", type: "integer" },
          { name: "title", type: "string" },
        ],
        rows: [],
        rows_affected: 0,
        command_tag: "SELECT",
        transaction_status: "idle",
      },
    });
  });
  await page.goto("/sql?statement=SELECT+id%2C+title+FROM+docs+WHERE+false");
  await content(page).getByRole("button", { name: "Run statement" }).click();
  const rows = content(page).getByRole("table", { name: "Rows" });
  await expect(rows.getByRole("columnheader")).toHaveText(["id (integer)", "title (string)"]);
  await expect(content(page).getByText("This statement returned no rows.")).toBeVisible();
  expect(api.asked).toHaveLength(1);
});

test("a refused statement shows the server's diagnostic as data and can be run again", async ({
  page,
}) => {
  const api = await install(page);
  await page.goto("/sql?statement=SELECT+*+FROM+missing");
  await content(page).getByRole("button", { name: "Run statement" }).click();
  await expect(content(page).getByText("Unable to run this statement")).toBeVisible();
  const data = content(page).getByRole("group", { name: "Server diagnostic" });
  await expect(data).toContainText("42P01: relation missing does not exist");
  await expect(data).toContainText("At character 15 of the statement.");
  await expect(content(page).getByRole("alert")).not.toContainText("relation missing");

  await content(page).getByLabel("Statement").fill("SELECT 1");
  await content(page).getByRole("button", { name: "Retry" }).click();
  await expect(content(page).getByRole("table", { name: "Rows" })).toBeVisible();
  expect(api.asked).toHaveLength(2);
});

test("a statement whose answer never arrives is not sent again until the outcome is checked", async ({
  page,
}) => {
  const api = await install(page);
  await page.route("**/db/v1/sql", (route) => {
    api.asked.push(route.request().postDataJSON() as Record<string, unknown>);
    return route.abort("connectionreset");
  });
  await page.goto("/sql?statement=UPDATE+t+SET+a+%3D+1");
  await content(page).getByRole("button", { name: "Run statement" }).click();
  await expect(content(page).getByText("This statement was not confirmed")).toBeVisible();
  await expect(content(page).getByRole("button", { name: "Retry" })).toHaveCount(0);
  await expect(content(page).getByRole("button", { name: "Run statement" })).toBeDisabled();
  await content(page).getByLabel("Statement").press("ControlOrMeta+Enter");
  expect(api.asked).toHaveLength(1);

  await content(page).getByRole("button", { name: "Allow new statements" }).click();
  await expect(content(page).getByRole("button", { name: "Run statement" })).toBeEnabled();
});

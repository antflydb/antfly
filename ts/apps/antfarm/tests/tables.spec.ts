import { expect, test } from "./fixtures";
import { breadcrumb, content, installTablesApi } from "./tables-api";

/**
 * Tables, end to end: the list, Create table, the table's Overview and Table
 * settings with its typed confirmation. The API is mocked and keeps its tables
 * in the test.
 */

test("a table is created, opened, changed and dropped", async ({ page }) => {
  const api = await installTablesApi(page, {
    docs: { documents: 12, indexes: { full_text_index_v0: { type: "full_text" } } },
  });
  await page.goto("/");

  await expect(content(page).getByRole("heading", { level: 1, name: "Tables" })).toBeVisible();
  const docs = content(page).getByRole("row").filter({ hasText: "docs" });
  await expect(docs.getByText("Ready")).toBeVisible();
  await expect(docs.getByText("12", { exact: true })).toBeVisible();
  await expect(docs.getByText("1 full-text")).toBeVisible();

  await content(page).getByRole("link", { name: "Create table" }).click();
  await expect(page).toHaveURL(/\/tables\/new$/);
  await expect(breadcrumb(page)).toHaveText(/Tables.*Create table/);
  const create = content(page).getByRole("button", { name: "Create table" });
  await expect(create).toHaveAccessibleDescription(/\S/);
  // Pressed with no name, it creates nothing: the field says why, takes the
  // focus, and the page announces how many fields need a change.
  await create.click();
  const name = content(page).getByLabel("Table name");
  await expect(name).toBeFocused();
  await expect(name).toHaveAttribute("aria-invalid", "true");
  await expect(name).toHaveAccessibleDescription(/Enter a table name\./);
  await expect(content(page).getByText("1 field needs a change.")).toBeAttached();
  await expect(page).toHaveURL(/\/tables\/new$/);
  await content(page).getByLabel("Table name").fill("orders");
  await content(page).getByRole("button", { name: "Add document type" }).click();
  await content(page).getByLabel("Document type", { exact: true }).fill("order");
  await content(page)
    .getByLabel("Detect from JSON")
    .fill('{"_type":"order","total":12.5,"note":"rush"}');
  await content(page).getByRole("button", { name: "Detect fields" }).click();
  await expect(
    content(page).getByText("2 fields were added, from documents of 1 document type.")
  ).toBeVisible();
  await expect(create).toBeEnabled();
  await create.click();

  await expect(page).toHaveURL(/\/tables\/orders$/);
  await expect(content(page).getByRole("heading", { level: 1, name: "orders" })).toBeVisible();
  await expect(breadcrumb(page)).toHaveText(/Tables.*orders/);
  await expect(content(page).getByText("1 document type, version 0")).toBeVisible();
  // Each retrieval page says what it still needs.
  const retrieval = content(page).getByRole("table", { name: "Retrieval" });
  const search = retrieval.getByRole("row", { name: /^Search / });
  await expect(search).toContainText("Setup needed");
  await expect(search).toContainText("Needs documents");
  // The sidebar is inside the table, and shows its status.
  const sidebar = page.locator('[data-sidebar="sidebar"]').first();
  await expect(sidebar.getByRole("link", { name: "All tables" })).toBeVisible();
  await expect(sidebar.getByText("Empty")).toBeVisible();
  expect(api.tables.get("orders")?.schema).toMatchObject({
    document_schemas: { order: { schema: { type: "object" } } },
  });

  await content(page).getByRole("link", { name: "Settings" }).click();
  await expect(page).toHaveURL(/\/tables\/orders\/settings$/);
  await expect(breadcrumb(page)).toHaveText(/Tables.*orders.*Settings/);
  const save = content(page).getByRole("button", { name: "Save schema" });
  await expect(save).toBeDisabled();
  await content(page).getByRole("button", { name: "Add field" }).click();
  await content(page).getByLabel("Field name").last().fill("placed_at");
  await expect(save).toBeEnabled();
  await save.click();
  await expect(page.getByText("Schema saved")).toBeVisible();
  await expect(save).toBeDisabled();
  expect(JSON.stringify(api.tables.get("orders")?.schema)).toContain("placed_at");

  // The same schema is shown as JSON, and the form takes it back.
  await content(page).getByRole("switch", { name: "Edit as JSON" }).click();
  await expect(content(page).getByLabel("Schema as JSON")).toHaveValue(/placed_at/);
  await content(page).getByRole("switch", { name: "Edit as JSON" }).click();
  await expect(content(page).getByLabel("Field name").last()).toHaveValue("placed_at");

  await content(page).getByRole("button", { name: "Drop table" }).click();
  const dialog = page.getByRole("alertdialog");
  await expect(dialog.getByText("Drop table orders?")).toBeVisible();
  await expect(dialog.getByRole("button", { name: "Drop table" })).toBeDisabled();
  await dialog.getByRole("textbox").fill("orders");
  await dialog.getByRole("button", { name: "Drop table" }).click();

  await expect(page).toHaveURL(/\/$/);
  await expect(page.getByText("Table dropped")).toBeVisible();
  await expect(content(page).getByRole("link", { name: "orders" })).toHaveCount(0);
  await expect(content(page).getByRole("link", { name: "docs" })).toBeVisible();
  expect(api.tables.has("orders")).toBe(false);
  expect(api.errors).toEqual([]);
});

test("a time-series table is created from its fields", async ({ page }) => {
  const api = await installTablesApi(page);
  await page.goto("/tables/new");

  await content(page).getByRole("radio", { name: "A time-series table" }).click();
  await content(page).getByLabel("Table name").fill("readings");
  await expect(
    content(page).getByText("Generated schema and indexes", { exact: true })
  ).toBeVisible();
  await content(page).getByRole("button", { name: "Create table" }).click();

  await expect(page).toHaveURL(/\/tables\/readings$/);
  await expect(content(page).getByRole("heading", { level: 1, name: "readings" })).toBeVisible();
  expect(JSON.stringify(api.tables.get("readings")?.schema)).toContain("observed_at");
  expect(api.errors).toEqual([]);
});

test("an empty instance says what a table is for, and a missing table says so", async ({
  page,
}) => {
  const api = await installTablesApi(page);
  await page.goto("/");
  await expect(
    content(page).getByText(
      "No tables yet. A table holds your documents and the indexes that search them."
    )
  ).toBeVisible();
  await expect(content(page).getByRole("link", { name: "Create table" })).toHaveCount(1);

  await page.goto("/tables/gone");
  await expect(
    content(page).getByRole("heading", { level: 1, name: "Table not found" })
  ).toBeVisible();
  // Every page of the table says the same.
  await page.goto("/tables/gone/search");
  await expect(
    content(page).getByRole("heading", { level: 1, name: "Table not found" })
  ).toBeVisible();
  await content(page).getByRole("link", { name: "Back to tables" }).click();
  await expect(page).toHaveURL(/\/$/);
  // The only errors are the answers that said the table is not there.
  expect(api.errors.filter((error) => !error.includes("404"))).toEqual([]);
});

test("the Overview fits a phone", async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await installTablesApi(page, {
    docs: {
      documents: 3,
      indexes: {
        full_text_index_v0: { type: "full_text" },
        by_meaning: { type: "embeddings", embedder: { provider: "ollama", model: "all-minilm" } },
      },
    },
  });
  await page.goto("/tables/docs");
  await expect(content(page).getByRole("heading", { level: 1, name: "docs" })).toBeVisible();
  await expect(content(page).getByRole("link", { name: "by_meaning" })).toBeVisible();
  // At phone width the breadcrumb shows the current page alone.
  await expect(breadcrumb(page).getByText("Tables")).toBeHidden();
  const overflow = await page.evaluate(
    () => document.documentElement.scrollWidth - document.documentElement.clientWidth
  );
  expect(overflow).toBe(0);
});

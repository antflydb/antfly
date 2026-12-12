import { expect, test } from "./fixtures";
import { breadcrumb, content, installTablesApi } from "./tables-api";

/**
 * Indexes, end to end: the list under a table, Create index, the Index page
 * and its typed confirmation. The API is mocked and keeps its indexes in the
 * test.
 */

const DOCS = {
  documents: 12,
  schema: {
    version: 1,
    document_schemas: {
      article: { schema: { type: "object", properties: { title: { type: "string" } } } },
    },
  },
  indexes: { full_text_index_v1: { type: "full_text" } },
};

test("an index is created, opened and dropped", async ({ page }) => {
  const api = await installTablesApi(page, { docs: structuredClone(DOCS) });
  await page.goto("/tables/docs/indexes");

  await expect(content(page).getByRole("heading", { level: 1, name: "Indexes" })).toBeVisible();
  await expect(breadcrumb(page)).toHaveText(/Tables.*docs.*Indexes/);
  await expect(content(page).getByRole("link", { name: "full_text_index_v1" })).toBeVisible();

  await content(page).getByRole("link", { name: "Create index" }).click();
  await expect(page).toHaveURL(/\/tables\/docs\/indexes\/new$/);
  await expect(breadcrumb(page)).toHaveText(/Tables.*docs.*Indexes.*Create index/);
  const create = content(page).getByRole("button", { name: "Create index" });
  await expect(create).toHaveAccessibleDescription(/\S/);
  await content(page).getByRole("radio", { name: "Full-text" }).click();
  await content(page).getByLabel("Index name").fill("everything");
  await content(page).getByRole("radio", { name: "Whole document" }).click();
  await expect(create).toBeEnabled();
  await create.click();

  await expect(page).toHaveURL(/\/tables\/docs\/indexes\/everything$/);
  await expect(content(page).getByRole("heading", { level: 1, name: "everything" })).toBeVisible();
  await expect(breadcrumb(page)).toHaveText(/Tables.*docs.*Indexes.*everything/);
  await expect(page.getByText("Index created")).toBeVisible();
  expect(api.tables.get("docs")?.indexes.everything).toEqual({ type: "full_text" });

  await content(page).getByRole("button", { name: "Drop index" }).click();
  const dialog = page.getByRole("alertdialog");
  await expect(dialog.getByText("Drop index everything?")).toBeVisible();
  await expect(dialog.getByRole("button", { name: "Drop index" })).toBeDisabled();
  await dialog.getByRole("textbox").fill("everything");
  await dialog.getByRole("button", { name: "Drop index" }).click();

  await expect(page).toHaveURL(/\/tables\/docs\/indexes$/);
  await expect(page.getByText("Index dropped")).toBeVisible();
  await expect(content(page).getByRole("link", { name: "everything" })).toHaveCount(0);
  expect(api.tables.get("docs")?.indexes.everything).toBeUndefined();
  expect(api.errors).toEqual([]);
});

test("an index is created from JSON, and the form refuses JSON it cannot show", async ({
  page,
}) => {
  const api = await installTablesApi(page, { docs: structuredClone(DOCS) });
  await page.goto("/tables/docs/indexes/new");

  await content(page).getByRole("switch", { name: "Edit as JSON" }).click();
  const editor = content(page).getByLabel("Index as JSON");
  await editor.fill('{"name":"by_title","type":"full_text","field":"title"}');
  // Going back would lose what the form has no field for, so it is refused in place.
  await content(page).getByRole("switch", { name: "Edit as JSON" }).click();
  await expect(
    content(page).getByText(/The form cannot show changes made to the JSON/)
  ).toBeVisible();
  await expect(editor).toBeVisible();

  await content(page).getByRole("button", { name: "Create index" }).click();
  await expect(page).toHaveURL(/\/tables\/docs\/indexes\/by_title$/);
  expect(api.tables.get("docs")?.indexes.by_title).toEqual({ type: "full_text", field: "title" });
  expect(api.errors).toEqual([]);
});

test("the index a table built cannot be dropped, and a missing index says so", async ({ page }) => {
  await installTablesApi(page, { docs: structuredClone(DOCS) });
  await page.goto("/tables/docs/indexes/full_text_index_v1");
  await expect(
    content(page).getByRole("heading", { level: 1, name: "full_text_index_v1" })
  ).toBeVisible();
  await expect(content(page).getByText("Configuration")).toBeVisible();
  await expect(content(page).getByRole("button", { name: "Drop index" })).toHaveCount(0);

  await page.goto("/tables/docs/indexes/gone");
  await expect(
    content(page).getByRole("heading", { level: 1, name: "Index not found" })
  ).toBeVisible();
  await content(page).getByRole("link", { name: "Back to indexes" }).click();
  await expect(page).toHaveURL(/\/tables\/docs\/indexes$/);
});

import { expect, test } from "./fixtures";
import { breadcrumb, content, installTablesApi } from "./tables-api";

/**
 * Documents and artifacts, end to end: Upload documents, Add document,
 * Artifacts, an Artifact and Reprocess table. The API is mocked and keeps the
 * documents it was sent in the test.
 */

const DOCS = {
  documents: 0,
  schema: {
    version: 1,
    default_type: "article",
    document_schemas: {
      article: {
        schema: {
          type: "object",
          properties: { title: { type: "string" }, words: { type: "integer" } },
        },
      },
    },
  },
  indexes: { full_text_index_v1: { type: "full_text" } },
};

const UNITS = {
  document_id: "a-1",
  artifact_name: "document_units_v1",
  content_type: "application/pdf",
  route_type: "pdf_text",
  child_range_count: 2,
  merge_status: "complete",
  unit_count: 14,
  chunk_count: 6,
  generation: 3,
};

async function install(page: import("@playwright/test").Page) {
  const api = await installTablesApi(page, { docs: structuredClone(DOCS) });
  const documents = new Map<string, unknown>();
  const reprocessed: string[] = [];
  let job = {
    job_id: 7,
    artifact_name: "document_units_v1",
    phase: "running",
    reprocess_status: "in_progress",
    scanned: 10,
    reprocessed: 9,
    skipped: 1,
    failed: 0,
    pending_shards: 1,
    failures: [],
  };
  await page.route("**/db/v1/tables/docs/batch", (route) => {
    const inserts = (route.request().postDataJSON() as { inserts: Record<string, unknown> })
      .inserts;
    for (const [key, document] of Object.entries(inserts)) documents.set(key, document);
    return route.fulfill({
      status: 201,
      json: { status: "committed", inserted: Object.keys(inserts).length, deleted: 0 },
    });
  });
  await page.route("**/db/v1/tables/docs/documents/**", (route) => {
    const url = new URL(route.request().url());
    const [, key, artifact, action] =
      url.pathname.match(/\/documents\/([^/]+)\/artifacts(?:\/([^/]+))?(\/reprocess)?$/) ?? [];
    const found = decodeURIComponent(key ?? "") === "a-1" ? [UNITS] : [];
    if (!artifact) return route.fulfill({ json: { document_id: key, artifacts: found } });
    if (!found.some((entry) => entry.artifact_name === artifact)) {
      return route.fulfill({ status: 404, json: { error: "not found" } });
    }
    if (action) {
      reprocessed.push(artifact);
      return route.fulfill({ status: 202, json: { reprocess: "triggered" } });
    }
    return route.fulfill({ json: UNITS });
  });
  await page.route("**/db/v1/tables/docs/artifacts/**", (route) => {
    const url = new URL(route.request().url());
    if (url.pathname.endsWith("/advance")) job = { ...job, phase: "succeeded", pending_shards: 0 };
    if (url.pathname.endsWith("/cancel")) job = { ...job, phase: "cancelled" };
    return route.fulfill({
      status: url.pathname.endsWith("/reprocess-jobs") ? 202 : 200,
      json: job,
    });
  });
  return { api, documents, reprocessed };
}

test("documents are uploaded from a file and added by hand", async ({ page }) => {
  const { api, documents } = await install(page);
  await page.goto("/tables/docs");
  await content(page).getByRole("link", { name: "Upload documents" }).click();
  await expect(page).toHaveURL(/\/tables\/docs\/documents\/upload$/);
  await expect(breadcrumb(page)).toHaveText(/Tables.*docs.*Upload documents/);

  const upload = content(page).getByRole("button", { name: "Upload documents" });
  await expect(upload).toHaveAccessibleDescription(/\S/);
  await content(page)
    .getByLabel("Newline-delimited JSON file")
    .setInputFiles({
      name: "articles.jsonl",
      mimeType: "application/x-ndjson",
      buffer: Buffer.from(
        '{"category":"river","slug":"one","title":"One"}\n{"category":"hill","slug":"two","title":"Two"}\n'
      ),
    });
  await expect(content(page).getByText("2 documents in articles.jsonl")).toBeVisible();
  await content(page).getByRole("button", { name: "Add field category" }).click();
  await content(page).getByLabel("Key field or template").pressSequentially("-");
  await content(page).getByRole("button", { name: "Add field slug" }).click();
  await expect(content(page).getByLabel("Key field or template")).toHaveValue(
    "{{category}}-{{slug}}"
  );
  await expect(content(page).getByText("river-one")).toBeVisible();
  await upload.click();
  await expect(content(page).getByText("2 documents were added to docs.")).toBeVisible();
  expect([...documents.keys()]).toEqual(["river-one", "hill-two"]);
  await expect(content(page).getByRole("link", { name: "Search documents" })).toHaveAttribute(
    "href",
    "/tables/docs/search"
  );

  await page.goto("/tables/docs/documents/new");
  await expect(breadcrumb(page)).toHaveText(/Tables.*docs.*Add document/);
  await content(page).getByLabel("Document key").fill("a-9");
  await content(page).getByLabel("title").fill("By hand");
  await content(page).getByLabel("words").fill("12");
  await content(page).getByRole("button", { name: "Add document" }).click();
  await expect(page.getByText("Document added")).toBeVisible();
  expect(documents.get("a-9")).toEqual({ title: "By hand", words: 12 });
  await expect(content(page).getByLabel("Document key")).toHaveValue("");
  expect(api.errors).toEqual([]);
});

test("a document's artifacts are looked up, opened and reprocessed", async ({ page }) => {
  const { api, reprocessed } = await install(page);
  await page.goto("/tables/docs/artifacts");
  await expect(content(page).getByRole("heading", { level: 1, name: "Artifacts" })).toBeVisible();
  await expect(breadcrumb(page)).toHaveText(/Tables.*docs.*Artifacts/);
  await expect(
    content(page).getByText("Enter a document key to see the artifacts built from that document.")
  ).toBeVisible();

  await content(page).getByLabel("Document key").fill("a-1");
  // Raw reads the request before it is run.
  await content(page).getByRole("radio", { name: "Raw" }).click();
  await expect(content(page).getByRole("group", { name: "Request" })).toHaveText(
    "GET /db/v1/tables/docs/documents/a-1/artifacts?detail=summary"
  );
  await content(page).getByLabel("Document key").press("ControlOrMeta+Enter");
  await expect(content(page).getByRole("group", { name: "Response" })).toContainText(
    "document_units_v1"
  );
  await expect(page).toHaveURL(/\/tables\/docs\/artifacts\?view=raw&key=a-1$/);
  await content(page).getByRole("radio", { name: "Table" }).click();
  await expect(page).toHaveURL(/\/tables\/docs\/artifacts\?key=a-1$/);
  const row = content(page).getByRole("row", { name: /document_units_v1/ });
  await expect(row).toContainText("14");
  await expect(row).toContainText("6");
  await expect(content(page).locator('[data-slot="workbench-facts"]')).toContainText("Artifacts1");
  await expect(content(page).getByRole("button", { name: "Copy artifacts" })).toBeVisible();
  await content(page).getByRole("link", { name: "document_units_v1" }).click();

  await expect(page).toHaveURL(/\/tables\/docs\/documents\/a-1\/artifacts\/document_units_v1$/);
  await expect(breadcrumb(page)).toHaveText(/Tables.*docs.*Artifacts.*a-1.*document_units_v1/);
  await expect(content(page).getByText("application/pdf", { exact: true })).toBeVisible();
  await content(page).getByRole("button", { name: "Reprocess artifact" }).click();
  const dialog = page.getByRole("alertdialog");
  await expect(dialog).toContainText("The artifact is rebuilt from the document.");
  await dialog.getByRole("button", { name: "Reprocess artifact" }).click();
  await expect(page.getByText("Reprocessing started")).toBeVisible();
  expect(reprocessed).toEqual(["document_units_v1"]);
  expect(api.errors).toEqual([]);
});

test("a table is reprocessed by a job that can be returned to", async ({ page }) => {
  const { api } = await install(page);
  await page.goto("/tables/docs/artifacts");
  await content(page).getByRole("link", { name: "Reprocess table" }).click();
  await expect(page).toHaveURL(/\/tables\/docs\/reprocess\/new$/);
  await expect(breadcrumb(page)).toHaveText(/Tables.*docs.*Artifacts.*Reprocess table/);

  await content(page).getByRole("button", { name: "Start reprocessing" }).click();
  await expect(page).toHaveURL(/reprocess\/new\?artifact=document_units_v1&job=7$/);
  await expect(content(page).getByText("Running")).toBeVisible();

  // Returning to the address resumes the job.
  await page.reload();
  await expect(content(page).getByText(/Job 7 for document_units_v1\./)).toBeVisible();
  await content(page).getByRole("button", { name: "Cancel job" }).click();
  await page.getByRole("alertdialog").getByRole("button", { name: "Cancel job" }).click();
  await expect(content(page).getByText("Canceled")).toBeVisible();
  await expect(content(page).getByRole("button", { name: "Advance job" })).toHaveCount(0);
  expect(api.errors).toEqual([]);
});

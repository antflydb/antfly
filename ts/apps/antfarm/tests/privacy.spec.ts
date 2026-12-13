import type { Page } from "@playwright/test";
import { expect, test } from "./fixtures";
import { breadcrumb, content, installTablesApi } from "./tables-api";

/**
 * Privacy, end to end: the Privacy page, Privacy settings with its sample,
 * and Privacy findings. The API is mocked and keeps the policy in the test.
 */

const DOCS = { documents: 40, indexes: { full_text_index_v1: { type: "full_text" } } };

function finding(at: number) {
  return {
    document: `doc-${at}`,
    field: "body",
    category: at % 2 ? "email" : "phone_number",
    start: at,
    end: at + 6,
    confidence: 0.88,
    policy_version: "v1",
  };
}

async function install(page: Page) {
  const api = await installTablesApi(page, { docs: structuredClone(DOCS) });
  const state = {
    policy: null as Record<string, unknown> | null,
    version: 0,
    scans: 0,
    findings: Array.from({ length: 60 }, (_, at) => finding(at)),
  };
  const status = () =>
    state.policy
      ? {
          configured: true,
          policy: state.policy,
          policy_version: `version-${state.version}`,
          scan_id: `scan-${state.scans}`,
          etag: `"privacy-${state.version}"`,
          coverage: {
            available: true,
            total: 40,
            current: 40,
            pending: 0,
            failed: 0,
            with_findings: 12,
            categories: { email: 30, phone_number: 30 },
          },
        }
      : { configured: false };
  await page.route("**/db/v1/tables/docs/privacy**", (route) => {
    const request = route.request();
    const rest = new URL(request.url()).pathname.replace("/db/v1/tables/docs/privacy", "");
    if (rest === "" && request.method() === "PUT") {
      state.policy = request.postDataJSON() as Record<string, unknown>;
      state.version += 1;
      return route.fulfill({ status: 202, json: status() });
    }
    if (rest === "") return route.fulfill({ json: status() });
    if (rest === "/preview") {
      return route.fulfill({
        json: {
          policy_version: "preview",
          sampled: 1,
          complete_table_scan: false,
          documents: [
            {
              document: "doc-1",
              fields: [
                {
                  field: "body",
                  original: "Call 555-0100 now.",
                  text: "Call [PHONE_NUMBER] now.",
                  findings: [{ ...finding(0), start: 5, end: 13 }],
                },
              ],
            },
          ],
        },
      });
    }
    if (rest === "/scans") {
      state.scans += 1;
      return route.fulfill({
        status: 202,
        json: { scan_id: `scan-${state.scans}`, policy_version: "v1", phase: "running" },
      });
    }
    if (rest.startsWith("/scans/")) {
      return route.fulfill({
        json: { scan_id: rest.slice(7), policy_version: "v1", phase: "succeeded", scanned: 40 },
      });
    }
    if (rest === "/findings") {
      const asked = request.postDataJSON() as {
        cursor?: string;
        limit?: number;
        category?: string;
      };
      const matching = state.findings.filter(
        (entry) => !asked.category || entry.category === asked.category
      );
      const from = asked.cursor ? Number(asked.cursor) : 0;
      const limit = asked.limit ?? 100;
      return route.fulfill({
        json: {
          policy_version: "v1",
          findings: matching.slice(from, from + limit),
          next_cursor: from + limit < matching.length ? String(from + limit) : null,
          examined_documents: 40,
          pending_documents: 0,
        },
      });
    }
    return route.fulfill({ status: 404, json: { error: "not found" } });
  });
  return { api, state };
}

test("a policy is sampled, saved, scanned and its findings read", async ({ page }) => {
  const { api, state } = await install(page);
  await page.goto("/tables/docs/privacy");
  await expect(content(page).getByRole("heading", { level: 1, name: "Privacy" })).toBeVisible();
  await expect(breadcrumb(page)).toHaveText(/Tables.*docs.*Privacy/);
  await expect(content(page).getByText("Off", { exact: true })).toBeVisible();
  await expect(content(page).getByRole("button", { name: "Scan table" })).toBeDisabled();

  await content(page).getByRole("link", { name: "Settings" }).click();
  await expect(page).toHaveURL(/\/tables\/docs\/privacy\/settings$/);
  await expect(breadcrumb(page)).toHaveText(/Tables.*docs.*Privacy.*Privacy settings/);
  await content(page).getByLabel("Fields").fill("body, notes");
  await content(page).getByLabel("Sample document keys").fill("doc-1");
  await content(page).getByRole("button", { name: "Scan sample" }).click();
  await expect(content(page).locator("mark")).toHaveText("555-0100");
  await expect(content(page).getByText("Call [PHONE_NUMBER] now.")).toBeVisible();
  await content(page).getByRole("button", { name: "Save policy" }).click();
  await expect(page.getByText("Policy saved")).toBeVisible();
  expect(state.policy).toMatchObject({ mode: "monitor", fields: ["body", "notes"] });

  await content(page).getByRole("link", { name: "Back to Privacy" }).click();
  await expect(content(page).getByText("On", { exact: true })).toBeVisible();
  await expect(content(page).getByText("40 of 40 inspected, 0 pending, 0 failed")).toBeVisible();
  await content(page).getByRole("button", { name: "Scan table" }).click();
  await expect(page.getByText("Scan started")).toBeVisible();
  expect(state.scans).toBe(1);

  await content(page).getByRole("link", { name: "All findings" }).click();
  await expect(page).toHaveURL(/\/tables\/docs\/privacy\/findings$/);
  await expect(breadcrumb(page)).toHaveText(/Tables.*docs.*Privacy.*Privacy findings/);
  await expect(content(page).getByRole("table", { name: "Findings" }).getByRole("row")).toHaveCount(
    51
  );
  await content(page).getByLabel("Category").fill("email");
  await expect(page).toHaveURL(/findings\?category=email$/);
  await expect(content(page).getByRole("table", { name: "Findings" }).getByRole("row")).toHaveCount(
    31
  );
  expect(api.errors).toEqual([]);
});

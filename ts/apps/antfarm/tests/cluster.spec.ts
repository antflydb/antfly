import type { Page } from "@playwright/test";
import { expect, test } from "./fixtures";
import { breadcrumb, content, installTablesApi } from "./tables-api";

/**
 * Cluster, Nodes and Ranges, end to end. The API is mocked: the cluster has
 * two nodes and six tables, each with one range that both nodes hold, and the
 * test counts how often the status is read.
 */

const TABLES = ["alpha", "bravo", "charlie", "delta", "echo", "foxtrot"];

const CLUSTER = {
  health: "degraded",
  message: "node 2 reports late",
  deployment_mode: "distributed",
  data: {
    nodes: [
      { data_id: 1, api_url: "http://10.0.0.1:8080", state: "healthy", live: true },
      { data_id: 2, api_url: "http://10.0.0.2:8080", state: "unhealthy", live: true },
    ],
    ranges: TABLES.map((table, at) => ({
      group_id: at + 1,
      table_id: at + 1,
      table_name: table,
      start_key: "",
      end_key: null,
      state: "ready",
      leader_data_id: 1,
      disk_bytes: 1024,
    })),
    replicas: TABLES.flatMap((_table, at) => [
      { group_id: at + 1, data_id: 1 },
      { group_id: at + 1, data_id: 2 },
    ]),
  },
  metadata_info: { raft_status: { leader_id: "1", voters: ["1", "2"] } },
};

async function install(page: Page, answer: { status?: number; json: unknown } = { json: CLUSTER }) {
  const api = await installTablesApi(page);
  const reads = { count: 0 };
  await page.route("**/db/v1/cluster", (route) => {
    reads.count += 1;
    return route.fulfill({ status: answer.status ?? 200, json: answer.json });
  });
  return { ...api, reads };
}

test.describe("Cluster", () => {
  test("shows the status, the facts and the first ten rows of each list", async ({ page }) => {
    const api = await install(page);
    await page.goto("/cluster");
    await expect(content(page).getByRole("heading", { level: 1, name: "Cluster" })).toBeVisible();
    await expect(content(page).getByText("Degraded")).toBeVisible();
    await expect(content(page).getByText("node 2 reports late")).toBeVisible();
    await expect(content(page).getByText("Metadata voters")).toBeVisible();
    const nodes = content(page).getByRole("table", { name: "Nodes" });
    await expect(nodes.getByRole("row")).toHaveCount(3);
    await expect(nodes.getByRole("row", { name: /10\.0\.0\.2:8080/ })).toContainText("Unhealthy");
    const ranges = content(page).getByRole("table", { name: "Ranges" });
    await expect(ranges.getByRole("row")).toHaveCount(11);
    // "Refresh cluster" reads it now, and "Auto refresh" chooses how often it is read again.
    const before = api.reads.count;
    await content(page).getByRole("button", { name: "Refresh cluster" }).click();
    await expect.poll(() => api.reads.count).toBeGreaterThan(before);
    const interval = content(page).getByRole("combobox", { name: "Auto refresh" });
    await expect(interval).toHaveText("Every 10 seconds");
    await interval.click();
    await page.getByRole("option", { name: "Every 5 seconds" }).click();
    await expect(page).toHaveURL(/\/cluster\?refresh=5$/);
    const after = api.reads.count;
    await expect.poll(() => api.reads.count, { timeout: 8000 }).toBeGreaterThan(after);
    await interval.click();
    await page.getByRole("option", { name: "Off" }).click();
    await expect(page).toHaveURL(/\/cluster\?refresh=off$/);
    expect(api.errors).toEqual([]);
  });

  test("All ranges opens Ranges, which filters by table and node in the address", async ({
    page,
  }) => {
    const api = await install(page);
    await page.goto("/cluster");
    await content(page).getByRole("link", { name: "All ranges" }).click();
    await expect(page).toHaveURL(/\/cluster\/ranges$/);
    await expect(breadcrumb(page)).toContainText("Cluster");
    await expect(breadcrumb(page)).toContainText("Ranges");
    const table = content(page).getByRole("table", { name: "Ranges" });
    await expect(table.getByRole("row")).toHaveCount(13);
    await expect(table.getByRole("columnheader", { name: "Range", exact: true })).toBeVisible();

    await content(page).getByLabel("Table").click();
    await page.getByRole("option", { name: "charlie" }).click();
    await expect(page).toHaveURL(/table=charlie/);
    await expect(table.getByRole("row")).toHaveCount(3);
    await content(page).getByLabel("Node").click();
    await page.getByRole("option", { name: "2", exact: true }).click();
    await expect(page).toHaveURL(/table=charlie&node=2/);
    await expect(table.getByRole("row")).toHaveCount(2);
    await expect(table.getByRole("row").nth(1)).toContainText("Follower");
    expect(api.errors).toEqual([]);
    // The table's own page is outside this spec: the mocked API has no such table.
    await table.getByRole("link", { name: "charlie" }).click();
    await expect(page).toHaveURL(/\/tables\/charlie$/);
  });

  test("Nodes lists every node as a record", async ({ page }) => {
    const api = await install(page);
    await page.goto("/cluster/nodes");
    await expect(breadcrumb(page)).toContainText("Nodes");
    const table = content(page).getByRole("table", { name: "Nodes" });
    await expect(table.getByRole("row")).toHaveCount(3);
    await expect(table.getByRole("link")).toHaveCount(0);
    await expect(table.getByRole("row", { name: /10\.0\.0\.1:8080/ })).toContainText("6");
    expect(api.errors).toEqual([]);
  });

  test("a person who may not read the status sees one notice", async ({ page }) => {
    await install(page, { status: 403, json: { error: "forbidden" } });
    await page.goto("/cluster");
    await expect(content(page).getByText(/may not read the status of this cluster/)).toBeVisible();
    await expect(content(page).getByRole("button", { name: "Refresh cluster" })).toHaveCount(0);
  });
});

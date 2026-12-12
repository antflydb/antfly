import type { Page } from "@playwright/test";
import { expect, test } from "./fixtures";
import { breadcrumb, content, installTablesApi } from "./tables-api";

/**
 * Time series, end to end. The API is mocked: it answers a query with two
 * series, one with a gap, and keeps every request it was sent.
 */

function bucket(at: string, value: number | null) {
  return {
    key: at,
    doc_count: value === null ? 0 : 2,
    sub_aggregations: {
      average: { value },
      minimum: { value: value === null ? null : value - 1 },
      maximum: { value: value === null ? null : value + 1 },
    },
  };
}

const ANSWER = {
  responses: [
    {
      status: 200,
      profile: { shards: { total: 1, successful: 1 } },
      aggregations: {
        series: {
          buckets: [
            {
              key: "sensor-a",
              doc_count: 6,
              sub_aggregations: {
                points: {
                  buckets: [
                    bucket("2026-11-06T12:00:00Z", 20),
                    bucket("2026-11-06T12:05:00Z", 22),
                    bucket("2026-11-06T12:10:00Z", 21),
                  ],
                },
              },
            },
            {
              key: "sensor-b",
              doc_count: 4,
              sub_aggregations: {
                points: {
                  buckets: [
                    bucket("2026-11-06T12:00:00Z", 15),
                    bucket("2026-11-06T12:05:00Z", null),
                    bucket("2026-11-06T12:10:00Z", 16),
                  ],
                },
              },
            },
          ],
        },
      },
    },
  ],
};

async function install(page: Page) {
  const api = await installTablesApi(page, {
    readings: { documents: 10, indexes: { full_text_index_v0: { type: "full_text" } } },
  });
  const asked: Array<Record<string, unknown>> = [];
  const state = { refuse: false };
  await page.route("**/db/v1/query", (route) => {
    asked.push(route.request().postDataJSON() as Record<string, unknown>);
    if (state.refuse) return route.fulfill({ status: 400, json: { error: "unknown field" } });
    return route.fulfill({ json: ANSWER });
  });
  return { ...api, asked, state };
}

test("a time-series query is filled in, run, and read as charts and tables", async ({ page }) => {
  const api = await install(page);
  await page.goto("/tables/readings/time-series");
  await expect(breadcrumb(page)).toHaveText(/Tables.*readings.*Time series/);
  await expect(content(page).getByRole("heading", { level: 1, name: "Time series" })).toBeVisible();
  await expect(
    content(page).getByText("Run the query to see each series as a chart and as a table.")
  ).toBeVisible();
  expect(api.asked).toEqual([]);

  await content(page).getByLabel("Start", { exact: true }).fill("2026-11-06T12:00:00Z");
  await content(page).getByLabel("End", { exact: true }).fill("2026-11-06T12:15:00Z");
  await content(page).getByRole("button", { name: "Add dimension filter" }).click();
  await content(page).getByLabel("Field", { exact: true }).fill("site");
  await content(page).getByLabel("Value", { exact: true }).fill("north");
  await content(page).getByLabel("End", { exact: true }).press("ControlOrMeta+Enter");

  await expect(content(page).getByRole("heading", { name: "sensor-a" })).toBeVisible();
  await expect(content(page).getByRole("heading", { name: "sensor-b" })).toBeVisible();
  await expect(page).toHaveURL(/interval=5m&start=2026-11-06T12%3A00%3A00Z.*filter=site%3Anorth$/);
  expect(api.asked).toHaveLength(1);
  expect(JSON.stringify(api.asked[0])).toContain("north");
  const facts = content(page).locator('[data-slot="workbench-facts"]');
  await expect(facts).toContainText("Series2");
  await expect(facts).toContainText("Buckets3");
  await expect(
    content(page).getByRole("img", { name: "Average of temperature over time for sensor-b" })
  ).toBeVisible();

  await content(page).getByRole("button", { name: "Show values of sensor-b" }).click();
  const values = content(page).getByRole("table", { name: "Values of sensor-b" });
  await expect(values.getByRole("row")).toHaveCount(4);
  await expect(values.getByRole("row", { name: /12:05:00Z/ })).toContainText("No value");

  await content(page).getByRole("radio", { name: "Raw" }).click();
  await expect(page).toHaveURL(/filter=site%3Anorth&view=raw$/);
  await expect(content(page).getByRole("group", { name: "Request" })).toContainText("readings");
  await expect(content(page).getByRole("group", { name: "SQL" })).toContainText("temperature");
  await expect(content(page).getByRole("group", { name: "Response" })).toContainText("shards");
  await content(page).getByRole("radio", { name: "Charts" }).click();

  // The address holds the request. Opening it fills the form in and sends
  // nothing until the person runs the query.
  const before = api.asked.length;
  await page.reload();
  await expect(content(page).getByLabel("Value", { exact: true })).toHaveValue("north");
  await page.waitForTimeout(400);
  expect(api.asked).toHaveLength(before);
  await content(page).getByRole("button", { name: "Run query" }).click();
  await expect(content(page).getByRole("heading", { name: "sensor-a" })).toBeVisible();
  expect(api.errors).toEqual([]);
});

test("a refused time-series query says so and is run again on retry", async ({ page }) => {
  const api = await install(page);
  api.state.refuse = true;
  await page.goto(
    "/tables/readings/time-series?timestamp=observed_at&measurement=temperature&interval=5m&start=2026-11-06T12%3A00%3A00Z&end=2026-11-06T12%3A15%3A00Z"
  );
  await content(page).getByRole("button", { name: "Run query" }).click();
  await expect(content(page).getByText("Unable to run this query")).toBeVisible();
  await expect(
    content(page).getByText(
      "The server did not accept this query. Check the field names, the interval and the range."
    )
  ).toBeVisible();
  await expect(content(page).getByRole("group", { name: "Server response" })).toContainText(
    "unknown field"
  );
  api.state.refuse = false;
  await content(page).getByRole("button", { name: "Retry" }).click();
  await expect(content(page).getByRole("heading", { name: "sensor-a" })).toBeVisible();
});

test("with the refresh on, a changed field runs the query without the button", async ({ page }) => {
  const api = await install(page);
  await page.goto(
    "/tables/readings/time-series?timestamp=observed_at&measurement=temperature&interval=5m&start=2026-11-06T12%3A00%3A00Z&end=2026-11-06T12%3A15%3A00Z"
  );
  await content(page).getByRole("button", { name: "Run query" }).click();
  await expect(content(page).getByRole("heading", { name: "sensor-a" })).toBeVisible();
  await content(page).getByLabel("Refresh every 10 seconds").check();
  await expect(content(page).getByRole("button", { name: "Run query" })).toHaveCount(0);
  await expect(
    content(page).getByText("This page runs as you type, and again every 10 seconds.")
  ).toBeVisible();
  await content(page).getByLabel("Interval", { exact: true }).fill("1m");
  await expect(page).toHaveURL(/interval=1m/);
  await expect.poll(() => JSON.stringify(api.asked.at(-1))).toContain('"fixed_interval":"1m"');
  await expect(content(page).getByRole("heading", { name: "sensor-a" })).toBeVisible();
  await content(page).getByLabel("Refresh every 10 seconds").uncheck();
  await expect(content(page).getByRole("button", { name: "Run query" })).toBeVisible();
  expect(api.errors).toEqual([]);
});

test("Time series fits a phone", async ({ page }) => {
  const api = await install(page);
  await page.setViewportSize({ width: 390, height: 844 });
  await page.goto(
    "/tables/readings/time-series?timestamp=observed_at&measurement=temperature&group=device_id&interval=5m&start=2026-11-06T12%3A00%3A00Z&end=2026-11-06T12%3A15%3A00Z"
  );
  await content(page).getByRole("button", { name: "Run query" }).click();
  await expect(content(page).getByRole("heading", { name: "sensor-a" })).toBeVisible();
  await content(page).getByRole("button", { name: "Show values of sensor-a" }).click();
  const overflow = await page.evaluate(
    () => document.documentElement.scrollWidth - document.documentElement.clientWidth
  );
  expect(overflow).toBeLessThanOrEqual(1);
  expect(api.errors).toEqual([]);
});

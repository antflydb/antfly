import type { Page } from "@playwright/test";
import { expect, test } from "./fixtures";
import { content, installTablesApi } from "./tables-api";

/**
 * The left edge every page shares. A list page and the workbenches start their
 * title, and what stands under it, at the same place, so nothing jumps to the
 * side when a person goes from one page to the next. The API is mocked.
 */

test.use({ viewport: { width: 1440, height: 900 } });

const DOCS = {
  documents: 3,
  indexes: {
    full_text_index_v1: { type: "full_text" },
    by_meaning: { type: "embeddings", embedder: { provider: "ollama", model: "all-minilm" } },
  },
};

async function leftOf(page: Page, selector: string): Promise<number> {
  const box = await content(page).locator(selector).first().boundingBox();
  if (!box) throw new Error(`Nothing on the page matches ${selector}.`);
  return Math.round(box.x * 10) / 10;
}

const workbenches = [
  ["Search", "/tables/docs/search"],
  ["SQL", "/sql"],
  ["Ask", "/tables/docs/ask"],
] as const;

test("a list page and the workbenches start at the same left edge at 1440 wide", async ({
  page,
}) => {
  await installTablesApi(page, { docs: structuredClone(DOCS) });

  await page.goto("/");
  await expect(page.getByRole("heading", { level: 1, name: "Tables" })).toBeVisible();
  const edge = await leftOf(page, "h1");
  expect(await leftOf(page, "table")).toBe(edge);
  expect(await leftOf(page, ":scope")).toBe(edge);

  for (const [title, path] of workbenches) {
    await page.goto(path);
    await expect(page.getByRole("heading", { level: 1, name: title })).toBeVisible();
    await expect(content(page).locator('[data-slot="workbench-request"]')).toBeVisible();
    expect(await leftOf(page, "h1"), `the title of ${title}`).toBe(edge);
    expect(await leftOf(page, '[data-slot="workbench-request"]'), `the request of ${title}`).toBe(
      edge
    );
    expect(await leftOf(page, ":scope"), `the page column of ${title}`).toBe(edge);
  }
});

test("the title keeps its distance from the top from a list page to a workbench", async ({
  page,
}) => {
  await installTablesApi(page, { docs: structuredClone(DOCS) });
  const topOf = async () => {
    const box = await content(page).locator("h1").boundingBox();
    return Math.round(box?.y ?? -1);
  };

  await page.goto("/");
  await expect(page.getByRole("heading", { level: 1, name: "Tables" })).toBeVisible();
  const top = await topOf();
  for (const [title, path] of workbenches) {
    await page.goto(path);
    await expect(page.getByRole("heading", { level: 1, name: title })).toBeVisible();
    expect(await topOf(), `the title of ${title}`).toBe(top);
  }
});

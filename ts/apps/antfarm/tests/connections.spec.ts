import type { Page } from "@playwright/test";
import { expect, test } from "./fixtures";
import { breadcrumb, content, installTablesApi } from "./tables-api";

/**
 * Connections, end to end. The API is mocked: the server lists an inference
 * provider that fails, an external IO endpoint and a CDC source, and the
 * signed-in person has one ChatGPT account.
 */

const CONNECTIONS = {
  connections: [
    {
      id: "openai",
      name: "openai",
      display_name: "OpenAI (team)",
      kind: "inference",
      status: "error",
      error: "upstream said: key rejected",
      capabilities: ["models.embedder"],
      inference: {
        provider: "openai",
        url: "https://api.openai.com/v1",
        models: { embedders: [{ name: "embed-small" }], generators: [{ name: "gpt-large" }] },
      },
    },
    {
      id: "bucket",
      name: "bucket",
      kind: "external_io",
      status: "configured",
      capabilities: ["backup"],
      external_io: { protocol: "s3", endpoint: "https://s3.example", buckets: ["archive"] },
    },
    {
      id: "orders",
      name: "orders",
      kind: "cdc",
      status: "connected",
      capabilities: [],
      cdc: {
        provider: "postgres",
        table_name: "orders",
        source_ordinal: 0,
        external_table: "public.orders",
        phase: "streaming",
        lag_millis: 4200,
      },
    },
  ],
};

async function install(page: Page) {
  const api = await installTablesApi(page);
  const asked: string[] = [];
  await page.route("**/db/v1/connections?**", (route) => {
    asked.push(new URL(route.request().url()).search);
    return route.fulfill({ json: CONNECTIONS });
  });
  await page.route("**/db/v1/connections/chatgpt/accounts", (route) =>
    route.fulfill({
      json: {
        accounts: [
          {
            connection_id: "one",
            email: "ada@example.com",
            label: "Work",
            connected: true,
            plan_enabled: true,
          },
        ],
      },
    })
  );
  return { ...api, asked };
}

test.describe("Connections", () => {
  test("lists the server's connections and the ChatGPT account, with no create button", async ({
    page,
  }) => {
    const api = await install(page);
    await page.goto("/connections");
    const table = content(page).getByRole("table", { name: "Connections" });
    await expect(table.getByRole("row")).toHaveCount(5);
    await expect(table.getByRole("row", { name: /OpenAI \(team\)/ })).toContainText("Error");
    await expect(table.getByRole("row", { name: /OpenAI \(team\)/ })).not.toContainText("rejected");
    await expect(table.getByRole("row", { name: /ada@example.com/ })).toContainText(
      "ChatGPT account"
    );
    await expect(content(page).getByText(/antfly connections login chatgpt/)).toBeVisible();
    await expect(content(page).getByRole("link", { name: /Create|Add/ })).toHaveCount(0);
    expect(api.errors).toEqual([]);
  });

  test("filters by kind in the address, and Refresh connections asks the providers again", async ({
    page,
  }) => {
    const api = await install(page);
    await page.goto("/connections");
    await content(page).getByLabel("Kind").click();
    await page.getByRole("option", { name: "CDC source" }).click();
    await expect(page).toHaveURL(/kind=cdc/);
    await expect(
      content(page).getByRole("table", { name: "Connections" }).getByRole("row")
    ).toHaveCount(2);
    await content(page).getByRole("button", { name: "Refresh connections" }).click();
    await expect.poll(() => api.asked.at(-1)).toBe("?include=models&refresh=true");
    expect(api.errors).toEqual([]);
  });

  test("a connection shows its facts, its models and what the server reported", async ({
    page,
  }) => {
    const api = await install(page);
    await page.goto("/connections");
    await content(page).getByRole("link", { name: "OpenAI (team)" }).click();
    await expect(page).toHaveURL(/\/connections\/openai$/);
    await expect(breadcrumb(page)).toContainText("OpenAI (team)");
    await expect(content(page).getByText("Embedder models")).toBeVisible();
    await expect(content(page).getByText("upstream said: key rejected")).toBeVisible();
    const models = content(page).getByRole("table", { name: "Models" });
    await expect(models.getByRole("row")).toHaveCount(3);
    await models.getByRole("link", { name: "gpt-large" }).click();
    await expect(page).toHaveURL(/\/models\/generator-openai-gpt-large$/);
    expect(api.errors).toEqual([]);
  });

  test("a CDC source and a ChatGPT account show the facts of their kind", async ({ page }) => {
    const api = await install(page);
    await page.goto("/connections/orders");
    await expect(content(page).getByText("public.orders").first()).toBeVisible();
    await expect(content(page).getByText("4.2 seconds")).toBeVisible();
    await page.goto("/connections");
    await content(page).getByRole("link", { name: "ada@example.com" }).click();
    await expect(content(page).getByText(/are sent to OpenAI/)).toBeVisible();
    await expect(content(page).getByText("Allowed", { exact: true })).toBeVisible();
    await expect(
      content(page).getByRole("link", { name: "Manage usage (opens in a new tab)" })
    ).toBeVisible();
    await expect(content(page).getByRole("button", { name: /^(Disconnect|Sign)/ })).toHaveCount(0);
    expect(api.errors).toEqual([]);
  });

  test("an address that names no connection says so, with the way back", async ({ page }) => {
    const api = await install(page);
    await page.goto("/connections/nope");
    await expect(
      content(page).getByRole("heading", { name: "Connection not found" })
    ).toBeVisible();
    await content(page).getByRole("link", { name: "Back to connections" }).click();
    await expect(page).toHaveURL(/\/connections$/);
    expect(api.errors).toEqual([]);
  });
});

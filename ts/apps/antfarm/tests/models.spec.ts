import type { Page } from "@playwright/test";
import { expect, test } from "./fixtures";
import { breadcrumb, content, installTablesApi } from "./tables-api";

/**
 * Models and Runtime profile, end to end. The API is mocked: two connections
 * list models, the inference server keeps its instances in the test, and
 * Hugging Face lists one of the models.
 */

const CONNECTIONS = {
  connections: [
    {
      id: "local-inference",
      name: "local-inference",
      display_name: "Local inference",
      kind: "inference",
      status: "connected",
      inference: {
        provider: "antfly",
        models: {
          embedders: [{ name: "acme/embed", capabilities: ["embedding_similarity"] }],
          rerankers: [{ name: "acme/rerank" }],
          chunkers: [{ name: "fixed" }],
        },
      },
    },
    {
      id: "openai",
      name: "openai",
      display_name: "OpenAI",
      kind: "inference",
      status: "connected",
      inference: { provider: "openai", models: { generators: [{ name: "gpt-large" }] } },
    },
  ],
};

const INSTANCE = {
  id: "instance-1",
  model: "acme/embed",
  tasks: ["embedder"],
  state: "loaded",
  active_handles: 0,
  startup_managed: false,
  unloadable: true,
  backend: "metal",
  residency_mode: "resident",
  idle_ms: 0,
};

async function install(page: Page, loaded: Array<Record<string, unknown>> = []) {
  const api = await installTablesApi(page);
  let instances = [...loaded];
  const actions: string[] = [];
  const asked: string[] = [];
  await page.route("**/db/v1/connections?**", (route) => route.fulfill({ json: CONNECTIONS }));
  await page.route("**/ai/v1/models/instances", (route) => {
    if (route.request().method() === "POST") {
      actions.push("load");
      instances = [INSTANCE];
      return route.fulfill({ json: INSTANCE });
    }
    return route.fulfill({ json: { object: "list", data: instances } });
  });
  await page.route("**/ai/v1/models/instances/*", (route) => {
    actions.push("unload");
    instances = [];
    return route.fulfill({ json: { outcome: "unloaded" } });
  });
  await page.route("https://huggingface.co/**", (route) => {
    asked.push(route.request().url());
    const found = route.request().url().includes("acme%2Fembed");
    return route.fulfill({
      json: found ? [{ id: "acme/embed", downloads: 1234, likes: 5 }] : [],
      headers: { "access-control-allow-origin": "*" },
    });
  });
  return { ...api, actions, asked };
}

test.describe("Models", () => {
  test("lists the models of every connection and asks Hugging Face nothing", async ({ page }) => {
    const api = await install(page);
    await page.goto("/models");
    const table = content(page).getByRole("table", { name: "Models" });
    await expect(table.getByRole("row")).toHaveCount(5);
    await expect(table.getByRole("row", { name: /acme\/embed/ })).toContainText("Ready");
    await expect(table.getByRole("row", { name: /gpt-large/ })).toContainText("OpenAI");
    await expect(content(page).getByRole("link", { name: /Create/ })).toHaveCount(0);
    expect(api.asked).toEqual([]);
    expect(api.errors).toEqual([]);
  });

  test("filters by type and by name, in the address", async ({ page }) => {
    const api = await install(page);
    await page.goto("/models");
    await content(page).getByLabel("Type").click();
    await page.getByRole("option", { name: "Reranker" }).click();
    await expect(page).toHaveURL(/type=reranker/);
    await expect(content(page).getByRole("table", { name: "Models" }).getByRole("row")).toHaveCount(
      2
    );
    await content(page).getByLabel("Name").fill("zzz");
    await expect(content(page).getByText("Nothing matches these filters.")).toBeVisible();
    await expect(page).toHaveURL(/type=reranker&q=zzz/);
    expect(api.errors).toEqual([]);
  });

  test("a model is loaded, and its instance is unloaded after a confirmation", async ({ page }) => {
    const api = await install(page);
    await page.goto("/models");
    await content(page).getByRole("link", { name: "acme/embed" }).click();
    await expect(page).toHaveURL(/\/models\/embedder-local-inference-acme-embed$/);
    await expect(breadcrumb(page)).toContainText("acme/embed");
    await expect(content(page).getByText("1,234")).toBeVisible();
    await expect(content(page).getByText("antfly inference pull acme/embed")).toBeVisible();

    await content(page).getByRole("button", { name: "Load model" }).click();
    const instances = content(page).getByRole("table", { name: "Instances" });
    await expect(instances.getByText("instance-1")).toBeVisible();
    await expect(content(page).getByRole("button", { name: "Load model" })).toHaveCount(0);

    await instances.getByRole("button", { name: /Unload instance/ }).click();
    const dialog = page.getByRole("alertdialog");
    await expect(dialog).toContainText("Unload acme/embed?");
    await dialog.getByRole("button", { name: "Unload instance" }).click();
    await expect(content(page).getByRole("button", { name: "Load model" })).toBeVisible();
    expect(api.actions).toEqual(["load", "unload"]);
    expect(api.errors).toEqual([]);
  });

  test("an instance that is loading cannot be unloaded, and says why", async ({ page }) => {
    const api = await install(page, [
      { ...INSTANCE, state: "loading", unloadable: false, unload_blocked_reason: "loading" },
    ]);
    await page.goto("/models/embedder-local-inference-acme-embed");
    const instances = content(page).getByRole("table", { name: "Instances" });
    await expect(instances.getByText("Loading", { exact: true })).toBeVisible();
    await expect(instances.getByRole("button", { name: /Unload instance/ })).toBeDisabled();
    expect(api.errors).toEqual([]);
  });

  test("a built-in chunking mode and a provider's model have no load button", async ({ page }) => {
    const api = await install(page);
    await page.goto("/models/chunker-local-inference-fixed");
    await expect(content(page).getByText(/built in and loads no model/)).toBeVisible();
    await expect(content(page).getByRole("button", { name: "Load model" })).toHaveCount(0);
    await page.goto("/models/generator-openai-gpt-large");
    await expect(
      content(page).getByText(/provider of this model loads and unloads it/)
    ).toBeVisible();
    await expect(content(page).getByRole("button", { name: "Load model" })).toHaveCount(0);
    await expect(content(page).getByText(/antfly inference pull/)).toHaveCount(0);
    expect(api.errors).toEqual([]);
  });

  test("Open in Rerank opens the playground page for the model's type with the model and its connection", async ({
    page,
  }) => {
    const api = await install(page);
    await page.goto("/models/reranker-local-inference-acme-rerank");
    await content(page).getByRole("button", { name: "More actions" }).click();
    await page.getByRole("menuitem", { name: "Open in Rerank" }).click();
    await expect(page).toHaveURL(/\/playground\/rerank\?/);
    const url = new URL(page.url());
    expect(url.searchParams.get("model")).toBe("acme/rerank");
    expect(url.searchParams.get("connection")).toBe("local-inference");
    expect(api.errors).toEqual([]);
  });
});

test.describe("Runtime profile", () => {
  test("a device and a measurement are saved in this browser and drawn as one chart", async ({
    page,
  }) => {
    const api = await install(page);
    await page.goto("/runtime-profile");
    await expect(content(page).getByText("Nothing recorded yet")).toBeVisible();
    await content(page).getByRole("link", { name: "Settings" }).click();
    await expect(page).toHaveURL(/\/runtime-profile\/settings\?connection=local-inference$/);

    await content(page).getByLabel("Device name").fill("Laptop");
    await content(page).getByLabel("Memory (GB)").fill("32");
    await content(page).getByRole("button", { name: "Save device" }).click();
    await content(page).getByRole("button", { name: "Add measurement" }).click();
    await content(page).getByLabel("Evaluation score (%)").fill("80");
    await content(page).getByLabel("Peak memory (GB)").fill("8");
    await content(page).getByRole("button", { name: "Save measurements" }).click();
    await expect(content(page).getByRole("button", { name: "Save measurements" })).toBeDisabled();

    await content(page).getByRole("link", { name: "Runtime profile" }).click();
    await expect(content(page).getByText("Laptop")).toBeVisible();
    await expect(content(page).getByRole("heading", { name: "Measured models" })).toBeVisible();
    const measurements = content(page).getByRole("table", { name: "Measurements" });
    await expect(measurements.getByRole("row", { name: /acme\/embed/ })).toContainText("80%");

    // Another connection has a profile of its own.
    await content(page).getByRole("link", { name: "OpenAI" }).click();
    await expect(content(page).getByText("Nothing recorded yet")).toBeVisible();
    expect(api.errors).toEqual([]);
  });
});

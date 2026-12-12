import type { Page } from "@playwright/test";
import { expect, test } from "./fixtures";

/**
 * Secrets, end to end: the list, Add secret, the Secret page and Secret
 * settings with its confirmation. The API is mocked and keeps its secrets in
 * the test, so a change made on one page is there on the next.
 */

interface SecretEntry {
  key: string;
  status: "configured_file" | "configured_env" | "configured_both";
  source: string;
  managed: boolean;
  env_var?: string;
  updated_at?: string;
}

async function installApi(
  page: Page,
  options: { secrets?: SecretEntry[]; writable?: boolean; status?: number } = {}
) {
  const secrets: SecretEntry[] = options.secrets ?? [
    {
      key: "openai.api_key",
      status: "configured_env",
      source: "environment",
      managed: false,
      env_var: "OPENAI_API_KEY",
    },
  ];
  const errors: string[] = [];
  page.on("pageerror", (error) => errors.push(`pageerror: ${error.message}`));
  page.on("console", (message) => {
    if (message.type() === "error") errors.push(`console: ${message.text()}`);
  });

  await page.route("**/healthz", (route) => route.fulfill({ json: { status: "ok" } }));
  await page.route("**/db/v1/**", async (route) => {
    const request = route.request();
    const url = new URL(request.url());
    if (url.pathname === "/db/v1/status") {
      await route.fulfill({ json: { health: "healthy", auth_enabled: false } });
    } else if (url.pathname === "/db/v1/tables") {
      await route.fulfill({ json: [] });
    } else if (url.pathname === "/db/v1/connections") {
      await route.fulfill({ json: { connections: [] } });
    } else if (url.pathname === "/db/v1/connections/chatgpt/accounts") {
      await route.fulfill({ json: { accounts: [] } });
    } else if (url.pathname === "/db/v1/secrets") {
      if (options.status) await route.fulfill({ status: options.status, json: { error: "x" } });
      else await route.fulfill({ json: { writable: options.writable ?? true, secrets } });
    } else if (url.pathname.startsWith("/db/v1/secrets/")) {
      const key = decodeURIComponent(url.pathname.slice("/db/v1/secrets/".length));
      const at = secrets.findIndex((secret) => secret.key === key);
      if (request.method() === "PUT") {
        const entry: SecretEntry = {
          key,
          status: "configured_file",
          source: "native",
          managed: true,
          updated_at: "2024-01-09T16:00:00Z",
        };
        if (at >= 0) secrets[at] = entry;
        else secrets.push(entry);
        await route.fulfill({ json: entry });
      } else if (request.method() === "DELETE") {
        if (at >= 0) secrets.splice(at, 1);
        await route.fulfill({ status: 204, body: "" });
      } else {
        await route.fulfill({ status: 405, json: { error: "x" } });
      }
    } else {
      await route.fallback();
    }
  });
  return { secrets, errors };
}

function content(page: Page) {
  return page.locator('[data-slot="console-page"]');
}

test("a secret is added, opened, changed and deleted", async ({ page }) => {
  const api = await installApi(page);
  await page.goto("/secrets");

  await expect(content(page).getByRole("heading", { level: 1, name: "Secrets" })).toBeVisible();
  await expect(content(page).getByRole("link", { name: "openai.api_key" })).toBeVisible();

  await content(page).getByRole("link", { name: "Add secret" }).click();
  await expect(page).toHaveURL(/\/secrets\/new$/);
  await expect(page.getByRole("navigation", { name: "breadcrumb" })).toHaveText(
    /Secrets.*Add secret/
  );
  const add = content(page).getByRole("button", { name: "Add secret" });
  await expect(add).toHaveAccessibleDescription(/\S/);
  await content(page).getByRole("combobox", { name: "Provider" }).click();
  await page.getByRole("option", { name: "A custom key" }).click();
  // Pressed with no key, it adds nothing: the key field says why and takes the
  // focus, and the page announces what needs a change.
  await add.click();
  const keyField = content(page).getByLabel("Key");
  await expect(keyField).toBeFocused();
  await expect(keyField).toHaveAttribute("aria-invalid", "true");
  await expect(keyField).toHaveAccessibleDescription(/Enter a key\./);
  await expect(content(page).getByText(/\d fields? needs? a change\./)).toBeAttached();
  await expect(page).toHaveURL(/\/secrets\/new$/);
  await content(page).getByLabel("Key").fill("internal.token");
  await content(page).getByLabel("Value", { exact: true }).fill("first-value");
  await expect(add).toBeEnabled();
  await add.click();

  await expect(page).toHaveURL(/\/secrets\/internal\.token$/);
  await expect(
    content(page).getByRole("heading", { level: 1, name: "internal.token" })
  ).toBeVisible();
  await expect(content(page).getByText("This server")).toBeVisible();
  await expect(page.getByRole("navigation", { name: "breadcrumb" })).toHaveText(
    /Secrets.*internal\.token/
  );

  await content(page).getByRole("link", { name: "Settings" }).click();
  await expect(page).toHaveURL(/\/secrets\/internal\.token\/settings$/);
  const save = content(page).getByRole("button", { name: "Save value" });
  await expect(save).toBeDisabled();
  await content(page).getByLabel("New value").fill("second-value");
  await save.click();
  await expect(page.getByText("Secret value saved")).toBeVisible();
  await expect(content(page).getByLabel("New value")).toHaveValue("");

  await content(page).getByRole("button", { name: "Delete secret" }).click();
  const dialog = page.getByRole("alertdialog");
  await expect(dialog).toContainText("Delete secret internal.token?");
  await expect(dialog).toContainText("may become active again");
  await dialog.getByRole("button", { name: "Delete secret" }).click();

  await expect(page).toHaveURL(/\/secrets$/);
  await expect(content(page).getByRole("link", { name: "openai.api_key" })).toBeVisible();
  await expect(content(page).getByRole("link", { name: "internal.token" })).toHaveCount(0);
  expect(api.secrets.map((secret) => secret.key)).toEqual(["openai.api_key"]);
  expect(api.errors).toEqual([]);
});

test("a secret from outside this server has no settings", async ({ page }) => {
  const api = await installApi(page);
  await page.goto("/secrets/openai.api_key");
  await expect(
    content(page).getByRole("heading", { level: 1, name: "openai.api_key" })
  ).toBeVisible();
  await expect(content(page).getByText("OPENAI_API_KEY")).toBeVisible();
  await expect(content(page).getByRole("link", { name: "Settings" })).toHaveCount(0);

  await page.goto("/secrets/openai.api_key/settings");
  await expect(
    content(page).getByRole("heading", { name: "No settings for this secret" })
  ).toBeVisible();
  expect(api.errors).toEqual([]);
});

test("the list says what a secret is for when there are none", async ({ page }) => {
  await installApi(page, { secrets: [] });
  await page.goto("/secrets");
  await expect(content(page).getByText(/^No secrets yet\./)).toBeVisible();
  await expect(content(page).getByRole("link", { name: "Add secret" })).toBeVisible();
});

test("a server with no secret store of its own cannot be added to", async ({ page }) => {
  await installApi(page, { writable: false });
  await page.goto("/secrets");
  await expect(content(page).getByRole("button", { name: "Add secret" })).toBeDisabled();
  await expect(
    content(page).getByText(/^This server has no writable secret store\./)
  ).toBeVisible();
});

test("a list that cannot be loaded offers a retry", async ({ page }) => {
  await installApi(page, { status: 500 });
  await page.goto("/secrets");
  await expect(content(page).getByRole("alert")).toContainText("Unable to load secrets", {
    timeout: 20000,
  });
  await expect(content(page).getByRole("button", { name: "Retry" })).toBeVisible();
});

test("a secret that does not exist says so", async ({ page }) => {
  await installApi(page);
  await page.goto("/secrets/nothing.here");
  await expect(content(page).getByRole("heading", { name: "Secret not found" })).toBeVisible();
  await content(page).getByRole("link", { name: "Back to secrets" }).click();
  await expect(page).toHaveURL(/\/secrets$/);
});

import type { Page } from "@playwright/test";
import { expect, test } from "./fixtures";

/**
 * Sign in, end to end, and the account menu it leads to. The API is mocked:
 * it asks for sign-in, and knows one administrator and one person who may
 * only read tables.
 */

const ACCOUNTS: Record<string, { password: string; permissions: unknown[] }> = {
  admin: {
    password: "admin-pass",
    permissions: [{ resource: "*", resource_type: "*", type: "admin" }],
  },
  reader: {
    password: "reader-pass",
    permissions: [{ resource: "*", resource_type: "table", type: "read" }],
  },
};

function accountOf(authorization: string | undefined): string | null {
  if (!authorization?.startsWith("Basic ")) return null;
  const [username, password] = atob(authorization.slice("Basic ".length)).split(":");
  return username && ACCOUNTS[username]?.password === password ? username : null;
}

async function installApi(page: Page, options: { signIn?: boolean } = {}) {
  const signIn = options.signIn ?? true;
  const errors: string[] = [];
  const refused: string[] = [];
  page.on("pageerror", (error) => errors.push(`pageerror: ${error.message}`));
  page.on("console", (message) => {
    if (message.type() === "error") errors.push(`console: ${message.text()}`);
  });

  await page.route("**/healthz", (route) => route.fulfill({ json: { status: "ok" } }));
  await page.route("**/auth/v1/**", async (route) => {
    const request = route.request();
    const url = new URL(request.url());
    const account = accountOf(request.headers().authorization);
    if (signIn && !account) {
      refused.push(url.pathname);
      await route.fulfill({ status: 401, json: { error: "unauthorized" } });
    } else if (url.pathname === "/auth/v1/me" && account) {
      await route.fulfill({
        json: { username: account, permissions: ACCOUNTS[account]?.permissions },
      });
    } else {
      await route.fulfill({ status: 503, body: "user management not configured" });
    }
  });
  await page.route("**/db/v1/**", async (route) => {
    const request = route.request();
    const url = new URL(request.url());
    if (signIn && !accountOf(request.headers().authorization)) {
      refused.push(url.pathname);
      await route.fulfill({ status: 401, json: { error: "unauthorized" } });
    } else if (url.pathname === "/db/v1/status") {
      await route.fulfill({ json: { health: "healthy", auth_enabled: signIn } });
    } else if (url.pathname === "/db/v1/tables") {
      await route.fulfill({ json: [] });
    } else if (url.pathname === "/db/v1/connections/chatgpt/accounts") {
      await route.fulfill({ json: { accounts: [] } });
    } else if (url.pathname === "/db/v1/connections") {
      await route.fulfill({ json: { connections: [] } });
    } else if (url.pathname === "/db/v1/secrets") {
      await route.fulfill({ json: { writable: true, secrets: [] } });
    } else {
      await route.fallback();
    }
  });
  return {
    refused,
    /** Errors other than the browser's own note of a request the server refused. */
    errors: () => errors.filter((error) => !error.includes("status of 401")),
  };
}

function content(page: Page) {
  return page.locator('[data-slot="console-page"]');
}

async function signIn(page: Page, username: string, password: string) {
  await content(page).getByLabel("Username").fill(username);
  await content(page).getByLabel("Password", { exact: true }).fill(password);
  await content(page).getByRole("button", { name: "Sign in" }).click();
}

test("a person who has not signed in is sent to Sign in, and returns to the page they asked for", async ({
  page,
}) => {
  const api = await installApi(page);
  await page.goto("/secrets?sort=name");

  await expect(page).toHaveURL(/\/login$/);
  await expect(
    content(page).getByRole("heading", { level: 1, name: "Sign in to Antfly" })
  ).toBeVisible();
  // The page stands outside the sidebar, and holds one short form.
  await expect(page.locator('[data-sidebar="sidebar"]')).toHaveCount(0);
  await expect(content(page).getByLabel("Username")).toBeFocused();
  await expect(content(page).getByRole("button")).toHaveCount(1);
  await expect(
    content(page).getByText(
      "On a new server the first account is admin, with the password set in ANTFLY_BOOTSTRAP_ADMIN_PASSWORD."
    )
  ).toBeVisible();
  // Before sign-in the only question asked of the server is whether it wants sign-in.
  expect(new Set(api.refused)).toEqual(new Set(["/db/v1/status"]));

  await signIn(page, "admin", "admin-pass");
  await expect(page).toHaveURL(/\/secrets\?sort=name$/);
  await expect(content(page).getByRole("heading", { level: 1, name: "Secrets" })).toBeVisible();
  expect(api.errors()).toEqual([]);
});

test("a wrong password is said in an alert above the form, which stays as it was filled in", async ({
  page,
}) => {
  const api = await installApi(page);
  await page.goto("/login");
  await signIn(page, "admin", "not-the-password");

  const alert = content(page).getByRole("alert");
  await expect(alert).toHaveText("The username or the password is not right.");
  await expect(alert).toBeFocused();
  await expect(content(page).getByLabel("Username")).toHaveValue("admin");
  await expect(content(page).getByLabel("Password", { exact: true })).toHaveValue(
    "not-the-password"
  );
  await expect(page).toHaveURL(/\/login$/);

  // The password is hidden until the labelled checkbox is checked.
  const password = content(page).getByLabel("Password", { exact: true });
  await expect(password).toHaveAttribute("type", "password");
  await content(page).getByRole("checkbox", { name: "Show password" }).check();
  await expect(password).toHaveAttribute("type", "text");

  await password.fill("admin-pass");
  await password.press("Enter");
  await expect(page).toHaveURL(/\/$/);
  expect(api.errors()).toEqual([]);
});

test("an empty form is not sent, and says what it needs", async ({ page }) => {
  const api = await installApi(page);
  await page.goto("/login");
  await content(page).getByRole("button", { name: "Sign in" }).click();

  await expect(content(page).getByRole("alert")).toHaveText(
    "Enter your username and your password."
  );
  await expect(page).toHaveURL(/\/login$/);
  // Nothing was sent: the only request refused is the question whether the server wants sign-in.
  expect(new Set(api.refused)).toEqual(new Set(["/db/v1/status"]));
  expect(api.errors()).toEqual([]);
});

test("the form is filled in and sent from the keyboard, in order", async ({ page }) => {
  await installApi(page);
  await page.goto("/login");
  await expect(content(page).getByLabel("Username")).toBeFocused();
  await page.keyboard.type("admin");
  await page.keyboard.press("Tab");
  await expect(content(page).getByLabel("Password", { exact: true })).toBeFocused();
  await page.keyboard.type("admin-pass");
  await page.keyboard.press("Tab");
  await expect(content(page).getByRole("checkbox", { name: "Show password" })).toBeFocused();
  await page.keyboard.press("Tab");
  await expect(content(page).getByRole("button", { name: "Sign in" })).toBeFocused();
  await page.keyboard.press("Enter");
  await expect(page).toHaveURL(/\/$/);
});

test("the account menu holds Preferences and Sign out", async ({ page }) => {
  const api = await installApi(page);
  await page.goto("/login");
  await signIn(page, "reader", "reader-pass");
  await expect(page).toHaveURL(/\/$/);

  const menu = page.getByRole("button", { name: "Account menu for reader" });
  await expect(menu).toContainText("1 permission");
  await menu.click();
  await expect(page.getByRole("menuitem")).toHaveText(["Preferences", "Sign out"]);
  await page.getByRole("menuitem", { name: "Preferences" }).click();

  await expect(page).toHaveURL(/\/preferences$/);
  await expect(content(page).getByRole("heading", { level: 1, name: "Preferences" })).toBeVisible();
  await expect(page.getByRole("navigation", { name: "breadcrumb" })).toHaveText("Preferences");
  await expect(content(page).getByRole("heading", { level: 2 })).toHaveText([
    "Appearance",
    "Default generator",
    "API",
  ]);

  // Density is saved from Preferences, and applied to the whole page.
  const save = content(page).getByRole("button", { name: "Save appearance" });
  await expect(save).toBeDisabled();
  await content(page).getByRole("combobox", { name: "Density" }).click();
  await page.getByRole("option", { name: "Compact" }).click();
  await save.click();
  await expect(page.locator("html")).toHaveAttribute("data-density", "compact");
  await expect(save).toBeDisabled();

  await page.getByRole("button", { name: "Account menu for reader" }).click();
  await page.getByRole("menuitem", { name: "Sign out" }).click();
  await expect(page).toHaveURL(/\/login$/);
  await expect(
    content(page).getByRole("heading", { level: 1, name: "Sign in to Antfly" })
  ).toBeVisible();
  expect(api.errors()).toEqual([]);
});

test("with sign-in off there is no Sign in page, and the sidebar footer holds Preferences alone", async ({
  page,
}) => {
  const api = await installApi(page, { signIn: false });
  await page.goto("/login");
  await expect(page).toHaveURL(/\/$/);
  await expect(page.getByRole("button", { name: /Account menu/ })).toHaveCount(0);
  await expect(page.getByText("Sign out")).toHaveCount(0);

  await page.locator('[data-sidebar="footer"]').getByRole("link", { name: "Preferences" }).click();
  await expect(page).toHaveURL(/\/preferences$/);
  await expect(content(page).getByRole("heading", { level: 1, name: "Preferences" })).toBeVisible();

  // The header keeps the breadcrumb, the command palette button and the theme control.
  const header = page.locator("header.af-app-header");
  await expect(header.getByRole("button", { name: "Open the command palette" })).toBeVisible();
  await expect(header.getByRole("button", { name: /Switch to .* theme/ })).toBeVisible();
  await expect(header.getByRole("button", { name: /Density|Generator|Settings/ })).toHaveCount(0);
  expect(api.refused).toEqual([]);
  expect(api.errors()).toEqual([]);
});

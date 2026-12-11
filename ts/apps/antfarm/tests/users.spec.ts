import type { Page } from "@playwright/test";
import { expect, test } from "./fixtures";

/**
 * Users, end to end: the list, Create user, the User page with its
 * permissions, Add permission and User settings with its confirmations. The
 * API is mocked and keeps its users in the test, so a change made on one page
 * is there on the next. A session is kept in memory, so each test signs in and
 * then moves through the console by its links.
 */

interface Grant {
  resource: string;
  resource_type: string;
  type: string;
}

const ADMINISTRATOR: Grant = { resource: "*", resource_type: "*", type: "admin" };

async function installApi(page: Page, options: { signIn?: boolean } = {}) {
  const signIn = options.signIn ?? true;
  const passwords = new Map([
    ["admin", "admin-pass"],
    ["reader", "reader-pass"],
  ]);
  const grants = new Map<string, Grant[]>([
    ["admin", [ADMINISTRATOR]],
    ["reader", [{ resource: "*", resource_type: "table", type: "read" }]],
  ]);
  const errors: string[] = [];
  const userRequests: string[] = [];
  page.on("pageerror", (error) => errors.push(`pageerror: ${error.message}`));
  page.on("console", (message) => {
    if (message.type() === "error") errors.push(`console: ${message.text()}`);
  });

  const accountOf = (authorization: string | undefined): string | null => {
    if (!authorization?.startsWith("Basic ")) return null;
    const [username, password] = atob(authorization.slice("Basic ".length)).split(":");
    return username && passwords.get(username) === password ? username : null;
  };
  const isAdministrator = (username: string) =>
    (grants.get(username) ?? []).some(
      (grant) => grant.resource === "*" && grant.resource_type === "*" && grant.type === "admin"
    );

  await page.route("**/healthz", (route) => route.fulfill({ json: { status: "ok" } }));
  await page.route("**/db/v1/**", async (route) => {
    const request = route.request();
    const url = new URL(request.url());
    if (signIn && !accountOf(request.headers().authorization)) {
      await route.fulfill({ status: 401, json: { error: "unauthorized" } });
    } else if (url.pathname === "/db/v1/status") {
      await route.fulfill({ json: { health: "healthy", auth_enabled: signIn } });
    } else if (url.pathname === "/db/v1/tables") {
      await route.fulfill({ json: [] });
    } else if (url.pathname === "/db/v1/connections") {
      await route.fulfill({ json: { connections: [] } });
    } else if (url.pathname === "/db/v1/connections/chatgpt/accounts") {
      await route.fulfill({ json: { accounts: [] } });
    } else {
      await route.fallback();
    }
  });
  await page.route("**/auth/v1/**", async (route) => {
    const request = route.request();
    const url = new URL(request.url());
    const method = request.method();
    if (!signIn) {
      userRequests.push(`${method} ${url.pathname}`);
      await route.fulfill({ status: 503, body: "user management not configured" });
      return;
    }
    const account = accountOf(request.headers().authorization);
    if (!account) {
      await route.fulfill({ status: 401, json: { error: "unauthorized" } });
      return;
    }
    if (url.pathname === "/auth/v1/me") {
      await route.fulfill({ json: { username: account, permissions: grants.get(account) } });
      return;
    }
    userRequests.push(`${method} ${url.pathname}`);
    if (!isAdministrator(account)) {
      await route.fulfill({ status: 403, json: { error: "forbidden" } });
      return;
    }
    if (url.pathname === "/auth/v1/users") {
      await route.fulfill({ json: [...grants.keys()].map((username) => ({ username })) });
      return;
    }
    const match = url.pathname.match(/^\/auth\/v1\/users\/([^/]+)(\/permissions|\/password)?$/);
    const username = match?.[1] ? decodeURIComponent(match[1]) : "";
    const held = grants.get(username);
    const body = request.postDataJSON() as Record<string, string> | null;
    if (!match) {
      await route.fulfill({ status: 404, body: "not found" });
    } else if (!match[2] && method === "POST") {
      if (held) {
        await route.fulfill({ status: 409, body: "user already exists" });
      } else {
        grants.set(username, []);
        passwords.set(username, body?.password ?? "");
        await route.fulfill({ status: 201, json: { username, metadata: {} } });
      }
    } else if (!held) {
      await route.fulfill({ status: 404, body: "not found" });
    } else if (!match[2] && method === "DELETE") {
      grants.delete(username);
      passwords.delete(username);
      await route.fulfill({ status: 204, body: "" });
    } else if (!match[2]) {
      await route.fulfill({ json: { username, metadata: {} } });
    } else if (match[2] === "/password") {
      passwords.set(username, body?.new_password ?? "");
      await route.fulfill({ json: { message: "Password updated successfully" } });
    } else if (method === "POST") {
      held.push(body as unknown as Grant);
      await route.fulfill({ status: 201, json: { message: "Permission added successfully" } });
    } else if (method === "DELETE") {
      const resource = url.searchParams.get("resource");
      const type = url.searchParams.get("resourceType");
      grants.set(
        username,
        held.filter((grant) => !(grant.resource === resource && grant.resource_type === type))
      );
      await route.fulfill({ status: 204, body: "" });
    } else {
      await route.fulfill({ json: held });
    }
  });
  return {
    grants,
    passwords,
    userRequests,
    /** Errors other than the browser's own note of a request the server refused. */
    errors: () => errors.filter((error) => !/status of (401|403)/.test(error)),
  };
}

function content(page: Page) {
  return page.locator('[data-slot="console-page"]');
}

async function signIn(page: Page, username: string, password: string) {
  await page.goto("/login");
  await content(page).getByLabel("Username").fill(username);
  await content(page).getByLabel("Password", { exact: true }).fill(password);
  await content(page).getByRole("button", { name: "Sign in" }).click();
  await expect(page).toHaveURL(/\/$/);
}

async function openUsers(page: Page) {
  await page.locator('[data-sidebar="menu-button"]', { hasText: "Users" }).click();
  await expect(page).toHaveURL(/\/users$/);
}

test("a user is created, given a permission, changed and deleted", async ({ page }) => {
  const api = await installApi(page);
  await signIn(page, "admin", "admin-pass");
  await openUsers(page);

  const table = content(page).getByRole("table", { name: "Users" });
  await expect(table.getByRole("row")).toHaveCount(3);
  await expect(table.getByRole("row", { name: /admin/ })).toContainText("You");
  await expect(table.getByRole("row", { name: /admin/ })).toContainText("Administrator");
  await expect(table.getByRole("row", { name: /reader/ })).toContainText("1 permission");

  await content(page).getByRole("link", { name: "Create user" }).click();
  await expect(page).toHaveURL(/\/users\/new$/);
  await expect(page.getByRole("navigation", { name: "breadcrumb" })).toHaveText(
    /Users.*Create user/
  );
  const create = content(page).getByRole("button", { name: "Create user" });
  await expect(create).toHaveAccessibleDescription(/\S/);
  await content(page).getByLabel("Username").fill("alice");
  await content(page).getByLabel("Password", { exact: true }).fill("alice-pass");
  await expect(create).toBeEnabled();
  await create.click();

  await expect(page).toHaveURL(/\/users\/alice$/);
  await expect(content(page).getByRole("heading", { level: 1, name: "alice" })).toBeVisible();
  await expect(content(page).getByText(/This user has no permissions yet\./)).toBeVisible();

  await content(page).getByRole("link", { name: "Add permission" }).click();
  await expect(page).toHaveURL(/\/users\/alice\/permissions\/new$/);
  await expect(page.getByRole("navigation", { name: "breadcrumb" })).toHaveText(
    /Users.*alice.*Add permission/
  );
  await content(page).getByLabel("Resource", { exact: true }).fill("orders");
  await content(page).getByRole("combobox", { name: "Permission" }).click();
  await page.getByRole("option", { name: "Write" }).click();
  await content(page).getByRole("button", { name: "Add permission" }).click();

  await expect(page).toHaveURL(/\/users\/alice$/);
  const permissions = content(page).getByRole("table", { name: "Permissions" });
  await expect(permissions.getByRole("row").nth(1)).toContainText("orders");
  await expect(permissions.getByRole("row").nth(1)).toContainText("Write");
  expect(api.grants.get("alice")).toEqual([
    { resource: "orders", resource_type: "table", type: "write" },
  ]);

  // Removing a permission cuts off access, so it asks first and says what is lost.
  await content(page).getByRole("button", { name: "Remove permission: Write on orders" }).click();
  const removing = page.getByRole("alertdialog");
  await expect(removing).toContainText("Remove Write on orders from alice?");
  await expect(removing).toContainText("alice loses Write on orders.");
  await removing.getByRole("button", { name: "Cancel" }).click();
  await expect(removing).toHaveCount(0);
  expect(api.grants.get("alice")).toHaveLength(1);
  await content(page).getByRole("button", { name: "Remove permission: Write on orders" }).click();
  await page.getByRole("alertdialog").getByRole("button", { name: "Remove permission" }).click();
  await expect(content(page).getByText(/This user has no permissions yet\./)).toBeVisible();
  expect(api.grants.get("alice")).toEqual([]);

  await content(page).getByRole("link", { name: "Settings" }).click();
  await expect(page).toHaveURL(/\/users\/alice\/settings$/);
  const save = content(page).getByRole("button", { name: "Save password" });
  await expect(save).toBeDisabled();
  await content(page).getByLabel("New password").fill("alice-next");
  await save.click();
  await expect(page.getByText("Password saved")).toBeVisible();
  await expect(content(page).getByLabel("New password")).toHaveValue("");
  expect(api.passwords.get("alice")).toBe("alice-next");

  await content(page).getByRole("button", { name: "Delete user" }).click();
  const deleting = page.getByRole("alertdialog");
  await expect(deleting).toContainText("Delete user alice?");
  await expect(deleting).toContainText("can no longer sign in");
  await deleting.getByRole("button", { name: "Delete user" }).click();

  await expect(page).toHaveURL(/\/users$/);
  await expect(content(page).getByRole("link", { name: "reader" })).toBeVisible();
  await expect(content(page).getByRole("link", { name: "alice" })).toHaveCount(0);
  expect([...api.grants.keys()]).toEqual(["admin", "reader"]);
  expect(api.errors()).toEqual([]);
});

test("an administrator who changes their own password stays signed in, and cannot delete themselves", async ({
  page,
}) => {
  const api = await installApi(page);
  await signIn(page, "admin", "admin-pass");
  await openUsers(page);
  await content(page).getByRole("link", { name: "admin" }).click();
  await expect(content(page).getByText("You", { exact: true })).toBeVisible();
  await content(page).getByRole("link", { name: "Settings" }).click();

  await expect(content(page).getByRole("button", { name: "Delete user" })).toHaveCount(0);
  await content(page).getByLabel("New password").fill("admin-next");
  await content(page).getByRole("button", { name: "Save password" }).click();
  await expect(page.getByText("Password saved")).toBeVisible();

  // The next request carries the new password, so the list still loads.
  await openUsers(page);
  await expect(content(page).getByRole("table", { name: "Users" })).toBeVisible();
  expect(api.errors()).toEqual([]);
});

test("at phone width, removing a permission is in reach without scrolling the table", async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 844 });
  const api = await installApi(page);
  await signIn(page, "admin", "admin-pass");
  await page.getByRole("button", { name: "Toggle Sidebar" }).click();
  await page.getByRole("link", { name: "Users", exact: true }).click();
  // The sidebar stays open over the page until it is closed.
  await page.keyboard.press("Escape");
  await content(page).getByRole("link", { name: "reader" }).click();

  const remove = content(page)
    .getByRole("button", { name: /^Remove permission/ })
    .first();
  await expect(remove).toBeVisible();
  const box = await remove.boundingBox();
  expect(box).not.toBeNull();
  expect(box?.x ?? -1).toBeGreaterThanOrEqual(0);
  expect((box?.x ?? 0) + (box?.width ?? 0)).toBeLessThanOrEqual(390);
  // The table has not been scrolled, and the page does not scroll sideways.
  const scrolled = await content(page)
    .locator('[data-slot="table-container"]')
    .first()
    .evaluate((container) => container.scrollLeft);
  expect(scrolled).toBe(0);
  const overflow = await page.evaluate(
    () => document.documentElement.scrollWidth - document.documentElement.clientWidth
  );
  expect(overflow).toBe(0);

  await remove.click();
  await expect(page.getByRole("alertdialog")).toContainText("Remove");
  expect(api.errors()).toEqual([]);
});

test("a person who is not an administrator sees one notice, and the sidebar still lists Users", async ({
  page,
}) => {
  const api = await installApi(page);
  await signIn(page, "reader", "reader-pass");
  await openUsers(page);

  await expect(content(page).getByRole("heading", { level: 1, name: "Users" })).toBeVisible();
  await expect(
    content(page).getByText("Only an administrator can see this instance's users.")
  ).toBeVisible();
  await expect(content(page).getByRole("table")).toHaveCount(0);
  await expect(content(page).getByRole("link", { name: "Create user" })).toHaveCount(0);
  await expect(page.getByText("Access Denied")).toHaveCount(0);
  // The page does not ask the server for what it already knows it may not read.
  expect(api.userRequests).toEqual([]);
  expect(api.errors()).toEqual([]);
});

test("with sign-in off, Users says so in one notice and asks the server nothing", async ({
  page,
}) => {
  const api = await installApi(page, { signIn: false });
  await page.goto("/users");

  await expect(content(page).getByRole("heading", { level: 1, name: "Users" })).toBeVisible();
  await expect(
    content(page).getByText(
      "Sign-in is off on this server, so it has no users. Start Antfly with sign-in on to manage users."
    )
  ).toBeVisible();
  await expect(content(page).getByRole("button", { name: "Retry" })).toHaveCount(0);

  await page.goto("/users/new");
  await expect(content(page).getByText(/Sign-in is off on this server/)).toBeVisible();
  await expect(content(page).getByLabel("Username")).toHaveCount(0);

  await page.goto("/users/admin/settings");
  await expect(content(page).getByText(/Sign-in is off on this server/)).toBeVisible();

  expect(api.userRequests).toEqual([]);
  expect(api.errors()).toEqual([]);
});

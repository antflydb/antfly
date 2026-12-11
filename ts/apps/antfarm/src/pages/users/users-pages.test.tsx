import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { type FakeAnswer, renderConsole, stubApi } from "@/test-support/console";
import { AddPermissionPage } from "./AddPermissionPage";
import { CreateUserPage } from "./CreateUserPage";
import { removalConsequence } from "./permissions";
import { UserPage } from "./UserPage";
import { UserPermissionsPage } from "./UserPermissionsPage";
import { UserSettingsPage } from "./UserSettingsPage";
import { UsersPage } from "./UsersPage";

const auth = vi.hoisted(() => ({
  admin: true,
  enabled: true as boolean | null,
  username: "admin" as string | null,
  replacePassword: vi.fn(),
}));
vi.mock("@/hooks/use-auth", () => ({
  useAuth: () => ({
    hasPermission: () => auth.admin,
    authEnabled: auth.enabled,
    user: auth.username ? { username: auth.username, permissions: [] } : null,
    credentials: null,
    replacePassword: auth.replacePassword,
  }),
}));
vi.mock("@/hooks/use-api-config", () => ({ useApiConfig: () => ({ apiUrl: "/db/v1" }) }));

const toast = vi.hoisted(() => ({ success: vi.fn(), error: vi.fn() }));
vi.mock("@antfly/design-system", async (original) => ({
  ...(await original<typeof import("@antfly/design-system")>()),
  toast,
}));

beforeAll(() => {
  // Radix Select measures and scrolls, which jsdom does not do.
  Element.prototype.scrollIntoView ??= () => {};
  Element.prototype.hasPointerCapture ??= () => false;
  Element.prototype.releasePointerCapture ??= () => {};
  globalThis.ResizeObserver ??= class {
    observe() {}
    unobserve() {}
    disconnect() {}
  };
});

beforeEach(() => {
  auth.admin = true;
  auth.enabled = true;
  auth.username = "admin";
  auth.replacePassword.mockClear();
  toast.success.mockClear();
  toast.error.mockClear();
});

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
});

interface Grant {
  resource: string;
  resource_type: string;
  type: string;
}

const ADMINISTRATOR: Grant = { resource: "*", resource_type: "*", type: "admin" };
const READ_TABLES: Grant = { resource: "*", resource_type: "table", type: "read" };

/** A server that keeps users in memory and answers as the API does. */
function fakeServer(initial: Record<string, Grant[]>) {
  const users = new Map(Object.entries(initial).map(([name, grants]) => [name, [...grants]]));
  const overrides: Array<(method: string, path: string) => FakeAnswer | undefined> = [];
  const api = stubApi(({ method, path, body }) => {
    for (const override of overrides) {
      const answer = override(method, path);
      if (answer) return answer;
    }
    const url = new URL(path, "http://antfly.test");
    if (url.pathname === "/auth/v1/users" && method === "GET") {
      return { status: 200, body: [...users.keys()].map((username) => ({ username })) };
    }
    const match = url.pathname.match(/^\/auth\/v1\/users\/([^/]+)(\/permissions|\/password)?$/);
    if (!match?.[1]) return undefined;
    const username = decodeURIComponent(match[1]);
    const grants = users.get(username);
    if (!match[2]) {
      if (method === "POST") {
        if (grants) return { status: 409 };
        users.set(username, []);
        expect(typeof (body as { password?: unknown }).password).toBe("string");
        return { status: 201, body: { username, metadata: {} } };
      }
      if (!grants) return { status: 404 };
      if (method === "DELETE") {
        users.delete(username);
        return { status: 204 };
      }
      return { status: 200, body: { username, metadata: {} } };
    }
    if (!grants) return { status: 404 };
    if (match[2] === "/password") return { status: 200, body: { message: "ok" } };
    if (method === "POST") {
      grants.push(body as Grant);
      return { status: 201, body: { message: "ok" } };
    }
    if (method === "DELETE") {
      const resource = url.searchParams.get("resource");
      const type = url.searchParams.get("resourceType");
      const kept = grants.filter(
        (grant) => !(grant.resource === resource && grant.resource_type === type)
      );
      users.set(username, kept);
      return { status: 204 };
    }
    return { status: 200, body: grants };
  });
  return { ...api, users, overrides };
}

const routes = {
  "/users": <UsersPage />,
  "/users/new": <CreateUserPage />,
  "/users/:username": <UserPage />,
  "/users/:username/permissions": <UserPermissionsPage />,
  "/users/:username/permissions/new": <AddPermissionPage />,
  "/users/:username/settings": <UserSettingsPage />,
};

const OFF =
  "Sign-in is off on this server, so it has no users. Start Antfly with sign-in on to manage users.";
const NOT_ADMIN = "Only an administrator can see this instance's users.";

function address(): string {
  return screen.getByTestId("address").textContent ?? "";
}

function cells(row: HTMLElement): string[] {
  return within(row)
    .getAllByRole("cell")
    .map((cell) => cell.textContent ?? "");
}

describe("Users", () => {
  it("shows a skeleton while it loads, then one row per user that opens the user", async () => {
    fakeServer({ admin: [ADMINISTRATOR], reader: [READ_TABLES], nobody: [] });
    renderConsole(routes, "/users");
    expect(screen.getByRole("heading", { level: 1, name: "Users" })).toBeTruthy();
    expect(screen.queryByRole("table")).toBeNull();
    const table = await screen.findByRole("table", { name: "Users" });
    expect(
      within(table)
        .getAllByRole("columnheader")
        .map((header) => header.textContent)
    ).toEqual(["Username", "Permissions"]);
    expect(within(table).getByRole("link", { name: "reader" }).getAttribute("href")).toBe(
      "/users/reader"
    );
    // The list holds usernames alone, so the permissions of each row are asked for.
    await waitFor(() =>
      expect(
        cells(within(table).getByRole("link", { name: "reader" }).closest("tr") as HTMLElement)
      ).toEqual(["reader", "1 permission"])
    );
    const own = within(table).getByRole("link", { name: "admin" }).closest("tr") as HTMLElement;
    expect(cells(own)).toEqual(["adminYou", "Administrator"]);
    expect(
      cells(within(table).getByRole("link", { name: "nobody" }).closest("tr") as HTMLElement)
    ).toEqual(["nobody", "None"]);
    expect(screen.getByRole("link", { name: "Create user" }).getAttribute("href")).toBe(
      "/users/new"
    );
  });

  it("sorts by username and keeps the order in the address", async () => {
    fakeServer({ admin: [], reader: [] });
    renderConsole(routes, "/users");
    const table = await screen.findByRole("table", { name: "Users" });
    fireEvent.click(within(table).getByRole("button", { name: "Username" }));
    fireEvent.click(within(table).getByRole("button", { name: "Username" }));
    await waitFor(() => expect(address()).toBe("/users?sort=name&dir=desc"));
    expect(
      within(table)
        .getAllByRole("link")
        .map((link) => link.textContent)
    ).toEqual(["reader", "admin"]);
  });

  it("shows one notice in place of the list to a person who is not an administrator", () => {
    auth.admin = false;
    const server = fakeServer({ admin: [] });
    renderConsole(routes, "/users");
    expect(screen.getByText(NOT_ADMIN)).toBeTruthy();
    expect(screen.queryByRole("table")).toBeNull();
    expect(screen.queryByRole("link", { name: "Create user" })).toBeNull();
    expect(server.requests).toHaveLength(0);
  });

  it("shows the same notice when the server refuses the list", async () => {
    const server = fakeServer({ admin: [] });
    server.overrides.push(() => ({ status: 403 }));
    renderConsole(routes, "/users");
    expect(await screen.findByText(NOT_ADMIN)).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Retry" })).toBeNull();
  });

  it("says that sign-in is off, and asks the server nothing, on a server that has no users", () => {
    auth.enabled = false;
    auth.username = null;
    const server = fakeServer({});
    renderConsole(routes, "/users");
    expect(screen.getByRole("heading", { level: 1, name: "Users" })).toBeTruthy();
    expect(screen.getByText(OFF)).toBeTruthy();
    expect(screen.queryByRole("link", { name: "Create user" })).toBeNull();
    expect(screen.queryByRole("button", { name: "Retry" })).toBeNull();
    expect(server.requests).toHaveLength(0);
  });

  it("says the same when the server answers that it keeps no users, and asks once", async () => {
    const server = fakeServer({});
    server.overrides.push(() => ({ status: 503 }));
    renderConsole(routes, "/users");
    expect(await screen.findByText(OFF)).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Retry" })).toBeNull();
    expect(server.requests).toHaveLength(1);
  });

  it("shows an alert with a retry in place of the list when it cannot be loaded", async () => {
    const server = fakeServer({ admin: [] });
    server.overrides.push(() => ({ status: 400 }));
    renderConsole(routes, "/users");
    expect(await screen.findByText("Users could not be loaded. Retry in a moment.")).toBeTruthy();
    server.overrides.length = 0;
    fireEvent.click(screen.getByRole("button", { name: "Retry" }));
    expect(await screen.findByRole("table", { name: "Users" })).toBeTruthy();
  });

  it("offers a filter by username once the list is long, and keeps it in the address", async () => {
    const many = Object.fromEntries(
      Array.from({ length: 25 }, (_, index) => [`user-${String(index).padStart(2, "0")}`, []])
    );
    fakeServer(many);
    renderConsole(routes, "/users");
    const table = await screen.findByRole("table", { name: "Users" });
    expect(within(table).getAllByRole("link")).toHaveLength(20);
    expect(screen.getByText("Page 1 of 2")).toBeTruthy();
    fireEvent.change(screen.getByRole("searchbox", { name: "Username" }), {
      target: { value: "user-24" },
    });
    await waitFor(() => expect(address()).toBe("/users?q=user-24"));
    expect(within(screen.getByRole("table", { name: "Users" })).getAllByRole("link")).toHaveLength(
      1
    );
  });

  it("has no filter on a short list", async () => {
    fakeServer({ admin: [] });
    renderConsole(routes, "/users");
    await screen.findByRole("table", { name: "Users" });
    expect(screen.queryByRole("searchbox")).toBeNull();
  });
});

describe("Create user", () => {
  it("holds the button until a username and a password are given, saying what is needed", async () => {
    fakeServer({ admin: [] });
    renderConsole(routes, "/users/new");
    const create = screen.getByRole("button", { name: "Create user" });
    expect(create).toHaveProperty("disabled", true);
    expect(screen.getByText("Enter a username.")).toBeTruthy();
    fireEvent.change(screen.getByLabelText("Username"), { target: { value: "alice" } });
    expect(screen.getByText("Enter a password.")).toBeTruthy();
    fireEvent.change(screen.getByLabelText("Password"), { target: { value: "s3cret" } });
    expect(create).toHaveProperty("disabled", false);
  });

  it("creates the user and lands on the new user's page", async () => {
    const server = fakeServer({ admin: [] });
    renderConsole(routes, "/users/new");
    fireEvent.change(screen.getByLabelText("Username"), { target: { value: " alice " } });
    fireEvent.change(screen.getByLabelText("Password"), { target: { value: "s3cret" } });
    fireEvent.click(screen.getByRole("button", { name: "Create user" }));
    await waitFor(() => expect(address()).toBe("/users/alice"));
    expect(server.requests).toContainEqual({
      method: "POST",
      path: "/auth/v1/users/alice",
      body: { password: "s3cret" },
    });
    expect(toast.success).toHaveBeenCalledWith("User created");
    expect(await screen.findByRole("heading", { level: 1, name: "alice" })).toBeTruthy();
  });

  it("says what is wrong with a username that cannot be used", async () => {
    fakeServer({ admin: [] });
    renderConsole(routes, "/users/new");
    const field = screen.getByLabelText("Username");
    fireEvent.change(field, { target: { value: "two words" } });
    fireEvent.blur(field);
    expect(field.getAttribute("aria-invalid")).toBe("true");
    expect(screen.getAllByText(/This username cannot be used\./).length).toBeGreaterThan(0);
    expect(screen.getByRole("button", { name: "Create user" })).toHaveProperty("disabled", true);
  });

  it("hides the password until asked to show it", () => {
    fakeServer({ admin: [] });
    renderConsole(routes, "/users/new");
    const field = screen.getByLabelText("Password");
    expect(field.getAttribute("type")).toBe("password");
    fireEvent.click(screen.getByRole("checkbox", { name: "Show password" }));
    expect(field.getAttribute("type")).toBe("text");
  });

  it("says a username is taken and keeps the form as it was filled in", async () => {
    fakeServer({ admin: [], alice: [] });
    renderConsole(routes, "/users/new");
    fireEvent.change(screen.getByLabelText("Username"), { target: { value: "alice" } });
    fireEvent.change(screen.getByLabelText("Password"), { target: { value: "s3cret" } });
    fireEvent.click(screen.getByRole("button", { name: "Create user" }));
    expect(await screen.findByText("A user with this username already exists.")).toBeTruthy();
    expect(screen.getByLabelText("Username")).toHaveProperty("value", "alice");
    expect(screen.getByLabelText("Password")).toHaveProperty("value", "s3cret");
    expect(address()).toBe("/users/new");
  });

  it("returns to the list on Cancel", () => {
    fakeServer({ admin: [] });
    renderConsole(routes, "/users/new");
    expect(screen.getByRole("link", { name: "Cancel" }).getAttribute("href")).toBe("/users");
  });

  it("shows one notice in place of the form to a person who may not create users", () => {
    auth.admin = false;
    fakeServer({ admin: [] });
    renderConsole(routes, "/users/new");
    expect(screen.getByText(NOT_ADMIN)).toBeTruthy();
    expect(screen.queryByLabelText("Username")).toBeNull();
    expect(screen.queryByRole("button", { name: "Create user" })).toBeNull();
  });

  it("says that sign-in is off in place of the form on a server that has no users", () => {
    auth.enabled = false;
    fakeServer({});
    renderConsole(routes, "/users/new");
    expect(screen.getByText(OFF)).toBeTruthy();
    expect(screen.queryByLabelText("Username")).toBeNull();
  });
});

describe("User", () => {
  it("shows the username once, with its copy control, Settings and the permissions", async () => {
    fakeServer({ admin: [ADMINISTRATOR], reader: [READ_TABLES] });
    renderConsole(routes, "/users/reader");
    expect(await screen.findByRole("heading", { level: 1, name: "reader" })).toBeTruthy();
    expect(screen.getByRole("button", { name: "Copy username" })).toBeTruthy();
    expect(screen.getByRole("link", { name: "Settings" }).getAttribute("href")).toBe(
      "/users/reader/settings"
    );
    const table = screen.getByRole("table", { name: "Permissions" });
    expect(
      within(table)
        .getAllByRole("columnheader")
        .map((header) => header.textContent)
    ).toEqual(["Resource", "Resource type", "Permission", "Actions"]);
    // A permission for every table says so in words, not as a wildcard.
    expect(cells(within(table).getAllByRole("row")[1] as HTMLElement).slice(0, 3)).toEqual([
      "All tables",
      "Table",
      "Read",
    ]);
    expect(screen.getByRole("link", { name: "Add permission" }).getAttribute("href")).toBe(
      "/users/reader/permissions/new"
    );
    // This is not the signed-in person's page.
    expect(screen.queryByText("You")).toBeNull();
  });

  it("marks the signed-in person's own page", async () => {
    fakeServer({ admin: [ADMINISTRATOR] });
    renderConsole(routes, "/users/admin");
    await screen.findByRole("heading", { level: 1, name: "admin" });
    expect(screen.getByText("You")).toBeTruthy();
  });

  it("says a user has no permissions yet, and still offers to add one", async () => {
    fakeServer({ admin: [], nobody: [] });
    renderConsole(routes, "/users/nobody");
    expect(await screen.findByText(/This user has no permissions yet\./)).toBeTruthy();
    expect(screen.queryByRole("table")).toBeNull();
    expect(screen.getByRole("link", { name: "Add permission" })).toBeTruthy();
  });

  it("confirms before removing a permission, states what is lost, and removes it", async () => {
    const server = fakeServer({ admin: [], reader: [READ_TABLES] });
    renderConsole(routes, "/users/reader");
    fireEvent.click(
      await screen.findByRole("button", { name: "Remove permission: Read on all tables" })
    );
    const dialog = await screen.findByRole("alertdialog");
    expect(within(dialog).getByText("Remove Read on all tables from reader?")).toBeTruthy();
    expect(dialog.textContent).toContain("reader loses Read on all tables.");
    expect(server.requests.some((request) => request.method === "DELETE")).toBe(false);
    fireEvent.click(within(dialog).getByRole("button", { name: "Remove permission" }));
    await waitFor(() => expect(toast.success).toHaveBeenCalledWith("Permission removed"));
    expect(server.requests).toContainEqual({
      method: "DELETE",
      path: "/auth/v1/users/reader/permissions?resource=*&resourceType=table",
      body: undefined,
    });
    expect(await screen.findByText(/This user has no permissions yet\./)).toBeTruthy();
    expect(address()).toBe("/users/reader");
  });

  it("removes nothing when the confirmation is cancelled", async () => {
    const server = fakeServer({ admin: [], reader: [READ_TABLES] });
    renderConsole(routes, "/users/reader");
    fireEvent.click(
      await screen.findByRole("button", { name: "Remove permission: Read on all tables" })
    );
    const dialog = await screen.findByRole("alertdialog");
    fireEvent.click(within(dialog).getByRole("button", { name: "Cancel" }));
    await waitFor(() => expect(screen.queryByRole("alertdialog")).toBeNull());
    expect(server.requests.some((request) => request.method === "DELETE")).toBe(false);
    expect(screen.getByRole("table", { name: "Permissions" })).toBeTruthy();
  });

  it("says why a removal failed and keeps the permission", async () => {
    const server = fakeServer({ admin: [], reader: [READ_TABLES] });
    server.overrides.push((method) => (method === "DELETE" ? { status: 500 } : undefined));
    renderConsole(routes, "/users/reader");
    fireEvent.click(
      await screen.findByRole("button", { name: "Remove permission: Read on all tables" })
    );
    const dialog = await screen.findByRole("alertdialog");
    fireEvent.click(within(dialog).getByRole("button", { name: "Remove permission" }));
    await waitFor(() =>
      expect(toast.error).toHaveBeenCalledWith(
        "The permission could not be removed. Try again in a moment."
      )
    );
    // The dialog stays open over the page, which still holds the permission.
    expect(screen.getByRole("alertdialog")).toBeTruthy();
    expect(screen.getByRole("table", { name: "Permissions", hidden: true })).toBeTruthy();
  });

  it("shows ten permissions and links to all of them when there are more", async () => {
    const grants = Array.from({ length: 12 }, (_, index) => ({
      resource: `table-${index}`,
      resource_type: "table",
      type: "read",
    }));
    fakeServer({ admin: [], busy: grants });
    renderConsole(routes, "/users/busy");
    const table = await screen.findByRole("table", { name: "Permissions" });
    expect(within(table).getAllByRole("row")).toHaveLength(11);
    fireEvent.click(screen.getByRole("link", { name: "All permissions" }));
    await waitFor(() => expect(address()).toBe("/users/busy/permissions"));
    expect(await screen.findByRole("heading", { level: 1, name: "Permissions" })).toBeTruthy();
    expect(
      within(screen.getByRole("table", { name: "Permissions" })).getAllByRole("row")
    ).toHaveLength(13);
    expect(screen.getByRole("link", { name: "Add permission" }).getAttribute("href")).toBe(
      "/users/busy/permissions/new"
    );
  });

  it("says so, with the way back, when there is no such user", async () => {
    fakeServer({ admin: [] });
    renderConsole(routes, "/users/ghost");
    expect(await screen.findByRole("heading", { name: "User not found" })).toBeTruthy();
    expect(screen.getByRole("link", { name: "Back to users" }).getAttribute("href")).toBe("/users");
  });

  it("shows an alert with a retry when it cannot be loaded", async () => {
    const server = fakeServer({ admin: [], reader: [] });
    server.overrides.push(() => ({ status: 400 }));
    renderConsole(routes, "/users/reader");
    expect(await screen.findByText("Unable to load this user")).toBeTruthy();
    server.overrides.length = 0;
    fireEvent.click(screen.getByRole("button", { name: "Retry" }));
    expect(await screen.findByRole("heading", { level: 1, name: "reader" })).toBeTruthy();
  });

  it("shows one notice in place of its content to a person who is not an administrator", () => {
    auth.admin = false;
    const server = fakeServer({ admin: [], reader: [] });
    renderConsole(routes, "/users/reader");
    expect(screen.getByRole("heading", { level: 1, name: "User" })).toBeTruthy();
    expect(screen.getByText(NOT_ADMIN)).toBeTruthy();
    expect(screen.queryByText("reader")).toBeNull();
    expect(server.requests).toHaveLength(0);
  });

  it("says that sign-in is off on a server that has no users", () => {
    auth.enabled = false;
    const server = fakeServer({});
    renderConsole(routes, "/users/reader");
    expect(screen.getByText(OFF)).toBeTruthy();
    expect(server.requests).toHaveLength(0);
  });
});

describe("what removing a permission takes away", () => {
  const read = { resource: "orders", resource_type: "table", type: "read" } as const;
  const write = { resource: "orders", resource_type: "table", type: "write" } as const;
  const other = { resource: "invoices", resource_type: "table", type: "read" } as const;
  const administrator = { resource: "*", resource_type: "*", type: "admin" } as const;

  it("names the one permission that goes", () => {
    expect(removalConsequence("alice", read, [read, other], false)).toBe(
      "alice loses Read on orders."
    );
  });

  it("names every permission on the resource, since the API removes them together", () => {
    expect(removalConsequence("alice", read, [read, write, other], false)).toBe(
      "alice loses Read and Write on orders. Permissions on one resource are removed together."
    );
  });

  it("warns the signed-in person before they stop being an administrator", () => {
    expect(removalConsequence("admin", administrator, [administrator], true)).toBe(
      "You lose Admin on everything. You will no longer be able to manage this instance."
    );
  });
});

describe("Add permission", () => {
  it("adds the permission and returns to the user's page", async () => {
    const server = fakeServer({ admin: [], reader: [] });
    renderConsole(routes, "/users/reader/permissions/new");
    const add = await screen.findByRole("button", { name: "Add permission" });
    expect(add).toHaveProperty("disabled", true);
    expect(screen.getByText("Enter a resource.")).toBeTruthy();
    fireEvent.change(screen.getByLabelText("Resource"), { target: { value: " orders " } });
    expect(add).toHaveProperty("disabled", false);
    fireEvent.click(add);
    await waitFor(() => expect(address()).toBe("/users/reader"));
    expect(server.requests).toContainEqual({
      method: "POST",
      path: "/auth/v1/users/reader/permissions",
      body: { resource: "orders", resource_type: "table", type: "read" },
    });
    expect(toast.success).toHaveBeenCalledWith("Permission added");
    const table = await screen.findByRole("table", { name: "Permissions" });
    expect(cells(within(table).getAllByRole("row")[1] as HTMLElement).slice(0, 3)).toEqual([
      "orders",
      "Table",
      "Read",
    ]);
  });

  it("offers the resource types and the permissions the plan lists", async () => {
    fakeServer({ admin: [], reader: [] });
    renderConsole(routes, "/users/reader/permissions/new");
    fireEvent.click(await screen.findByRole("combobox", { name: "Resource type" }));
    expect(screen.getAllByRole("option").map((option) => option.textContent)).toEqual([
      "Table",
      "Graph",
      "User",
      "All",
    ]);
    fireEvent.click(screen.getByRole("option", { name: "Graph" }));
    fireEvent.click(screen.getByRole("combobox", { name: "Permission" }));
    expect(screen.getAllByRole("option").map((option) => option.textContent)).toEqual([
      "Read",
      "Write",
      "Curator",
      "Admin",
      "Replicate",
    ]);
    fireEvent.click(screen.getByRole("option", { name: "Curator" }));
    fireEvent.change(screen.getByLabelText("Resource"), { target: { value: "social" } });
    const server = fakeServer({ admin: [], reader: [] });
    fireEvent.click(screen.getByRole("button", { name: "Add permission" }));
    await waitFor(() =>
      expect(server.requests).toContainEqual({
        method: "POST",
        path: "/auth/v1/users/reader/permissions",
        body: { resource: "social", resource_type: "graph", type: "curator" },
      })
    );
  });

  it("shows why adding failed and keeps the form as it was filled in", async () => {
    const server = fakeServer({ admin: [], reader: [] });
    server.overrides.push((method) => (method === "POST" ? { status: 400 } : undefined));
    renderConsole(routes, "/users/reader/permissions/new");
    fireEvent.change(await screen.findByLabelText("Resource"), { target: { value: "orders" } });
    fireEvent.click(screen.getByRole("button", { name: "Add permission" }));
    expect(await screen.findByText("The server did not accept this permission.")).toBeTruthy();
    expect(screen.getByLabelText("Resource")).toHaveProperty("value", "orders");
    expect(address()).toBe("/users/reader/permissions/new");
  });

  it("returns to the user on Cancel", async () => {
    fakeServer({ admin: [], reader: [] });
    renderConsole(routes, "/users/reader/permissions/new");
    expect((await screen.findByRole("link", { name: "Cancel" })).getAttribute("href")).toBe(
      "/users/reader"
    );
  });

  it("says so when there is no such user to add a permission to", async () => {
    fakeServer({ admin: [] });
    renderConsole(routes, "/users/ghost/permissions/new");
    expect(await screen.findByRole("heading", { name: "User not found" })).toBeTruthy();
  });

  it("shows one notice in place of the form to a person who is not an administrator", () => {
    auth.admin = false;
    fakeServer({ admin: [], reader: [] });
    renderConsole(routes, "/users/reader/permissions/new");
    expect(screen.getByText(NOT_ADMIN)).toBeTruthy();
    expect(screen.queryByLabelText("Resource")).toBeNull();
  });
});

describe("User settings", () => {
  it("enables Save only when a new password is typed, and saves it", async () => {
    const server = fakeServer({ admin: [], reader: [] });
    renderConsole(routes, "/users/reader/settings");
    const save = await screen.findByRole("button", { name: "Save password" });
    expect(save).toHaveProperty("disabled", true);
    expect(screen.getByRole("link", { name: "Back to reader" }).getAttribute("href")).toBe(
      "/users/reader"
    );
    fireEvent.change(screen.getByLabelText("New password"), { target: { value: "next-pass" } });
    expect(save).toHaveProperty("disabled", false);
    fireEvent.click(save);
    await waitFor(() => expect(toast.success).toHaveBeenCalledWith("Password saved"));
    expect(server.requests).toContainEqual({
      method: "PUT",
      path: "/auth/v1/users/reader/password",
      body: { new_password: "next-pass" },
    });
    await waitFor(() => expect(screen.getByLabelText("New password")).toHaveProperty("value", ""));
    // Another person's password is not the signed-in person's.
    expect(auth.replacePassword).not.toHaveBeenCalled();
  });

  it("goes on with the new password when the signed-in person changes their own", async () => {
    fakeServer({ admin: [] });
    renderConsole(routes, "/users/admin/settings");
    fireEvent.change(await screen.findByLabelText("New password"), {
      target: { value: "next-pass" },
    });
    fireEvent.click(screen.getByRole("button", { name: "Save password" }));
    await waitFor(() => expect(auth.replacePassword).toHaveBeenCalledWith("next-pass"));
  });

  it("shows why saving failed and keeps what was typed", async () => {
    const server = fakeServer({ admin: [], reader: [] });
    server.overrides.push((method) => (method === "PUT" ? { status: 500 } : undefined));
    renderConsole(routes, "/users/reader/settings");
    fireEvent.change(await screen.findByLabelText("New password"), {
      target: { value: "next-pass" },
    });
    fireEvent.click(screen.getByRole("button", { name: "Save password" }));
    expect(
      await screen.findByText("The password could not be saved. Try again in a moment.")
    ).toBeTruthy();
    expect(screen.getByLabelText("New password")).toHaveProperty("value", "next-pass");
    expect(auth.replacePassword).not.toHaveBeenCalled();
  });

  it("confirms before deleting, states the consequence, and returns to the list", async () => {
    const server = fakeServer({ admin: [], reader: [] });
    renderConsole(routes, "/users/reader/settings");
    fireEvent.click(await screen.findByRole("button", { name: "Delete user" }));
    const dialog = await screen.findByRole("alertdialog");
    expect(within(dialog).getByText("Delete user reader?")).toBeTruthy();
    expect(dialog.textContent).toContain("The user can no longer sign in");
    // A user holds no data, so the name is not typed.
    expect(within(dialog).queryByRole("textbox")).toBeNull();
    expect(server.requests.some((request) => request.method === "DELETE")).toBe(false);
    fireEvent.click(within(dialog).getByRole("button", { name: "Delete user" }));
    await waitFor(() => expect(address()).toBe("/users"));
    expect(server.requests).toContainEqual({
      method: "DELETE",
      path: "/auth/v1/users/reader",
      body: undefined,
    });
    expect(toast.success).toHaveBeenCalledWith("User deleted");
    const table = await screen.findByRole("table", { name: "Users" });
    await waitFor(() =>
      expect(
        within(table)
          .getAllByRole("link")
          .map((link) => link.textContent)
      ).toEqual(["admin"])
    );
    // The deleted user is not asked for again.
    const afterDelete = server.requests.slice(
      server.requests.findIndex((request) => request.method === "DELETE") + 1
    );
    expect(afterDelete.some((request) => request.path.includes("/users/reader"))).toBe(false);
  });

  it("deletes nothing when the confirmation is cancelled", async () => {
    const server = fakeServer({ admin: [], reader: [] });
    renderConsole(routes, "/users/reader/settings");
    fireEvent.click(await screen.findByRole("button", { name: "Delete user" }));
    const dialog = await screen.findByRole("alertdialog");
    fireEvent.click(within(dialog).getByRole("button", { name: "Cancel" }));
    await waitFor(() => expect(screen.queryByRole("alertdialog")).toBeNull());
    expect(server.requests.some((request) => request.method === "DELETE")).toBe(false);
  });

  it("says why a delete failed and stays on the page", async () => {
    const server = fakeServer({ admin: [], reader: [] });
    server.overrides.push((method) => (method === "DELETE" ? { status: 500 } : undefined));
    renderConsole(routes, "/users/reader/settings");
    fireEvent.click(await screen.findByRole("button", { name: "Delete user" }));
    const dialog = await screen.findByRole("alertdialog");
    fireEvent.click(within(dialog).getByRole("button", { name: "Delete user" }));
    await waitFor(() =>
      expect(toast.error).toHaveBeenCalledWith(
        "The user could not be deleted. Try again in a moment."
      )
    );
    expect(address()).toBe("/users/reader/settings");
  });

  it("has no Delete user on the signed-in person's own page", async () => {
    fakeServer({ admin: [] });
    renderConsole(routes, "/users/admin/settings");
    await screen.findByRole("button", { name: "Save password" });
    expect(screen.queryByRole("button", { name: "Delete user" })).toBeNull();
    expect(screen.queryByText("Danger zone")).toBeNull();
  });

  it("shows one notice in place of its sections to a person who is not an administrator", () => {
    auth.admin = false;
    fakeServer({ admin: [], reader: [] });
    renderConsole(routes, "/users/reader/settings");
    expect(screen.getByText(NOT_ADMIN)).toBeTruthy();
    expect(screen.queryByLabelText("New password")).toBeNull();
  });
});

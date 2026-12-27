import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { expectHeld, type FakeAnswer, renderConsole, stubApi } from "@/test-support/console";
import { AddSecretPage } from "./AddSecretPage";
import { SecretPage } from "./SecretPage";
import { SecretSettingsPage } from "./SecretSettingsPage";
import { SecretsPage } from "./SecretsPage";

const auth = vi.hoisted(() => ({ admin: true }));
vi.mock("@/hooks/use-auth", () => ({
  useAuth: () => ({ hasPermission: () => auth.admin, credentials: null }),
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
  toast.success.mockClear();
  toast.error.mockClear();
});

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
});

const stored = {
  key: "cohere.api_key",
  status: "configured_file",
  source: "native",
  managed: true,
  env_var: "COHERE_API_KEY",
  updated_at: "2024-01-09T16:00:00Z",
};
const fromEnvironment = {
  key: "openai.api_key",
  status: "configured_env",
  source: "environment",
  managed: false,
  env_var: "OPENAI_API_KEY",
};
const fromOutside = {
  key: "external.token",
  status: "configured_file",
  source: "platform",
  managed: false,
};

/** A server that keeps secrets in memory and answers as the API does. */
function fakeServer(initial: Array<Record<string, unknown>>, options: { writable?: boolean } = {}) {
  const secrets = [...initial];
  const overrides: Array<(method: string, path: string) => FakeAnswer | undefined> = [];
  const api = stubApi(({ method, path, body }) => {
    for (const override of overrides) {
      const answer = override(method, path);
      if (answer) return answer;
    }
    if (method === "GET" && path === "/db/v1/secrets") {
      return { status: 200, body: { writable: options.writable ?? true, secrets } };
    }
    const key = decodeURIComponent(path.replace("/db/v1/secrets/", ""));
    if (method === "PUT") {
      const entry = { key, status: "configured_file", source: "native", managed: true };
      const at = secrets.findIndex((secret) => secret.key === key);
      if (at >= 0) secrets[at] = entry;
      else secrets.push(entry);
      expect(typeof (body as { value?: unknown }).value).toBe("string");
      return { status: 200, body: entry };
    }
    if (method === "DELETE") {
      const at = secrets.findIndex((secret) => secret.key === key);
      if (at >= 0) secrets.splice(at, 1);
      return { status: 204 };
    }
  });
  return { ...api, secrets, overrides };
}

const routes = {
  "/secrets": <SecretsPage />,
  "/secrets/new": <AddSecretPage />,
  "/secrets/:secretKey": <SecretPage />,
  "/secrets/:secretKey/settings": <SecretSettingsPage />,
};

function address(): string {
  return screen.getByTestId("address").textContent ?? "";
}

function rowKeys(): string[] {
  return within(screen.getByRole("table", { name: "Secrets" }))
    .getAllByRole("row")
    .slice(1)
    .map((row) => within(row).getAllByRole("cell")[0]?.textContent ?? "");
}

describe("Secrets", () => {
  it("shows a skeleton while it loads, then one row per secret that opens the secret", async () => {
    fakeServer([stored, fromEnvironment, fromOutside]);
    renderConsole(routes, "/secrets");
    expect(screen.getByRole("heading", { level: 1, name: "Secrets" })).toBeTruthy();
    expect(screen.queryByRole("table")).toBeNull();
    const table = await screen.findByRole("table", { name: "Secrets" });
    expect(
      within(table)
        .getAllByRole("columnheader")
        .map((header) => header.textContent)
    ).toEqual(["Key", "Configured in", "Source", "Environment variable", "Updated"]);
    const row = within(table).getByRole("link", { name: "cohere.api_key" }).closest("tr");
    expect(
      within(row as HTMLElement)
        .getAllByRole("cell")
        .map((cell) => cell.textContent)
    ).toEqual(["cohere.api_key", "File", "This server", "COHERE_API_KEY", "Jan 9, 2024"]);
    expect(within(table).getByRole("link", { name: "openai.api_key" }).getAttribute("href")).toBe(
      "/secrets/openai.api_key"
    );
    // A value that comes from an outside source names that source.
    expect(within(table).getByText("platform")).toBeTruthy();
    expect(screen.getByRole("link", { name: "Add secret" }).getAttribute("href")).toBe(
      "/secrets/new"
    );
  });

  it("offers a link to add each known provider's key that is not set", async () => {
    fakeServer([stored, fromEnvironment, fromOutside]);
    renderConsole(routes, "/secrets");
    await screen.findByRole("table", { name: "Secrets" });
    fireEvent.pointerDown(screen.getByRole("button", { name: "More actions" }), {
      button: 0,
      ctrlKey: false,
    });
    const items = await screen.findAllByRole("menuitem");
    expect(items.map((item) => item.textContent)).toEqual([
      "Add Anthropic key",
      "Add Gemini key",
      "Add OpenRouter key",
      "Add TrustedRouter key",
    ]);
    const anthropic = items[0]?.closest("a") ?? items[0]?.querySelector("a");
    expect(anthropic?.getAttribute("href")).toBe("/secrets/new?provider=anthropic.api_key");
  });

  it("sorts by a column and keeps the order in the address", async () => {
    fakeServer([stored, fromEnvironment, fromOutside]);
    renderConsole(routes, "/secrets");
    await screen.findByRole("table", { name: "Secrets" });
    expect(rowKeys()).toEqual(["cohere.api_key", "openai.api_key", "external.token"]);
    fireEvent.click(screen.getByRole("button", { name: /Key/ }));
    await waitFor(() => expect(address()).toBe("/secrets?sort=name&dir=asc"));
    expect(rowKeys()).toEqual(["cohere.api_key", "external.token", "openai.api_key"]);
    fireEvent.click(screen.getByRole("button", { name: /Key/ }));
    await waitFor(() => expect(address()).toBe("/secrets?sort=name&dir=desc"));
    expect(rowKeys()).toEqual(["openai.api_key", "external.token", "cohere.api_key"]);
  });

  it("says what a secret is for when there are none, with the button in the body", async () => {
    fakeServer([]);
    renderConsole(routes, "/secrets");
    expect(await screen.findByText(/^No secrets yet\. A secret holds an API key/)).toBeTruthy();
    expect(screen.queryByRole("table")).toBeNull();
    expect(screen.getAllByRole("link", { name: "Add secret" })).toHaveLength(1);
  });

  it("shows an alert with a retry in place of the list when it cannot be loaded", async () => {
    const server = fakeServer([stored]);
    server.overrides.push((method) => (method === "GET" ? { status: 500 } : undefined));
    renderConsole(routes, "/secrets");
    const alert = await screen.findByRole("alert");
    expect(alert.textContent).toContain("Unable to load secrets");
    expect(alert.textContent).toContain("Secrets could not be loaded. Retry in a moment.");
    expect(screen.queryByRole("table")).toBeNull();
    server.overrides.length = 0;
    fireEvent.click(screen.getByRole("button", { name: "Retry" }));
    expect(await screen.findByRole("table", { name: "Secrets" })).toBeTruthy();
  });

  it("shows one notice in place of the list to a person who is not an administrator", () => {
    auth.admin = false;
    const server = fakeServer([stored]);
    renderConsole(routes, "/secrets");
    expect(screen.getByText("Only an administrator can see this instance's secrets.")).toBeTruthy();
    expect(screen.queryByRole("table")).toBeNull();
    expect(screen.queryByRole("link", { name: "Add secret" })).toBeNull();
    expect(server.requests).toHaveLength(0);
  });

  it("shows the same notice when the server refuses the list", async () => {
    const server = fakeServer([stored]);
    server.overrides.push(() => ({ status: 403 }));
    renderConsole(routes, "/secrets");
    expect(
      await screen.findByText("Only an administrator can see this instance's secrets.")
    ).toBeTruthy();
    expect(server.requests).toHaveLength(1);
  });

  it("disables Add secret, with the reason, on a server that has no store to write to", async () => {
    fakeServer([fromOutside], { writable: false });
    renderConsole(routes, "/secrets");
    await screen.findByRole("table", { name: "Secrets" });
    const button = screen.getByRole("button", { name: "Add secret" });
    expect(button).toHaveProperty("disabled", true);
    expect(screen.getByText(/^This server has no writable secret store\./)).toBeTruthy();
    expect(screen.queryByRole("link", { name: "Add secret" })).toBeNull();
  });

  it("offers a filter by key once the list is long, and keeps it in the address", async () => {
    const many = Array.from({ length: 25 }, (_, index) => ({
      ...fromOutside,
      key: `team-${String(index).padStart(2, "0")}.token`,
    }));
    fakeServer([...many, stored]);
    renderConsole(routes, "/secrets");
    await screen.findByRole("table", { name: "Secrets" });
    expect(rowKeys()).toHaveLength(20);
    expect(screen.getByRole("navigation", { name: "Pages" }).textContent).toContain("Page 1 of 2");
    fireEvent.change(screen.getByLabelText("Key"), { target: { value: "cohere" } });
    await waitFor(() => expect(address()).toBe("/secrets?q=cohere"));
    expect(rowKeys()).toEqual(["cohere.api_key"]);
    fireEvent.change(screen.getByLabelText("Key"), { target: { value: "nothing-like-this" } });
    expect(await screen.findByText("Nothing matches these filters.")).toBeTruthy();
  });

  it("has no filter on a short list", async () => {
    fakeServer([stored, fromEnvironment]);
    renderConsole(routes, "/secrets");
    await screen.findByRole("table", { name: "Secrets" });
    expect(screen.queryByLabelText("Key")).toBeNull();
  });
});

async function chooseProvider(name: string) {
  fireEvent.click(await screen.findByRole("combobox", { name: "Provider" }));
  fireEvent.click(await screen.findByRole("option", { name }));
}

describe("Add secret", () => {
  it("holds the button until a provider and a value are given, saying what is needed", async () => {
    fakeServer([fromEnvironment]);
    renderConsole(routes, "/secrets/new");
    const button = await screen.findByRole("button", { name: "Add secret" });
    expectHeld(button);
    expect(screen.getByText("Choose a provider, or a custom key.")).toBeTruthy();
    // The second step is visible and cannot be used until the first is done.
    expect(screen.getByLabelText("Value").matches(":disabled")).toBe(true);
    await chooseProvider("Anthropic");
    expect(screen.getByText("anthropic.api_key")).toBeTruthy();
    expect(screen.getByLabelText("Value").matches(":disabled")).toBe(false);
    expect(screen.getByText("Enter the value.")).toBeTruthy();
    fireEvent.change(screen.getByLabelText("Value"), { target: { value: "sk-test" } });
    expect(screen.getByRole("button", { name: "Add secret" })).toHaveProperty("disabled", false);
  });

  it("opens with the provider an address chose, and ignores one it does not know", async () => {
    fakeServer([]);
    renderConsole(routes, "/secrets/new?provider=gemini.api_key");
    expect(await screen.findByText("gemini.api_key")).toBeTruthy();
    expect(screen.getByLabelText("Value").matches(":disabled")).toBe(false);
    cleanup();
    fakeServer([]);
    renderConsole(routes, "/secrets/new?provider=evil");
    expect(await screen.findByText("Choose a provider, or a custom key.")).toBeTruthy();
  });

  it("stores the value and lands on the new secret's page", async () => {
    const server = fakeServer([fromEnvironment]);
    renderConsole(routes, "/secrets/new");
    await chooseProvider("OpenAI");
    fireEvent.change(screen.getByLabelText("Value"), { target: { value: "sk-test" } });
    fireEvent.click(screen.getByRole("button", { name: "Add secret" }));
    await waitFor(() => expect(address()).toBe("/secrets/openai.api_key"));
    expect(server.requests).toContainEqual({
      method: "PUT",
      path: "/db/v1/secrets/openai.api_key",
      body: { value: "sk-test" },
    });
    expect(toast.success).toHaveBeenCalledWith("Secret added");
    expect(await screen.findByRole("heading", { level: 1, name: "openai.api_key" })).toBeTruthy();
    expect(screen.getByRole("link", { name: "Settings" })).toBeTruthy();
  });

  it("takes a custom key, and says what is wrong with one that cannot be used", async () => {
    const server = fakeServer([]);
    renderConsole(routes, "/secrets/new");
    await chooseProvider("A custom key");
    const key = screen.getByLabelText("Key");
    expect(screen.getByText("Use letters, numbers, dots, dashes or underscores.")).toBeTruthy();
    fireEvent.change(key, { target: { value: "has space" } });
    expectHeld(screen.getByRole("button", { name: "Add secret" }));
    expect(screen.getByLabelText("Value").matches(":disabled")).toBe(true);
    fireEvent.change(key, { target: { value: "internal.token" } });
    fireEvent.change(screen.getByLabelText("Value"), { target: { value: "abc" } });
    fireEvent.click(screen.getByRole("button", { name: "Add secret" }));
    await waitFor(() => expect(address()).toBe("/secrets/internal.token"));
    expect(
      server.requests.some((request) => request.path === "/db/v1/secrets/internal.token")
    ).toBe(true);
  });

  it("does not replace a value this server already stores", async () => {
    const server = fakeServer([stored]);
    renderConsole(routes, "/secrets/new");
    await chooseProvider("Cohere");
    expect(screen.getAllByText(/already stores a value for this key/).length).toBeGreaterThan(0);
    expectHeld(screen.getByRole("button", { name: "Add secret" }));
    expect(server.requests.every((request) => request.method === "GET")).toBe(true);
  });

  it("hides the value until asked to show it", async () => {
    fakeServer([]);
    renderConsole(routes, "/secrets/new");
    await chooseProvider("Gemini");
    const value = screen.getByLabelText("Value");
    expect(value.getAttribute("type")).toBe("password");
    fireEvent.click(screen.getByRole("checkbox", { name: "Show value" }));
    expect(value.getAttribute("type")).toBe("text");
  });

  it("shows why adding failed and keeps the form as it was filled in", async () => {
    const server = fakeServer([]);
    server.overrides.push((method) => (method === "PUT" ? { status: 500 } : undefined));
    renderConsole(routes, "/secrets/new");
    await chooseProvider("Gemini");
    fireEvent.change(screen.getByLabelText("Value"), { target: { value: "abc" } });
    fireEvent.click(screen.getByRole("button", { name: "Add secret" }));
    expect(
      await screen.findByText("The secret could not be added. Try again in a moment.")
    ).toBeTruthy();
    expect(address()).toBe("/secrets/new");
    expect(screen.getByLabelText("Value")).toHaveProperty("value", "abc");
  });

  it("returns to the list on Cancel", async () => {
    fakeServer([]);
    renderConsole(routes, "/secrets/new");
    const cancel = await screen.findByRole("link", { name: "Cancel" });
    expect(cancel.getAttribute("href")).toBe("/secrets");
  });

  it("cannot add on a server that has no store to write to, and says why", async () => {
    fakeServer([fromOutside], { writable: false });
    renderConsole(routes, "/secrets/new");
    const button = await screen.findByRole("button", { name: "Add secret" });
    expect(button).toHaveProperty("disabled", true);
    expect(screen.getByText(/^This server has no writable secret store\./)).toBeTruthy();
  });

  it("shows one notice in place of the form to a person who is not an administrator", () => {
    auth.admin = false;
    const server = fakeServer([]);
    renderConsole(routes, "/secrets/new");
    expect(screen.getByText("Only an administrator can see this instance's secrets.")).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Add secret" })).toBeNull();
    expect(screen.queryByRole("combobox")).toBeNull();
    expect(server.requests).toHaveLength(0);
  });
});

describe("Secret", () => {
  it("shows where the value comes from, and Settings for a secret this server stores", async () => {
    fakeServer([stored, fromEnvironment]);
    renderConsole(routes, "/secrets/cohere.api_key");
    expect(await screen.findByRole("heading", { level: 1, name: "cohere.api_key" })).toBeTruthy();
    const facts = screen.getByRole("region", { name: "Details" });
    const terms = within(facts)
      .getAllByRole("term")
      .map((term) => term.textContent);
    expect(terms).toEqual(["Configured in", "Source", "Environment variable", "Updated"]);
    expect(within(facts).getByText("File")).toBeTruthy();
    expect(within(facts).getByText("This server")).toBeTruthy();
    expect(within(facts).getByText("Jan 9, 2024")).toBeTruthy();
    expect(screen.getByRole("button", { name: /Copy key/i })).toBeTruthy();
    expect(screen.getByRole("link", { name: "Settings" }).getAttribute("href")).toBe(
      "/secrets/cohere.api_key/settings"
    );
  });

  it("has no Settings for a secret that comes from outside this server", async () => {
    fakeServer([stored, fromEnvironment]);
    renderConsole(routes, "/secrets/openai.api_key");
    expect(await screen.findByRole("heading", { level: 1, name: "openai.api_key" })).toBeTruthy();
    expect(screen.queryByRole("link", { name: "Settings" })).toBeNull();
    // A fact with no value is left out.
    expect(screen.queryByText("Updated")).toBeNull();
  });

  it("says so, with the way back, when there is no such secret", async () => {
    fakeServer([stored]);
    renderConsole(routes, "/secrets/nothing.here");
    expect(await screen.findByRole("heading", { name: "Secret not found" })).toBeTruthy();
    expect(screen.getByRole("link", { name: "Back to secrets" }).getAttribute("href")).toBe(
      "/secrets"
    );
  });

  it("shows an alert with a retry when it cannot be loaded", async () => {
    const server = fakeServer([stored]);
    server.overrides.push((method) => (method === "GET" ? { status: 500 } : undefined));
    renderConsole(routes, "/secrets/cohere.api_key");
    expect((await screen.findByRole("alert")).textContent).toContain("Unable to load this secret");
    server.overrides.length = 0;
    fireEvent.click(screen.getByRole("button", { name: "Retry" }));
    expect(await screen.findByRole("heading", { level: 1, name: "cohere.api_key" })).toBeTruthy();
  });

  it("shows one notice in place of its content to a person who is not an administrator", () => {
    auth.admin = false;
    const server = fakeServer([stored]);
    renderConsole(routes, "/secrets/cohere.api_key");
    expect(screen.getByRole("heading", { level: 1, name: "Secret" })).toBeTruthy();
    expect(screen.getByText("Only an administrator can see this instance's secrets.")).toBeTruthy();
    expect(screen.queryByText("cohere.api_key")).toBeNull();
    expect(server.requests).toHaveLength(0);
  });
});

describe("Secret settings", () => {
  it("enables Save only when a new value is typed, and stores it", async () => {
    const server = fakeServer([stored]);
    renderConsole(routes, "/secrets/cohere.api_key/settings");
    const save = await screen.findByRole("button", { name: "Save value" });
    expect(save).toHaveProperty("disabled", true);
    expect(screen.getByRole("link", { name: "Back to cohere.api_key" }).getAttribute("href")).toBe(
      "/secrets/cohere.api_key"
    );
    fireEvent.change(screen.getByLabelText("New value"), { target: { value: "rotated" } });
    expect(save).toHaveProperty("disabled", false);
    fireEvent.click(save);
    await waitFor(() => expect(toast.success).toHaveBeenCalledWith("Secret value saved"));
    expect(server.requests).toContainEqual({
      method: "PUT",
      path: "/db/v1/secrets/cohere.api_key",
      body: { value: "rotated" },
    });
    await waitFor(() => expect(screen.getByLabelText("New value")).toHaveProperty("value", ""));
    expect(address()).toBe("/secrets/cohere.api_key/settings");
  });

  it("shows why saving failed and keeps what was typed", async () => {
    const server = fakeServer([stored]);
    server.overrides.push((method) => (method === "PUT" ? { status: 500 } : undefined));
    renderConsole(routes, "/secrets/cohere.api_key/settings");
    fireEvent.change(await screen.findByLabelText("New value"), { target: { value: "rotated" } });
    fireEvent.click(screen.getByRole("button", { name: "Save value" }));
    expect(
      await screen.findByText("The value could not be saved. Try again in a moment.")
    ).toBeTruthy();
    expect(screen.getByLabelText("New value")).toHaveProperty("value", "rotated");
  });

  it("confirms before deleting, states the consequence, and returns to the list", async () => {
    const server = fakeServer([stored, fromEnvironment]);
    renderConsole(routes, "/secrets/cohere.api_key/settings");
    fireEvent.click(await screen.findByRole("button", { name: "Delete secret" }));
    const dialog = await screen.findByRole("alertdialog");
    expect(within(dialog).getByText("Delete secret cohere.api_key?")).toBeTruthy();
    expect(dialog.textContent).toContain(
      "A value from the environment or an outside source may become active again."
    );
    // Removing a credential does not ask for its name to be typed.
    expect(within(dialog).queryByRole("textbox")).toBeNull();
    expect(server.requests.some((request) => request.method === "DELETE")).toBe(false);
    fireEvent.click(within(dialog).getByRole("button", { name: "Delete secret" }));
    await waitFor(() => expect(address()).toBe("/secrets"));
    expect(server.requests).toContainEqual({
      method: "DELETE",
      path: "/db/v1/secrets/cohere.api_key",
      body: undefined,
    });
    expect(toast.success).toHaveBeenCalledWith("Secret deleted");
    await screen.findByRole("table", { name: "Secrets" });
    expect(rowKeys()).toEqual(["openai.api_key"]);
  });

  it("deletes nothing when the confirmation is cancelled", async () => {
    const server = fakeServer([stored]);
    renderConsole(routes, "/secrets/cohere.api_key/settings");
    fireEvent.click(await screen.findByRole("button", { name: "Delete secret" }));
    const dialog = await screen.findByRole("alertdialog");
    fireEvent.click(within(dialog).getByRole("button", { name: "Cancel" }));
    await waitFor(() => expect(screen.queryByRole("alertdialog")).toBeNull());
    expect(server.requests.some((request) => request.method === "DELETE")).toBe(false);
    expect(address()).toBe("/secrets/cohere.api_key/settings");
  });

  it("says why a delete failed and stays on the page", async () => {
    const server = fakeServer([stored]);
    server.overrides.push((method) => (method === "DELETE" ? { status: 500 } : undefined));
    renderConsole(routes, "/secrets/cohere.api_key/settings");
    fireEvent.click(await screen.findByRole("button", { name: "Delete secret" }));
    const dialog = await screen.findByRole("alertdialog");
    fireEvent.click(within(dialog).getByRole("button", { name: "Delete secret" }));
    await waitFor(() =>
      expect(toast.error).toHaveBeenCalledWith(
        "The secret could not be deleted. Try again in a moment."
      )
    );
    expect(address()).toBe("/secrets/cohere.api_key/settings");
  });

  it("has no settings for a secret that comes from outside this server", async () => {
    fakeServer([fromEnvironment]);
    renderConsole(routes, "/secrets/openai.api_key/settings");
    expect(
      await screen.findByRole("heading", { name: "No settings for this secret" })
    ).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Delete secret" })).toBeNull();
    expect(screen.getByRole("link", { name: "Back to the secret" }).getAttribute("href")).toBe(
      "/secrets/openai.api_key"
    );
  });

  it("says why nothing can be changed on a server with no store to write to", async () => {
    fakeServer([stored], { writable: false });
    renderConsole(routes, "/secrets/cohere.api_key/settings");
    expect(
      await screen.findAllByText(/^This server has no writable secret store\./)
    ).not.toHaveLength(0);
    expect(screen.queryByLabelText("New value")).toBeNull();
    expect(screen.getByRole("button", { name: "Delete secret" })).toHaveProperty("disabled", true);
  });

  it("shows one notice in place of its sections to a person who is not an administrator", () => {
    auth.admin = false;
    const server = fakeServer([stored]);
    renderConsole(routes, "/secrets/cohere.api_key/settings");
    expect(screen.getByText("Only an administrator can see this instance's secrets.")).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Delete secret" })).toBeNull();
    expect(screen.queryByLabelText("New value")).toBeNull();
    expect(server.requests).toHaveLength(0);
  });
});

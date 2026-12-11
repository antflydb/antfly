import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { type FakeAnswer, renderConsole, stubApi } from "@/test-support/console";
import { ConnectionPage } from "./ConnectionPage";
import { ConnectionsPage } from "./ConnectionsPage";

const chatgpt = vi.hoisted(() => ({
  supported: true,
  accounts: [] as unknown[],
  error: null as string | null,
  reload: vi.fn(),
}));
vi.mock("@/components/chatgpt-provider", () => ({ useChatGPT: () => chatgpt }));
vi.mock("@/hooks/use-auth", () => ({ useAuth: () => ({ credentials: null }) }));
vi.mock("@/hooks/use-api-config", () => ({
  useApiConfig: () => ({ apiUrl: "/db/v1", inferenceApiUrl: "" }),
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

const openai = {
  id: "openai",
  name: "openai",
  display_name: "OpenAI (team)",
  kind: "inference",
  status: "error",
  error: "upstream said: key sk-123 rejected",
  capabilities: ["models.embedder"],
  inference: {
    provider: "openai",
    url: "https://api.openai.com/v1",
    region: "us",
    names: ["default"],
    models: {
      embedders: [{ name: "embed-small" }],
      generators: Array.from({ length: 11 }, (_, at) => ({ name: `gpt-${at}` })),
    },
  },
};
const bucket = {
  id: "bucket",
  name: "bucket",
  kind: "external_io",
  status: "configured",
  capabilities: ["backup"],
  external_io: {
    protocol: "s3",
    endpoint: "https://s3.example",
    buckets: ["archive"],
    prefix: "antfly",
    hosts: ["s3.example"],
  },
};
const orders = {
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
    slot_name: "antfly_slot",
    publication_name: "antfly_pub",
  },
};
const web = {
  id: "web",
  name: "web",
  provider: "exa",
  kind: "web_search",
  status: "connected",
  capabilities: [],
  web_search: { service: "search", max_results: 8, include_content: true, safe_search: false },
};
const account = {
  connection_id: "one",
  email: "ada@example.com",
  label: "Work",
  connected: true,
  plan_enabled: false,
};

function fakeServer(connections: unknown[] = [openai, bucket, orders, web]) {
  const overrides: Array<(path: string) => FakeAnswer | undefined> = [];
  const api = stubApi(({ path }) => {
    for (const override of overrides) {
      const answer = override(path);
      if (answer) return answer;
    }
    if (path.startsWith("/db/v1/connections")) return { status: 200, body: { connections } };
    return undefined;
  });
  return { ...api, overrides };
}

const routes = {
  "/connections": <ConnectionsPage />,
  "/connections/:connectionId": <ConnectionPage />,
};

beforeEach(() => {
  chatgpt.supported = true;
  chatgpt.accounts = [];
  chatgpt.error = null;
  chatgpt.reload.mockClear();
});

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
});

const address = () => screen.getByTestId("address").textContent;

describe("Connections", () => {
  it("lists every connection with its status, kind, provider and endpoint, and no create button", async () => {
    chatgpt.accounts = [account];
    fakeServer();
    renderConsole(routes, "/connections");
    const table = await screen.findByRole("table", { name: "Connections" });
    expect(within(table).getAllByRole("row")).toHaveLength(6);
    const row = within(table).getByRole("row", { name: /OpenAI \(team\)/ });
    expect(row.textContent).toContain("Error");
    expect(row.textContent).toContain("Inference provider");
    expect(row.textContent).toContain("https://api.openai.com/v1");
    // What the server said about a failure is not part of the list.
    expect(row.textContent).not.toContain("sk-123");
    expect(within(table).getByRole("row", { name: /bucket/ }).textContent).toContain("External IO");
    expect(within(table).getByRole("row", { name: /orders/ }).textContent).toContain("CDC source");
    expect(within(table).getByRole("row", { name: /web/ }).textContent).toContain("Web search");
    const chat = within(table).getByRole("row", { name: /ada@example.com/ });
    expect(chat.textContent).toContain("ChatGPT account");
    expect(within(table).getByRole("link", { name: "ada@example.com" }).getAttribute("href")).toBe(
      "/connections/chatgpt%3Aone"
    );
    expect(screen.getByText(/antfly connections login chatgpt/).textContent).toMatch(
      / 3 connected, 1 failing\.$/
    );
    expect(screen.queryByRole("link", { name: /Create|Add/ })).toBeNull();
    expect(screen.queryByRole("button", { name: /Create|Add/ })).toBeNull();
  });

  it("narrows to one kind from the address", async () => {
    fakeServer();
    renderConsole(routes, "/connections?kind=cdc");
    const table = await screen.findByRole("table", { name: "Connections" });
    expect(within(table).getAllByRole("row")).toHaveLength(2);
    expect(within(table).getByRole("link", { name: "orders" })).toBeTruthy();
  });

  it("asks the server to ask its providers again on Refresh connections", async () => {
    const api = fakeServer();
    renderConsole(routes, "/connections");
    await screen.findByRole("table", { name: "Connections" });
    fireEvent.click(screen.getByRole("button", { name: "Refresh connections" }));
    await waitFor(() =>
      expect(api.requests.at(-1)?.path).toBe("/db/v1/connections?include=models&refresh=true")
    );
    expect(address()).toBe("/connections");
  });

  it("says what a connection is when there are none", async () => {
    fakeServer([]);
    renderConsole(routes, "/connections");
    expect(await screen.findByText(/No connections yet\./)).toBeTruthy();
  });

  it("shows one notice on a server that does not list its connections", async () => {
    const api = fakeServer();
    api.overrides.push(() => ({ status: 404 }));
    renderConsole(routes, "/connections");
    expect(await screen.findByText(/does not list its connections/)).toBeTruthy();
    expect(screen.queryByRole("table")).toBeNull();
  });

  it("shows one notice to a person who may not read connections", async () => {
    const api = fakeServer();
    api.overrides.push(() => ({ status: 403 }));
    renderConsole(routes, "/connections");
    expect(await screen.findByText(/not allowed to see the connections/)).toBeTruthy();
  });

  it("shows the connections with an alert when the ChatGPT accounts could not be read", async () => {
    chatgpt.error = "ChatGPT usage is temporarily unavailable. Try again later.";
    fakeServer();
    renderConsole(routes, "/connections");
    await screen.findByRole("table", { name: "Connections" });
    expect(screen.getByText(/ChatGPT usage is temporarily unavailable/)).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: /Retry/ }));
    expect(chatgpt.reload).toHaveBeenCalled();
  });
});

describe("Connection", () => {
  it("shows an inference provider with its facts, its first ten models and its error log", async () => {
    fakeServer();
    renderConsole(routes, "/connections/openai");
    expect(await screen.findByRole("heading", { level: 1, name: "OpenAI (team)" })).toBeTruthy();
    expect(screen.getAllByText("https://api.openai.com/v1").length).toBeGreaterThan(0);
    expect(screen.getByText("us")).toBeTruthy();
    expect(screen.getByText("Embedder models")).toBeTruthy();
    const table = screen.getByRole("table", { name: "Models" });
    expect(within(table).getAllByRole("row")).toHaveLength(11);
    expect(within(table).getByRole("link", { name: "embed-small" }).getAttribute("href")).toBe(
      "/models/embedder-openai-embed-small"
    );
    expect(screen.getByRole("link", { name: "All models" }).getAttribute("href")).toBe(
      "/models?connection=openai"
    );
    // What the server reported is shown as a log, as data.
    expect(screen.getByRole("heading", { name: "Error log" })).toBeTruthy();
    expect(screen.getByText(/key sk-123 rejected/)).toBeTruthy();
  });

  it("shows external IO with its endpoint, hosts, buckets, prefix and capabilities", async () => {
    fakeServer();
    renderConsole(routes, "/connections/bucket");
    expect(await screen.findByRole("heading", { level: 1, name: "bucket" })).toBeTruthy();
    for (const value of ["archive", "antfly", "s3.example", "Backup", "S3"]) {
      expect(screen.getAllByText(value).length).toBeGreaterThan(0);
    }
    expect(screen.queryByRole("table", { name: "Models" })).toBeNull();
    expect(screen.queryByRole("heading", { name: "Error log" })).toBeNull();
  });

  it("shows a CDC source with its tables, phase, lag, slot and publication", async () => {
    fakeServer();
    renderConsole(routes, "/connections/orders");
    expect(await screen.findByRole("heading", { level: 1, name: "orders" })).toBeTruthy();
    for (const value of ["Streaming", "4.2 seconds", "antfly_slot", "antfly_pub", "PostgreSQL"]) {
      expect(screen.getAllByText(value).length).toBeGreaterThan(0);
    }
  });

  it("shows web search with what it returns", async () => {
    fakeServer();
    renderConsole(routes, "/connections/web");
    expect(await screen.findByRole("heading", { level: 1, name: "web" })).toBeTruthy();
    expect(screen.getByText("Most results").parentElement?.textContent).toContain("8");
    expect(screen.getByText("Returns page content").parentElement?.textContent).toContain("Yes");
    expect(screen.getByText("Safe search").parentElement?.textContent).toContain("No");
  });

  it("shows a ChatGPT account with its plan usage, and no action that connects or disconnects", async () => {
    chatgpt.accounts = [account];
    fakeServer();
    const open = vi.spyOn(window, "open").mockReturnValue(null);
    renderConsole(routes, "/connections/chatgpt%3Aone");
    expect(await screen.findByRole("heading", { level: 1, name: "ada@example.com" })).toBeTruthy();
    expect(screen.getByText("Plan usage").parentElement?.textContent).toContain("Not allowed");
    expect(screen.getByText(/are sent to OpenAI/)).toBeTruthy();
    expect(screen.getByText(/antfly connections login chatgpt/)).toBeTruthy();
    expect(screen.queryByRole("button", { name: /^(Disconnect|Connect|Sign)/ })).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "Manage usage" }));
    expect(open).toHaveBeenCalledWith(
      "https://chatgpt.com/settings/usage",
      "_blank",
      "noopener,noreferrer"
    );
    open.mockRestore();
  });

  it("says when the instance has no such connection", async () => {
    fakeServer();
    renderConsole(routes, "/connections/nope");
    expect(await screen.findByRole("heading", { name: "Connection not found" })).toBeTruthy();
    expect(screen.getByRole("link", { name: "Back to connections" }).getAttribute("href")).toBe(
      "/connections"
    );
  });

  it("shows an error with a retry when the connections cannot be read", async () => {
    const api = fakeServer();
    api.overrides.push(() => ({ status: 400, body: { error: "internal detail" } }));
    renderConsole(routes, "/connections/openai");
    expect(await screen.findByText(/could not be loaded/)).toBeTruthy();
    expect(screen.queryByText(/internal detail/)).toBeNull();
    expect(screen.getByRole("button", { name: /Retry/ })).toBeTruthy();
  });
});

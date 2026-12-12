import { AntflyClient } from "@antfly/sdk";
import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { expectHeld, renderConsole } from "@/test-support/console";
import { type FakeTable, fakeTablesServer } from "@/test-support/fake-tables";
import { CreateIndexPage } from "./CreateIndexPage";
import { IndexesPage } from "./IndexesPage";
import { IndexPage } from "./IndexPage";

const auth = vi.hoisted(() => ({ tableAdmin: true }));
vi.mock("@/hooks/use-auth", () => ({
  useAuth: () => ({
    hasPermission: (_resource: string, _resourceType: string, type: string) =>
      type !== "admin" || auth.tableAdmin,
    credentials: null,
  }),
}));
const client = vi.hoisted(() => ({ current: null as unknown }));
vi.mock("@/hooks/use-api-config", () => ({
  useApiConfig: () => ({ apiUrl: "/db/v1" }),
  useApi: () => client.current,
}));
vi.mock("@/hooks/use-connections", () => ({
  useConnectedModels: () => ({ providers: [], loading: false }),
  liveModelSuggestions: () => ({}),
}));

const toast = vi.hoisted(() => ({ success: vi.fn(), error: vi.fn(), info: vi.fn() }));
vi.mock("@antfly/design-system", async (original) => ({
  ...(await original<typeof import("@antfly/design-system")>()),
  toast,
}));

beforeAll(() => {
  // Radix measures and scrolls, which jsdom does not do.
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
  auth.tableAdmin = true;
  client.current = new AntflyClient({ baseUrl: "http://antfly.test/db/v1" });
  toast.success.mockClear();
  toast.error.mockClear();
  toast.info.mockClear();
});

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
});

const ORDERS: FakeTable = {
  documents: [{ id: 1 }, { id: 2 }],
  schema: {
    version: 1,
    document_schemas: {
      order: { schema: { type: "object", properties: { title: { type: "string" } } } },
    },
  },
  indexes: {
    full_text_index_v1: { type: "full_text" },
    by_meaning: {
      type: "embeddings",
      dimension: 384,
      field: "title",
      embedder: { provider: "ollama", model: "all-minilm" },
    },
  },
  indexStatus: { by_meaning: { disk_usage: 4096 } },
};

const ROUTES = {
  "/tables/:tableName/indexes": <IndexesPage />,
  "/tables/:tableName/indexes/new": <CreateIndexPage />,
  "/tables/:tableName/indexes/:indexName": <IndexPage />,
};

function address(): string {
  return screen.getByTestId("address").textContent ?? "";
}

function fact(label: string): string | null {
  const term = screen.queryByText(label, { selector: "dt" });
  return term ? ((term.nextElementSibling as HTMLElement).textContent ?? "") : null;
}

/** Shows the index as JSON and replaces it with the given configuration. */
async function editAsJson(config: unknown) {
  fireEvent.click(await screen.findByRole("switch", { name: "Edit as JSON" }));
  fireEvent.change(screen.getByLabelText("Index as JSON"), {
    target: { value: JSON.stringify(config) },
  });
}

describe("Indexes", () => {
  it("lists the table's indexes with status, type, model, documents and size", async () => {
    fakeTablesServer({ orders: ORDERS });
    renderConsole(ROUTES, "/tables/orders/indexes");

    const link = await screen.findByRole("link", { name: "by_meaning" });
    expect(screen.getByRole("heading", { level: 1, name: "Indexes" })).toBeTruthy();
    expect(link.getAttribute("href")).toBe("/tables/orders/indexes/by_meaning");
    const row = link.closest("tr") as HTMLElement;
    expect(within(row).getByText("Ready")).toBeTruthy();
    expect(within(row).getByText("Vector")).toBeTruthy();
    expect(within(row).getByText("Ollama")).toBeTruthy();
    expect(within(row).getByText("all-minilm")).toBeTruthy();
    expect(within(row).getByText("2")).toBeTruthy();
    expect(within(row).getByText("4.0 KiB")).toBeTruthy();
    expect(screen.getByRole("link", { name: "Create index" }).getAttribute("href")).toBe(
      "/tables/orders/indexes/new"
    );
  });

  it("narrows by type, kept in the address, once the table has more than one type", async () => {
    fakeTablesServer({ orders: ORDERS });
    renderConsole(ROUTES, "/tables/orders/indexes?type=Vector");
    expect(await screen.findByRole("link", { name: "by_meaning" })).toBeTruthy();
    expect(screen.queryByRole("link", { name: "full_text_index_v1" })).toBeNull();
    expect(screen.getByRole("combobox", { name: "Type" })).toBeTruthy();
    cleanup();
    fakeTablesServer({
      orders: { ...ORDERS, indexes: { full_text_index_v1: { type: "full_text" } } },
    });
    renderConsole(ROUTES, "/tables/orders/indexes");
    await screen.findByRole("link", { name: "full_text_index_v1" });
    expect(screen.queryByRole("combobox", { name: "Type" })).toBeNull();
  });

  it("says what an index is for when the table has none", async () => {
    fakeTablesServer({ orders: { indexes: {} } });
    renderConsole(ROUTES, "/tables/orders/indexes");
    expect(
      await screen.findByText("No indexes yet. An index makes this table searchable.")
    ).toBeTruthy();
  });

  it("shows the create button disabled, with who can use it, to a person who may not change the table", async () => {
    auth.tableAdmin = false;
    fakeTablesServer({ orders: ORDERS });
    renderConsole(ROUTES, "/tables/orders/indexes");
    await screen.findByRole("link", { name: "by_meaning" });
    expect(screen.getByRole("button", { name: "Create index" })).toHaveProperty("disabled", true);
    expect(
      screen.getByText("Only a person with the Admin permission on this table can change it.")
    ).toBeTruthy();
  });

  it("says the table is not found under a table the instance does not have", async () => {
    fakeTablesServer();
    renderConsole(ROUTES, "/tables/gone/indexes");
    expect(await screen.findByRole("heading", { level: 1, name: "Table not found" })).toBeTruthy();
  });
});

describe("Index", () => {
  it("shows what the index is built from and how much it holds", async () => {
    fakeTablesServer({ orders: ORDERS });
    renderConsole(ROUTES, "/tables/orders/indexes/by_meaning");

    expect(await screen.findByRole("heading", { level: 1, name: "by_meaning" })).toBeTruthy();
    expect(fact("Type")).toBe("Vector");
    expect(fact("Provider")).toBe("Ollama");
    expect(fact("Model")).toContain("all-minilm");
    expect(fact("Dimension")).toBe("384");
    expect(fact("Indexed")).toBe("2");
    expect(fact("Size")).toBe("4.0 KiB");
    expect(fact("Version")).toBeNull();
    expect(fact("Readiness state")).toBeNull();
    expect(screen.getByText("Configuration")).toBeTruthy();
    // A page with no error has no error log.
    expect(screen.queryByText("Error log")).toBeNull();
  });

  it("drops the index only after its name is typed, and returns to Indexes", async () => {
    const server = fakeTablesServer({ orders: ORDERS });
    renderConsole(ROUTES, "/tables/orders/indexes/by_meaning");
    fireEvent.click(await screen.findByRole("button", { name: "Drop index" }));

    const dialog = await screen.findByRole("alertdialog");
    expect(within(dialog).getByText("Drop index by_meaning?")).toBeTruthy();
    expect(within(dialog).getByText(/Search that uses this index stops working/)).toBeTruthy();
    const confirm = within(dialog).getByRole("button", { name: "Drop index" });
    expect(confirm).toHaveProperty("disabled", true);
    fireEvent.change(within(dialog).getByRole("textbox"), { target: { value: "by_meaning" } });
    fireEvent.click(confirm);

    await waitFor(() => expect(address()).toBe("/tables/orders/indexes"));
    expect(server.sent("DELETE", "/db/v1/tables/orders/indexes/by_meaning")).toHaveLength(1);
    expect(toast.success).toHaveBeenCalledWith("Index dropped");
    await waitFor(() => expect(screen.queryByRole("link", { name: "by_meaning" })).toBeNull());
  });

  describe("when it is not known whether the drop was applied", () => {
    const UNKNOWN = {
      status: 503,
      body: { error: "outcome unknown" },
      headers: { "X-Antfly-Raft-Mutation-Outcome": "unknown-v1" },
    };

    async function confirmDrop() {
      fireEvent.click(await screen.findByRole("button", { name: "Drop index" }));
      const dialog = await screen.findByRole("alertdialog");
      fireEvent.change(within(dialog).getByRole("textbox"), { target: { value: "by_meaning" } });
      fireEvent.click(within(dialog).getByRole("button", { name: "Drop index" }));
    }

    it("says so, offers no drop, and shows the index gone after Retry", async () => {
      const server = fakeTablesServer({ orders: ORDERS });
      // The server dropped the index and could not say so.
      server.override(({ method }) => {
        if (method !== "DELETE") return undefined;
        const table = server.tables.get("orders");
        if (table?.indexes) {
          const { by_meaning: _dropped, ...kept } = table.indexes;
          table.indexes = kept;
        }
        return UNKNOWN;
      });
      renderConsole(ROUTES, "/tables/orders/indexes/by_meaning");
      await confirmDrop();

      expect(await screen.findByText("Unable to tell whether the index was dropped")).toBeTruthy();
      expect(
        screen.getByText(
          "It is not known whether this index was dropped. Retry to read the index again and see whether it is still here."
        )
      ).toBeTruthy();
      expect(screen.queryByRole("button", { name: "Drop index" })).toBeNull();
      expect(toast.error).not.toHaveBeenCalled();

      fireEvent.click(screen.getByRole("button", { name: "Retry" }));
      expect(await screen.findByText("Index not found")).toBeTruthy();
      expect(server.sent("DELETE", "/db/v1/tables/orders/indexes/by_meaning")).toHaveLength(1);
    });

    it("shows the index again after Retry when it is still there", async () => {
      const server = fakeTablesServer({ orders: ORDERS });
      server.override(({ method }) => (method === "DELETE" ? UNKNOWN : undefined));
      renderConsole(ROUTES, "/tables/orders/indexes/by_meaning");
      await confirmDrop();

      fireEvent.click(await screen.findByRole("button", { name: "Retry" }));
      expect(await screen.findByRole("button", { name: "Drop index" })).toBeTruthy();
      expect(screen.queryByText("Unable to tell whether the index was dropped")).toBeNull();
      expect(server.sent("DELETE", "/db/v1/tables/orders/indexes/by_meaning")).toHaveLength(1);
    });
  });

  it("has no danger section on the full-text index the table built", async () => {
    fakeTablesServer({ orders: ORDERS });
    renderConsole(ROUTES, "/tables/orders/indexes/full_text_index_v1");
    expect(
      await screen.findByRole("heading", { level: 1, name: "full_text_index_v1" })
    ).toBeTruthy();
    expect(fact("Version")).toBe("1");
    expect(screen.queryByRole("button", { name: "Drop index" })).toBeNull();
  });

  it("shows Drop index disabled, with who can use it, to a person who may not change the table", async () => {
    auth.tableAdmin = false;
    fakeTablesServer({ orders: ORDERS });
    renderConsole(ROUTES, "/tables/orders/indexes/by_meaning");
    expect(await screen.findByRole("button", { name: "Drop index" })).toHaveProperty(
      "disabled",
      true
    );
    expect(
      screen.getByText("Only a person with the Admin permission on this table can change it.")
    ).toBeTruthy();
  });

  it("shows a failed index as Failed, with what the server reported in its log", async () => {
    fakeTablesServer({
      orders: { ...ORDERS, indexStatus: { by_meaning: { error: "model all-minilm not found" } } },
    });
    renderConsole(ROUTES, "/tables/orders/indexes/by_meaning");
    expect(await screen.findByText("Failed")).toBeTruthy();
    expect(screen.getByText("Error log")).toBeTruthy();
    expect(screen.getByText("model all-minilm not found")).toBeTruthy();
  });

  it("shows the readiness state as the server reports it", async () => {
    fakeTablesServer({
      orders: { ...ORDERS, indexStatus: { by_meaning: { readiness_state: "queryable_partial" } } },
    });
    renderConsole(ROUTES, "/tables/orders/indexes/by_meaning");
    expect(await screen.findByText("Partial")).toBeTruthy();
    expect(fact("Readiness state")).toContain("queryable_partial");
  });

  it("says the index is not found, with the way back", async () => {
    fakeTablesServer({ orders: ORDERS });
    renderConsole(ROUTES, "/tables/orders/indexes/gone");
    expect(await screen.findByRole("heading", { level: 1, name: "Index not found" })).toBeTruthy();
    expect(screen.getByRole("link", { name: "Back to indexes" }).getAttribute("href")).toBe(
      "/tables/orders/indexes"
    );
  });
});

describe("Create index", () => {
  it("holds the button until the index has a name and what its type needs", async () => {
    fakeTablesServer({ orders: ORDERS });
    renderConsole(ROUTES, "/tables/orders/indexes/new");
    const create = await screen.findByRole("button", { name: "Create index" });
    expectHeld(create);
    expect(screen.getByText("Enter an index name.")).toBeTruthy();

    fireEvent.click(screen.getByRole("radio", { name: "Full-text" }));
    fireEvent.change(screen.getByLabelText("Index name"), { target: { value: "a.b" } });
    expect(screen.getByText(/This name cannot be used/)).toBeTruthy();
    fireEvent.change(screen.getByLabelText("Index name"), { target: { value: "by_title" } });
    await waitFor(() => expect(screen.getByText("Field is required.")).toBeTruthy());
    expectHeld(create);
  });

  it("creates a full-text index over the whole document, and lands on the index", async () => {
    const server = fakeTablesServer({ orders: ORDERS });
    renderConsole(ROUTES, "/tables/orders/indexes/new");
    fireEvent.click(await screen.findByRole("radio", { name: "Full-text" }));
    fireEvent.change(screen.getByLabelText("Index name"), { target: { value: "everything" } });
    fireEvent.click(screen.getByRole("radio", { name: "Whole document" }));
    const create = screen.getByRole("button", { name: "Create index" });
    await waitFor(() => expect(create).toHaveProperty("disabled", false));
    fireEvent.click(create);

    await waitFor(() => expect(address()).toBe("/tables/orders/indexes/everything"));
    expect(server.sent("POST", "/db/v1/tables/orders/indexes/everything")[0]?.body).toEqual({
      type: "full_text",
    });
    expect(toast.success).toHaveBeenCalledWith("Index created");
    expect(await screen.findByRole("heading", { level: 1, name: "everything" })).toBeTruthy();
  });

  it("creates the index the JSON holds, of a type the form does not offer", async () => {
    const server = fakeTablesServer({ orders: ORDERS });
    server.setArtifactSources({ artifact_sources: false, artifact_sources_state: "unsupported" });
    renderConsole(ROUTES, "/tables/orders/indexes/new");
    const config = {
      name: "open_rows",
      type: "relational",
      keys: [{ column: "tenant" }, { column: "id", direction: "desc" }],
      include_columns: ["status"],
      where: [{ column: "status", op: "eq", value: "open" }],
    };
    await editAsJson(config);
    expect(
      screen.getByText(/A relational index names its "keys", from 1 to 32 columns/)
    ).toBeTruthy();
    const create = screen.getByRole("button", { name: "Create index" });
    await waitFor(() => expect(create).toHaveProperty("disabled", false));
    fireEvent.click(create);

    await waitFor(() =>
      expect(server.sent("POST", "/db/v1/tables/orders/indexes/open_rows")).toHaveLength(1)
    );
    const { name: _name, ...request } = config;
    expect(server.sent("POST", "/db/v1/tables/orders/indexes/open_rows")[0]?.body).toEqual(request);
  });

  it("says where JSON cannot be used, and holds the button", async () => {
    fakeTablesServer({ orders: ORDERS });
    renderConsole(ROUTES, "/tables/orders/indexes/new");
    await editAsJson({ name: "x", type: "nonsense" });
    expect(screen.getAllByText(/Index configuration type must be/).length).toBeGreaterThan(0);
    expectHeld(screen.getByRole("button", { name: "Create index" }));
  });

  it("refuses to return to the form with JSON the form cannot show, and asks nothing in a dialog", async () => {
    const confirm = vi.spyOn(window, "confirm");
    fakeTablesServer({ orders: ORDERS });
    renderConsole(ROUTES, "/tables/orders/indexes/new");
    await editAsJson({ name: "advanced", type: "graph", sources: [{ artifact: "relations" }] });
    fireEvent.click(screen.getByRole("switch", { name: "Edit as JSON" }));

    expect(screen.getByLabelText("Index as JSON")).toBeTruthy();
    expect(screen.getByText(/The form cannot show changes made to the JSON/)).toBeTruthy();
    expect(confirm).not.toHaveBeenCalled();
    confirm.mockRestore();
  });

  it("returns to the form when the JSON was not changed", async () => {
    fakeTablesServer({ orders: ORDERS });
    renderConsole(ROUTES, "/tables/orders/indexes/new");
    fireEvent.click(await screen.findByRole("switch", { name: "Edit as JSON" }));
    expect(screen.getByLabelText("Index as JSON")).toBeTruthy();
    fireEvent.click(screen.getByRole("switch", { name: "Edit as JSON" }));
    expect(screen.getByLabelText("Index name")).toBeTruthy();
  });

  it("offers a graph index over document fields alone where the server builds nothing from artifacts", async () => {
    const server = fakeTablesServer({ orders: ORDERS });
    server.setArtifactSources({ artifact_sources: false, artifact_sources_state: "unsupported" });
    renderConsole(ROUTES, "/tables/orders/indexes/new");
    fireEvent.click(await screen.findByRole("radio", { name: "Graph" }));

    expect(await screen.findByText(/supports graph indexes over document fields/i)).toBeTruthy();
    expect(screen.getByPlaceholderText("related")).toBeTruthy();
    expect(screen.queryByPlaceholderText("relations_v1")).toBeNull();
    expect(screen.queryByRole("radio", { name: "Artifact streams" })).toBeNull();
  });

  it("lets graph sources be reordered, since the first one wins", async () => {
    fakeTablesServer({ orders: ORDERS });
    renderConsole(ROUTES, "/tables/orders/indexes/new");
    fireEvent.click(await screen.findByRole("radio", { name: "Graph" }));
    fireEvent.click(await screen.findByRole("button", { name: "Add graph source" }));
    const artifacts = screen.getAllByPlaceholderText("relations_v1");
    fireEvent.change(artifacts[0] as HTMLElement, { target: { value: "primary_relations" } });
    fireEvent.change(artifacts[1] as HTMLElement, { target: { value: "fallback_relations" } });
    fireEvent.click(screen.getByRole("button", { name: "Move graph source 2 earlier" }));

    expect(
      screen.getAllByPlaceholderText("relations_v1").map((input) => input.getAttribute("value"))
    ).toEqual(["fallback_relations", "primary_relations"]);
  });

  it("keeps at least one edge type, and says so where Remove is held", async () => {
    const server = fakeTablesServer({ orders: ORDERS });
    server.setArtifactSources({ artifact_sources: false, artifact_sources_state: "unsupported" });
    renderConsole(ROUTES, "/tables/orders/indexes/new");
    fireEvent.click(await screen.findByRole("radio", { name: "Graph" }));
    const only = await screen.findByRole("button", { name: "Remove edge type: edge type 1" });
    expect(only).toHaveProperty("disabled", true);
    expect(screen.getByText("A group holds at least 1.")).toBeTruthy();

    fireEvent.click(screen.getByRole("button", { name: "Add edge type" }));
    expect(screen.getAllByPlaceholderText("related")).toHaveLength(2);
    fireEvent.click(screen.getByRole("button", { name: "Remove edge type: edge type 2" }));
    expect(screen.getAllByPlaceholderText("related")).toHaveLength(1);
  });

  it("holds an index built from artifacts while the server is upgrading, and keeps what was typed", async () => {
    const server = fakeTablesServer({ orders: ORDERS });
    server.setArtifactSources({
      artifact_sources: false,
      artifact_sources_state: "upgrade_pending",
    });
    renderConsole(ROUTES, "/tables/orders/indexes/new");
    fireEvent.click(await screen.findByRole("radio", { name: "Full-text" }));
    fireEvent.change(screen.getByLabelText("Index name"), { target: { value: "units" } });
    fireEvent.click(await screen.findByRole("radio", { name: "Artifact streams" }));
    fireEvent.change(screen.getByPlaceholderText("document_chunks_v1"), {
      target: { value: "document_units_v1" },
    });

    expect(await screen.findByText(/until the server has finished upgrading/)).toBeTruthy();
    expectHeld(screen.getByRole("button", { name: "Create index" }));
    expect(screen.getByPlaceholderText("document_chunks_v1").getAttribute("value")).toBe(
      "document_units_v1"
    );
  });

  it("says when artifact support could not be checked, offers a retry, and still creates from JSON", async () => {
    const server = fakeTablesServer({ orders: ORDERS });
    let failing = true;
    server.override(({ path }) =>
      failing && path === "/db/v1/status" ? { status: 400, body: { error: "bad" } } : undefined
    );
    renderConsole(ROUTES, "/tables/orders/indexes/new");

    expect(
      await screen.findByText(/could not be checked. The other sources can be used/)
    ).toBeTruthy();
    fireEvent.click(screen.getByRole("radio", { name: "Graph" }));
    expect(screen.queryByText(/artifact-backed graph sources are unavailable/i)).toBeNull();
    expect(screen.getByPlaceholderText("related")).toBeTruthy();

    await editAsJson({
      name: "document_text",
      type: "full_text",
      sources: [{ artifact: "document_units_v1" }],
    });
    const create = screen.getByRole("button", { name: "Create index" });
    await waitFor(() => expect(create).toHaveProperty("disabled", false));
    fireEvent.click(create);
    await waitFor(() =>
      expect(server.sent("POST", "/db/v1/tables/orders/indexes/document_text")).toHaveLength(1)
    );
    failing = false;
  });

  it("says an index of that name exists, and keeps the form", async () => {
    fakeTablesServer({ orders: ORDERS });
    renderConsole(ROUTES, "/tables/orders/indexes/new");
    await editAsJson({ name: "by_meaning", type: "full_text", field: "title" });
    const create = screen.getByRole("button", { name: "Create index" });
    await waitFor(() => expect(create).toHaveProperty("disabled", false));
    fireEvent.click(create);
    expect(await screen.findByText("An index with this name already exists.")).toBeTruthy();
    expect(address()).toBe("/tables/orders/indexes/new");
  });

  it("shows the button disabled, with who can use it, to a person who may not change the table", async () => {
    auth.tableAdmin = false;
    fakeTablesServer({ orders: ORDERS });
    renderConsole(ROUTES, "/tables/orders/indexes/new");
    expect(await screen.findByRole("button", { name: "Create index" })).toHaveProperty(
      "disabled",
      true
    );
    expect(
      screen.getByText("Only a person with the Admin permission on this table can change it.")
    ).toBeTruthy();
  });
});

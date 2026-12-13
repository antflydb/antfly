import { AntflyClient } from "@antfly/sdk";
import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { expectHeld, renderConsole } from "@/test-support/console";
import { fakeTablesServer } from "@/test-support/fake-tables";
import { CreateTablePage } from "./CreateTablePage";
import { TablePage } from "./TablePage";
import { TableSettingsPage } from "./TableSettingsPage";
import { TablesPage } from "./TablesPage";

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

const ARTICLE_SCHEMA = {
  version: 2,
  default_type: "article",
  document_schemas: {
    article: {
      schema: {
        type: "object",
        properties: { title: { type: "string", "x-antfly-types": ["text"] } },
      },
    },
  },
};

const ROUTES = {
  "/": <TablesPage />,
  "/tables/new": <CreateTablePage />,
  "/tables/:tableName": <TablePage />,
  "/tables/:tableName/settings": <TableSettingsPage />,
};

function address(): string {
  return screen.getByTestId("address").textContent ?? "";
}

function rowIn(table: HTMLElement, name: string): HTMLElement {
  return within(table).getByRole("link", { name }).closest("tr") as HTMLElement;
}

function rowOf(name: string): HTMLElement {
  return screen.getByRole("link", { name }).closest("tr") as HTMLElement;
}

describe("Tables", () => {
  it("lists each table with its status, documents, indexes and size, as a link to it", async () => {
    fakeTablesServer({
      orders: {
        description: "Orders of this year.",
        documents: [{ id: 1 }, { id: 2 }],
        indexes: {
          full_text_index_v0: { type: "full_text" },
          by_meaning: { type: "embeddings" },
        },
      },
      drafts: { indexes: { full_text_index_v0: { type: "full_text" } } },
    });
    renderConsole(ROUTES, "/");

    await screen.findByRole("link", { name: "orders" });
    expect(screen.getByRole("heading", { level: 1, name: "Tables" })).toBeTruthy();
    expect(screen.getByRole("link", { name: "orders" }).getAttribute("href")).toBe(
      "/tables/orders"
    );
    const orders = rowOf("orders");
    await waitFor(() => expect(within(orders).getByText("2")).toBeTruthy());
    expect(within(orders).getByText("Ready")).toBeTruthy();
    expect(within(orders).getByText("1 vector, 1 full-text")).toBeTruthy();
    expect(within(orders).getByText("Orders of this year.")).toBeTruthy();
    const drafts = rowOf("drafts");
    expect(within(drafts).getByText("Empty")).toBeTruthy();
    expect(within(drafts).getByText("0")).toBeTruthy();
    // The list has no row actions and no button but the one that creates.
    expect(screen.getByRole("link", { name: "Create table" }).getAttribute("href")).toBe(
      "/tables/new"
    );
    expect(within(orders).queryByRole("button")).toBeNull();
  });

  it("asks an empty table for no count", async () => {
    const server = fakeTablesServer({ drafts: {} });
    renderConsole(ROUTES, "/");
    await screen.findByRole("link", { name: "drafts" });
    await waitFor(() => expect(within(rowOf("drafts")).getByText("0")).toBeTruthy());
    expect(server.sent("POST", "/db/v1/tables/drafts/query")).toHaveLength(0);
  });

  it("says what a table is for when there are none, with the create button", async () => {
    fakeTablesServer();
    renderConsole(ROUTES, "/");
    expect(
      await screen.findByText(
        "No tables yet. A table holds your documents and the indexes that search them."
      )
    ).toBeTruthy();
    expect(screen.getAllByRole("link", { name: "Create table" })).toHaveLength(1);
  });

  it("shows the create button disabled, with who can use it, to a person who may not create", async () => {
    auth.tableAdmin = false;
    fakeTablesServer({ orders: { documents: [{ id: 1 }] } });
    renderConsole(ROUTES, "/");
    await screen.findByRole("link", { name: "orders" });
    const create = screen.getByRole("button", { name: "Create table" });
    expect(create).toHaveProperty("disabled", true);
    expect(
      screen.getByText("Only a person with the Admin permission on all tables can create a table.")
    ).toBeTruthy();
  });

  it("shows an alert with a retry when the list cannot be loaded, and loads on retry", async () => {
    const server = fakeTablesServer({ orders: {} });
    let failing = true;
    server.override(({ method, path }) =>
      failing && method === "GET" && path === "/db/v1/tables" ? { status: 500 } : undefined
    );
    renderConsole(ROUTES, "/");
    expect(
      await screen.findByText("Tables could not be loaded. Retry in a moment.", undefined, {
        timeout: 4000,
      })
    ).toBeTruthy();
    failing = false;
    fireEvent.click(screen.getByRole("button", { name: "Retry" }));
    expect(await screen.findByRole("link", { name: "orders" })).toBeTruthy();
  });

  it("sorts by name, and keeps the order in the address", async () => {
    fakeTablesServer({ alpha: {}, beta: {} });
    renderConsole(ROUTES, "/?sort=name&dir=desc");
    await screen.findByRole("link", { name: "alpha" });
    const names = screen
      .getAllByRole("link")
      .map((link) => link.textContent)
      .filter((name) => name === "alpha" || name === "beta");
    expect(names).toEqual(["beta", "alpha"]);
  });
});

describe("Tables, for an old address", () => {
  it("shows the schema versions under a rebuilding table's status", async () => {
    fakeTablesServer({
      orders: {
        schema: ARTICLE_SCHEMA,
        documents: [{ id: 1 }],
        migration: { state: "rebuilding", read_schema: { version: 1 } },
      },
    });
    renderConsole(ROUTES, "/");
    await screen.findByRole("link", { name: "orders" });
    const orders = rowOf("orders");
    expect(within(orders).getByText("Rebuilding")).toBeTruthy();
    expect(within(orders).getByText("v1 to v2")).toBeTruthy();
  });

  it("offers the name filter past five tables", async () => {
    fakeTablesServer({ a: {}, b: {}, c: {}, d: {}, e: {} });
    const five = renderConsole(ROUTES, "/");
    await screen.findByRole("link", { name: "a" });
    expect(screen.queryByRole("searchbox")).toBeNull();
    expect(screen.queryByLabelText("Name")).toBeNull();
    five.unmount();
    fakeTablesServer({ a: {}, b: {}, c: {}, d: {}, e: {}, f: {} });
    renderConsole(ROUTES, "/");
    await screen.findByRole("link", { name: "f" });
    expect(screen.getByLabelText("Name")).toBeTruthy();
  });

  it("asks for a table and opens the page an old address named for it", async () => {
    fakeTablesServer({ orders: {} });
    renderConsole(ROUTES, "/?open=ask");
    await screen.findByRole("link", { name: "orders" });
    expect(screen.getByText("Choose a table to open its Ask page.")).toBeTruthy();
    expect(screen.getByRole("link", { name: "orders" }).getAttribute("href")).toBe(
      "/tables/orders/ask"
    );
  });

  it("ignores a page it does not know", async () => {
    fakeTablesServer({ orders: {} });
    renderConsole(ROUTES, "/?open=nothing");
    await screen.findByRole("link", { name: "orders" });
    expect(screen.queryByText(/Choose a table/)).toBeNull();
    expect(screen.getByRole("link", { name: "orders" }).getAttribute("href")).toBe(
      "/tables/orders"
    );
  });
});

describe("Create table", () => {
  it("shows what is wrong when the button is pressed on an empty form, and moves focus there", async () => {
    const server = fakeTablesServer();
    renderConsole(ROUTES, "/tables/new");
    const create = screen.getByRole("button", { name: "Create table" });
    expect(create).toHaveProperty("disabled", false);
    fireEvent.click(create);
    const name = screen.getByLabelText("Table name");
    await waitFor(() => expect(document.activeElement).toBe(name));
    expect(name.getAttribute("aria-invalid")).toBe("true");
    expect(document.querySelector('form p[role="status"]')?.textContent).toMatch(
      /1 field needs a change\./
    );
    expect(server.requests.every((request) => request.method === "GET")).toBe(true);
  });

  it("holds the button until the table has a name it can use", async () => {
    fakeTablesServer();
    renderConsole(ROUTES, "/tables/new");
    const create = screen.getByRole("button", { name: "Create table" });
    expectHeld(create);
    expect(screen.getByText("Enter a table name.")).toBeTruthy();

    fireEvent.change(screen.getByLabelText("Table name"), { target: { value: "has space" } });
    expect(screen.getAllByText(/This name cannot be used/).length).toBeGreaterThan(0);
    expectHeld(create);

    fireEvent.change(screen.getByLabelText("Table name"), { target: { value: "orders" } });
    await waitFor(() => expect(create).toHaveProperty("disabled", false));
  });

  it("creates an empty table with the shards asked for, and lands on its Overview", async () => {
    const server = fakeTablesServer();
    renderConsole(ROUTES, "/tables/new");
    fireEvent.change(screen.getByLabelText("Table name"), { target: { value: "orders" } });
    fireEvent.change(screen.getByLabelText("Number of shards"), { target: { value: "3" } });
    fireEvent.click(screen.getByRole("button", { name: "Create table" }));

    await waitFor(() => expect(address()).toBe("/tables/orders"));
    expect(server.sent("POST", "/db/v1/tables/orders").map((request) => request.body)).toEqual([
      { num_shards: 3 },
    ]);
    expect(toast.success).toHaveBeenCalledWith("Table created");
    expect(await screen.findByRole("heading", { level: 1, name: "orders" })).toBeTruthy();
  });

  it("sends the document types and fields the form holds", async () => {
    const server = fakeTablesServer();
    renderConsole(ROUTES, "/tables/new");
    fireEvent.change(screen.getByLabelText("Table name"), { target: { value: "orders" } });
    fireEvent.click(screen.getByRole("button", { name: "Add document type" }));
    fireEvent.change(screen.getByLabelText("Document type"), { target: { value: "order" } });
    fireEvent.click(screen.getByRole("button", { name: "Add field" }));
    fireEvent.change(screen.getByLabelText("Field name"), { target: { value: "total" } });
    fireEvent.click(screen.getByRole("button", { name: "Create table" }));

    await waitFor(() => expect(server.sent("POST", "/db/v1/tables/orders")).toHaveLength(1));
    expect(server.sent("POST", "/db/v1/tables/orders")[0]?.body).toEqual({
      num_shards: 1,
      schema: {
        document_schemas: {
          order: {
            schema: {
              type: "object",
              properties: { total: { type: "string", "x-antfly-index": true } },
            },
          },
        },
      },
    });
  });

  it("adds the fields found in pasted documents", async () => {
    fakeTablesServer();
    renderConsole(ROUTES, "/tables/new");
    fireEvent.change(screen.getByLabelText("Table name"), { target: { value: "orders" } });
    fireEvent.change(screen.getByLabelText("Detect from JSON"), {
      target: { value: '{"_type":"order","total":12.5,"note":"rush"}' },
    });
    fireEvent.click(screen.getByRole("button", { name: "Detect fields" }));

    expect(
      await screen.findByText("2 fields were added, from documents of 1 document type.")
    ).toBeTruthy();
    expect(screen.getByLabelText("Document type")).toHaveProperty("value", "order");
    expect(
      screen.getAllByLabelText("Field name").map((input) => (input as HTMLInputElement).value)
    ).toEqual(["total", "note"]);

    fireEvent.change(screen.getByLabelText("Detect from JSON"), { target: { value: "nope" } });
    fireEvent.click(screen.getByRole("button", { name: "Detect fields" }));
    expect((await screen.findByRole("alert")).textContent).toContain("No documents were found");
  });

  it("says how often each field was seen, with an example value", async () => {
    fakeTablesServer();
    renderConsole(ROUTES, "/tables/new");
    fireEvent.change(screen.getByLabelText("Detect from JSON"), {
      target: {
        value: [
          '{"_type":"order","total":12.5,"note":null}',
          '{"_type":"order","total":3,"note":"rush"}',
          '{"_type":"order","total":4}',
          '{"_type":"refund","amount":1}',
        ].join("\n"),
      },
    });
    fireEvent.click(screen.getByRole("button", { name: "Detect fields" }));
    expect(
      await screen.findByText("3 fields were added, from documents of 2 document types.")
    ).toBeTruthy();
    const found = screen.getByRole("table", { name: "Fields found" });
    const row = (name: string) =>
      within(found).getByText(name, { selector: "span" }).closest("tr") as HTMLElement;
    expect(row("total").textContent).toContain("3 of 3 documents");
    expect(row("total").textContent).toContain("12.5");
    expect(row("note").textContent).toContain("2 of 3 documents");
    expect(row("note").textContent).toContain("rush");
    expect(row("amount").textContent).toContain("1 of 1 document");
    expect(row("amount").textContent).toContain("refund");
  });

  it("replaces one document type's fields with the fields of pasted documents", async () => {
    fakeTablesServer();
    renderConsole(ROUTES, "/tables/new");
    fireEvent.change(screen.getByLabelText("Detect from JSON"), {
      target: { value: '{"_type":"order","total":12.5,"note":"rush"}' },
    });
    fireEvent.click(screen.getByRole("button", { name: "Detect fields" }));
    await screen.findByText(/2 fields were added/);

    fireEvent.click(
      screen.getByRole("button", { name: "Import from JSON into the fields of order" })
    );
    const box = screen.getByLabelText("Import fields of order from JSON");
    fireEvent.change(box, { target: { value: "[]" } });
    fireEvent.click(screen.getByRole("button", { name: "Replace fields" }));
    expect(screen.getByText(/No documents were found/)).toBeTruthy();
    expect(box.getAttribute("aria-invalid")).toBe("true");

    fireEvent.change(box, { target: { value: '{"sku":"a-1","qty":2}' } });
    fireEvent.click(screen.getByRole("button", { name: "Replace fields" }));
    expect(
      screen.getAllByLabelText("Field name").map((input) => (input as HTMLInputElement).value)
    ).toEqual(["sku", "qty"]);
    expect(screen.getByLabelText("Document type")).toHaveProperty("value", "order");
    expect(screen.queryByLabelText("Import fields of order from JSON")).toBeNull();
  });

  it("shows the same schema as JSON, and refuses to go back with JSON the form cannot show", async () => {
    fakeTablesServer();
    renderConsole(ROUTES, "/tables/new");
    fireEvent.change(screen.getByLabelText("Table name"), { target: { value: "orders" } });
    fireEvent.click(screen.getByRole("button", { name: "Add document type" }));
    fireEvent.change(screen.getByLabelText("Document type"), { target: { value: "order" } });

    const edit = screen.getByRole("switch", { name: "Edit as JSON" });
    fireEvent.click(edit);
    const editor = screen.getByLabelText("Schema as JSON") as HTMLTextAreaElement;
    expect(JSON.parse(editor.value)).toEqual({
      document_schemas: { order: { schema: { type: "object" } } },
    });

    fireEvent.change(editor, { target: { value: '{"document_schemas":[]}' } });
    fireEvent.click(edit);
    expect(screen.getByLabelText("Schema as JSON")).toBeTruthy();
    expect(screen.getByText(/cannot show "document_schemas"/)).toBeTruthy();

    fireEvent.change(screen.getByLabelText("Schema as JSON"), {
      target: { value: '{"document_schemas":{"invoice":{"schema":{"type":"object"}}}}' },
    });
    fireEvent.click(edit);
    expect(screen.getByLabelText("Document type")).toHaveProperty("value", "invoice");
  });

  it("creates a time-series table from its fields", async () => {
    const server = fakeTablesServer();
    renderConsole(ROUTES, "/tables/new");
    fireEvent.click(screen.getByRole("radio", { name: "A time-series table" }));
    fireEvent.change(screen.getByLabelText("Table name"), { target: { value: "readings" } });
    // The schema and indexes steps belong to an empty table.
    expect(screen.queryByRole("button", { name: "Add document type" })).toBeNull();
    fireEvent.change(screen.getByLabelText("Measurement"), { target: { value: "humidity" } });
    expect(screen.getByText("Generated schema and indexes")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Create table" }));

    await waitFor(() => expect(address()).toBe("/tables/readings"));
    const body = server.sent("POST", "/db/v1/tables/readings")[0]?.body as {
      schema: { default_type: string; document_schemas: Record<string, unknown> };
      indexes: Record<string, unknown>;
    };
    expect(body.schema.default_type).toBe("reading");
    expect(JSON.stringify(body.schema)).toContain("humidity");
    expect(Object.keys(body.indexes).length).toBeGreaterThan(0);
  });

  it("says what is wrong with time-series fields that cannot be used", () => {
    fakeTablesServer();
    renderConsole(ROUTES, "/tables/new");
    fireEvent.click(screen.getByRole("radio", { name: "A time-series table" }));
    fireEvent.change(screen.getByLabelText("Table name"), { target: { value: "readings" } });
    fireEvent.change(screen.getByLabelText("Dimension"), { target: { value: "observed_at" } });
    expect(screen.getAllByText(/three different names/).length).toBeGreaterThan(0);
    expectHeld(screen.getByRole("button", { name: "Create table" }));
  });

  it("says a table of that name exists, and keeps the form", async () => {
    fakeTablesServer({ orders: {} });
    renderConsole(ROUTES, "/tables/new");
    fireEvent.change(screen.getByLabelText("Table name"), { target: { value: "orders" } });
    fireEvent.click(screen.getByRole("button", { name: "Create table" }));

    expect(await screen.findByText("A table with this name already exists.")).toBeTruthy();
    expect(address()).toBe("/tables/new");
    expect(screen.getByLabelText("Table name")).toHaveProperty("value", "orders");
  });

  it("shows the button disabled, with who can use it, to a person who may not create", () => {
    auth.tableAdmin = false;
    fakeTablesServer();
    renderConsole(ROUTES, "/tables/new");
    fireEvent.change(screen.getByLabelText("Table name"), { target: { value: "orders" } });
    expect(screen.getByRole("button", { name: "Create table" })).toHaveProperty("disabled", true);
    expect(
      screen.getByText("Only a person with the Admin permission on all tables can create a table.")
    ).toBeTruthy();
  });
});

describe("Overview", () => {
  it("shows the table's facts and its indexes, and where its actions lead", async () => {
    fakeTablesServer({
      orders: {
        description: "Orders of this year.",
        documents: [{ id: 1 }, { id: 2 }, { id: 3 }],
        schema: ARTICLE_SCHEMA,
        shards: 2,
        indexes: {
          full_text_index_v2: { type: "full_text" },
          by_meaning: {
            type: "embeddings",
            embedder: { provider: "ollama", model: "all-minilm" },
          },
        },
      },
    });
    renderConsole(ROUTES, "/tables/orders");

    expect(await screen.findByRole("heading", { level: 1, name: "orders" })).toBeTruthy();
    const fact = (label: string) =>
      (screen.getByText(label, { selector: "dt" }).nextElementSibling as HTMLElement).textContent;
    expect(fact("Description")).toBe("Orders of this year.");
    await waitFor(() => expect(fact("Documents")).toBe("3"));
    expect(fact("Shards")).toBe("2");
    expect(fact("Schema")).toBe("1 document type, version 2");
    const retrieval = screen.getByRole("table", { name: "Retrieval" });
    for (const [name, href] of [
      ["Search", "/tables/orders/search"],
      ["Ask", "/tables/orders/ask"],
      ["Eval sets", "/tables/orders/evals"],
      ["Graph index", "/tables/orders/graph-index"],
    ]) {
      expect(within(retrieval).getByRole("link", { name }).getAttribute("href")).toBe(href);
    }
    expect(within(rowIn(retrieval, "Search")).getByText("Ready")).toBeTruthy();
    expect(within(rowIn(retrieval, "Graph index")).getByText("Needs a graph index")).toBeTruthy();
    expect(screen.getByRole("button", { name: "Copy table name" })).toBeTruthy();

    expect(screen.getByRole("link", { name: "Upload documents" }).getAttribute("href")).toBe(
      "/tables/orders/documents/upload"
    );
    expect(screen.getByRole("link", { name: "Settings" }).getAttribute("href")).toBe(
      "/tables/orders/settings"
    );

    const indexes = await screen.findByRole("table", { name: "Indexes" });
    expect(within(indexes).getByRole("link", { name: "by_meaning" }).getAttribute("href")).toBe(
      "/tables/orders/indexes/by_meaning"
    );
    expect(within(indexes).getByText("Vector")).toBeTruthy();
    expect(within(indexes).getByText("Full-text")).toBeTruthy();
  });

  it("says what each retrieval page still needs", async () => {
    fakeTablesServer({ orders: { documents: [{ id: 1 }] } });
    renderConsole(ROUTES, "/tables/orders");
    const retrieval = await screen.findByRole("table", { name: "Retrieval" });
    for (const name of ["Search", "Ask", "Eval sets", "Graph index"]) {
      const row = rowIn(retrieval, name);
      expect(within(row).getByText("Setup needed")).toBeTruthy();
      expect(within(row).getByText("Needs an index")).toBeTruthy();
    }
  });

  it("says a rebuild is running, and from which version to which", async () => {
    fakeTablesServer({
      orders: {
        schema: ARTICLE_SCHEMA,
        migration: { state: "rebuilding", read_schema: { version: 1 } },
      },
    });
    renderConsole(ROUTES, "/tables/orders");
    expect(
      await screen.findByText(
        "Rebuilding from version 1 to 2. Searches use version 1 until it is done."
      )
    ).toBeTruthy();
    expect(screen.getAllByText("Rebuilding").length).toBeGreaterThan(0);
  });

  it("says the table is not found, with the way back", async () => {
    fakeTablesServer();
    renderConsole(ROUTES, "/tables/gone");
    expect(await screen.findByRole("heading", { level: 1, name: "Table not found" })).toBeTruthy();
    expect(screen.getByRole("link", { name: "Back to tables" }).getAttribute("href")).toBe("/");
  });

  it("shows one notice in place of a table the person may not read", async () => {
    const server = fakeTablesServer({ orders: {} });
    server.override(({ path }) =>
      path.startsWith("/db/v1/tables/orders")
        ? { status: 403, body: { error: "forbidden" } }
        : undefined
    );
    renderConsole(ROUTES, "/tables/orders");
    expect(
      await screen.findByText(
        "Your account may not read this table. Ask an administrator for the Read permission on it."
      )
    ).toBeTruthy();
    expect(screen.getByRole("heading", { level: 1, name: "Table" })).toBeTruthy();
    expect(screen.queryByRole("link", { name: "Settings" })).toBeNull();
  });
});

describe("Table settings", () => {
  it("saves a changed schema, and holds Save until something changed", async () => {
    const server = fakeTablesServer({ orders: { schema: ARTICLE_SCHEMA } });
    renderConsole(ROUTES, "/tables/orders/settings");

    const save = await screen.findByRole("button", { name: "Save schema" });
    expect(save).toHaveProperty("disabled", true);
    expect(screen.getByLabelText("Document type")).toHaveProperty("value", "article");

    fireEvent.click(screen.getByRole("button", { name: "Add field" }));
    const names = screen.getAllByLabelText("Field name");
    fireEvent.change(names[names.length - 1] as HTMLElement, { target: { value: "summary" } });
    await waitFor(() => expect(save).toHaveProperty("disabled", false));
    fireEvent.click(save);

    await waitFor(() => expect(toast.success).toHaveBeenCalledWith("Schema saved"));
    expect(server.sent("PUT", "/db/v1/tables/orders/schema")[0]?.body).toEqual({
      default_type: "article",
      document_schemas: {
        article: {
          schema: {
            type: "object",
            properties: {
              title: { type: "string", "x-antfly-types": ["text"] },
              summary: { type: "string", "x-antfly-index": true },
            },
          },
        },
      },
    });
    await waitFor(() =>
      expect(screen.getByRole("button", { name: "Save schema" })).toHaveProperty("disabled", true)
    );
  });

  it("says why a schema cannot be saved, at the button", async () => {
    fakeTablesServer({ orders: { schema: ARTICLE_SCHEMA } });
    renderConsole(ROUTES, "/tables/orders/settings");
    await screen.findByRole("button", { name: "Save schema" });
    fireEvent.click(screen.getByRole("button", { name: "Add document type" }));
    expect(
      screen.getByText("Enter a name for every document type, or remove the ones without one.")
    ).toBeTruthy();
    expect(screen.getByRole("button", { name: "Save schema" })).toHaveProperty("disabled", true);
  });

  it("adds the fields found in the table's documents", async () => {
    fakeTablesServer({
      orders: {
        schema: ARTICLE_SCHEMA,
        documents: [{ _type: "article", title: "a", views: 4 }],
      },
    });
    renderConsole(ROUTES, "/tables/orders/settings");
    fireEvent.click(await screen.findByRole("button", { name: "Detect from data" }));
    expect(
      await screen.findByText("1 field was added from 1 document of 1 document type.")
    ).toBeTruthy();
    const found = screen.getByRole("table", { name: "Fields found" });
    const row = (name: string) =>
      within(found).getByText(name, { selector: "span" }).closest("tr")?.textContent;
    expect(row("title")).toContain("Already there");
    expect(row("views")).toContain("Added");
    expect(
      screen.getAllByLabelText("Field name").map((input) => (input as HTMLInputElement).value)
    ).toEqual(["title", "views"]);
  });

  it("says why the documents could not be read for Detect from data, with a retry", async () => {
    const server = fakeTablesServer({
      orders: {
        schema: ARTICLE_SCHEMA,
        documents: [{ _type: "article", title: "a", views: 4 }],
      },
    });
    const state = { failing: true };
    server.override(({ method, path }) =>
      state.failing && method === "POST" && path.endsWith("/tables/orders/query")
        ? { status: 500, body: { error: "the shard is not ready" } }
        : undefined
    );
    renderConsole(ROUTES, "/tables/orders/settings");
    fireEvent.click(await screen.findByRole("button", { name: "Detect from data" }));
    expect(await screen.findByText("Unable to detect fields")).toBeTruthy();
    expect(
      screen.getByText("The table's documents could not be read. Try again in a moment.")
    ).toBeTruthy();
    state.failing = false;
    fireEvent.click(screen.getByRole("button", { name: "Retry" }));
    expect(
      await screen.findByText("1 field was added from 1 document of 1 document type.")
    ).toBeTruthy();
    expect(screen.queryByText("Unable to detect fields")).toBeNull();
  });

  it("says the server refused a schema, and keeps the form", async () => {
    const server = fakeTablesServer({ orders: { schema: ARTICLE_SCHEMA } });
    server.override(({ method }) => (method === "PUT" ? { status: 400 } : undefined));
    renderConsole(ROUTES, "/tables/orders/settings");
    await screen.findByRole("button", { name: "Save schema" });
    fireEvent.click(screen.getByRole("button", { name: "Add field" }));
    const names = screen.getAllByLabelText("Field name");
    fireEvent.change(names[names.length - 1] as HTMLElement, { target: { value: "summary" } });
    fireEvent.click(screen.getByRole("button", { name: "Save schema" }));
    expect(
      await screen.findByText(
        "The server did not accept this schema. Check its document types and fields."
      )
    ).toBeTruthy();
    expect(screen.getAllByLabelText("Field name")).toHaveLength(2);
  });

  it("drops the table only after its name is typed, and returns to Tables", async () => {
    const server = fakeTablesServer({ orders: { schema: ARTICLE_SCHEMA } });
    renderConsole(ROUTES, "/tables/orders/settings");
    fireEvent.click(await screen.findByRole("button", { name: "Drop table" }));

    const dialog = await screen.findByRole("alertdialog");
    expect(within(dialog).getByText("Drop table orders?")).toBeTruthy();
    expect(
      within(dialog).getByText(
        "The table's documents and indexes are deleted. This cannot be undone."
      )
    ).toBeTruthy();
    const confirm = within(dialog).getByRole("button", { name: "Drop table" });
    expect(confirm).toHaveProperty("disabled", true);
    fireEvent.change(within(dialog).getByRole("textbox"), { target: { value: "order" } });
    expect(confirm).toHaveProperty("disabled", true);
    fireEvent.change(within(dialog).getByRole("textbox"), { target: { value: "orders" } });
    fireEvent.click(confirm);

    await waitFor(() => expect(address()).toBe("/"));
    expect(server.sent("DELETE", "/db/v1/tables/orders")).toHaveLength(1);
    expect(server.tables.has("orders")).toBe(false);
    expect(toast.success).toHaveBeenCalledWith("Table dropped");
  });

  describe("when it is not known whether a change was applied", () => {
    const UNKNOWN = {
      status: 503,
      body: { error: "outcome unknown" },
      headers: { "X-Antfly-Raft-Mutation-Outcome": "unknown-v1" },
    };

    async function confirmDrop() {
      fireEvent.click(await screen.findByRole("button", { name: "Drop table" }));
      const dialog = await screen.findByRole("alertdialog");
      fireEvent.change(within(dialog).getByRole("textbox"), { target: { value: "orders" } });
      fireEvent.click(within(dialog).getByRole("button", { name: "Drop table" }));
    }

    it("says so after a drop, offers no drop, and shows the table gone after Retry", async () => {
      const server = fakeTablesServer({ orders: { schema: ARTICLE_SCHEMA } });
      // The server dropped the table and could not say so.
      server.override(({ method }) => {
        if (method !== "DELETE") return undefined;
        server.tables.delete("orders");
        return UNKNOWN;
      });
      renderConsole(ROUTES, "/tables/orders/settings");
      await confirmDrop();

      expect(await screen.findByText("Unable to tell whether the table was dropped")).toBeTruthy();
      expect(
        screen.getByText(
          "It is not known whether this table was dropped. Retry to read the table again and see whether it is still here."
        )
      ).toBeTruthy();
      expect(screen.queryByRole("button", { name: "Drop table" })).toBeNull();
      expect(toast.error).not.toHaveBeenCalled();
      expect(address()).toBe("/tables/orders/settings");

      fireEvent.click(screen.getByRole("button", { name: "Retry" }));
      expect(await screen.findByText("Table not found")).toBeTruthy();
      expect(server.sent("DELETE", "/db/v1/tables/orders")).toHaveLength(1);
    });

    it("shows the table's settings again after Retry when the table is still there", async () => {
      const server = fakeTablesServer({ orders: { schema: ARTICLE_SCHEMA } });
      server.override(({ method }) => (method === "DELETE" ? UNKNOWN : undefined));
      renderConsole(ROUTES, "/tables/orders/settings");
      await confirmDrop();

      fireEvent.click(await screen.findByRole("button", { name: "Retry" }));
      expect(await screen.findByRole("button", { name: "Drop table" })).toBeTruthy();
      expect(screen.queryByText("Unable to tell whether the table was dropped")).toBeNull();
      expect(server.sent("DELETE", "/db/v1/tables/orders")).toHaveLength(1);
    });

    async function saveChangedSchema() {
      await screen.findByRole("button", { name: "Save schema" });
      fireEvent.click(screen.getByRole("button", { name: "Add field" }));
      const names = screen.getAllByLabelText("Field name");
      fireEvent.change(names[names.length - 1] as HTMLElement, { target: { value: "summary" } });
      fireEvent.click(screen.getByRole("button", { name: "Save schema" }));
    }

    it("holds Save after a save, and keeps the form when Retry finds the schema unchanged", async () => {
      const server = fakeTablesServer({ orders: { schema: ARTICLE_SCHEMA } });
      server.override(({ method }) => (method === "PUT" ? UNKNOWN : undefined));
      renderConsole(ROUTES, "/tables/orders/settings");
      await saveChangedSchema();

      expect(
        await screen.findByText(
          "It is not known whether the schema was saved. Retry to read the table again and see the schema it holds."
        )
      ).toBeTruthy();
      expect(screen.getByRole("button", { name: "Save schema" })).toHaveProperty("disabled", true);

      fireEvent.click(screen.getByRole("button", { name: "Retry" }));
      await waitFor(() =>
        expect(toast.info).toHaveBeenCalledWith(
          "The schema was not saved. Your changes are still in the form."
        )
      );
      expect(screen.getAllByLabelText("Field name")).toHaveLength(2);
      expect(screen.getByRole("button", { name: "Save schema" })).toHaveProperty("disabled", false);
      expect(server.sent("PUT", "/db/v1/tables/orders/schema")).toHaveLength(1);
    });

    it("shows the schema the table holds when Retry finds it changed", async () => {
      const server = fakeTablesServer({ orders: { schema: ARTICLE_SCHEMA } });
      // The server saved the schema and could not say so.
      server.override(({ method, body }) => {
        if (method !== "PUT") return undefined;
        const table = server.tables.get("orders");
        if (table) table.schema = { ...(body as Record<string, unknown>), version: 3 };
        return UNKNOWN;
      });
      renderConsole(ROUTES, "/tables/orders/settings");
      await saveChangedSchema();

      fireEvent.click(await screen.findByRole("button", { name: "Retry" }));
      await waitFor(() =>
        expect(toast.info).toHaveBeenCalledWith("The form shows the schema the table holds now.")
      );
      expect(
        screen.getAllByLabelText("Field name").map((input) => (input as HTMLInputElement).value)
      ).toEqual(["title", "summary"]);
      expect(screen.getByRole("button", { name: "Save schema" })).toHaveProperty("disabled", true);
      expect(server.sent("PUT", "/db/v1/tables/orders/schema")).toHaveLength(1);
    });
  });

  it("shows its controls disabled, with who can use them, to a person who may not change the table", async () => {
    auth.tableAdmin = false;
    fakeTablesServer({ orders: { schema: ARTICLE_SCHEMA } });
    renderConsole(ROUTES, "/tables/orders/settings");
    expect(await screen.findByRole("button", { name: "Drop table" })).toHaveProperty(
      "disabled",
      true
    );
    expect(
      screen.getAllByText("Only a person with the Admin permission on this table can change it.")
    ).toHaveLength(2);
    // The schema section keeps its form, with its values shown and its controls disabled.
    expect(screen.getByRole("button", { name: "Save schema" })).toHaveProperty("disabled", true);
    const type = screen.getByLabelText("Document type") as HTMLInputElement;
    expect(type.value).toBe("article");
    expect(type.matches(":disabled")).toBe(true);
    expect(screen.getByRole("button", { name: "Detect from data" }).matches(":disabled")).toBe(
      true
    );
  });

  it("opens a schema the form cannot show as JSON", async () => {
    fakeTablesServer({
      orders: {
        schema: {
          version: 1,
          document_schemas: {
            a: { schema: { type: "object", properties: { tags: { type: ["string", "null"] } } } },
          },
        },
      },
    });
    renderConsole(ROUTES, "/tables/orders/settings");
    const editor = (await screen.findByLabelText("Schema as JSON")) as HTMLTextAreaElement;
    expect(JSON.parse(editor.value).document_schemas.a.schema.properties.tags.type).toEqual([
      "string",
      "null",
    ]);
    expect(screen.getByRole("button", { name: "Save schema" })).toHaveProperty("disabled", true);
  });
});

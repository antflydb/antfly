import { AntflyClient } from "@antfly/sdk";
import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { readWriteRecord, writeRecordKey } from "@/lib/graph-query";
import { renderConsole } from "@/test-support/console";
import { fakeTablesServer } from "@/test-support/fake-tables";
import { CreateGraphPage } from "./CreateGraphPage";
import { GraphPage } from "./GraphPage";
import { GraphQueryPage } from "./GraphQueryPage";
import { GraphSettingsPage } from "./GraphSettingsPage";
import { GraphsPage } from "./GraphsPage";

vi.mock("@/hooks/use-auth", () => ({
  useAuth: () => ({ hasPermission: () => true, credentials: null, user: { username: "admin" } }),
}));
const client = vi.hoisted(() => ({ current: null as unknown }));
vi.mock("@/hooks/use-api-config", () => ({
  useApiConfig: () => ({ apiUrl: "/db/v1" }),
  useApi: () => client.current,
}));

beforeAll(() => {
  globalThis.ResizeObserver ??= class {
    observe() {}
    unobserve() {}
    disconnect() {}
  };
  Element.prototype.scrollIntoView ??= () => {};
  Element.prototype.hasPointerCapture ??= () => false;
});

beforeEach(() => {
  localStorage.clear();
  client.current = new AntflyClient({ baseUrl: "http://antfly.test/db/v1" });
});

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
});

const ROUTES = {
  "/graphs": <GraphsPage />,
  "/graphs/new": <CreateGraphPage />,
  "/graphs/:graphName": <GraphPage />,
  "/graphs/:graphName/settings": <GraphSettingsPage />,
  "/graph-query": <GraphQueryPage />,
};

const DEFINITION = {
  labels: [{ name: "Paper", table: "papers" }],
  relationships: [
    {
      name: "CITES",
      index: "citations",
      source_label: "Paper",
      target_label: "Paper",
      stored_type: "cites",
    },
  ],
};

function address(): string {
  return screen.getByTestId("address").textContent ?? "";
}

type Query = { query: string; write_request_id?: string };

/** A server that keeps graphs in memory and answers their queries from `answer`. */
function server(
  initial: Record<string, unknown> = { citations: DEFINITION },
  answer: (graph: string, body: Query) => { status: number; body: unknown } | undefined = () =>
    undefined
) {
  const graphs = new Map(
    Object.entries(initial).map(([name, definition], at) => [
      name,
      { graph_id: `${at + 1}`, revision: "1", name, definition },
    ])
  );
  const queries: Array<{ graph: string; body: Query }> = [];
  const state = { conflict: false };
  const fake = fakeTablesServer({
    papers: {
      indexes: { full_text_index_v0: { type: "full_text" }, citations: { type: "graph" } },
      schema: {
        document_schemas: { paper: { schema: { type: "object", properties: { title: {} } } } },
      },
    },
  });
  fake.override(({ method, path, body }) => {
    const url = new URL(path, "http://antfly.test");
    if (url.pathname === "/db/v1/graphs") return { status: 200, body: [...graphs.values()] };
    const query = url.pathname.match(/^\/db\/v1\/graphs\/([^/]+)\/query$/);
    if (query?.[1]) {
      const graph = decodeURIComponent(query[1]);
      queries.push({ graph, body: body as Query });
      const explain = /^EXPLAIN/i.test((body as Query).query);
      return (
        answer(graph, body as Query) ?? {
          status: 200,
          body: {
            wire_version: 1,
            columns: ["n"],
            rows: explain
              ? []
              : [
                  [
                    {
                      type: "node",
                      value: {
                        identity: { table: "papers", key: "paper-a" },
                        labels: ["Paper"],
                        properties: { type: "map", value: {} },
                      },
                    },
                  ],
                ],
            plan: [{ operation: "match" }],
            read_only: true,
            stats: { explored_edges: 0, mutations: 0 },
            graph_incarnation: "1",
            graph_revision: "1",
            complete: true,
          },
        }
      );
    }
    const match = url.pathname.match(/^\/db\/v1\/graphs\/([^/]+)$/);
    if (!match?.[1]) return undefined;
    const name = decodeURIComponent(match[1]);
    const held = graphs.get(name);
    if (method === "GET") return held ? { status: 200, body: held } : { status: 404, body: {} };
    if (method === "POST") {
      if (held) return { status: 409, body: { error: "exists" } };
      const created = { graph_id: "9", revision: "1", name, definition: body };
      graphs.set(name, created as never);
      return { status: 201, body: created };
    }
    if (method === "PUT") {
      if (!held) return { status: 404, body: {} };
      const update = body as { expected_revision: string; definition: unknown };
      if (state.conflict || update.expected_revision !== held.revision) {
        return { status: 409, body: { error: "revision changed" } };
      }
      const next = {
        ...held,
        revision: String(Number(held.revision) + 1),
        definition: update.definition,
      };
      graphs.set(name, next as never);
      return { status: 200, body: next };
    }
    if (method === "DELETE") {
      graphs.delete(name);
      return { status: 204 };
    }
    return undefined;
  });
  return { fake, graphs, queries, state };
}

describe("Graphs", () => {
  it("lists the graphs, and each row opens its graph", async () => {
    server();
    renderConsole(ROUTES, "/graphs");
    const table = await screen.findByRole("table", { name: "Graphs" });
    const row = within(table).getAllByRole("row")[1];
    expect(row?.textContent).toBe("citations111");
    expect(within(table).getByRole("link", { name: "citations" }).getAttribute("href")).toBe(
      "/graphs/citations"
    );
  });

  it("says what a graph is for when there are none", async () => {
    server({});
    renderConsole(ROUTES, "/graphs");
    expect(await screen.findByText(/No graphs yet\./)).toBeTruthy();
    expect(screen.getByRole("link", { name: "Create graph" }).getAttribute("href")).toBe(
      "/graphs/new"
    );
  });

  it("shows one notice to a person who may not read graphs", async () => {
    const denied = fakeTablesServer({});
    denied.override(({ path }) =>
      path.endsWith("/db/v1/graphs") ? { status: 403, body: { error: "denied" } } : undefined
    );
    renderConsole(ROUTES, "/graphs");
    expect(await screen.findByText(/may not read this instance's graphs/)).toBeTruthy();
    expect(screen.queryByRole("link", { name: "Create graph" })).toBeNull();
  });
});

describe("Create graph", () => {
  it("shows one notice in place of the form to a person who may not read graphs", async () => {
    const denied = fakeTablesServer({});
    denied.override(({ path }) =>
      path.endsWith("/db/v1/graphs") ? { status: 403, body: { error: "denied" } } : undefined
    );
    renderConsole(ROUTES, "/graphs/new");
    expect(await screen.findByText(/may not read this instance's graphs/)).toBeTruthy();
    expect(screen.queryByLabelText("Graph name")).toBeNull();
    expect(screen.queryByRole("button", { name: "Create graph" })).toBeNull();
  });

  it("creates a graph from the form and lands on its page", async () => {
    const { fake, graphs } = server({});
    renderConsole(ROUTES, "/graphs/new");
    const create = (await screen.findByRole("button", {
      name: "Create graph",
    })) as HTMLButtonElement;
    expect(create.disabled).toBe(true);
    fireEvent.change(screen.getByLabelText("Graph name"), { target: { value: "citations" } });
    expect(screen.getByText("Enter the document table of Document.")).toBeTruthy();
    fireEvent.change(screen.getByLabelText("Label"), { target: { value: "Paper" } });
    fireEvent.change(screen.getByLabelText("Document table"), { target: { value: "papers" } });
    fireEvent.click(screen.getByRole("button", { name: "Add relationship type" }));
    fireEvent.change(screen.getByLabelText("Relationship type"), { target: { value: "CITES" } });
    fireEvent.change(screen.getByLabelText("Source graph index"), {
      target: { value: "citations" },
    });
    fireEvent.change(screen.getByLabelText("Stored edge type"), { target: { value: "cites" } });
    expect(screen.getByText("Choose the source label and the target label of CITES.")).toBeTruthy();

    // The labels of a relationship type are chosen in the JSON, which holds the same values.
    fireEvent.click(screen.getByRole("switch", { name: "Edit as JSON" }));
    const editor = screen.getByRole("textbox", {
      name: "Definition as JSON",
    }) as HTMLTextAreaElement;
    const draft = JSON.parse(editor.value);
    draft.relationships[0].source_label = "Paper";
    draft.relationships[0].target_label = "Paper";
    fireEvent.change(editor, { target: { value: JSON.stringify(draft) } });
    fireEvent.click(screen.getByRole("switch", { name: "Edit as JSON" }));
    await waitFor(() => expect(create.disabled).toBe(false));
    fireEvent.click(create);
    await waitFor(() => expect(address()).toBe("/graphs/citations"));
    expect(graphs.get("citations")?.definition).toEqual(DEFINITION);
    expect(fake.sent("POST", "/db/v1/graphs/citations")).toHaveLength(1);
    expect(await screen.findByRole("heading", { level: 1, name: "citations" })).toBeTruthy();
  });

  it("says so when the name is taken, and keeps the form", async () => {
    server();
    renderConsole(ROUTES, "/graphs/new");
    await screen.findByRole("button", { name: "Create graph" });
    fireEvent.change(screen.getByLabelText("Graph name"), { target: { value: "citations" } });
    fireEvent.change(screen.getByLabelText("Document table"), { target: { value: "papers" } });
    fireEvent.click(screen.getByRole("button", { name: "Create graph" }));
    expect(
      await screen.findByText("This instance already has a graph with this name.")
    ).toBeTruthy();
    expect((screen.getByLabelText("Graph name") as HTMLInputElement).value).toBe("citations");
  });
});

describe("Graph", () => {
  it("shows the definition as facts, tables and JSON, and opens Graph query with the graph", async () => {
    server();
    renderConsole(ROUTES, "/graphs/citations");
    expect(await screen.findByRole("heading", { level: 1, name: "citations" })).toBeTruthy();
    expect(screen.getByText("(:`Paper`)-[:`CITES`]->(:`Paper`)")).toBeTruthy();
    const labels = screen.getByRole("table", { name: "Node labels" });
    expect(within(labels).getByRole("link", { name: "Paper" }).getAttribute("href")).toBe(
      "/tables/papers"
    );
    const types = screen.getByRole("table", { name: "Relationship types" });
    expect(within(types).getAllByRole("row")[1]?.textContent).toBe("CITESPaperPapercitationscites");
    expect(screen.getByRole("link", { name: "Query graph" }).getAttribute("href")).toBe(
      "/graph-query?graph=citations"
    );
  });

  it("checks whether the graph can be queried, and says what it found", async () => {
    const { queries } = server();
    renderConsole(ROUTES, "/graphs/citations");
    fireEvent.click(await screen.findByRole("button", { name: "Check graph" }));
    expect(await screen.findByText("Ready at revision 1. Every query checks again.")).toBeTruthy();
    expect(queries[0]?.body.query).toBe("MATCH ()-[r]->() RETURN r LIMIT 0");
  });

  it("says the graph is unavailable when the check is refused, without the server's words", async () => {
    server({ citations: DEFINITION }, () => ({
      status: 409,
      body: { code: "CatalogGenerationChanged", message: "The graph catalog changed." },
    }));
    renderConsole(ROUTES, "/graphs/citations");
    fireEvent.click(await screen.findByRole("button", { name: "Check graph" }));
    expect((await screen.findAllByText(/This graph cannot be queried now/)).length).toBeGreaterThan(
      0
    );
    expect(screen.getByText("Unavailable")).toBeTruthy();
    expect(screen.queryByText(/catalog changed/)).toBeNull();
  });

  it("says so when the instance has no graph with the name in the address", async () => {
    server();
    renderConsole(ROUTES, "/graphs/gone");
    expect(await screen.findByText("Graph not found")).toBeTruthy();
  });
});

describe("Graph settings", () => {
  it("saves a changed definition with the revision it was read at", async () => {
    const { fake, graphs } = server();
    renderConsole(ROUTES, "/graphs/citations/settings");
    const save = (await screen.findByRole("button", {
      name: "Save definition",
    })) as HTMLButtonElement;
    expect(save.disabled).toBe(true);
    fireEvent.change(screen.getByLabelText("Stored edge type"), {
      target: { value: "references" },
    });
    await waitFor(() => expect(save.disabled).toBe(false));
    fireEvent.click(save);
    await waitFor(() => expect(graphs.get("citations")?.revision).toBe("2"));
    expect(fake.sent("PUT", "/db/v1/graphs/citations")[0]?.body).toMatchObject({
      expected_revision: "1",
      definition: { relationships: [{ stored_type: "references" }] },
    });
    await waitFor(() =>
      expect(
        (screen.getByRole("button", { name: "Save definition" }) as HTMLButtonElement).disabled
      ).toBe(true)
    );
  });

  it("does not overwrite a definition that was changed elsewhere", async () => {
    const { state } = server();
    state.conflict = true;
    renderConsole(ROUTES, "/graphs/citations/settings");
    await screen.findByRole("button", { name: "Save definition" });
    fireEvent.change(screen.getByLabelText("Stored edge type"), {
      target: { value: "references" },
    });
    fireEvent.click(screen.getByRole("button", { name: "Save definition" }));
    expect(await screen.findByText(/was changed elsewhere while you were editing it/)).toBeTruthy();
    expect(screen.getByText("Reload the definition before saving.")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Reload definition" }));
    await waitFor(() =>
      expect((screen.getByLabelText("Stored edge type") as HTMLInputElement).value).toBe("cites")
    );
  });

  it("drops the graph after a confirmation that says no documents are deleted", async () => {
    const { graphs } = server();
    renderConsole(ROUTES, "/graphs/citations/settings");
    fireEvent.click(await screen.findByRole("button", { name: "Drop graph" }));
    const dialog = await screen.findByRole("alertdialog");
    expect(dialog.textContent).toContain("Drop graph citations?");
    expect(dialog.textContent).toContain("deletes no documents");
    fireEvent.click(within(dialog).getByRole("button", { name: "Drop graph" }));
    await waitFor(() => expect(address()).toBe("/graphs"));
    expect(graphs.has("citations")).toBe(false);
  });
});

describe("Graph query", () => {
  it("offers Create graph in place of the request when there are no graphs", async () => {
    server({});
    renderConsole(ROUTES, "/graph-query");
    expect(await screen.findByText(/This instance has no graphs to query/)).toBeTruthy();
    expect(screen.getByRole("link", { name: "Create graph" })).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Run query" })).toBeNull();
  });

  it("asks the server what the statement does, then runs it, and opens a node from the table", async () => {
    const { queries } = server();
    renderConsole(ROUTES, "/graph-query?graph=citations");
    fireEvent.click(await screen.findByRole("button", { name: "Run query" }));
    const rows = await screen.findByRole("table", { name: "Rows" });
    expect(queries.map((sent) => sent.body.query)).toEqual([
      "EXPLAIN MATCH (n) RETURN n LIMIT 25",
      "MATCH (n) RETURN n LIMIT 25",
    ]);
    // A statement that only reads is not recorded as a write.
    expect(queries[1]?.body.write_request_id).toBeUndefined();
    expect(address()).toContain("graph=citations");
    expect(address()).toContain("statement=MATCH");
    fireEvent.click(within(rows).getByRole("button", { name: ":Paper paper-a" }));
    expect(await screen.findByRole("heading", { name: "Node paper-a" })).toBeTruthy();
    expect(screen.getByRole("button", { name: "Expand neighbors" })).toBeTruthy();
  });

  it("records a write before it is sent, and holds other statements while its outcome is unknown", async () => {
    const { queries } = server({ citations: DEFINITION }, (_graph, body) => {
      if (/^EXPLAIN/i.test(body.query)) {
        return {
          status: 200,
          body: {
            wire_version: 1,
            columns: [],
            rows: [],
            read_only: false,
            stats: {},
            graph_incarnation: "1",
            graph_revision: "1",
            complete: true,
          },
        };
      }
      return { status: 503, body: { code: "Unavailable", message: "try later" } };
    });
    renderConsole(ROUTES, "/graph-query?graph=citations");
    await screen.findByRole("button", { name: "Run query" });
    fireEvent.change(screen.getByLabelText("Statement"), {
      target: { value: "CREATE (n:Paper {title: 'x'})" },
    });
    fireEvent.click(screen.getByRole("button", { name: "Run query" }));
    expect(await screen.findByText("This write was not confirmed")).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Retry" })).toBeNull();
    const id = queries[1]?.body.write_request_id ?? "";
    expect(id).toMatch(/^[0-9a-f]{32}$/);
    expect(readWriteRecord(writeRecordKey("/db/v1", "admin"))).toEqual({
      id,
      graph: "citations",
      disposition: "outcome_unknown",
    });
    expect(screen.getByText(new RegExp(`Its transaction is ${id}`))).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Run query" }));
    expect(queries).toHaveLength(2);
    expect(
      screen.getAllByText("Inspect the last write before running another statement.").length
    ).toBeGreaterThan(0);
  });

  it("restores the record of a write after the page is opened again", async () => {
    localStorage.setItem(
      writeRecordKey("/db/v1", "admin"),
      JSON.stringify({ id: "b".repeat(32), graph: "citations", disposition: "outcome_unknown" })
    );
    const { queries } = server();
    renderConsole(ROUTES, "/graph-query?graph=citations");
    expect(
      await screen.findByText(new RegExp(`Its transaction is ${"b".repeat(32)}`))
    ).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Run query" }));
    expect(queries).toHaveLength(0);
  });

  it("shows a refused statement's diagnostic as data and selects what it points at", async () => {
    server({ citations: DEFINITION }, () => ({
      status: 400,
      body: {
        code: "InvalidCypherSyntax",
        message: "unexpected Cypher token",
        span: { start: 27, end: 31 },
        write_outcome: "not_started",
      },
    }));
    renderConsole(ROUTES, "/graph-query?graph=citations");
    await screen.findByRole("button", { name: "Run query" });
    const statement = screen.getByLabelText("Statement") as HTMLTextAreaElement;
    fireEvent.change(statement, { target: { value: "MATCH (n) RETURN n LIMT 2" } });
    fireEvent.click(screen.getByRole("button", { name: "Run query" }));
    const alert = await screen.findByRole("alert");
    expect(alert.textContent).toContain("Unable to run this query");
    expect(alert.textContent).not.toContain("unexpected Cypher token");
    expect(screen.getByRole("group", { name: "Server diagnostic" }).textContent).toContain(
      "At line 1, column 20 of the statement."
    );
    // The page sent EXPLAIN in front, so the server's offsets are moved back by its length.
    await waitFor(() => expect(statement.selectionStart).toBe(19));
    expect(statement.selectionEnd).toBe(23);
  });

  it("is stacked, shows the graph's definition and offers its own statements as samples", async () => {
    const { queries } = server();
    const { container } = renderConsole(ROUTES, "/graph-query?graph=citations");
    await screen.findByRole("button", { name: "Run query" });
    expect(container.querySelector("[data-layout]")?.getAttribute("data-layout")).toBe("stacked");
    expect(screen.getByRole("heading", { name: "Definition of citations" })).toBeTruthy();
    expect(screen.getByRole("link", { name: "Change definition" }).getAttribute("href")).toBe(
      "/graphs/citations/settings"
    );
    const types = screen.getByRole("table", { name: "Relationship types" });
    expect(within(types).getByText("CITES")).toBeTruthy();
    expect(
      within(screen.getByRole("table", { name: "Node labels" })).getByText("papers")
    ).toBeTruthy();

    fireEvent.click(
      screen.getByRole("button", { name: "Load sample: Relationships of type CITES" })
    );
    const statement = screen.getByLabelText("Statement") as HTMLTextAreaElement;
    expect(statement.value).toBe(
      "MATCH (a:`Paper`)-[r:`CITES`]->(b:`Paper`) RETURN a, r, b LIMIT 25"
    );
    // A sample fills the statement in. It does not run it.
    expect(queries).toHaveLength(0);
  });

  it("explains and profiles a statement from buttons beside the run button", async () => {
    const { queries } = server();
    renderConsole(ROUTES, "/graph-query?graph=citations");
    await screen.findByRole("button", { name: "Run query" });
    expect(screen.queryByRole("button", { name: "More actions" })).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Explain statement" }));
    await waitFor(() => expect(address()).toContain("view=plan"));
    expect(await screen.findByRole("group", { name: "Plan" })).toBeTruthy();
    expect(queries.map((sent) => sent.body.query)).toEqual(["EXPLAIN MATCH (n) RETURN n LIMIT 25"]);

    fireEvent.click(screen.getByRole("button", { name: "Profile statement" }));
    await waitFor(() => expect(queries).toHaveLength(3));
    expect(queries[2]?.body.query).toBe("PROFILE MATCH (n) RETURN n LIMIT 25");
  });

  it("shows what ran as facts, copies the rows and reads the request and response as Raw", async () => {
    const writeText = vi.fn().mockResolvedValue(undefined);
    Object.defineProperty(navigator, "clipboard", { value: { writeText }, configurable: true });
    server();
    renderConsole(ROUTES, "/graph-query?graph=citations&view=raw");
    // The request can be read before it is sent.
    const request = await screen.findByRole("group", { name: "Request" });
    expect(
      JSON.parse(request.querySelector("pre")?.textContent ?? request.textContent ?? "")
    ).toEqual({ query: "MATCH (n) RETURN n LIMIT 25", parameters: {} });
    fireEvent.click(screen.getByRole("button", { name: "Run query" }));
    expect(await screen.findByRole("group", { name: "Response" })).toBeTruthy();
    expect(screen.getByText("Edges explored")).toBeTruthy();
    expect(screen.getByText("Changes")).toBeTruthy();
    fireEvent.click(screen.getByRole("radio", { name: "Table" }));
    fireEvent.click(await screen.findByRole("button", { name: "Copy rows" }));
    await waitFor(() => expect(writeText).toHaveBeenCalledWith("n\n:Paper paper-a"));
  });

  it("asks for a plan while a write is unresolved, and inspects the write from the header", async () => {
    localStorage.setItem(
      writeRecordKey("/db/v1", "admin"),
      JSON.stringify({ id: "b".repeat(32), graph: "citations", disposition: "outcome_unknown" })
    );
    const { queries } = server();
    renderConsole(ROUTES, "/graph-query?graph=citations");
    await screen.findByRole("button", { name: "Run query" });
    expect((screen.getByRole("button", { name: "Run query" }) as HTMLButtonElement).disabled).toBe(
      true
    );
    expect(
      (screen.getByRole("button", { name: "Profile statement" }) as HTMLButtonElement).disabled
    ).toBe(true);
    expect(
      (screen.getByRole("button", { name: "Inspect transaction" }) as HTMLButtonElement).disabled
    ).toBe(false);
    fireEvent.click(screen.getByRole("button", { name: "Explain statement" }));
    await waitFor(() => expect(queries).toHaveLength(1));
    expect(queries[0]?.body.query).toBe("EXPLAIN MATCH (n) RETURN n LIMIT 25");
  });

  it("adds a node's neighbors to the result in place", async () => {
    server();
    renderConsole(ROUTES, "/graph-query?graph=citations");
    fireEvent.click(await screen.findByRole("button", { name: "Run query" }));
    const rows = await screen.findByRole("table", { name: "Rows" });
    fireEvent.click(within(rows).getByRole("button", { name: ":Paper paper-a" }));
    fireEvent.click(await screen.findByRole("button", { name: "Expand neighbors" }));
    expect(await screen.findByText(/Up to 50 rows of neighbors were added/)).toBeTruthy();
    // The rows of the query stay, and are not marked as an earlier result.
    expect(screen.getByRole("table", { name: "Rows" })).toBe(rows);
    expect((screen.getByRole("button", { name: "Run query" }) as HTMLButtonElement).disabled).toBe(
      false
    );
  });
});

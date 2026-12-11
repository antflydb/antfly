import { AntflyClient } from "@antfly/sdk";
import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { renderConsole } from "@/test-support/console";
import { fakeTablesServer } from "@/test-support/fake-tables";
import { GraphIndexPage } from "./GraphIndexPage";

vi.mock("@/hooks/use-auth", () => ({
  useAuth: () => ({ hasPermission: () => true, credentials: null }),
}));
const client = vi.hoisted(() => ({ current: null as unknown }));
vi.mock("@/hooks/use-api-config", () => ({
  useApiConfig: () => ({ apiUrl: "/db/v1" }),
  useApi: () => client.current,
}));
// The drawing has its own package. Here it stands as its counts, and each node as a button.
vi.mock("@antfly/graph", () => ({
  ForceGraph: ({
    data,
    onNodeClick,
  }: {
    data: { nodes: Array<{ id: string; label: string }>; edges: unknown[] };
    onNodeClick: (node: { id: string }) => void;
  }) => (
    <div data-testid="force-graph">
      {data.nodes.length} nodes / {data.edges.length} edges
      {data.nodes.map((node) => (
        <button key={node.id} type="button" onClick={() => onNodeClick(node)}>
          Node {node.label}
        </button>
      ))}
    </div>
  ),
}));

beforeAll(() => {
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
  client.current = new AntflyClient({ baseUrl: "http://antfly.test/db/v1" });
});

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
});

const ROUTES = { "/tables/:tableName/graph-index": <GraphIndexPage /> };

const PAPERS = {
  indexes: {
    full_text_index_v0: { type: "full_text" },
    graph_idx: { type: "graph", edge_types: [{ name: "cites" }, { name: "mentions" }] },
  },
  indexStatus: { graph_idx: { total_edges: 2, edge_types: { cites: 2 }, rebuilding: true } },
  documents: [{ title: "Alice's paper" }],
};

const EDGE = {
  from: { key: "alice" },
  to: { key: "bob" },
  direction: "out",
  type: "cites",
  weight: 0.8,
};

const NODES = {
  kind: "nodes",
  nodes: [
    {
      key: "bob",
      depth: 1,
      document: { title: "Bob's paper" },
      path: [{ key: "alice" }, { key: "bob" }],
      path_edges: [EDGE],
    },
  ],
  stats: { returned_items: 1, truncated: false },
};

function address(): string {
  return screen.getByTestId("address").textContent ?? "";
}

/** A server whose graph queries answer with `result`, and that keeps what it was asked. */
function graphServer(result: unknown = NODES, status = 200) {
  const server = fakeTablesServer({ papers: PAPERS });
  const asked: Array<Record<string, unknown>> = [];
  const state = { status, result };
  server.override(({ method, path, body }) => {
    const query = body as { graph_queries?: Record<string, unknown> } | undefined;
    if (method !== "POST" || !path.endsWith("/tables/papers/query") || !query?.graph_queries) {
      return undefined;
    }
    asked.push(query.graph_queries.explorer as Record<string, unknown>);
    if (state.status !== 200) return { status: state.status, body: { error: "secret detail" } };
    return {
      status: 200,
      body: { responses: [{ status: 200, graph_results: { explorer: state.result } }] },
    };
  });
  return { server, asked, state };
}

async function ready() {
  return (await screen.findByRole("button", { name: "Run query" })) as HTMLButtonElement;
}

describe("Graph index", () => {
  it("offers the table's graph index with its edge types, and holds the run button until a start key is given", async () => {
    const { asked } = graphServer();
    renderConsole(ROUTES, "/tables/papers/graph-index");
    const run = await ready();
    expect(run.disabled).toBe(true);
    expect(screen.getByText("Enter a start key.")).toBeTruthy();
    expect(
      screen.getByText("2 edges. This index is being rebuilt, so a result can be incomplete.")
    ).toBeTruthy();
    expect(screen.getByLabelText("cites (2)")).toBeTruthy();
    expect(screen.getByLabelText("mentions")).toBeTruthy();
    expect(screen.getByRole("link", { name: "View index" }).getAttribute("href")).toBe(
      "/tables/papers/indexes/graph_idx"
    );
    expect(
      screen.getByText("Run the query to see the documents it reaches and the edges between them.")
    ).toBeTruthy();
    expect(asked).toEqual([]);
  });

  it("traverses from a start key, keeps the request in the address, and lists nodes and edges", async () => {
    const { asked } = graphServer();
    renderConsole(ROUTES, "/tables/papers/graph-index");
    await ready();
    fireEvent.change(screen.getByLabelText("Start key"), { target: { value: "alice" } });
    fireEvent.click(screen.getByLabelText("cites (2)"));
    fireEvent.keyDown(screen.getByLabelText("Start key"), { key: "Enter", ctrlKey: true });

    const nodes = await screen.findByRole("table", { name: "Nodes" });
    expect(address()).toBe("/tables/papers/graph-index?index=graph_idx&start=alice&type=cites");
    expect(asked).toEqual([
      {
        index: "graph_idx",
        traverse: {
          start: { keys: ["alice"] },
          edge_types: ["cites"],
          include_documents: true,
          max_depth: 2,
          limit: 100,
          include_paths: true,
        },
      },
    ]);
    expect(within(nodes).getByText("alice (start)")).toBeTruthy();
    expect(within(nodes).getByText("Bob's paper")).toBeTruthy();
    const edges = screen.getByRole("table", { name: "Edges" });
    expect(within(edges).getByText("cites")).toBeTruthy();
    expect(within(edges).getByText("0.8")).toBeTruthy();
    expect(screen.getAllByText("2 nodes and 1 edge.").length).toBeGreaterThan(0);
  });

  it("draws the same result as a graph, keeps the view in the address, and opens a document", async () => {
    graphServer();
    renderConsole(ROUTES, "/tables/papers/graph-index?index=graph_idx&start=alice");
    await screen.findByRole("table", { name: "Nodes" });
    fireEvent.click(screen.getByRole("radio", { name: "Graph" }));
    expect((await screen.findByTestId("force-graph")).textContent).toContain("2 nodes / 1 edges");
    expect(address()).toBe("/tables/papers/graph-index?index=graph_idx&start=alice&view=graph");
    expect(screen.queryByRole("table", { name: "Nodes" })).toBeNull();

    fireEvent.click(screen.getByRole("button", { name: "Node Bob's paper" }));
    expect(screen.getByRole("heading", { name: "Bob's paper" })).toBeTruthy();
    expect(screen.getByRole("group", { name: "Document bob" }).textContent).toContain(
      "Bob's paper"
    );
    expect(screen.getByText("alice, then bob")).toBeTruthy();
  });

  it("asks for the best path between two keys", async () => {
    const { asked } = graphServer({
      kind: "paths",
      paths: [
        {
          path: {
            nodes: [{ key: "alice" }, { key: "bob" }],
            edges: [EDGE],
            objective: "min_weight_sum",
            weight_sum: 0.8,
            objective_value: 0.8,
            length: 1,
          },
        },
      ],
      stats: { returned_items: 1 },
    });
    renderConsole(
      ROUTES,
      "/tables/papers/graph-index?index=graph_idx&mode=path&start=alice&target=bob&objective=min_weight_sum&depth=4"
    );
    await screen.findByRole("table", { name: "Edges" });
    expect(asked[0]).toEqual({
      index: "graph_idx",
      shortest_path: {
        from: { key: "alice" },
        to: { key: "bob" },
        include_documents: true,
        max_depth: 4,
        objective: "min_weight_sum",
      },
    });
    expect((screen.getByLabelText("Target key") as HTMLInputElement).value).toBe("bob");
    expect(screen.getAllByText("1 path, 2 nodes and 1 edge.").length).toBeGreaterThan(0);
    // A path has no limit and returns its own path.
    expect(screen.queryByLabelText("Limit")).toBeNull();
  });

  it("loads sample keys, and uses one as the start key", async () => {
    const server = fakeTablesServer({
      papers: { ...PAPERS, documents: [{ title: "a" }, { title: "b" }] },
    });
    renderConsole(ROUTES, "/tables/papers/graph-index");
    await ready();
    fireEvent.click(screen.getByRole("button", { name: "Load sample keys" }));
    fireEvent.click(await screen.findByRole("button", { name: "Use key doc-1" }));
    expect((screen.getByLabelText("Start key") as HTMLInputElement).value).toBe("doc-1");
    expect(
      server.requests.filter((request) => request.path.endsWith("/tables/papers/query"))
    ).toHaveLength(1);
  });

  it("says a query reaches no documents", async () => {
    graphServer({ kind: "nodes", nodes: [], stats: { returned_items: 0, truncated: false } });
    renderConsole(ROUTES, "/tables/papers/graph-index?index=graph_idx&start=nobody");
    expect(await screen.findByText("This query reaches no documents.")).toBeTruthy();
    expect(screen.queryByRole("radio", { name: "Graph" })).toBeNull();
  });

  it("says the server refused a query, and runs it again on retry", async () => {
    const { state, asked } = graphServer(NODES, 400);
    renderConsole(ROUTES, "/tables/papers/graph-index?index=graph_idx&start=alice");
    expect(await screen.findByText("Unable to run this query")).toBeTruthy();
    expect(
      screen.getByText(
        "The server did not accept this query. Check the keys, the depth and the edge types."
      )
    ).toBeTruthy();
    expect(screen.queryByText(/secret detail/)).toBeNull();
    state.status = 200;
    fireEvent.click(screen.getByRole("button", { name: "Retry" }));
    await screen.findByRole("table", { name: "Nodes" });
    expect(asked).toHaveLength(2);
  });

  it("shows one sentence and Create index for a table with no graph index", async () => {
    fakeTablesServer({ docs: { indexes: { full_text_index_v0: { type: "full_text" } } } });
    renderConsole(ROUTES, "/tables/docs/graph-index");
    expect(
      await screen.findByText(
        "This table has no graph index. A graph index holds the edges between documents."
      )
    ).toBeTruthy();
    expect(screen.getByRole("link", { name: "Create index" }).getAttribute("href")).toBe(
      "/tables/docs/indexes/new"
    );
    expect(screen.queryByRole("button", { name: "Run query" })).toBeNull();
  });

  it("offers a retry when the table's indexes cannot be loaded", async () => {
    const server = fakeTablesServer({ papers: PAPERS });
    server.override(({ method, path }) =>
      method === "GET" && path.endsWith("/tables/papers/indexes") ? { status: 500 } : undefined
    );
    renderConsole(ROUTES, "/tables/papers/graph-index");
    expect(await screen.findByText("Unable to load this table's indexes")).toBeTruthy();
    await waitFor(() => expect(screen.queryByRole("button", { name: "Run query" })).toBeNull());
  });

  it("says a table is not there", async () => {
    fakeTablesServer({});
    renderConsole(ROUTES, "/tables/gone/graph-index");
    expect(await screen.findByRole("heading", { name: "Table not found" })).toBeTruthy();
  });
});

import type { GraphResult, IndexStatus } from "@antfly/sdk";
import { describe, expect, it } from "vitest";
import { ApiRequestError } from "@/lib/api-request";
import {
  defaultGraphForm,
  type GraphForm,
  graphErrorMessage,
  graphFailureData,
  graphIndexes,
  graphParams,
  graphRequestKey,
  graphSummary,
  nodeId,
  readGraphForm,
  readGraphView,
  requestOfForm,
  resultGraph,
  resultIsEmpty,
  shortKey,
} from "./graph-index";

const INDEXES = [
  {
    config: {
      name: "graph_idx",
      type: "graph",
      edge_types: [{ name: "cites" }, { name: "mentions" }],
    },
    status: { total_edges: 2, edge_types: { cites: 2 }, rebuilding: true },
  },
  { config: { name: "full_text_index_v0", type: "full_text" }, status: {} },
] as unknown as IndexStatus[];

const GRAPHS = graphIndexes(INDEXES);
const FORM: GraphForm = { ...defaultGraphForm("graph_idx"), startKey: " alice " };

describe("the graph indexes of a table", () => {
  it("are the indexes of the graph type, with their edge types and counts", () => {
    expect(GRAPHS).toEqual([
      {
        name: "graph_idx",
        edgeTypes: [
          { name: "cites", count: 2 },
          { name: "mentions", count: null },
        ],
        totalEdges: 2,
        rebuilding: true,
      },
    ]);
  });
});

describe("the request of a query to a graph index", () => {
  it("traverses from the start key, with documents and paths, and no weight unless one is set", () => {
    const { request, needs } = requestOfForm(FORM, GRAPHS);
    expect(needs).toBeNull();
    expect(request).toEqual({
      index: "graph_idx",
      traverse: {
        start: { keys: ["alice"] },
        edge_types: undefined,
        include_documents: true,
        max_depth: 2,
        limit: 100,
        include_paths: true,
      },
    });
    expect(JSON.stringify(request)).not.toContain("edge_weight");
  });

  it("asks for neighbors at a depth of one", () => {
    const { request } = requestOfForm({ ...FORM, mode: "neighbors", depth: "9" }, GRAPHS);
    expect(request).toMatchObject({ traverse: { max_depth: 1 } });
  });

  it("asks for the best path to a target, by the chosen measure", () => {
    const { request } = requestOfForm(
      {
        ...FORM,
        mode: "path",
        targetKey: "bob",
        depth: "40",
        minWeight: "0.5",
        edgeTypes: ["cites", "gone"],
        objective: "min_weight_sum",
      },
      GRAPHS
    );
    expect(request).toEqual({
      index: "graph_idx",
      shortest_path: {
        from: { key: "alice" },
        to: { key: "bob" },
        // A kind of edge the index does not hold is left out.
        edge_types: ["cites"],
        edge_weight: { min: 0.5 },
        include_documents: true,
        max_depth: 12,
        objective: "min_weight_sum",
      },
    });
  });

  it("says what is still needed", () => {
    const needs = (patch: Partial<GraphForm>) => requestOfForm({ ...FORM, ...patch }, GRAPHS).needs;
    expect(needs({ index: "gone" })).toBe("Choose a graph index.");
    expect(needs({ startKey: " " })).toBe("Enter a start key.");
    expect(needs({ mode: "path" })).toMatch(/^Enter a target key/);
    expect(needs({ minWeight: "-1" })).toMatch(/minimum weight/);
    expect(needs({ minWeight: "heavy" })).toMatch(/minimum weight/);
  });
});

describe("the address of a query to a graph index", () => {
  it("holds what differs from a new form, and is read back as the same form", () => {
    expect(graphParams(FORM).toString()).toBe("index=graph_idx&start=alice");
    const path: GraphForm = {
      ...FORM,
      startKey: "alice",
      mode: "path",
      targetKey: "bob",
      depth: "4",
      minWeight: "0.5",
      edgeTypes: ["cites"],
      objective: "max_weight_product",
    };
    const params = graphParams(path);
    expect(params.toString()).toBe(
      "index=graph_idx&mode=path&start=alice&target=bob&objective=max_weight_product&depth=4&weight=0.5&type=cites"
    );
    expect(readGraphForm(params)).toEqual(path);
    expect(graphRequestKey(params)).toBe(params.toString());

    const flat = { ...FORM, startKey: "alice", limit: "5", includePaths: false };
    expect(readGraphForm(graphParams(flat))).toEqual(flat);
  });

  it("holds no request without a start key, and reads the view", () => {
    expect(readGraphForm(new URLSearchParams("index=graph_idx"))).toBeNull();
    expect(readGraphView(new URLSearchParams("view=graph"))).toBe("graph");
    expect(readGraphView(new URLSearchParams("view=table"))).toBe("table");
    expect(readGraphView(new URLSearchParams("view=raw"))).toBe("raw");
    expect(readGraphView(new URLSearchParams(""))).toBe("graph");
  });
});

describe("the nodes and edges of a result", () => {
  it("draws the start, each document a traversal returned and the edges of their paths once", () => {
    const edge = {
      from: { key: "alice" },
      to: { key: "bob" },
      direction: "out",
      type: "cites",
      weight: 0.8,
    };
    const result = {
      kind: "nodes",
      nodes: [
        {
          key: "bob",
          depth: 1,
          document: { title: "Bob's paper" },
          path: [{ key: "alice" }, { key: "bob" }],
          path_edges: [edge],
        },
        {
          key: "carol",
          depth: 2,
          path: [{ key: "alice" }, { key: "bob" }, { key: "carol" }],
          path_edges: [
            edge,
            { ...edge, from: { key: "bob" }, to: { key: "carol" }, weight: undefined },
          ],
        },
      ],
      stats: { returned_items: 2, truncated: false },
    } as unknown as GraphResult;
    const graph = resultGraph(result, "alice");
    expect(
      graph.nodes.map((node) => [node.key, node.label, node.depth, node.start, node.returned])
    ).toEqual([
      ["alice", "alice", 0, true, false],
      ["bob", "Bob's paper", 1, false, true],
      ["carol", "carol", 2, false, true],
    ]);
    expect(graph.edges.map((item) => [item.source, item.target, item.type, item.weight])).toEqual([
      [nodeId({ key: "alice" }), nodeId({ key: "bob" }), "cites", 0.8],
      [nodeId({ key: "bob" }), nodeId({ key: "carol" }), "cites", 1],
    ]);
    expect(graphSummary(result, graph)).toBe("3 nodes and 2 edges.");
    expect(resultIsEmpty(result, graph)).toBe(false);
  });

  it("keeps two documents with the same key in different tables apart", () => {
    const result = {
      kind: "paths",
      paths: [
        {
          path: {
            nodes: [{ key: "shared" }, { key: "shared", table: "entities" }],
            edges: [
              {
                from: { key: "shared" },
                to: { key: "shared", table: "entities" },
                direction: "out",
                type: "mentions",
                weight: 1,
              },
            ],
            length: 1,
          },
        },
      ],
      stats: { returned_items: 1 },
    } as unknown as GraphResult;
    const graph = resultGraph(result, "shared");
    expect(graph.nodes).toHaveLength(2);
    expect(graph.edges).toHaveLength(1);
    expect(graph.nodes[1]?.label).toBe("entities/shared");
    expect(graphSummary(result, graph)).toBe("1 path, 2 nodes and 1 edge.");
  });

  it("names the documents on a path through another table by the path", () => {
    const result = {
      kind: "nodes",
      nodes: [
        {
          key: "carol",
          table: "entities",
          depth: 2,
          path: [
            { key: "alice" },
            { key: "bob", table: "entities" },
            { key: "carol", table: "entities" },
          ],
          path_edges: [
            {
              from: { key: "alice" },
              to: { key: "bob", table: "entities" },
              type: "mentions",
              weight: 1,
            },
            {
              from: { key: "bob", table: "entities" },
              to: { key: "carol", table: "entities" },
              type: "related",
              weight: 1,
            },
          ],
        },
      ],
      stats: { returned_items: 1, truncated: false },
    } as unknown as GraphResult;
    const graph = resultGraph(result, "alice");
    expect(graph.nodes).toHaveLength(3);
    expect(graph.edges).toHaveLength(2);
  });

  it("says a result with no documents is empty, and counts rows and aggregates", () => {
    const none = {
      kind: "nodes",
      nodes: [],
      stats: { returned_items: 0 },
    } as unknown as GraphResult;
    expect(resultIsEmpty(none, resultGraph(none, "alice"))).toBe(true);
    expect(resultIsEmpty(null, resultGraph(null, ""))).toBe(true);
    const rows = { kind: "bindings", rows: [{}, {}] } as unknown as GraphResult;
    expect(graphSummary(rows, resultGraph(rows, ""))).toBe("2 rows.");
  });

  it("shortens a long key in the middle", () => {
    expect(shortKey("short")).toBe("short");
    expect(shortKey("a-very-long-document-key-that-goes-on-and-on")).toBe(
      "a-very-long-...-on-and-on"
    );
  });
});

describe("what a failed request of Graph index says", () => {
  it("chooses a sentence by status and by what was asked", () => {
    expect(
      graphErrorMessage("query", new ApiRequestError("HTTP 400", 400, { error: "secret" }))
    ).toBe("The server did not accept this query. Check the keys, the depth and the edge types.");
    expect(graphErrorMessage("query", new ApiRequestError("HTTP 404", 404))).toBe(
      "This table or its graph index no longer exists."
    );
    expect(graphErrorMessage("query", new ApiRequestError("HTTP 500", 500))).toBe(
      "The query could not be run. Retry in a moment."
    );
    expect(graphErrorMessage("load", new ApiRequestError("HTTP 503", 503))).toBe(
      "The server is busy. Try again in a moment."
    );
  });

  it("shows what the server said when it refused a query, and nothing for a failure it did not explain", () => {
    expect(graphFailureData(new ApiRequestError("HTTP 400", 400, "invalid query request\n"))).toBe(
      "invalid query request"
    );
    expect(
      graphFailureData(
        new ApiRequestError("HTTP 400", 400, { status: 400, error: "no such index" })
      )
    ).toBe("no such index");
    expect(graphFailureData(new ApiRequestError("HTTP 500", 500, "boom"))).toBeNull();
    expect(graphFailureData(new ApiRequestError("HTTP 403", 403, "denied"))).toBeNull();
  });
});

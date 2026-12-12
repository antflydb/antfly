import { GraphExecutionError, type GraphValue } from "@antfly/sdk";
import { beforeEach, describe, expect, it } from "vitest";
import {
  cellText,
  collectGraph,
  defaultGraphQueryForm,
  entityJson,
  graphIndexPathForGraph,
  graphQueryFacts,
  graphQueryFailure,
  graphQueryRawRequest,
  graphQueryRequest,
  graphQuerySamples,
  graphQueryStatement,
  graphQuerySummary,
  graphRowsText,
  insertSuggestions,
  type NodeValue,
  neighborsRequest,
  readGraphQueryView,
  readWriteRecord,
  recordOfCommit,
  recordOfFailedWrite,
  sqlPathForGraph,
  storeWriteRecord,
  writeIsUnresolved,
  writeRecordKey,
  writeRecordNotice,
} from "./graph-query";

beforeEach(() => localStorage.clear());

const node = (key: string, labels = ["Doc"]): NodeValue => ({
  type: "node",
  value: {
    identity: { table: "docs", key },
    labels,
    properties: {
      type: "map",
      value: { count: { type: "integer", value: "9223372036854775807" } },
    },
  },
});
const edge = (source: string, target: string, type = "LINKS"): GraphValue => ({
  type: "relationship",
  value: {
    identity: { table: "docs", key: `${source}>${target}` },
    index: "links",
    type,
    source: { table: "docs", key: source },
    target: { table: "docs", key: target },
    ownership: "explicit",
    properties: { type: "map", value: {} },
  },
});

describe("the statement of a graph query", () => {
  it("drops a leading mode, past comments, and reads nothing else", () => {
    expect(graphQueryStatement("EXPLAIN MATCH (n) RETURN n")).toBe(" MATCH (n) RETURN n");
    expect(graphQueryStatement("/* a /* nested */ b */ // line\nprofile RETURN 1")).toBe(
      " RETURN 1"
    );
    expect(graphQueryStatement("MATCH (explain) RETURN explain")).toBe(
      "MATCH (explain) RETURN explain"
    );
    expect(graphQueryStatement("/* open EXPLAIN RETURN 1")).toBe("/* open EXPLAIN RETURN 1");
  });

  it("puts the mode of a header action in front, and reads the parameters", () => {
    const form = {
      ...defaultGraphQueryForm(),
      statement: "PROFILE RETURN $a",
      parameters: '{"a":1}',
    };
    expect(graphQueryRequest(form, "run").request).toEqual({
      query: "PROFILE RETURN $a",
      parameters: { a: 1 },
    });
    expect(graphQueryRequest(form, "explain").request?.query).toBe("EXPLAIN  RETURN $a");
    expect(graphQueryRequest({ ...form, statement: " " }, "run").needs).toBe("Enter a statement.");
    expect(graphQueryRequest({ ...form, parameters: "[1]" }, "run").needs).toBe(
      "The parameters must be a JSON object."
    );
    expect(graphQueryRequest({ ...form, parameters: "{" }, "run").needs).toBe(
      "The parameters are not JSON."
    );
  });

  it("sends typed parameters as one map value", () => {
    const typed = {
      ...defaultGraphQueryForm(),
      typed: true,
      parameters: '{"type":"map","value":{}}',
    };
    expect(graphQueryRequest(typed, "run").request).toEqual({
      query: typed.statement,
      typed_parameters: { type: "map", value: {} },
    });
    expect(graphQueryRequest({ ...typed, parameters: "{}" }, "run").needs).toContain(
      "one map value"
    );
  });

  it("reads a node again with its neighbors by its first label and its key", () => {
    const request = neighborsRequest(node("a", ["My`Label"]));
    expect(request.query).toContain("MATCH (n:`My``Label`)");
    expect(request.parameters).toEqual({ key: "a" });
  });

  it("offers the names of the chosen graph beside Cypher's words", () => {
    const graph = {
      graph_id: "1",
      revision: "1",
      name: "g",
      definition: {
        labels: [{ name: "Doc", table: "docs" }],
        relationships: [
          {
            name: "LINKS",
            index: "links",
            source_label: "Doc",
            target_label: "Doc",
            stored_type: "l",
          },
        ],
      },
    };
    const offered = insertSuggestions(graph, ["n.`title`"]);
    expect(offered).toContain("MATCH ");
    expect(offered).toContain("n.`title`");
    expect(offered).toContain(":`Doc`");
    expect(offered).toContain("(:`Doc`)-[:`LINKS`]->(:`Doc`)");
    expect(offered.some((text) => text.startsWith('CALL antfly.search("docs"'))).toBe(true);
    expect(insertSuggestions(null, [])).toContain("RETURN ");
  });
});

describe("the addresses a graph query leads to", () => {
  it("reads its view, and opens SQL and the graph index for a graph", () => {
    expect(readGraphQueryView(new URLSearchParams("view=plan"))).toBe("plan");
    expect(readGraphQueryView(new URLSearchParams("view=x"))).toBe("table");
    expect(readGraphQueryView(new URLSearchParams("view=raw"))).toBe("raw");
    // JSON is read in the Raw view now: an old address opens the table.
    expect(readGraphQueryView(new URLSearchParams("view=json"))).toBe("table");
    expect(decodeURIComponent(sqlPathForGraph('my"graph'))).toContain('GRAPH_TABLE("my""graph"');
    expect(
      graphIndexPathForGraph({
        labels: [
          { name: "A", table: "first" },
          { name: "B", table: "second" },
        ],
        relationships: [
          { name: "R", index: "i", source_label: "B", target_label: "A", stored_type: "r" },
        ],
      })
    ).toBe("/tables/second/graph-index");
    expect(
      graphIndexPathForGraph({ labels: [{ name: "A", table: { table: "t", database: "d" } }] })
    ).toBeNull();
  });
});

describe("how a result of a graph query reads", () => {
  it("writes a cell for each kind of value", () => {
    expect(cellText(node("a"))).toBe(":Doc a");
    expect(cellText(edge("a", "b"))).toBe(":LINKS");
    expect(cellText({ type: "null", value: null })).toBe("null");
    expect(cellText({ type: "integer", value: "9223372036854775807" })).toBe("9223372036854775807");
    expect(cellText({ type: "list", value: [{ type: "number", value: 1.5 }] })).toBe("[1.5]");
    expect(
      cellText({ type: "path", value: { nodes: [node("a")], relationships: [] } } as GraphValue)
    ).toBe("Path of 0 relationships");
  });

  it("keeps every digit of a whole number when a node is opened", () => {
    expect(entityJson(node("a"))).toContain('"count": "9223372036854775807"');
  });

  it("draws a relationship's ends from the relationship when they were not returned", () => {
    const drawn = collectGraph([edge("a", "b")], {
      labels: [{ name: "Doc", table: "docs" }],
      relationships: [
        {
          name: "LINKS",
          index: "links",
          source_label: "Doc",
          target_label: "Doc",
          stored_type: "l",
        },
      ],
    });
    expect(drawn.nodes.map(([, value]) => value.value.identity.key)).toEqual(["a", "b"]);
    expect(drawn.nodes[0]?.[1].value.labels).toEqual(["Doc"]);
    expect(drawn.edges).toHaveLength(1);
    expect(drawn.clipped).toBe(false);
  });

  it("draws one relationship once, and stops at the most a drawing holds", () => {
    const parallel = collectGraph([edge("a", "b"), { ...edge("a", "b", "OTHER") }]);
    expect(parallel.edges).toHaveLength(1);
    const many = collectGraph(Array.from({ length: 201 }, (_, at) => node(`n${at}`)));
    expect(many.nodes).toHaveLength(200);
    expect(many.clipped).toBe(true);
  });

  it("sums a result up in words", () => {
    expect(
      graphQuerySummary({
        rows: [[]],
        stats: {
          explored_edges: 2,
          mutations: 0,
          search_calls: 1,
          search_candidates: 3,
          search_approximate: true,
        },
      } as never)
    ).toBe(
      "1 row, 2 edges explored, 0 changes, 3 search seeds. The search ranking is approximate."
    );
  });
});

describe("what the result bar, the Raw view and the samples hold", () => {
  it("states the counts of a result as facts", () => {
    const stats = { explored_edges: 1200, mutations: 0 };
    expect(graphQueryFacts({ rows: [], stats } as never)).toEqual([
      { label: "Edges explored", value: "1,200" },
      { label: "Changes", value: "0" },
    ]);
    const searched = { ...stats, search_calls: 1, search_candidates: 3, search_approximate: true };
    expect(graphQueryFacts({ rows: [], stats: searched } as never)[2]).toEqual({
      label: "Search seeds",
      value: "3, ranked approximately",
    });
  });

  it("copies the rows as tab-separated text", () => {
    expect(
      graphRowsText({
        columns: ["n", "note"],
        rows: [[node("a"), { type: "string", value: "two\nlines" }]],
      } as never)
    ).toBe("n\tnote\n:Doc a\ttwo lines");
  });

  it("shows the request a form sends, in the mode it was run in", () => {
    const form = defaultGraphQueryForm();
    expect(JSON.parse(graphQueryRawRequest(form, "explain") ?? "")).toEqual({
      query: "EXPLAIN MATCH (n) RETURN n LIMIT 25",
      parameters: {},
    });
    expect(graphQueryRawRequest({ ...form, parameters: "[" }, "run")).toBeNull();
  });

  it("offers a graph's first label and its relationship types as samples", () => {
    const samples = graphQuerySamples({
      labels: [{ name: "Doc", table: "docs" }],
      relationships: [
        {
          name: "LINKS",
          index: "links",
          source_label: "Doc",
          target_label: "Doc",
          stored_type: "l",
        },
      ],
    });
    expect(samples.map((sample) => sample.statement)).toEqual([
      "MATCH (n:`Doc`) RETURN n LIMIT 25",
      "MATCH (a:`Doc`)-[r:`LINKS`]->(b:`Doc`) RETURN a, r, b LIMIT 25",
    ]);
    expect(samples.every((sample) => sample.description.length > 0)).toBe(true);
    expect(graphQuerySamples(undefined)).toEqual([]);
  });
});

describe("the record of a write", () => {
  it("is kept for each server and signed-in person", () => {
    const admin = writeRecordKey("/db/v1", "admin");
    const reader = writeRecordKey("/db/v1", "reader");
    expect(admin).not.toBe(reader);
    expect(writeRecordKey("/db/v1", null)).toBe("antfly:graph-write:/db/v1");
    const record = { id: "a".repeat(32), graph: "g", disposition: "active" };
    storeWriteRecord(admin, record);
    expect(readWriteRecord(admin)).toEqual(record);
    expect(readWriteRecord(reader)).toBeNull();
    storeWriteRecord(admin, null);
    expect(readWriteRecord(admin)).toBeNull();
    localStorage.setItem(admin, '{"id":"short","graph":"g","disposition":"active"}');
    expect(readWriteRecord(admin)).toBeNull();
  });

  it("holds other statements until its outcome is known", () => {
    const record = (disposition: string) => ({ id: "a".repeat(32), graph: "g", disposition });
    expect(writeIsUnresolved(record("active"))).toBe(true);
    expect(writeIsUnresolved(record("outcome_unknown"))).toBe(true);
    expect(writeIsUnresolved(record("committed"))).toBe(false);
    expect(writeIsUnresolved(record("aborted"))).toBe(false);
    expect(writeIsUnresolved(null)).toBe(false);
    expect(writeRecordNotice(record("active"))).toContain("Inspect transaction");
    expect(writeRecordNotice(record("committed"))).toBe(
      `The last write to g is committed. Its transaction is ${"a".repeat(32)}.`
    );
  });

  it("takes only the server's word that a failed write did not apply", () => {
    const failed = (write_outcome?: "not_started" | "aborted" | "committed" | "unknown") =>
      recordOfFailedWrite(
        "id",
        "g",
        new GraphExecutionError(409, { code: "X", message: "x", write_outcome })
      ).disposition;
    expect(failed("not_started")).toBe("aborted");
    expect(failed("aborted")).toBe("aborted");
    expect(failed("committed")).toBe("committed");
    expect(failed("unknown")).toBe("outcome_unknown");
    expect(failed()).toBe("outcome_unknown");
    expect(recordOfFailedWrite("id", "g", new DOMException("x", "AbortError")).disposition).toBe(
      "outcome_unknown"
    );
  });

  it("reads the record a committed write leaves", () => {
    expect(recordOfCommit("g", { rows: [], stats: {} } as never)).toBeNull();
    expect(
      recordOfCommit("g", { commit: { transaction_id: "t", status: "unknown" } } as never)
    ).toEqual({ id: "t", graph: "g", disposition: "outcome_unknown" });
  });
});

describe("how a failed graph query reads", () => {
  const context = (typed: string, sent = typed) => ({ typed, sent, write: null, canceled: false });

  it("shows the diagnostic as data, with the line and column it points at", () => {
    const typed = "MATCH (n)\nRETURN é LIMT 2";
    const error = new GraphExecutionError(400, {
      code: "InvalidCypherSyntax",
      message: "unexpected Cypher token",
      // Byte offsets: "é" is two bytes.
      span: { start: 20, end: 24 },
    });
    const failure = graphQueryFailure(error, context(typed));
    expect(failure.message).not.toContain("unexpected");
    expect(failure.data).toBe(
      "InvalidCypherSyntax: unexpected Cypher token\nAt line 2, column 10 of the statement."
    );
    expect(typed.slice(failure.select?.start, failure.select?.end)).toBe("LIMT");
    expect(failure.unconfirmed).toBe(false);
  });

  it("moves the offsets back past a mode the page put in front", () => {
    const typed = "RETURN x LIMT 2";
    const error = new GraphExecutionError(400, {
      code: "InvalidCypherSyntax",
      message: "unexpected Cypher token",
      span: { start: 17, end: 21 },
    });
    const failure = graphQueryFailure(error, context(typed, `EXPLAIN ${typed}`));
    expect(typed.slice(failure.select?.start, failure.select?.end)).toBe("LIMT");
  });

  it("selects nothing for a diagnostic that points at no part of the statement", () => {
    const error = new GraphExecutionError(409, {
      code: "CatalogGenerationChanged",
      message: "CatalogGenerationChanged",
      span: { start: 0, end: 0 },
    });
    const failure = graphQueryFailure(error, context("RETURN 1"));
    expect(failure.select).toBeNull();
    expect(failure.data).toBe("CatalogGenerationChanged");
  });

  it("has no retry for a write that may have been applied", () => {
    const unknown = graphQueryFailure(new Error("lost"), {
      typed: "CREATE (n)",
      sent: "CREATE (n)",
      write: { id: "i", graph: "g", disposition: "outcome_unknown" },
      canceled: true,
    });
    expect(unknown.unconfirmed).toBe(true);
    expect(unknown.message).toContain("Inspect transaction");
    const canceled = graphQueryFailure(new DOMException("x", "AbortError"), {
      ...context("RETURN 1"),
      canceled: true,
    });
    expect(canceled).toMatchObject({ message: "The request was canceled.", unconfirmed: false });
  });
});

/**
 * How a query of a graph reads on its page: the request it sends, the record
 * of a write whose outcome must be known before another statement is sent,
 * how a result is drawn and what a refusal says.
 *
 * A query goes through `@antfly/sdk`, whose refusals carry their HTTP status
 * and the server's diagnostic.
 */

import {
  GraphExecutionError,
  type GraphQueryRequest,
  type GraphQueryResult,
  type GraphValue,
} from "@antfly/sdk";
import { graphIdentity } from "@/components/graph-edge-lanes";
import { sharedRequestError } from "@/lib/api-request";
import { draftStore } from "@/lib/drafts";
import { type Graph, type GraphDefinition, labelTableLink, quoteName } from "@/lib/graphs";
import { SQL_PATH, tablePagePath } from "@/lib/routes";
import { sqlTime } from "@/lib/sql";

export type GraphQueryAnswer = GraphQueryResult;
export type NodeValue = Extract<GraphValue, { type: "node" }>;
export type EdgeValue = Extract<GraphValue, { type: "relationship" }>;

/** How a statement is run: as it is, as its plan alone, or with its plan and its counts. */
export type GraphQueryMode = "run" | "explain" | "profile";

// The request.

export interface GraphQueryForm {
  statement: string;
  /** The parameters, as the text of a JSON object. */
  parameters: string;
  /** True when the parameters are written as one typed map value, which loses no digits. */
  typed: boolean;
}

export const PLAIN_PARAMETERS = "{}";
export const TYPED_PARAMETERS = '{"type":"map","value":{}}';

export function defaultGraphQueryForm(): GraphQueryForm {
  return { statement: "MATCH (n) RETURN n LIMIT 25", parameters: PLAIN_PARAMETERS, typed: false };
}

/**
 * A statement without the EXPLAIN or PROFILE it starts with, past any
 * comments before it. The server reads what a statement does: this only
 * lets the header's actions put their own mode in front.
 */
export function graphQueryStatement(query: string): string {
  let position = 0;
  while (position < query.length) {
    if (/\s/.test(query[position] ?? "")) position++;
    else if (query.startsWith("//", position)) {
      const end = query.indexOf("\n", position + 2);
      position = end < 0 ? query.length : end + 1;
    } else if (query.startsWith("/*", position)) {
      let depth = 1;
      position += 2;
      while (position < query.length && depth > 0) {
        if (query.startsWith("/*", position)) {
          depth++;
          position += 2;
        } else if (query.startsWith("*/", position)) {
          depth--;
          position += 2;
        } else position++;
      }
      if (depth > 0) return query;
    } else break;
  }
  const mode = /^(?:EXPLAIN|PROFILE)\b/i.exec(query.slice(position));
  return mode ? query.slice(position + mode[0].length) : query;
}

/** The request a form sends in a mode, or what the form still needs as one sentence. */
export function graphQueryRequest(
  form: GraphQueryForm,
  mode: GraphQueryMode
): { request: GraphQueryRequest | null; needs: string | null } {
  if (!form.statement.trim()) return { request: null, needs: "Enter a statement." };
  let input: unknown;
  try {
    input = JSON.parse(form.parameters.trim() === "" ? "{}" : form.parameters);
  } catch {
    return { request: null, needs: "The parameters are not JSON." };
  }
  const query =
    mode === "run"
      ? form.statement
      : `${mode.toUpperCase()} ${graphQueryStatement(form.statement)}`;
  if (form.typed) {
    if (!input || typeof input !== "object" || (input as { type?: unknown }).type !== "map") {
      return {
        request: null,
        needs: 'Typed parameters must be one map value: {"type":"map","value":{}}.',
      };
    }
    return { request: { query, typed_parameters: input as GraphValue }, needs: null };
  }
  if (!input || typeof input !== "object" || Array.isArray(input)) {
    return { request: null, needs: "The parameters must be a JSON object." };
  }
  return { request: { query, parameters: input as GraphQueryRequest["parameters"] }, needs: null };
}

/** The statement that reads a node again with up to 50 of its neighbors. */
export function neighborsRequest(node: NodeValue): GraphQueryRequest {
  const label = quoteName(node.value.labels[0] ?? "");
  return {
    query: `MATCH (n:${label}) WHERE antfly.documentKey(n)=$key OPTIONAL MATCH (n)-[r]-(m) RETURN n,r,m LIMIT 50`,
    parameters: { key: node.value.identity.key },
    limits: { explored_edges: 10000, intermediate_states: 10000 },
  };
}

/** What the statement field offers to insert: Cypher's words, and the names of the chosen graph. */
export function insertSuggestions(graph: Graph | null, properties: string[]): string[] {
  const definition = graph?.definition;
  const first = definition?.labels[0];
  return [
    "MATCH ",
    "OPTIONAL MATCH ",
    "WITH ",
    "WHERE ",
    "RETURN ",
    "UNWIND ",
    "ORDER BY ",
    "LIMIT ",
    "elementId(n)",
    "antfly.documentKey(n)",
    "labels(n)",
    "properties(n)",
    "nodes(p)",
    "relationships(p)",
    "count(n)",
    "collect(n)",
    "coalesce(n.property, null)",
    ...properties,
    ...(first
      ? ["text", "semantic", "hybrid"].map(
          (mode) =>
            `CALL antfly.search(${JSON.stringify(first.table)}, {query:$query, mode:'${mode}', limit:10}) YIELD node, score `
        )
      : []),
    ...(definition?.labels ?? []).map((label) => `:${quoteName(label.name)}`),
    ...(definition?.relationships ?? []).map(
      (edge) =>
        `(:${quoteName(edge.source_label)})-[:${quoteName(edge.name)}]->(:${quoteName(edge.target_label)})`
    ),
  ];
}

// The address.

/** The page's own views. The template adds Raw after them. */
export const GRAPH_QUERY_VIEWS = [
  { value: "table", label: "Table" },
  { value: "graph", label: "Graph" },
  { value: "plan", label: "Plan" },
] as const;
export type GraphQueryView = (typeof GRAPH_QUERY_VIEWS)[number]["value"] | "raw";

export function readGraphQueryView(params: URLSearchParams): GraphQueryView {
  const named = params.get("view");
  if (named === "raw") return "raw";
  return GRAPH_QUERY_VIEWS.find((view) => view.value === named)?.value ?? "table";
}

/** The request a form sends in a mode, as the Raw view shows it, or null while the form needs something. */
export function graphQueryRawRequest(form: GraphQueryForm, mode: GraphQueryMode): string | null {
  const { request } = graphQueryRequest(form, mode);
  return request ? JSON.stringify(request, null, 2) : null;
}

/** The statements "Load sample" offers for a graph: its first label's nodes, and each relationship type with its ends. */
export function graphQuerySamples(
  definition: GraphDefinition | undefined
): Array<{ name: string; description: string; statement: string }> {
  if (!definition) return [];
  const first = definition.labels[0];
  return [
    ...(first
      ? [
          {
            name: `Nodes labelled ${first.name}`,
            description: `The first 25 documents of ${labelTableLink(first) ?? "its table"}, as nodes.`,
            statement: `MATCH (n:${quoteName(first.name)}) RETURN n LIMIT 25`,
          },
        ]
      : []),
    ...(definition.relationships ?? []).slice(0, 3).map((edge) => ({
      name: `Relationships of type ${edge.name}`,
      description: `25 ${edge.name} relationships with the nodes at both ends, to draw.`,
      statement: `MATCH (a:${quoteName(edge.source_label)})-[r:${quoteName(edge.name)}]->(b:${quoteName(edge.target_label)}) RETURN a, r, b LIMIT 25`,
    })),
  ];
}

/** The SQL page with a statement that reads this graph. */
export function sqlPathForGraph(graph: string): string {
  const statement = `SELECT g.node FROM GRAPH_TABLE("${graph.replaceAll('"', '""')}" MATCH (n) COLUMNS (n AS node)) AS g LIMIT 25`;
  return `${SQL_PATH}?${new URLSearchParams({ statement })}`;
}

/** The Graph index page of the table a graph's first relationship type starts from, or null. */
export function graphIndexPathForGraph(definition: GraphDefinition): string | null {
  const mapping = definition.relationships?.[0];
  const label =
    definition.labels.find((entry) => entry.name === mapping?.source_label) ?? definition.labels[0];
  const table = label ? labelTableLink(label) : null;
  return table ? tablePagePath(table, "graphIndex") : null;
}

// How a result reads.

export { graphIdentity };

/** A graph value as plain JSON. */
export function plainValue(value: GraphValue): unknown {
  if (value.type === "list") return value.value.map(plainValue);
  if (value.type === "map") {
    return Object.fromEntries(
      Object.entries(value.value).map(([key, item]) => [key, plainValue(item)])
    );
  }
  return value.value;
}

/** One cell as the table shows it. */
export function cellText(value: GraphValue): string {
  if (value.type === "node") {
    return `${value.value.labels.map((label) => `:${label}`).join("")} ${value.value.identity.key}`;
  }
  if (value.type === "relationship") return `:${value.value.type}`;
  if (value.type === "path") {
    const count = value.value.relationships.length;
    return `Path of ${count} ${count === 1 ? "relationship" : "relationships"}`;
  }
  if (value.type === "null") return "null";
  return typeof value.value === "string" ? value.value : JSON.stringify(plainValue(value));
}

/** True for a value that opens: a node, a relationship, a path, a map or a list. */
export function opens(value: GraphValue): boolean {
  return ["node", "relationship", "path", "map", "list"].includes(value.type);
}

/** A value as the page shows it when it is opened. */
export function entityJson(value: GraphValue): string {
  return JSON.stringify(
    value.type === "node" || value.type === "relationship"
      ? { ...value.value, properties: plainValue(value.value.properties) }
      : plainValue(value),
    null,
    2
  );
}

/** The most nodes and relationships a drawing holds. A result with more says so. */
export const DRAWING_LIMITS = { nodes: 200, edges: 400 };

/**
 * The nodes and relationships a list of values holds, for the Graph view. A
 * relationship whose ends were not returned draws them from its own ends,
 * labelled as the graph's definition says.
 */
export function collectGraph(values: GraphValue[], definition?: GraphDefinition) {
  const nodes = new Map<string, NodeValue>();
  const edges = new Map<string, EdgeValue>();
  let clipped = false;
  const addNode = (value: NodeValue) => {
    const id = graphIdentity(value.value.identity);
    if (!nodes.has(id) && nodes.size >= DRAWING_LIMITS.nodes) {
      clipped = true;
      return;
    }
    nodes.set(id, value);
  };
  const visit = (value: GraphValue) => {
    if (value.type === "node") addNode(value);
    else if (value.type === "relationship") {
      const id = JSON.stringify([
        value.value.identity.table,
        value.value.index,
        value.value.identity.key,
      ]);
      if (!edges.has(id) && edges.size >= DRAWING_LIMITS.edges) {
        clipped = true;
        return;
      }
      edges.set(id, value);
      const mapping = definition?.relationships?.find((entry) => entry.name === value.value.type);
      for (const [endpoint, label] of [
        [value.value.source, mapping?.source_label],
        [value.value.target, mapping?.target_label],
      ] as const) {
        if (!nodes.has(graphIdentity(endpoint))) {
          addNode({
            type: "node",
            value: {
              identity: endpoint,
              labels: label ? [label] : [],
              properties: { type: "map", value: {} },
            },
          });
        }
      }
    } else if (value.type === "path") {
      value.value.nodes.forEach(visit);
      value.value.relationships.forEach(visit);
    } else if (value.type === "list") value.value.forEach(visit);
    else if (value.type === "map") Object.values(value.value).forEach(visit);
  };
  values.forEach(visit);
  return { nodes: [...nodes.entries()], edges: [...edges.values()], clipped };
}

function count(value: number, noun: string): string {
  return `${value.toLocaleString("en-US")} ${noun}${value === 1 ? "" : "s"}`;
}

/** One line about a result: "25 rows, 40 edges explored, 0 changes." */
export function graphQuerySummary(result: GraphQueryAnswer): string {
  const parts = [
    count(result.rows.length, "row"),
    `${count(result.stats.explored_edges ?? 0, "edge")} explored`,
    count(result.stats.mutations ?? 0, "change"),
  ];
  if (result.stats.search_calls) {
    parts.push(count(result.stats.search_candidates ?? 0, "search seed"));
  }
  const approximate = result.stats.search_approximate ? " The search ranking is approximate." : "";
  return `${parts.join(", ")}.${approximate}`;
}

/** The facts the result bar shows after the rows and the time. */
export function graphQueryFacts(result: GraphQueryAnswer): Array<{ label: string; value: string }> {
  const facts = [
    { label: "Edges explored", value: (result.stats.explored_edges ?? 0).toLocaleString("en-US") },
    { label: "Changes", value: (result.stats.mutations ?? 0).toLocaleString("en-US") },
  ];
  if (result.stats.search_calls) {
    const seeds = (result.stats.search_candidates ?? 0).toLocaleString("en-US");
    facts.push({
      label: "Search seeds",
      value: result.stats.search_approximate ? `${seeds}, ranked approximately` : seeds,
    });
  }
  return facts;
}

export { sqlTime as graphQueryTime };

/**
 * The rows of a result as text to paste into a spreadsheet: a line of column
 * names, then one line for each row, with tabs between the cells.
 */
export function graphRowsText(result: GraphQueryAnswer): string {
  const flat = (text: string) => text.replace(/[\t\r\n]+/g, " ");
  return [
    result.columns.map(flat).join("\t"),
    ...result.rows.map((row) => row.map((value) => flat(cellText(value))).join("\t")),
  ].join("\n");
}

/** The plan and the counts of a result, for the Plan view. */
export function planJson(result: GraphQueryAnswer): string {
  return JSON.stringify({ plan: result.plan, stats: result.stats }, null, 2);
}

// The record of a write.

/**
 * A statement that changes the graph is recorded before it is sent, with the
 * ID the server knows it by, so its outcome can be asked for after a
 * cancellation, a lost answer or a reload.
 */
export interface WriteRecord {
  id: string;
  graph: string;
  /** What the server last said of the write: active, committed, aborted, outcome_unknown and so on. */
  disposition: string;
}

/**
 * Where a browser keeps the record: one for each server and signed-in person.
 * When who is signed in is not known it is kept in memory for this page alone
 * (see `drafts.ts`).
 */
export function writeRecordKey(apiUrl: string, username: string | null): string {
  return `antfly:graph-write:${apiUrl}${username === null ? "" : `:principal:${username}`}`;
}

export function readWriteRecord(key: string): WriteRecord | null {
  try {
    const value = JSON.parse(draftStore().getItem(key) ?? "null");
    if (
      value &&
      /^[0-9a-f]{32}$/.test(value.id) &&
      typeof value.graph === "string" &&
      typeof value.disposition === "string"
    ) {
      return { id: value.id, graph: value.graph, disposition: value.disposition };
    }
  } catch {
    // Storage can be turned off. The record then lasts as long as the page.
  }
  return null;
}

export function storeWriteRecord(key: string, record: WriteRecord | null): void {
  try {
    if (record) draftStore().setItem(key, JSON.stringify(record));
    else draftStore().removeItem(key);
  } catch {
    // The record stays on the page when storage is turned off.
  }
}

/** A new ID for a write: 32 hexadecimal digits. */
export function newWriteId(): string {
  return crypto.randomUUID().replaceAll("-", "");
}

/** True while it is not known how a recorded write ended. No other statement is sent meanwhile. */
export function writeIsUnresolved(record: WriteRecord | null): boolean {
  return record?.disposition === "active" || record?.disposition === "outcome_unknown";
}

const DISPOSITION_WORDS: Record<string, string> = {
  active: "still running",
  prepared: "prepared",
  outcome_unknown: "of unknown outcome",
  unknown: "of unknown outcome",
  committed: "committed",
  committed_pending: "committed, with work on it still pending",
  committed_repair_required: "committed, and a repair is required",
  aborted: "not applied",
};

/** What the page says about a recorded write. */
export function writeRecordNotice(record: WriteRecord): string {
  const state = DISPOSITION_WORDS[record.disposition] ?? record.disposition.replaceAll("_", " ");
  const first = `The last write to ${record.graph} is ${state}. Its transaction is ${record.id}.`;
  return writeIsUnresolved(record)
    ? `${first} Choose "Inspect transaction" to ask for its outcome before you run another statement.`
    : first;
}

/** The record a write leaves once the server has answered it. */
export function recordOfCommit(graph: string, result: GraphQueryAnswer): WriteRecord | null {
  if (!result.commit) return null;
  return {
    id: result.commit.transaction_id,
    graph,
    disposition: result.commit.status === "unknown" ? "outcome_unknown" : result.commit.status,
  };
}

/** The record a write leaves when its request failed: only the server's word says it did not apply. */
export function recordOfFailedWrite(id: string, graph: string, error: unknown): WriteRecord {
  const outcome = error instanceof GraphExecutionError ? error.diagnostic.write_outcome : undefined;
  const disposition =
    outcome === "committed"
      ? "committed"
      : outcome === "not_started" || outcome === "aborted"
        ? "aborted"
        : "outcome_unknown";
  return { id, graph, disposition };
}

// How a failure reads.

export interface GraphQueryFailure {
  /** One sentence. It never holds text from the server. */
  message: string;
  /** The server's diagnostic, with where in the statement it points. Shown as data. */
  data: string | null;
  /** The part of the statement the diagnostic points at, as offsets in the text. */
  select: { start: number; end: number } | null;
  /** True when a write may have been applied: the alert has no retry. */
  unconfirmed: boolean;
}

function byteOffsetToText(text: string, offset: number): number {
  let bytes = 0;
  let index = 0;
  const encoder = new TextEncoder();
  for (const scalar of text) {
    const size = encoder.encode(scalar).length;
    if (bytes + size > offset) break;
    bytes += size;
    index += scalar.length;
  }
  return index;
}

/**
 * Reads a failed query. `typed` is the statement in the field, and `sent` the
 * text that was sent, which may start with a mode the field does not hold:
 * the server's offsets are moved back by that difference.
 */
export function graphQueryFailure(
  error: unknown,
  context: { typed: string; sent: string; write: WriteRecord | null; canceled: boolean }
): GraphQueryFailure {
  const { write } = context;
  if (write && write.disposition === "committed") {
    return {
      message:
        'The write was committed, and its result could not be delivered. Choose "Inspect transaction" for its receipt.',
      data: null,
      select: null,
      unconfirmed: true,
    };
  }
  if (write && write.disposition === "outcome_unknown") {
    return {
      message:
        'It is not known whether this write was applied. Choose "Inspect transaction" before you run another statement.',
      data: null,
      select: null,
      unconfirmed: true,
    };
  }
  if (context.canceled) {
    return { message: "The request was canceled.", data: null, select: null, unconfirmed: false };
  }
  if (error instanceof GraphExecutionError) {
    const { diagnostic } = error;
    // The SDK can give the code as the message, when the server sends both.
    let data =
      diagnostic.message === diagnostic.code
        ? diagnostic.code
        : `${diagnostic.code}: ${diagnostic.message}`;
    let select: GraphQueryFailure["select"] = null;
    if (diagnostic.span && diagnostic.span.end > diagnostic.span.start) {
      const statement = graphQueryStatement(context.typed);
      const encoder = new TextEncoder();
      const moved =
        encoder.encode(context.sent.slice(0, context.sent.length - statement.length)).length -
        encoder.encode(context.typed.slice(0, context.typed.length - statement.length)).length;
      const start = byteOffsetToText(context.typed, Math.max(0, diagnostic.span.start - moved));
      const end = byteOffsetToText(context.typed, Math.max(0, diagnostic.span.end - moved));
      const before = context.typed.slice(0, start);
      const line = before.split("\n").length;
      const column = [...before.slice(before.lastIndexOf("\n") + 1)].length + 1;
      data += `\nAt line ${line}, column ${column} of the statement.`;
      select = { start, end };
    }
    return {
      message:
        sharedRequestError(error) ??
        "The server refused this statement. Its diagnostic is shown below.",
      data,
      select,
      unconfirmed: false,
    };
  }
  return {
    message: sharedRequestError(error) ?? "The query could not be run. Retry in a moment.",
    data: null,
    select: null,
    unconfirmed: false,
  };
}

// Sentences.

export const GRAPH_QUERY_DESCRIPTION =
  "Query a graph with Cypher, and read the rows as a table or as a drawing. SQL statements belong on the SQL page.";

export const GRAPH_QUERY_BEFORE = "Run the query to see the rows it returns.";

export const GRAPH_QUERY_EMPTY = "This query returned no rows.";

export const NO_GRAPHS =
  "This instance has no graphs to query. A graph names how documents in your tables relate.";

export const NOTHING_TO_DRAW =
  "This result has nothing to draw. Return nodes, relationships or paths to see them as a graph.";

export const INCOMPLETE_RESULT = "The server reported that this result is incomplete.";

export const NEIGHBORS_ADDED =
  "Up to 50 rows of neighbors were added from a new read of the graph. The rows of the query are unchanged.";

export const GRAPH_CHANGED =
  "The graph's definition changed since this query ran. Run the query again, then expand.";

export const RECEIPT_NOT_READY =
  "The transaction's receipt is not available yet. Keep its ID, and inspect it again before you run the statement again.";

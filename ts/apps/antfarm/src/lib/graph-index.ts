/**
 * How a query to a graph index reads on its page: the form its request is
 * filled in with, the request it sends, its address, the nodes and edges of
 * its result, and what to say when it fails.
 *
 * The request goes through `@antfly/sdk`, whose refusals carry their HTTP
 * status.
 */

import type {
  EdgeTypeConfig,
  GraphNodesResult,
  GraphPathEdge,
  GraphPathEndpoint,
  GraphPathObjective,
  GraphPathsResult,
  GraphQuery,
  GraphResult,
  IndexStatus,
} from "@antfly/sdk";
import { ApiRequestError, sharedRequestError, statusOfError } from "@/lib/api-request";
import { tablePagePath } from "@/lib/routes";
import type { TablesApi } from "@/lib/tables";

// The graph indexes of a table.

/** A graph index of a table, as the page offers it. */
export interface GraphIndex {
  name: string;
  /** The kinds of edge the index holds, each with how many it holds when the server says. */
  edgeTypes: Array<{ name: string; count: number | null }>;
  totalEdges: number | null;
  /** True while the index is built again, when a result can be incomplete. */
  rebuilding: boolean;
}

type GraphIndexStatus = IndexStatus & {
  config: IndexStatus["config"] & { edge_types?: EdgeTypeConfig[] };
  status?: IndexStatus["status"] & {
    total_edges?: number;
    edge_types?: Record<string, number>;
    rebuilding?: boolean;
  };
};

/** The graph indexes of a table, by name. */
export function graphIndexes(indexes: IndexStatus[]): GraphIndex[] {
  return (indexes as GraphIndexStatus[])
    .filter((index) => index.config.type === "graph" && index.config.name)
    .map((index) => ({
      name: index.config.name,
      edgeTypes: (index.config.edge_types ?? [])
        .map((type) => type.name)
        .filter(Boolean)
        .map((name) => ({ name, count: index.status?.edge_types?.[name] ?? null })),
      totalEdges: index.status?.total_edges ?? null,
      rebuilding: index.status?.rebuilding === true,
    }))
    .sort((a, b) => a.name.localeCompare(b.name));
}

// The form.

export const GRAPH_MODES = [
  { value: "neighbors", label: "Neighbors" },
  { value: "traverse", label: "Traverse" },
  { value: "path", label: "Path" },
] as const;

export type GraphMode = (typeof GRAPH_MODES)[number]["value"];

export const PATH_OBJECTIVES: ReadonlyArray<{ value: GraphPathObjective; label: string }> = [
  { value: "min_hops", label: "Fewest hops" },
  { value: "min_weight_sum", label: "Lowest total weight" },
  { value: "max_weight_product", label: "Highest product of weights" },
];

/** The limits of the number fields, stated at each field. */
export const GRAPH_LIMITS = {
  depth: { min: 1, max: 12, fallback: 2 },
  limit: { min: 1, max: 500, fallback: 100 },
} as const;

export interface GraphForm {
  index: string;
  mode: GraphMode;
  startKey: string;
  /** Where a path ends. Path mode alone. */
  targetKey: string;
  depth: string;
  limit: string;
  minWeight: string;
  /** The kinds of edge to follow. None is every kind. */
  edgeTypes: string[];
  /** How the best path is chosen. Path mode alone. */
  objective: GraphPathObjective;
  /** Returns the path to every node, which draws the edges between them. */
  includePaths: boolean;
}

export function defaultGraphForm(index = ""): GraphForm {
  return {
    index,
    mode: "traverse",
    startKey: "",
    targetKey: "",
    depth: String(GRAPH_LIMITS.depth.fallback),
    limit: String(GRAPH_LIMITS.limit.fallback),
    minWeight: "",
    edgeTypes: [],
    objective: "min_hops",
    includePaths: true,
  };
}

function within(text: string, limits: { min: number; max: number; fallback: number }): number {
  const parsed = Number.parseInt(text, 10);
  if (Number.isNaN(parsed)) return limits.fallback;
  return Math.min(limits.max, Math.max(limits.min, parsed));
}

/** The name the query has in its request and in its answer. */
const QUERY_NAME = "explorer";

/**
 * The request a form sends, and what it still needs before it can be sent,
 * as one sentence.
 */
export function requestOfForm(
  form: GraphForm,
  indexes: GraphIndex[]
): { request: GraphQuery | null; needs: string | null } {
  const index = indexes.find((entry) => entry.name === form.index);
  if (!index) return { request: null, needs: "Choose a graph index." };
  const start = form.startKey.trim();
  if (!start) return { request: null, needs: "Enter a start key." };
  const target = form.targetKey.trim();
  if (form.mode === "path" && !target) {
    return {
      request: null,
      needs: "Enter a target key: a path runs from one document to another.",
    };
  }
  const weightText = form.minWeight.trim();
  const weight = weightText === "" ? 0 : Number.parseFloat(weightText);
  if (Number.isNaN(weight) || weight < 0) {
    return { request: null, needs: "Enter the minimum weight as a number that is not negative." };
  }
  // A kind of edge the index no longer holds is not asked for.
  const known = new Set(index.edgeTypes.map((type) => type.name));
  const edgeTypes = form.edgeTypes.filter((type) => known.has(type));
  const shared = {
    edge_types: edgeTypes.length > 0 ? edgeTypes : undefined,
    ...(weight > 0 ? { edge_weight: { min: weight } } : {}),
    include_documents: true,
  };
  const depth = within(form.depth, GRAPH_LIMITS.depth);
  const request: GraphQuery =
    form.mode === "path"
      ? {
          index: index.name,
          shortest_path: {
            from: { key: start },
            to: { key: target },
            ...shared,
            max_depth: depth,
            objective: form.objective,
          },
        }
      : {
          index: index.name,
          traverse: {
            start: { keys: [start] },
            ...shared,
            max_depth: form.mode === "neighbors" ? 1 : depth,
            limit: within(form.limit, GRAPH_LIMITS.limit),
            include_paths: form.includePaths,
          },
        };
  return { request, needs: null };
}

// Addresses.

export function graphIndexPath(table: string): string {
  return tablePagePath(table, "graphIndex");
}

/** The page's own views. The template adds Raw after them. */
export const GRAPH_VIEWS = [
  { value: "graph", label: "Graph" },
  { value: "table", label: "Table" },
];

export type GraphView = "graph" | "table" | "raw";

/** The view an address names. The graph is the first view, and needs no word in the address. */
export function readGraphView(params: URLSearchParams): GraphView {
  const view = params.get("view");
  return view === "table" || view === "raw" ? view : "graph";
}

/** The address of a request, run, in a view. */
export function graphHref(table: string, request: string, view: string): string {
  const params = new URLSearchParams(request);
  if (view !== "graph") params.set("view", view);
  const query = params.toString();
  return query ? `${graphIndexPath(table)}?${query}` : graphIndexPath(table);
}

/** The request a form holds, as the address keeps it. */
export function graphParams(form: GraphForm): URLSearchParams {
  const defaults = defaultGraphForm();
  const params = new URLSearchParams();
  params.set("index", form.index);
  if (form.mode !== defaults.mode) params.set("mode", form.mode);
  params.set("start", form.startKey.trim());
  if (form.mode === "path") {
    params.set("target", form.targetKey.trim());
    if (form.objective !== defaults.objective) params.set("objective", form.objective);
  }
  if (form.mode !== "neighbors" && form.depth.trim() !== defaults.depth) {
    params.set("depth", form.depth.trim());
  }
  if (form.mode !== "path") {
    if (form.limit.trim() !== defaults.limit) params.set("limit", form.limit.trim());
    if (!form.includePaths) params.set("paths", "off");
  }
  if (form.minWeight.trim()) params.set("weight", form.minWeight.trim());
  for (const type of form.edgeTypes) params.append("type", type);
  return params;
}

/** The form an address holds, or null for an address that holds no request. */
export function readGraphForm(params: URLSearchParams): GraphForm | null {
  if (!params.has("start")) return null;
  const defaults = defaultGraphForm();
  const mode = GRAPH_MODES.find((entry) => entry.value === params.get("mode"))?.value;
  const objective = PATH_OBJECTIVES.find((entry) => entry.value === params.get("objective"))?.value;
  return {
    index: params.get("index") ?? "",
    mode: mode ?? defaults.mode,
    startKey: params.get("start") ?? "",
    targetKey: params.get("target") ?? "",
    depth: params.get("depth") ?? defaults.depth,
    limit: params.get("limit") ?? defaults.limit,
    minWeight: params.get("weight") ?? "",
    edgeTypes: params.getAll("type"),
    objective: objective ?? defaults.objective,
    includePaths: params.get("paths") !== "off",
  };
}

/** The request part of an address, as one string. */
export function graphRequestKey(params: URLSearchParams): string {
  const held = readGraphForm(params);
  return held ? graphParams(held).toString() : "";
}

// Requests.

export function graphQueryKey(apiUrl: string, table: string, request: string) {
  return [apiUrl, "tables", table, "graph-index", request] as const;
}

/** The body of the query request that runs one graph query, as it is sent. */
export function graphQueryBody(request: GraphQuery) {
  return { graph_queries: { [QUERY_NAME]: request }, limit: 10 };
}

/** What a run of a graph query brought back. */
export interface GraphAnswer {
  /** Null when the server answered with no result. */
  result: GraphResult | null;
  /** How long the server took, in milliseconds, when it says. */
  took: number | null;
  /** The whole answer, as JSON. */
  json: string;
}

/** Runs one query against a graph index. */
export async function runGraphQuery(
  api: TablesApi,
  table: string,
  request: GraphQuery,
  signal?: AbortSignal
): Promise<GraphAnswer> {
  const answer = await api.client.tables.query(table, graphQueryBody(request), { signal });
  const response = answer?.responses?.[0];
  const status = (response as { status?: unknown } | undefined)?.status;
  // An answer can carry the refusal of its one request inside it.
  if (typeof status === "number" && status >= 400) {
    throw new ApiRequestError(`HTTP ${status}`, status, response);
  }
  const took = (response as { took?: unknown } | undefined)?.took;
  return {
    result: response?.graph_results?.[QUERY_NAME] ?? null,
    took: typeof took === "number" ? took : null,
    json: JSON.stringify(answer ?? null, null, 2),
  };
}

/** How many sample documents the page offers to start from. */
export const SAMPLE_KEYS_SHOWN = 5;

/** The fields a sample is named by, the same that name a node. */
const NAMING_FIELDS = ["title", "name", "label"];

/** A document of the table to start a query from: its key, and its title when it has one. */
export interface SampleDocument {
  key: string;
  title: string | null;
}

/** The first few documents of the table, to start a query from. */
export async function sampleDocuments(
  api: TablesApi,
  table: string,
  signal?: AbortSignal
): Promise<SampleDocument[]> {
  const answer = await api.client.tables.query(
    table,
    { filter_query: { match_all: {} }, limit: SAMPLE_KEYS_SHOWN, fields: NAMING_FIELDS },
    { signal }
  );
  return (answer?.responses?.[0]?.hits?.hits ?? [])
    .filter((hit) => hit._id)
    .slice(0, SAMPLE_KEYS_SHOWN)
    .map((hit) => {
      const source = (hit._source ?? {}) as Record<string, unknown>;
      const named = NAMING_FIELDS.map((field) => source[field]).find(
        (value): value is string => typeof value === "string" && value.trim() !== ""
      );
      return { key: hit._id, title: named ?? null };
    });
}

/** How a sample document is offered under "Load sample". */
export function sampleOf(document: SampleDocument): { name: string; description: string } {
  return document.title
    ? { name: document.title, description: `Starts from the key ${document.key}.` }
    : { name: shortKey(document.key), description: `Starts from the key ${document.key}.` };
}

// The nodes and edges of a result.

export interface ResultNode {
  /** Tells a node from every other: the table and the key together. */
  id: string;
  key: string;
  /** The table the document is in, when it is not the table of the page. */
  table?: string;
  /** What the node is called: a field of its document that names it, or its key. */
  label: string;
  /** How many edges it is from the start, when the result says. */
  depth?: number;
  document?: Record<string, unknown>;
  /** The documents from the start to this one. */
  path: GraphPathEndpoint[];
  /** True for the document the query started from. */
  start: boolean;
  /** True for a document the query returned, and false for one that is only on a path. */
  returned: boolean;
}

export interface ResultEdge {
  id: string;
  /** The ids of the nodes it joins. */
  source: string;
  target: string;
  type?: string;
  weight: number;
}

export interface ResultGraph {
  nodes: ResultNode[];
  edges: ResultEdge[];
}

const MOST_LABEL = 28;

export function shortKey(key: string): string {
  return key.length > MOST_LABEL ? `${key.slice(0, 12)}...${key.slice(-10)}` : key;
}

function documentLabel(key: string, document?: Record<string, unknown>): string {
  for (const field of ["title", "name", "label", "text", "content"]) {
    const value = document?.[field];
    if (typeof value === "string" && value.trim()) {
      return value.length > MOST_LABEL ? `${value.slice(0, MOST_LABEL - 1)}...` : value;
    }
  }
  return shortKey(key);
}

/** How a document is named among documents of several tables. */
export function nodeLabel(
  identity: { key: string; table?: string },
  document?: Record<string, unknown>
): string {
  const label = documentLabel(identity.key, document);
  return identity.table ? shortKey(`${identity.table}/${label}`) : label;
}

/**
 * The id of a node. A pair written as JSON cannot be mistaken for another
 * when a name holds the characters a made-up separator would use.
 */
export function nodeId(identity: { key: string; table?: string }): string {
  return JSON.stringify([identity.table ?? null, identity.key]);
}

function visual(result: GraphResult | null): GraphNodesResult | GraphPathsResult | null {
  return result?.kind === "nodes" || result?.kind === "paths" ? result : null;
}

/**
 * The nodes and edges a result draws. A traversal and a path have them.
 * Bindings and aggregates are answers a graph query can give, and have none.
 */
export function resultGraph(result: GraphResult | null, startKey: string): ResultGraph {
  const nodes = new Map<string, ResultNode>();
  const edges = new Map<string, ResultEdge>();
  const add = (identity: { key: string; table?: string }, patch: Partial<ResultNode> = {}) => {
    const id = nodeId(identity);
    const held = nodes.get(id);
    const next: ResultNode = {
      id,
      key: identity.key,
      table: identity.table,
      path: [],
      start: false,
      returned: false,
      label: "",
      ...held,
      ...patch,
    };
    next.label = nodeLabel(identity, next.document);
    nodes.set(id, next);
  };
  const join = (edge: GraphPathEdge) => {
    if (!edge.from.key || !edge.to.key) return;
    const source = nodeId(edge.from);
    const target = nodeId(edge.to);
    // The paths to two documents can share an edge, which is drawn once.
    const id = `${source}->${target}:${edge.type ?? "edge"}`;
    edges.set(id, { id, source, target, type: edge.type, weight: edge.weight ?? 1 });
    if (!nodes.has(source)) add(edge.from);
    if (!nodes.has(target)) add(edge.to);
  };

  if (startKey) add({ key: startKey }, { depth: 0, start: true });
  const found = visual(result);
  for (const node of found?.kind === "nodes" ? found.nodes : []) {
    if (!node.key) continue;
    const path = node.path ?? [];
    add(
      { key: node.key, table: node.table },
      {
        depth: node.depth,
        document: node.document as Record<string, unknown> | undefined,
        path,
        returned: true,
      }
    );
    for (const identity of path) add(identity);
    for (const edge of node.path_edges ?? []) join(edge);
  }
  for (const item of found?.kind === "paths" ? found.paths : []) {
    for (const identity of item.path.nodes ?? []) add(identity, { returned: true });
    for (const edge of item.path.edges ?? []) join(edge);
  }
  return { nodes: [...nodes.values()], edges: [...edges.values()] };
}

function countOf(count: number, one: string, many: string): string {
  return `${count.toLocaleString("en-US")} ${count === 1 ? one : many}`;
}

/** One line about a result: "3 nodes and 2 edges." */
export function graphSummary(result: GraphResult, graph: ResultGraph): string {
  if (result.kind === "bindings") return `${countOf(result.rows.length, "row", "rows")}.`;
  if (result.kind === "aggregates") {
    return `${countOf(Object.keys(result.aggregates).length, "aggregate", "aggregates")}.`;
  }
  const paths = result.kind === "paths" ? `${countOf(result.paths.length, "path", "paths")}, ` : "";
  return `${paths}${countOf(graph.nodes.length, "node", "nodes")} and ${countOf(graph.edges.length, "edge", "edges")}.`;
}

/** True when a result holds nothing to show. */
export function resultIsEmpty(result: GraphResult | null, graph: ResultGraph): boolean {
  if (!result) return true;
  if (result.kind === "nodes") return result.nodes.length === 0;
  if (result.kind === "paths") return result.paths.length === 0;
  return graph.nodes.length === 0;
}

export function formatWeight(weight: number): string {
  return weight.toLocaleString("en-US", { maximumFractionDigits: 3 });
}

// Sentences.

export const GRAPH_INDEX_DESCRIPTION =
  "Follow the edges of a graph index from one document: its neighbors, everything within reach, or the best path to another document.";

export const GRAPH_INDEX_BEFORE =
  "Run the query to see the documents it reaches and the edges between them.";

export const GRAPH_INDEX_EMPTY = "This query reaches no documents.";

export const NO_GRAPH_INDEX =
  "This table has no graph index. A graph index holds the edges between documents.";

export type GraphAction = "query" | "load";

const FALLBACK: Record<GraphAction, string> = {
  query: "The query could not be run. Retry in a moment.",
  load: "The table's indexes could not be loaded. Retry in a moment.",
};

/** What to say when a request of Graph index fails. The sentence never holds text from the server. */
export function graphErrorMessage(action: GraphAction, error: unknown): string {
  const shared = sharedRequestError(error);
  if (shared) return shared;
  const status = statusOfError(error);
  if (action === "query") {
    if (status === 400 || status === 422) {
      return "The server did not accept this query. Check the keys, the depth and the edge types.";
    }
    if (status === 404) return "This table or its graph index no longer exists.";
    if (status === 408 || status === 504) {
      return "The query took too long. Lower the depth or the limit, then retry.";
    }
  }
  if (status === 503) return "The server is busy. Try again in a moment.";
  return FALLBACK[action];
}

/**
 * What the server said when it refused a query, shown as data under the
 * alert, or null when it said nothing a person can act on.
 */
export function graphFailureData(error: unknown): string | null {
  const status = statusOfError(error);
  if (status === null || status < 400 || status >= 500 || status === 401 || status === 403) {
    return null;
  }
  const body = (error as { body?: unknown }).body;
  if (body === undefined || body === null || body === "") return null;
  if (typeof body === "string") return body.trim() || null;
  const said = (body as { error?: unknown }).error;
  return typeof said === "string" && said.trim() ? said : JSON.stringify(body, null, 2);
}

/** One line about the index, under its field: how many edges, and whether it is being rebuilt. */
export function indexHelpOf(index: GraphIndex | undefined): string {
  if (!index) return "";
  return [
    index.totalEdges === null
      ? ""
      : `${index.totalEdges.toLocaleString("en-US")} ${index.totalEdges === 1 ? "edge" : "edges"}.`,
    index.rebuilding ? "This index is being rebuilt, so a result can be incomplete." : "",
  ]
    .filter(Boolean)
    .join(" ");
}

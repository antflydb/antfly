/**
 * Every address in Antfarm, and where each old address leads. Pages, the
 * sidebar, the breadcrumb and the command palette take addresses from here,
 * so a route is spelled in one place. Addresses are paths inside the app: the
 * router adds the base path.
 */

/** Tables: the list, and the home of the app. */
export const TABLES_PATH = "/";
export const CREATE_TABLE_PATH = "/tables/new";

/** A table's Overview. The pages of a table are under it. */
export function tablePath(table: string): string {
  return `/tables/${encodeURIComponent(table)}`;
}

/** The pages under a table, by the part of the address that follows the table. */
export const TABLE_PAGES = {
  overview: "",
  settings: "settings",
  uploadDocuments: "documents/upload",
  addDocument: "documents/new",
  artifacts: "artifacts",
  reprocess: "reprocess/new",
  indexes: "indexes",
  createIndex: "indexes/new",
  privacy: "privacy",
  privacyFindings: "privacy/findings",
  privacySettings: "privacy/settings",
  search: "search",
  searchComponent: "search/component",
  ask: "ask",
  answerPipeline: "ask/pipeline",
  timeSeries: "time-series",
  graphIndex: "graph-index",
  evals: "evals",
  exploreEmbeddings: "explore/embeddings",
  exploreReranking: "explore/reranking",
  exploreChunking: "explore/chunking",
} as const;

export type TablePage = keyof typeof TABLE_PAGES;

export function tablePagePath(table: string, page: TablePage): string {
  const rest = TABLE_PAGES[page];
  return rest ? `${tablePath(table)}/${rest}` : tablePath(table);
}

export const SQL_PATH = "/sql";
export const GRAPHS_PATH = "/graphs";
export const GRAPH_QUERY_PATH = "/graph-query";
export const MODELS_PATH = "/models";
export const RUNTIME_PROFILE_PATH = "/runtime-profile";
export const RUNTIME_PROFILE_SETTINGS_PATH = "/runtime-profile/settings";
export const GATEWAY_PATH = "/gateway";
export const CONNECTIONS_PATH = "/connections";

/** One connection, by its ID. */
export function connectionPath(connection: string): string {
  return `${CONNECTIONS_PATH}/${encodeURIComponent(connection)}`;
}
export const CLUSTER_PATH = "/cluster";
export const CLUSTER_NODES_PATH = "/cluster/nodes";
export const CLUSTER_RANGES_PATH = "/cluster/ranges";
export const USERS_PATH = "/users";
export const SECRETS_PATH = "/secrets";
export const LOGIN_PATH = "/login";
/** Preferences: what this browser keeps about how Antfarm looks and where it sends requests. */
export const PREFERENCES_PATH = "/preferences";
/** The section of Preferences that holds the API addresses. */
export const PREFERENCES_API_ANCHOR = "api";

/** The model tools, by the last part of their address. */
export const TOOLS = {
  chunk: "/tools/chunk",
  extract: "/tools/extract",
  rerank: "/tools/rerank",
  knowledgeGraph: "/tools/knowledge-graph",
  embed: "/tools/embed",
  read: "/tools/read",
  transcribe: "/tools/transcribe",
} as const;

/** The table an address is under and what follows it, or null outside a table. */
export function parseTableRoute(pathname: string): { table: string; rest: string } | null {
  const match = pathname.match(/^\/tables\/([^/]+)(?:\/(.*))?$/);
  if (!match?.[1] || match[1].toLowerCase() === "new") return null;
  let table: string;
  try {
    table = decodeURIComponent(match[1]);
  } catch {
    return null;
  }
  return { table, rest: (match[2] ?? "").replace(/\/+$/, "") };
}

// Old addresses.

/** `/tables/{table}?section=` named a table's pages before they had addresses of their own. */
const SECTION_PAGES: Record<string, TablePage> = {
  overview: "overview",
  indexes: "indexes",
  schema: "settings",
  semantic: "search",
  faceted: "searchComponent",
  graph: "graphIndex",
  "time-series": "timeSeries",
  bulk: "uploadDocuments",
  "document-builder": "addDocument",
  artifacts: "artifacts",
  privacy: "privacy",
  reprocess: "reprocess",
};

/**
 * Old addresses of the pages that now sit under a table. An old address
 * named its table with `?table=`, when it named one.
 */
const TABLE_PAGE_MOVES: Record<string, TablePage> = {
  "/data/playground/chat": "ask",
  "/data/playground/rag": "answerPipeline",
  "/data/playground/evals": "evals",
  "/data/playground/embed": "exploreEmbeddings",
  "/data/playground/rerank": "exploreReranking",
  "/data/playground/chunk": "exploreChunking",
  "/retrieval": "search",
  "/retrieval/search": "search",
  "/retrieval/ask": "ask",
  "/retrieval/evaluate": "evals",
  "/retrieval/graph": "graphIndex",
  "/ingest": "uploadDocuments",
  "/ingest/upload": "uploadDocuments",
  "/ingest/manual": "addDocument",
  "/ingest/artifacts": "artifacts",
  "/ingest/reprocess": "reprocess",
};

/** Old instance addresses that moved without changing what they need. */
const MOVED: Record<string, string> = {
  "/create": CREATE_TABLE_PATH,
  "/inference/models": MODELS_PATH,
  "/inference/gateway": GATEWAY_PATH,
  "/inference/playground/chunk": TOOLS.chunk,
  "/inference/playground/extract": TOOLS.extract,
  "/inference/playground/rerank": TOOLS.rerank,
  "/inference/playground/kg": TOOLS.knowledgeGraph,
  "/inference/playground/embed": TOOLS.embed,
  "/inference/playground/read": TOOLS.read,
  "/inference/playground/transcribe": TOOLS.transcribe,
  // Rewriting is done by a model of the Models list, and has no tool of its own.
  "/inference/playground/rewrite": MODELS_PATH,
};

/**
 * On Tables, the page of a table that an old address asked for, when the
 * address named no table. Tables says which page it is and opens it for the
 * table chosen. Any other address drops it.
 */
export const OPEN_TABLE_PAGE_PARAM = "open";

/** The table page Tables was asked to open, or null for none or an unknown one. */
export function tablePageToOpen(params: URLSearchParams): TablePage | null {
  const page = params.get(OPEN_TABLE_PAGE_PARAM);
  return page && Object.hasOwn(TABLE_PAGES, page) ? (page as TablePage) : null;
}

function withSearch(path: string, params: URLSearchParams): string {
  const search = params.toString();
  return search ? `${path}?${search}` : path;
}

/**
 * Where an old address leads now, with the rest of its query string kept, or
 * null for an address that is not an old one. `search` is the query string,
 * with or without its question mark.
 */
export function movedAddress(pathname: string, search: string): string | null {
  const path = pathname.length > 1 ? pathname.replace(/\/+$/, "") : pathname;
  const params = new URLSearchParams(search);

  const moved = Object.hasOwn(MOVED, path) ? MOVED[path] : undefined;
  if (moved) return withSearch(moved, params);

  const page = Object.hasOwn(TABLE_PAGE_MOVES, path) ? TABLE_PAGE_MOVES[path] : undefined;
  if (page) {
    const table = params.get("table");
    // Without a table, Tables asks for one and opens the page for it.
    if (!table)
      return withSearch(TABLES_PATH, new URLSearchParams({ [OPEN_TABLE_PAGE_PARAM]: page }));
    params.delete("table");
    return withSearch(tablePagePath(table, page), params);
  }

  // Any other old playground had no page of its own under a table.
  if (/^\/data\/playground\/[^/]+$/.test(path)) return TABLES_PATH;

  const route = parseTableRoute(path);
  if (route && route.rest === "" && params.has("section")) {
    const page = SECTION_PAGES[params.get("section") ?? ""] ?? "overview";
    params.delete("section");
    return withSearch(tablePagePath(route.table, page), params);
  }

  return null;
}

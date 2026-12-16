/**
 * How a table reads on its pages: its addresses, its requests, its status,
 * the rule a name follows, and what to say when a request fails. Tables,
 * Create table, the table's Overview and Table settings all describe a table
 * with what is here, so the same table reads the same on each.
 */

import type { StatusValue } from "@antfly/design-system/console";
import {
  type AntflyClient,
  type CreateTableRequest,
  queryResultTotalHits,
  type TableSchema,
  type TableStatus,
} from "@antfly/sdk";
import {
  type ApiConnection,
  isOutcomeUnknown,
  sharedRequestError,
  statusOfError,
} from "@/lib/api-request";
import { CREATE_TABLE_PATH, TABLES_PATH, tablePagePath, tablePath } from "@/lib/routes";

export type Table = TableStatus;
export type { CreateTableRequest, TableSchema };

/**
 * What a request about tables is sent with. A request goes through the
 * client of `@antfly/sdk`, whose refusals carry the HTTP status the sentence
 * a page shows is chosen by, and through `apiRequest` with the connection
 * where the client has no method for it.
 */
export interface TablesApi {
  client: AntflyClient;
  connection: ApiConnection;
}

// Addresses.

export { CREATE_TABLE_PATH, TABLES_PATH, tablePath };

export function tableSettingsPath(table: string): string {
  return tablePagePath(table, "settings");
}

// Requests.

/** The key the list of tables is kept under in the query cache. */
export function tablesQueryKey(apiUrl: string) {
  return [apiUrl, "tables"] as const;
}

/** The key one table is kept under. It is under the list's key, so a change to tables reaches it. */
export function tableQueryKey(apiUrl: string, table: string) {
  return [...tablesQueryKey(apiUrl), table] as const;
}

/** The key a table's number of documents is kept under. */
export function tableDocumentsQueryKey(apiUrl: string, table: string) {
  return [...tableQueryKey(apiUrl, table), "documents"] as const;
}

/** Every table this person may read, by name. */
export async function listTables(api: TablesApi): Promise<Table[]> {
  const tables = await api.client.tables.list();
  return [...(tables ?? [])].sort((a, b) => a.name.localeCompare(b.name));
}

/** One table, by name. Null when the instance has no such table. */
export async function getTable(api: TablesApi, table: string): Promise<Table | null> {
  try {
    return ((await api.client.tables.get(table)) as Table | undefined) ?? null;
  } catch (cause) {
    if (statusOfError(cause) === 404) return null;
    throw cause;
  }
}

/**
 * How many documents a table holds. The API has no count on a table, so this
 * runs a query that matches everything and returns nothing. A table the
 * server reports as empty is not asked.
 */
export async function countTableDocuments(
  api: TablesApi,
  table: Pick<Table, "name" | "storage_status">,
  signal?: AbortSignal
): Promise<number | null> {
  if (table.storage_status?.empty) return 0;
  const result = await api.client.tables.query(
    table.name,
    { filter_query: { match_all: {} }, count: true, limit: 0 },
    { signal }
  );
  return queryResultTotalHits(result?.responses?.[0]) ?? null;
}

/** How many documents "Detect from data" reads. */
export const SAMPLE_SIZE = 50;

/** A few of a table's documents, for finding the fields they hold. */
export async function sampleTableDocuments(
  api: TablesApi,
  table: string
): Promise<Array<Record<string, unknown>>> {
  const result = await api.client.tables.query(table, {
    full_text_search: { match_all: {} },
    limit: SAMPLE_SIZE,
  });
  const hits = result?.responses?.[0]?.hits?.hits ?? [];
  return hits
    .map((hit) => hit._source)
    .filter((source): source is Record<string, unknown> => !!source && typeof source === "object");
}

export async function createTable(
  api: TablesApi,
  name: string,
  request: CreateTableRequest
): Promise<void> {
  await api.client.tables.create(name, request);
}

/** Replaces the whole schema of a table. */
export function replaceTableSchema(
  api: TablesApi,
  table: string,
  schema: TableSchema
): Promise<unknown> {
  return api.client.tables.replaceSchema(table, schema);
}

/** Drops a table, with its documents and its indexes. */
export async function dropTable(api: TablesApi, table: string): Promise<void> {
  await api.client.tables.drop(table);
}

// How a table reads.

type IndexOfTable = { type?: string };

function indexesOf(table: Pick<Table, "indexes">): IndexOfTable[] {
  return Object.values(table.indexes ?? {}) as IndexOfTable[];
}

/** True when the table holds no documents, as far as is known without counting them. */
function isEmpty(table: Pick<Table, "storage_status">, documents?: number | null): boolean {
  if (typeof documents === "number") return documents === 0;
  return table.storage_status?.empty === true;
}

/**
 * Where a table is: Rebuilding while a schema change is applied, Empty with
 * no documents, Setup needed with documents and no index to search them, and
 * Ready otherwise. `documents` is the count, when it is known.
 */
export function tableStatus(
  table: Pick<Table, "indexes" | "migration" | "storage_status">,
  documents?: number | null
): StatusValue {
  if (table.migration) return { kind: "info", label: "Rebuilding" };
  if (isEmpty(table, documents)) return { kind: "neutral", label: "Empty" };
  if (indexesOf(table).length === 0) return { kind: "warn", label: "Setup needed" };
  return { kind: "ok", label: "Ready" };
}

/** The schema versions a table is rebuilt between, under its Rebuilding status: "v1 to v2". */
export function tableRebuildingVersions(table: Pick<Table, "migration" | "schema">): string | null {
  const from = table.migration?.read_schema?.version;
  const to = table.schema?.version;
  if (typeof from !== "number" || typeof to !== "number") return null;
  return `v${from} to v${to}`;
}

/** The order the Status column sorts by: what needs attention first. */
export function tableStatusRank(status: StatusValue): number {
  return ["Setup needed", "Rebuilding", "Empty", "Ready"].indexOf(status.label);
}

const INDEX_KINDS: ReadonlyArray<{ type: string; word: string }> = [
  { type: "embeddings", word: "vector" },
  { type: "full_text", word: "full-text" },
  { type: "graph", word: "graph" },
  { type: "algebraic", word: "algebraic" },
  { type: "relational", word: "relational" },
];

/** The indexes of a table, counted by type: "2 vector, 1 full-text", or "None". */
export function tableIndexSummary(table: Pick<Table, "indexes">): string {
  const indexes = indexesOf(table);
  if (indexes.length === 0) return "None";
  const parts = INDEX_KINDS.map(({ type, word }) => {
    const count = indexes.filter((index) => index.type === type).length;
    return count > 0 ? `${count} ${word}` : null;
  }).filter((part): part is string => part !== null);
  const known = INDEX_KINDS.map((kind) => kind.type);
  const other = indexes.filter((index) => !known.includes(index.type ?? "")).length;
  if (other > 0) parts.push(`${other} other`);
  return parts.join(", ");
}

/** The bytes a table holds on disk, or null when the server does not say. */
export function tableSize(table: Pick<Table, "storage_status">): number | null {
  const size = table.storage_status?.disk_usage;
  return typeof size === "number" ? size : null;
}

export function tableShardCount(table: Pick<Table, "shards">): number {
  return Object.keys(table.shards ?? {}).length;
}

/** The document types of a table and the version of its schema: "2 document types, version 3". */
export function tableSchemaSummary(table: Pick<Table, "schema">): string | null {
  const schema = table.schema;
  if (!schema) return null;
  const types = Object.keys(schema.document_schemas ?? {}).length;
  const counted =
    types === 0 ? "No document types" : types === 1 ? "1 document type" : `${types} document types`;
  return typeof schema.version === "number" ? `${counted}, version ${schema.version}` : counted;
}

/** Whether the table can be searched, or what it still needs. */
export function tableRetrieval(
  table: Pick<Table, "indexes" | "storage_status">,
  documents?: number | null
): string {
  if (isEmpty(table, documents)) return "Needs documents";
  if (indexesOf(table).length === 0) return "Needs an index";
  return "Ready";
}

/** A page that reads a table to find something, with what it is for and whether it can run. */
export interface RetrievalPage {
  page: "search" | "ask" | "evals" | "graphIndex";
  label: string;
  purpose: string;
  status: StatusValue;
  /** What the page still needs, under its status, or null when it is ready. */
  needs: string | null;
}

/** The pages that search a table, for its Overview, each with what it still needs. */
export function tableRetrievalPages(
  table: Pick<Table, "indexes" | "storage_status">,
  documents?: number | null
): RetrievalPage[] {
  const readiness = tableRetrieval(table, documents);
  const needs = readiness === "Ready" ? null : readiness;
  const status = (missing: string | null): StatusValue =>
    missing === null ? { kind: "ok", label: "Ready" } : { kind: "warn", label: "Setup needed" };
  const graph = indexesOf(table).some((index) => index.type === "graph")
    ? needs
    : (needs ?? "Needs a graph index");
  return [
    {
      page: "search",
      label: "Search",
      purpose: "Find documents by their words or their meaning.",
      status: status(needs),
      needs,
    },
    {
      page: "ask",
      label: "Ask",
      purpose: "Ask a question and get an answer drawn from the documents.",
      status: status(needs),
      needs,
    },
    {
      page: "evals",
      label: "Eval sets",
      purpose: "Measure how well search finds the documents it should.",
      status: status(needs),
      needs,
    },
    {
      page: "graphIndex",
      label: "Graph index",
      purpose: "Follow the relationships between documents.",
      status: status(graph),
      needs: graph,
    },
  ];
}

/** What the alert on the Overview says while a schema change is applied, or null. */
export function tableRebuilding(table: Pick<Table, "migration" | "schema">): string | null {
  if (!table.migration) return null;
  const from = table.migration.read_schema?.version;
  const to = table.schema?.version;
  if (typeof from !== "number" || typeof to !== "number") {
    return "The table is being rebuilt for a new schema. Searches use the earlier schema until it is done.";
  }
  return `Rebuilding from version ${from} to ${to}. Searches use version ${from} until it is done.`;
}

// Creating a table.

/** The rule a table name follows, stated under the field. */
export const TABLE_NAME_RULE = "Use letters, numbers, dots, dashes or underscores.";

const TABLE_NAME_PATTERN = /^[a-zA-Z0-9._-]+$/;

/** Why a name cannot be used, or null when it can. */
export function tableNameError(value: string): string | null {
  const name = value.trim();
  if (!name) return "Enter a table name.";
  if (!TABLE_NAME_PATTERN.test(name)) return `This name cannot be used. ${TABLE_NAME_RULE}`;
  // The address of Create table would be taken for this table's page.
  // The router matches addresses without regard to case, so "New" is taken too.
  if (name.toLowerCase() === "new") return `A table cannot be named "${name}".`;
  return null;
}

// Permissions. The server asks for the Admin permission on a table to change it.

export type HasPermission = (resource: string, resourceType: string, type: string) => boolean;

/** Why this person may not create a table, or undefined when they may. */
export function createTableUnavailable(hasPermission: HasPermission): string | undefined {
  return hasPermission("*", "table", "admin")
    ? undefined
    : "Only a person with the Admin permission on all tables can create a table.";
}

/** Why this person may not change a table, or undefined when they may. */
export function changeTableUnavailable(
  hasPermission: HasPermission,
  table: string
): string | undefined {
  return hasPermission(table, "table", "admin")
    ? undefined
    : "Only a person with the Admin permission on this table can change it.";
}

// Sentences.

/** Shown in place of a table's page for a person who may not read the table. */
export const TABLE_READ_NOTICE =
  "Your account may not read this table. Ask an administrator for the Read permission on it.";

/** What dropping a table takes away, stated before it is dropped. */
export const DROP_TABLE_CONSEQUENCE =
  "The table's documents and indexes are deleted. This cannot be undone.";

/** Shown in place of Settings when it is not known whether the table was dropped. */
export const DROP_TABLE_OUTCOME_UNKNOWN = {
  title: "Unable to tell whether the table was dropped",
  message:
    "It is not known whether this table was dropped. Retry to read the table again and see whether it is still here.",
};

/** Shown with the schema when it is not known whether it was saved. Save waits for the check. */
export const SAVE_SCHEMA_OUTCOME_UNKNOWN =
  "It is not known whether the schema was saved. Retry to read the table again and see the schema it holds.";

/** After the check, when the table holds another schema than before the save. */
export const SCHEMA_CHECKED_CHANGED = "The form shows the schema the table holds now.";

/** After the check, when the table holds the schema it held before the save. */
export const SCHEMA_CHECKED_UNCHANGED =
  "The schema was not saved. Your changes are still in the form.";

export type TableAction = "load" | "create" | "save-schema" | "drop" | "sample";

const FALLBACK: Record<TableAction, string> = {
  load: "Tables could not be loaded. Retry in a moment.",
  create: "The table could not be created. Try again in a moment.",
  "save-schema": "The schema could not be saved. Try again in a moment.",
  drop: "The table could not be dropped. Try again in a moment.",
  sample: "The table's documents could not be read. Try again in a moment.",
};

/** What to say when a request about tables fails. Text from the server is never shown. */
export function tableErrorMessage(action: TableAction, error: unknown): string {
  if (isOutcomeUnknown(error)) {
    if (action === "drop") return DROP_TABLE_OUTCOME_UNKNOWN.message;
    if (action === "save-schema") return SAVE_SCHEMA_OUTCOME_UNKNOWN;
  }
  const shared = sharedRequestError(error);
  if (shared) return shared;
  // The client refuses a request it can tell is wrong before sending it.
  if (error instanceof TypeError && action === "create") {
    return "The server would not accept this table. Check its indexes, then try again.";
  }
  const status = statusOfError(error);
  if (status === 409 && action === "create") return "A table with this name already exists.";
  if (status === 400) {
    if (action === "create") {
      return "The server did not accept this table. Check its name, schema and indexes.";
    }
    if (action === "save-schema") {
      return "The server did not accept this schema. Check its document types and fields.";
    }
  }
  if (status === 404 && action !== "load" && action !== "create") {
    return "This table no longer exists.";
  }
  if (status === 503) return "The server is busy with another change. Try again in a moment.";
  return FALLBACK[action];
}

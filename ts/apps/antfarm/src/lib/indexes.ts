/**
 * How an index reads on its pages: its addresses, its requests, its type and
 * status, and what to say when a request fails. Indexes, Create index and the
 * Index page all describe an index with what is here. An index belongs to a
 * table, so its pages and its requests are under the table's.
 */

import type { StatusValue } from "@antfly/design-system/console";
import type { CreateIndexRequest, IndexConfig, IndexStatus } from "@antfly/sdk";
import { isOutcomeUnknown, sharedRequestError, statusOfError } from "@/lib/api-request";
import { tablePagePath } from "@/lib/routes";
import { type TablesApi, tableQueryKey } from "@/lib/tables";

export type Index = IndexStatus;
export type { CreateIndexRequest, IndexConfig };

// Addresses.

export function indexesPath(table: string): string {
  return tablePagePath(table, "indexes");
}

export function createIndexPath(table: string): string {
  return tablePagePath(table, "createIndex");
}

export function indexPath(table: string, index: string): string {
  return `${indexesPath(table)}/${encodeURIComponent(index)}`;
}

// Requests.

/** The key a table's indexes are kept under. It is under the table's key, so a change to the table reaches it. */
export function indexesQueryKey(apiUrl: string, table: string) {
  return [...tableQueryKey(apiUrl, table), "indexes"] as const;
}

/** The key one index is kept under. */
export function indexQueryKey(apiUrl: string, table: string, index: string) {
  return [...indexesQueryKey(apiUrl, table), index] as const;
}

/** The indexes of a table, by name. */
export async function listIndexes(api: TablesApi, table: string): Promise<Index[]> {
  const indexes = (await api.client.indexes.list(table)) as Index[] | null;
  return [...(indexes ?? [])].sort((a, b) => indexName(a).localeCompare(indexName(b)));
}

/** One index, by name. Null when the table has no such index. */
export async function getIndex(
  api: TablesApi,
  table: string,
  index: string
): Promise<Index | null> {
  try {
    return (await api.client.indexes.get(table, index)) as Index;
  } catch (cause) {
    if (statusOfError(cause) === 404) return null;
    throw cause;
  }
}

export async function createIndex(
  api: TablesApi,
  table: string,
  index: string,
  request: CreateIndexRequest
): Promise<void> {
  await api.client.indexes.create(table, index, request);
}

/** Drops an index. The table's documents stay. */
export async function dropIndex(api: TablesApi, table: string, index: string): Promise<void> {
  await api.client.indexes.drop(table, index);
}

/** Whether this server builds indexes from artifacts: it can, it cannot yet, or it never does. */
export type ArtifactSources = "available" | "upgrade_pending" | "unsupported";

/** The key what this server can index is kept under. */
export function indexCapabilitiesQueryKey(apiUrl: string) {
  return [apiUrl, "index-capabilities"] as const;
}

/** Whether this server builds indexes from artifacts, from what its status says. */
export async function getArtifactSources(api: TablesApi): Promise<ArtifactSources> {
  const status = await api.client.getStatus();
  const capabilities = status.index_capabilities;
  return (
    capabilities?.artifact_sources_state ??
    (capabilities?.artifact_sources === true ? "available" : "unsupported")
  );
}

// How an index reads.

type Loose = Record<string, unknown>;

function configOf(index: Pick<Index, "config">): Loose {
  return (index.config ?? {}) as Loose;
}

function statsOf(index: Pick<Index, "status">): Loose {
  return (index.status ?? {}) as Loose;
}

function text(value: unknown): string | null {
  return typeof value === "string" && value.trim() !== "" ? value : null;
}

export function indexName(index: Pick<Index, "config">): string {
  return text(configOf(index).name) ?? "";
}

const INDEX_TYPE_LABELS: Record<string, string> = {
  embeddings: "Vector",
  full_text: "Full-text",
  graph: "Graph",
  algebraic: "Algebraic",
  relational: "Relational",
};

/** The kind of index, in words: Vector, Full-text, Graph, Algebraic or Relational. */
export function indexType(index: Pick<Index, "config">): string {
  const type = text(configOf(index).type);
  if (!type) return "Unknown";
  return INDEX_TYPE_LABELS[type] ?? type.charAt(0).toUpperCase() + type.slice(1).replace(/_/g, " ");
}

/**
 * Where an index is: Failed when the server reports an error, Building while
 * it catches up with the table's documents, Partial when it answers from part
 * of them, and Ready otherwise.
 */
export function indexStatus(index: Pick<Index, "status">): StatusValue {
  const stats = statsOf(index);
  const readiness = text(stats.readiness_state);
  if (readiness === "failed" || text(stats.error)) return { kind: "error", label: "Failed" };
  if (readiness === "pending" || stats.rebuilding === true || stats.backfill_active === true) {
    return { kind: "info", label: "Building" };
  }
  if (readiness === "queryable_partial") return { kind: "warn", label: "Partial" };
  return { kind: "ok", label: "Ready" };
}

/** The order the Status column sorts by: what needs attention first. */
export function indexStatusRank(status: StatusValue): number {
  return ["Failed", "Building", "Partial", "Ready"].indexOf(status.label);
}

function embedderOf(index: Pick<Index, "config">): Loose | null {
  const embedder = configOf(index).embedder;
  return typeof embedder === "object" && embedder !== null ? (embedder as Loose) : null;
}

const PROVIDER_LABELS: Record<string, string> = {
  antfly: "Antfly",
  ollama: "Ollama",
  openai: "OpenAI",
  openrouter: "OpenRouter",
  gemini: "Gemini",
  vertex: "Vertex AI",
  cohere: "Cohere",
  bedrock: "Amazon Bedrock",
  cloudflare: "Cloudflare",
  mock: "Mock",
};

/** The provider of the model a vector index embeds with, by name, or null. */
export function indexProvider(index: Pick<Index, "config">): string | null {
  const provider = text(embedderOf(index)?.provider);
  return provider ? (PROVIDER_LABELS[provider] ?? provider) : null;
}

/** The model a vector index embeds with, or null for an index without one. */
export function indexModel(index: Pick<Index, "config">): string | null {
  return text(embedderOf(index)?.model);
}

/** The length of the vectors a vector index holds, or null. */
export function indexDimension(index: Pick<Index, "config">): number | null {
  const dimension = configOf(index).dimension;
  return typeof dimension === "number" && dimension > 0 ? dimension : null;
}

/** How many documents the index holds, or null when the server does not say. */
export function indexedCount(index: Pick<Index, "status">): number | null {
  const count = statsOf(index).total_indexed;
  return typeof count === "number" ? count : null;
}

/** The bytes the index holds on disk, or null when the server does not say. */
export function indexSize(index: Pick<Index, "status">): number | null {
  const size = statsOf(index).disk_usage;
  return typeof size === "number" ? size : null;
}

/** The version in the name of an index the table built for a schema: `full_text_index_v2` is 2. */
export function indexVersion(index: Pick<Index, "config">): number | null {
  const match = indexName(index).match(/_v(\d+)$/);
  return match?.[1] ? Number(match[1]) : null;
}

/** The error the server reports for the index, kept as data for the page's log. */
export function indexError(index: Pick<Index, "status">): string | null {
  return text(statsOf(index).error);
}

/**
 * True for the full-text index a table builds for its schema. The table needs
 * it, so it cannot be dropped.
 */
export function isBuiltInIndex(index: Pick<Index, "config">): boolean {
  return indexName(index).startsWith("full_text_index");
}

/** The index's configuration as the text its page shows. */
export function indexConfigurationJson(index: Pick<Index, "config">): string {
  return JSON.stringify(index.config ?? {}, null, 2);
}

/** The readiness state the server reports, as it reports it ("queryable_partial"), or null. */
export function indexReadinessState(index: Pick<Index, "status">): string | null {
  return text(statsOf(index).readiness_state);
}

/** The types of the indexes listed, in words, each once, in order. */
export function indexTypesOf(indexes: Pick<Index, "config">[]): string[] {
  return [...new Set(indexes.map(indexType))].sort((a, b) => a.localeCompare(b));
}

/** What Create index says about a relational index written as JSON. */
export const RELATIONAL_INDEX_HELP =
  'A relational index names its "keys", from 1 to 32 columns in order, and may add "include_columns" and a "where" comparison. Its columns must exist in a relational table. Write a 64-bit integer as a string to keep it exact. A query of a partial index repeats every comparison of its "where".';

// Creating an index.

/** The rule an index name follows, stated under the field. */
export const INDEX_NAME_RULE = "Use letters, numbers, dashes or underscores.";

const INDEX_NAME_PATTERN = /^[a-zA-Z0-9_-]+$/;

/** Why a name cannot be used, or null when it can. */
export function indexNameError(value: string): string | null {
  const name = value.trim();
  if (!name) return "Enter an index name.";
  if (!INDEX_NAME_PATTERN.test(name)) return `This name cannot be used. ${INDEX_NAME_RULE}`;
  // The address of Create index would be taken for this index's page.
  // The router matches addresses without regard to case, so "New" is taken too.
  if (name.toLowerCase() === "new") return `An index cannot be named "${name}".`;
  return null;
}

// Sentences.

/** What dropping an index takes away, stated before it is dropped. */
export const DROP_INDEX_CONSEQUENCE =
  "Search that uses this index stops working. The table's documents stay. This cannot be undone.";

/** Shown in place of the index when it is not known whether it was dropped. */
export const DROP_INDEX_OUTCOME_UNKNOWN = {
  title: "Unable to tell whether the index was dropped",
  message:
    "It is not known whether this index was dropped. Retry to read the index again and see whether it is still here.",
};

export type IndexAction = "load" | "create" | "drop";

const FALLBACK: Record<IndexAction, string> = {
  load: "Indexes could not be loaded. Retry in a moment.",
  create: "The index could not be created. Try again in a moment.",
  drop: "The index could not be dropped. Try again in a moment.",
};

/** What to say when a request about indexes fails. Text from the server is never shown. */
export function indexErrorMessage(action: IndexAction, error: unknown): string {
  if (action === "drop" && isOutcomeUnknown(error)) return DROP_INDEX_OUTCOME_UNKNOWN.message;
  const shared = sharedRequestError(error);
  if (shared) return shared;
  const name = error instanceof Error ? error.name : "";
  if (name === "StorageResourceExhaustedError") {
    return "The server is out of storage for a new index. Free some space, then try again.";
  }
  if (name === "IndexMutationTemporarilyUnavailableError") {
    return "The server cannot change indexes right now. Try again in a moment.";
  }
  // The client refuses a configuration it can tell is wrong before sending it.
  if (error instanceof TypeError && action === "create") {
    return "This index configuration cannot be used. Check its sources and fields.";
  }
  const status = statusOfError(error);
  if (status === 409 && action === "create") return "An index with this name already exists.";
  if (status === 400 && action === "create") {
    return "The server did not accept this index. Check its name, source and model.";
  }
  if (status === 404) {
    if (action === "drop") return "This index no longer exists.";
    if (action === "create") return "This table no longer exists.";
  }
  if (status === 503) return "The server is busy with another change. Try again in a moment.";
  return FALLBACK[action];
}

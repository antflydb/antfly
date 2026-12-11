/**
 * Graphs as their pages read them: the definition form, the requests, the
 * addresses and the sentences. A graph is a named definition over tables:
 * node labels over document tables, and relationship types over graph indexes.
 *
 * The catalog requests are sent with `apiRequest`, because the SDK's graph
 * methods throw a refusal without its HTTP status. A refusal carries its
 * HTTP status, which the page's sentence is chosen by.
 */

import type { GraphCatalogEntry, GraphDefinition } from "@antfly/sdk";
import {
  type ApiConnection,
  apiRequest,
  sharedRequestError,
  statusOfError,
} from "@/lib/api-request";
import { GRAPH_QUERY_PATH, GRAPHS_PATH } from "@/lib/routes";
import type { TablesApi } from "@/lib/tables";

export type Graph = GraphCatalogEntry;
export type { GraphDefinition };
export type GraphLabel = GraphDefinition["labels"][number];
export type GraphRelationship = NonNullable<GraphDefinition["relationships"]>[number];

// Addresses.

export { GRAPH_QUERY_PATH, GRAPHS_PATH };
export const CREATE_GRAPH_PATH = `${GRAPHS_PATH}/new`;

export function graphPath(graph: string): string {
  return `${GRAPHS_PATH}/${encodeURIComponent(graph)}`;
}

export function graphSettingsPath(graph: string): string {
  return `${graphPath(graph)}/settings`;
}

/** Graph query, with a graph chosen. */
export function graphQueryPath(graph?: string): string {
  return graph ? `${GRAPH_QUERY_PATH}?graph=${encodeURIComponent(graph)}` : GRAPH_QUERY_PATH;
}

// Requests.

export function graphsQueryKey(apiUrl: string) {
  return [apiUrl, "graphs"] as const;
}

export function graphQueryKey(apiUrl: string, graph: string) {
  return [...graphsQueryKey(apiUrl), graph] as const;
}

function graphAddress(graph: string): string {
  return `/graphs/${encodeURIComponent(graph)}`;
}

/** Every graph of this instance, by name. */
export async function listGraphs(
  connection: ApiConnection,
  signal?: AbortSignal
): Promise<Graph[]> {
  const graphs = await apiRequest<Graph[] | undefined>(
    connection,
    "GET",
    "/graphs",
    undefined,
    signal
  );
  return [...(graphs ?? [])].sort((a, b) => a.name.localeCompare(b.name));
}

/** One graph, or null when this instance has none with that name. */
export async function getGraph(
  connection: ApiConnection,
  graph: string,
  signal?: AbortSignal
): Promise<Graph | null> {
  try {
    return (
      (await apiRequest<Graph>(connection, "GET", graphAddress(graph), undefined, signal)) ?? null
    );
  } catch (error) {
    if (statusOfError(error) === 404) return null;
    throw error;
  }
}

/**
 * Creates a graph. The server may answer that the graph is committed and not
 * yet visible, with no graph in its answer: the result is then null.
 */
export async function createGraph(
  connection: ApiConnection,
  name: string,
  definition: GraphDefinition
): Promise<Graph | null> {
  const answer = await apiRequest<Graph | Record<string, unknown> | undefined>(
    connection,
    "POST",
    graphAddress(name),
    definition
  );
  return answer && "graph_id" in answer ? (answer as Graph) : null;
}

/** Replaces a graph's definition. A definition changed elsewhere since `revision` is refused with 409. */
export async function updateGraph(
  connection: ApiConnection,
  name: string,
  revision: string,
  definition: GraphDefinition
): Promise<Graph | null> {
  const answer = await apiRequest<Graph | Record<string, unknown> | undefined>(
    connection,
    "PUT",
    graphAddress(name),
    { expected_revision: revision, definition }
  );
  return answer && "graph_id" in answer ? (answer as Graph) : null;
}

export async function dropGraph(connection: ApiConnection, name: string): Promise<void> {
  await apiRequest(connection, "DELETE", graphAddress(name));
}

/** The statement that checks a graph: it reads every relationship type and returns no rows. */
export const READINESS_STATEMENT = "MATCH ()-[r]->() RETURN r LIMIT 0";

/** Asks the server whether a graph can be queried now. It returns the revision it is ready at. */
export async function checkGraphReadiness(
  api: TablesApi,
  graph: string,
  signal?: AbortSignal
): Promise<string | null> {
  const result = await api.client.graphs.execute(graph, { query: READINESS_STATEMENT }, { signal });
  return result.complete ? String(result.graph_revision) : null;
}

// How a graph reads.

/** The table a label reads, with its database and namespace when they are not the defaults. */
export function labelTable(label: Pick<GraphLabel, "table">): string {
  if (typeof label.table === "string") return label.table;
  const { database, namespace, table } = label.table;
  return `${database ?? "default"}.${namespace ?? "public"}.${table}`;
}

/** The table name alone, to link to its pages. Null for a table outside the default namespace. */
export function labelTableLink(label: Pick<GraphLabel, "table">): string | null {
  return typeof label.table === "string" ? label.table : null;
}

/** A name as Cypher writes it. */
export function quoteName(name: string): string {
  return `\`${name.replaceAll("`", "``")}\``;
}

/** The patterns a graph's definition allows, one to a line, as Cypher writes them. */
export function cypherPatterns(definition: GraphDefinition): string {
  const relationships = definition.relationships ?? [];
  if (relationships.length === 0) {
    return definition.labels.map((label) => `(:${quoteName(label.name)})`).join("\n");
  }
  return relationships
    .map(
      (edge) =>
        `(:${quoteName(edge.source_label)})-[:${quoteName(edge.name)}]->(:${quoteName(edge.target_label)})`
    )
    .join("\n");
}

export function definitionJson(definition: GraphDefinition): string {
  return JSON.stringify(definition, null, 2);
}

// The definition form.

export interface LabelRow {
  id: string;
  name: string;
  table: string;
  database: string;
  namespace: string;
  /** The filter, as the text of a JSON object. Empty for every document of the table. */
  filter: string;
}

export interface RelationshipRow {
  id: string;
  name: string;
  index: string;
  storedType: string;
  sourceLabel: string;
  targetLabel: string;
}

export interface GraphForm {
  labels: LabelRow[];
  relationships: RelationshipRow[];
}

/** The most labels, and the most relationship types, a graph holds. */
export const GRAPH_LIMITS = { labels: 64, relationships: 64 };

let nextRow = 0;
function rowId(): string {
  nextRow += 1;
  return `row-${nextRow}`;
}

export function newLabelRow(name = ""): LabelRow {
  return { id: rowId(), name, table: "", database: "", namespace: "", filter: "" };
}

export function newRelationshipRow(): RelationshipRow {
  return { id: rowId(), name: "", index: "", storedType: "", sourceLabel: "", targetLabel: "" };
}

/** The form a new graph starts from: one label. */
export function emptyGraphForm(): GraphForm {
  return { labels: [newLabelRow("Document")], relationships: [] };
}

export function formOfDefinition(definition: GraphDefinition): GraphForm {
  return {
    labels: definition.labels.map((label) => ({
      id: rowId(),
      name: label.name,
      table: typeof label.table === "string" ? label.table : label.table.table,
      database: typeof label.table === "string" ? "" : (label.table.database ?? ""),
      namespace: typeof label.table === "string" ? "" : (label.table.namespace ?? ""),
      filter: label.where ? JSON.stringify(label.where, null, 2) : "",
    })),
    relationships: (definition.relationships ?? []).map((edge) => ({
      id: rowId(),
      name: edge.name,
      index: edge.index,
      storedType: edge.stored_type,
      sourceLabel: edge.source_label,
      targetLabel: edge.target_label,
    })),
  };
}

/**
 * The definition a form holds, or what it still needs as one sentence. Labels
 * and relationship types each have their own names, and a relationship type
 * runs between two of the form's labels.
 */
export function definitionOfForm(form: GraphForm): {
  definition: GraphDefinition | null;
  problem: string | null;
} {
  const problem = (sentence: string) => ({ definition: null, problem: sentence });
  if (form.labels.length === 0) return problem("Add a node label.");
  const labels: GraphDefinition["labels"] = [];
  for (const row of form.labels) {
    const name = row.name.trim();
    const table = row.table.trim();
    if (!name) return problem("Enter a name for every node label.");
    if (!table) return problem(`Enter the document table of ${name}.`);
    const database = row.database.trim();
    const namespace = row.namespace.trim();
    const label: GraphLabel = {
      name,
      table:
        database || namespace
          ? { table, database: database || "default", namespace: namespace || "public" }
          : table,
    };
    if (row.filter.trim()) {
      let where: unknown;
      try {
        where = JSON.parse(row.filter);
      } catch {
        return problem(`The filter of ${name} is not JSON.`);
      }
      if (where === null || typeof where !== "object" || Array.isArray(where)) {
        return problem(`The filter of ${name} must be a JSON object.`);
      }
      label.where = where as Record<string, unknown>;
    }
    labels.push(label);
  }
  const names = new Set(labels.map((label) => label.name));
  if (names.size !== labels.length) return problem("Give every node label a name of its own.");
  const relationships: GraphRelationship[] = [];
  for (const row of form.relationships) {
    const name = row.name.trim();
    if (!name) return problem("Enter a name for every relationship type.");
    if (!row.index.trim()) return problem(`Enter the source graph index of ${name}.`);
    if (!row.storedType.trim()) return problem(`Enter the stored edge type of ${name}.`);
    if (!names.has(row.sourceLabel) || !names.has(row.targetLabel)) {
      return problem(`Choose the source label and the target label of ${name}.`);
    }
    relationships.push({
      name,
      index: row.index.trim(),
      source_label: row.sourceLabel,
      target_label: row.targetLabel,
      stored_type: row.storedType.trim(),
    });
  }
  if (new Set(relationships.map((edge) => edge.name)).size !== relationships.length) {
    return problem("Give every relationship type a name of its own.");
  }
  return { definition: { labels, relationships }, problem: null };
}

/**
 * The form's rows as a definition, whether or not the form is complete: what
 * "Edit as JSON" starts from. A filter that is not JSON is left out.
 */
export function draftOfForm(form: GraphForm): GraphDefinition {
  return {
    labels: form.labels.map((row) => {
      const table = row.table.trim();
      const database = row.database.trim();
      const namespace = row.namespace.trim();
      const label: GraphLabel = {
        name: row.name.trim(),
        table:
          database || namespace
            ? { table, database: database || "default", namespace: namespace || "public" }
            : table,
      };
      try {
        const where: unknown = row.filter.trim() ? JSON.parse(row.filter) : null;
        if (where && typeof where === "object" && !Array.isArray(where)) {
          label.where = where as Record<string, unknown>;
        }
      } catch {
        // Left out: the JSON editor shows what can be sent.
      }
      return label;
    }),
    relationships: form.relationships.map((row) => ({
      name: row.name.trim(),
      index: row.index.trim(),
      source_label: row.sourceLabel,
      target_label: row.targetLabel,
      stored_type: row.storedType.trim(),
    })),
  };
}

/**
 * The definition a JSON text holds, or what is wrong with it. The server
 * checks the rest, so JSON can hold what the form has no fields for.
 */
export function definitionOfJson(text: string): {
  definition: GraphDefinition | null;
  problem: string | null;
} {
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch {
    return { definition: null, problem: "This is not JSON." };
  }
  const labels = (parsed as { labels?: unknown } | null)?.labels;
  if (!parsed || typeof parsed !== "object" || !Array.isArray(labels) || labels.length === 0) {
    return { definition: null, problem: 'The definition must be an object with "labels".' };
  }
  return { definition: parsed as GraphDefinition, problem: null };
}

/**
 * The form of a definition written as JSON, or why the form cannot show it:
 * the form shows a definition only when it would send the same one back.
 */
export function formOfJson(text: string): { form: GraphForm | null; refused: string | null } {
  const read = definitionOfJson(text);
  if (!read.definition) return { form: null, refused: read.problem };
  let form: GraphForm;
  try {
    form = formOfDefinition(read.definition);
  } catch {
    return { form: null, refused: "The form cannot show this definition." };
  }
  const back = definitionOfForm(form);
  const same =
    back.definition !== null &&
    JSON.stringify(normalize(back.definition)) === JSON.stringify(normalize(read.definition));
  return same
    ? { form, refused: null }
    : {
        form: null,
        refused: "The form has no fields for part of this definition, so it stays as JSON.",
      };
}

/** A definition with its optional parts spelled one way, to compare two of them. */
function normalize(definition: GraphDefinition): unknown {
  return {
    labels: definition.labels.map((label) => ({
      name: label.name,
      table: label.table,
      where: label.where ?? null,
    })),
    relationships: (definition.relationships ?? []).map((edge) => ({
      name: edge.name,
      index: edge.index,
      source_label: edge.source_label,
      target_label: edge.target_label,
      stored_type: edge.stored_type,
    })),
  };
}

// Names.

export const GRAPH_NAME_RULE = "Use letters, numbers, dashes or underscores.";

/** What is wrong with a name for a new graph, or null. */
export function graphNameError(value: string): string | null {
  const name = value.trim();
  if (!name) return "Enter a graph name.";
  if (!/^[A-Za-z0-9_-]+$/.test(name)) return GRAPH_NAME_RULE;
  if (name.toLowerCase() === "new") return 'A graph cannot be named "new".';
  return null;
}

// Sentences.

export const GRAPHS_DESCRIPTION =
  "A graph names how documents in your tables relate: node labels over document tables, and relationship types over graph indexes.";

export const GRAPHS_EMPTY =
  "No graphs yet. A graph names how documents in your tables relate, so you can query them with Cypher.";

export const GRAPHS_READ_NOTICE =
  "Your account may not read this instance's graphs. Ask an administrator for the Read permission on graphs.";

export const DROP_GRAPH_CONSEQUENCE =
  "Queries against this graph stop working. Dropping a graph deletes no documents and no index.";

export const DEFINITION_CHANGED =
  "This definition was changed elsewhere while you were editing it, so it was not saved. Reload the definition, then make your changes again.";

export type GraphAction = "load" | "create" | "save" | "drop" | "check";

const FALLBACK: Record<GraphAction, string> = {
  load: "The graphs could not be loaded. Retry in a moment.",
  create: "The graph could not be created. Try again in a moment.",
  save: "The definition could not be saved. Try again in a moment.",
  drop: "The graph could not be dropped. Try again in a moment.",
  check: "The graph could not be checked. Try again in a moment.",
};

/** What to say when a request about graphs fails. The sentence never holds text from the server. */
export function graphErrorMessage(action: GraphAction, error: unknown): string {
  const shared = sharedRequestError(error);
  if (shared) return shared;
  const status = statusOfError(error);
  if (action === "create") {
    if (status === 409) return "This instance already has a graph with this name.";
    if (status === 400 || status === 422) {
      return "The server did not accept this definition. Check that every table, graph index and stored edge type exists.";
    }
  }
  if (action === "save") {
    if (status === 409) return DEFINITION_CHANGED;
    if (status === 400 || status === 422) {
      return "The server did not accept this definition. Check that every table, graph index and stored edge type exists.";
    }
  }
  if (action === "check" && status !== null && status >= 400 && status < 500) {
    return "This graph cannot be queried now. Check that its tables and graph indexes exist and have finished building.";
  }
  if (status === 404) return "This graph no longer exists.";
  if (status === 503) return "The server is busy. Try again in a moment.";
  return FALLBACK[action];
}

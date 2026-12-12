/**
 * How a SQL statement reads on its page: the request it sends, its address,
 * how its result and a refusal read, and what the page says.
 *
 * A statement goes through `@antfly/sdk`. Nothing is sent twice: a statement
 * whose answer did not arrive may have been applied, so the page holds new
 * statements until the person has checked.
 */

import type { StatusValue } from "@antfly/design-system/console";
import { type GraphValue, SQLExecutionError, type SQLResponse } from "@antfly/sdk";
import { sharedRequestError, statusOfError } from "@/lib/api-request";
import { SQL_PATH } from "@/lib/routes";
import type { TablesApi } from "@/lib/tables";

export type SqlResult = SQLResponse;

/** The most rows one result holds. A statement that returns more is refused. */
export const SQL_ROW_LIMIT = 128;

export const DEFAULT_DATABASE = "default";
export const DEFAULT_NAMESPACE = "public";

/** The statements the header's actions send. */
export const SESSION_STATEMENTS = {
  begin: "BEGIN ISOLATION LEVEL READ COMMITTED",
  commit: "COMMIT",
  rollBack: "ROLLBACK",
} as const;

// The request.

export interface SqlForm {
  database: string;
  namespace: string;
  statement: string;
  /** The positional parameters, as the text of a JSON array. */
  parameters: string;
}

export function defaultSqlForm(): SqlForm {
  return {
    database: DEFAULT_DATABASE,
    namespace: DEFAULT_NAMESPACE,
    statement: "SELECT 1",
    parameters: "[]",
  };
}

/**
 * The positional parameters a text holds. It throws with the sentence that
 * says what is wrong: a whole number too large for a JSON number loses digits
 * on the way, so it is passed as text.
 */
export function sqlParameters(text: string): unknown[] {
  if (text.length > 1 << 20) throw new Error("The parameters are larger than 1 MiB.");
  let value: unknown;
  try {
    value = JSON.parse(text.trim() === "" ? "[]" : text);
  } catch {
    throw new Error('The parameters must be a JSON array, such as [1, "text"].');
  }
  if (!Array.isArray(value) || value.length > 1024) {
    throw new Error("The parameters must be a JSON array of 1024 values at most.");
  }
  const check = (item: unknown, depth: number): void => {
    if (depth > 64) throw new Error("The parameters are nested more than 64 levels deep.");
    if (
      typeof item === "number" &&
      (!Number.isFinite(item) || (Number.isInteger(item) && !Number.isSafeInteger(item)))
    ) {
      throw new Error("Pass a large whole number as quoted text, so no digit is lost.");
    }
    if (item && typeof item === "object") {
      for (const child of Object.values(item)) check(child, depth + 1);
    }
  };
  check(value, 0);
  return value;
}

/** What a form still needs before its statement can run, as one sentence, or null. */
export function sqlFormNeeds(form: SqlForm): string | null {
  if (!form.statement.trim()) return "Enter a statement.";
  if (!form.database.trim()) return "Enter a database.";
  if (!form.namespace.trim()) return "Enter a namespace.";
  try {
    sqlParameters(form.parameters);
  } catch (error) {
    return error instanceof Error ? error.message : "Check the parameters.";
  }
  return null;
}

export interface SqlStatement {
  statement: string;
  parameters: unknown[];
  database: string;
  namespace: string;
  /** The session the statement runs in, when a transaction is open. */
  session?: string;
}

/** The body of the request that runs a statement, as it is sent. */
export function sqlRequestBody(input: SqlStatement) {
  return {
    statement: input.statement,
    parameters: input.parameters,
    database: input.database,
    namespace: input.namespace,
    session_id: input.session,
    limit: SQL_ROW_LIMIT,
  };
}

/**
 * The request a form would send, as the Raw view shows it, or null while the
 * form cannot be sent.
 */
export function sqlRawRequest(form: SqlForm, session: string | undefined): string | null {
  if (sqlFormNeeds(form)) return null;
  return JSON.stringify(
    sqlRequestBody({
      statement: form.statement,
      parameters: sqlParameters(form.parameters),
      database: form.database.trim(),
      namespace: form.namespace.trim(),
      session,
    }),
    null,
    2
  );
}

/** Runs one statement, once. */
export function runStatement(
  api: TablesApi,
  input: SqlStatement,
  signal?: AbortSignal
): Promise<SqlResult> {
  return api.client.executeSQL(sqlRequestBody(input), { signal });
}

// The address.

export const SQL_VIEWS = [
  { value: "table", label: "Table" },
  { value: "graph", label: "Graph" },
] as const;
/** A view of the page's own, or "raw", the request and the response the template draws. */
export type SqlView = (typeof SQL_VIEWS)[number]["value"] | "raw";

/** The view the address names. A result with nothing to draw has no Graph view. */
export function readSqlView(params: URLSearchParams, drawable: boolean): SqlView {
  const named = params.get("view");
  if (named === "raw") return "raw";
  return named === "graph" && drawable ? "graph" : "table";
}

/** The statement, and a database and a namespace of its own, that an address holds. */
export function readSqlAddress(params: URLSearchParams): Partial<SqlForm> {
  const read: Partial<SqlForm> = {};
  const statement = params.get("statement");
  if (statement) read.statement = statement;
  const database = params.get("database");
  if (database) read.database = database;
  const namespace = params.get("namespace");
  if (namespace) read.namespace = namespace;
  return read;
}

/** The address of the SQL page with a statement in it. Parameters are never written to it. */
export function sqlPath(
  form?: Pick<SqlForm, "statement" | "database" | "namespace">,
  view?: SqlView
) {
  const params = new URLSearchParams();
  if (form?.statement.trim()) params.set("statement", form.statement);
  if (form && form.database.trim() !== DEFAULT_DATABASE)
    params.set("database", form.database.trim());
  if (form && form.namespace.trim() !== DEFAULT_NAMESPACE) {
    params.set("namespace", form.namespace.trim());
  }
  if (view && view !== "table") params.set("view", view);
  const query = params.toString();
  return query ? `${SQL_PATH}?${query}` : SQL_PATH;
}

// How a result reads.

/**
 * One cell as the table shows it. SQL NULL reads "NULL", which the JSON
 * literal null does not. A whole number arrives as text and keeps every digit.
 */
export function sqlCell(result: SqlResult, row: number, column: number): string {
  const value = result.rows[row]?.[column];
  const isNull = result.sql_nulls?.[row]?.[column] ?? value === null;
  if (isNull) return "NULL";
  if (typeof value === "string") return value;
  return JSON.stringify(value) ?? "";
}

/** The state of the transaction a result leaves, as a status. */
export function sqlTransactionStatus(result: SqlResult): StatusValue {
  switch (result.transaction_status) {
    case "in_transaction":
      return { kind: "info", label: "Open" };
    case "failed":
      return { kind: "error", label: "Failed" };
    default:
      return { kind: "neutral", label: "None" };
  }
}

/** How long a statement took, as it is read. */
export function sqlTime(milliseconds: number): string {
  if (milliseconds < 1) return "under 1 ms";
  if (milliseconds < 1000) return `${Math.round(milliseconds)} ms`;
  return `${(milliseconds / 1000).toFixed(1)} s`;
}

/**
 * The rows of a result as text to paste into a spreadsheet: a line of column
 * names, then one line for each row, with tabs between the cells.
 */
export function sqlRowsText(result: SqlResult): string {
  const flat = (text: string) => text.replace(/[\t\r\n]+/g, " ");
  return [
    result.columns.map((column) => flat(column.name)).join("\t"),
    ...result.rows.map((_, rowAt) =>
      result.columns.map((_, columnAt) => flat(sqlCell(result, rowAt, columnAt))).join("\t")
    ),
  ].join("\n");
}

/** What a change says it became, as a sentence, or null for a statement that changed nothing. */
export function sqlOutcome(result: SqlResult): string | null {
  const outcome = result.mutation_outcome ? OUTCOME_WORDS[result.mutation_outcome] : undefined;
  return outcome ? `${outcome}.` : null;
}

const TRANSACTION_WORDS: Record<string, string> = {
  idle: "No transaction is open",
  in_transaction: "A transaction is open",
  failed: "The transaction failed and must be rolled back",
};

const OUTCOME_WORDS: Record<string, string> = {
  committed: "The change is committed",
  committed_pending: "The change is committed, and work on it is still pending",
  committed_repair_required: "The change is committed, and a repair is required",
  committed_graph_metric_materialization_rejected:
    "The change is committed, and a graph metric was not materialized",
};

function count(value: number, noun: string): string {
  return `${value.toLocaleString("en-US")} ${noun}${value === 1 ? "" : "s"}`;
}

/** One line about a result: "SELECT: 3 rows, 0 rows affected. No transaction is open." */
export function sqlSummary(result: SqlResult): string {
  const parts = [
    `${result.command_tag}: ${count(result.rows.length, "row")}, ${count(result.rows_affected, "row")} affected.`,
    `${TRANSACTION_WORDS[result.transaction_status ?? "idle"] ?? TRANSACTION_WORDS.idle}.`,
  ];
  const outcome = result.mutation_outcome ? OUTCOME_WORDS[result.mutation_outcome] : undefined;
  if (outcome) parts.push(`${outcome}.`);
  return parts.join(" ");
}

function isObject(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function isIdentity(value: unknown): boolean {
  return isObject(value) && typeof value.table === "string" && typeof value.key === "string";
}

function isPropertyMap(value: unknown): boolean {
  return isObject(value) && value.type === "map" && isObject(value.value);
}

/** True for a value the server wrote as a graph value: a node, a relationship, a path or data. */
function isGraphValue(value: unknown, depth = 0): value is GraphValue {
  if (depth > 64 || !isObject(value)) return false;
  const body = value.value;
  switch (value.type) {
    case "node":
      return (
        isObject(body) &&
        isIdentity(body.identity) &&
        Array.isArray(body.labels) &&
        body.labels.every((label) => typeof label === "string") &&
        isPropertyMap(body.properties)
      );
    case "relationship":
      return (
        isObject(body) &&
        isIdentity(body.identity) &&
        isIdentity(body.source) &&
        isIdentity(body.target) &&
        typeof body.index === "string" &&
        typeof body.type === "string" &&
        ["explicit", "document", "field", "artifact"].includes(String(body.ownership)) &&
        isPropertyMap(body.properties)
      );
    case "path":
      return (
        isObject(body) &&
        Array.isArray(body.nodes) &&
        Array.isArray(body.relationships) &&
        body.nodes.every((node) => isGraphValue(node, depth + 1) && node.type === "node") &&
        body.relationships.every(
          (edge) => isGraphValue(edge, depth + 1) && edge.type === "relationship"
        )
      );
    case "list":
      return Array.isArray(body) && body.every((item) => isGraphValue(item, depth + 1));
    case "map":
      return isObject(body) && Object.values(body).every((item) => isGraphValue(item, depth + 1));
    case "null":
      return body === null;
    case "boolean":
      return typeof body === "boolean";
    case "string":
      return typeof body === "string";
    case "integer":
      return typeof body === "string" && /^-?\d+$/.test(body);
    case "number":
      return typeof body === "number" && Number.isFinite(body);
    default:
      return false;
  }
}

function holdsEntity(value: GraphValue): boolean {
  if (["node", "relationship", "path"].includes(value.type)) return true;
  if (value.type === "list") return value.value.some(holdsEntity);
  if (value.type === "map") return Object.values(value.value).some(holdsEntity);
  return false;
}

/**
 * The nodes, relationships and paths a result's cells hold, for the Graph
 * view. Only what the statement returned is drawn: nothing more is fetched.
 * A cell that is SQL NULL holds nothing.
 */
export function sqlGraphValues(result: SqlResult): GraphValue[] {
  const values: GraphValue[] = [];
  const collect = (value: unknown, depth = 0) => {
    if (depth > 64) return;
    if (isGraphValue(value)) {
      if (holdsEntity(value)) values.push(value);
      return;
    }
    // A statement can return lists and maps as plain JSON with graph values inside them.
    if (Array.isArray(value)) for (const item of value) collect(item, depth + 1);
    else if (isObject(value)) for (const item of Object.values(value)) collect(item, depth + 1);
  };
  for (const [rowAt, row] of result.rows.entries()) {
    for (const [columnAt, cell] of row.entries()) {
      if (result.sql_nulls?.[rowAt]?.[columnAt]) continue;
      let value: unknown = cell;
      const type: string = result.columns[columnAt]?.type ?? "";
      if (typeof value === "string" && (type === "json" || type === "jsonb")) {
        try {
          value = JSON.parse(value);
        } catch {
          continue;
        }
      }
      collect(value);
    }
  }
  return values;
}

// How a failure reads.

export interface SqlFailure {
  /**
   * True when it is not known whether the statement was applied: no answer
   * arrived, or the server says so itself. New statements are held until the
   * person has checked.
   */
  unknownOutcome: boolean;
  /** True when the session the statement ran in is over. */
  sessionEnded: boolean;
  /** One sentence. It never holds text from the server. */
  message: string;
  /**
   * What the server answered: its SQLSTATE code and its diagnostic, with the
   * transaction receipt when it gave one. Shown as data, never in a sentence.
   */
  data: string | null;
}

/** The SQLSTATE of a commit whose outcome the server does not know. */
const UNKNOWN_OUTCOME = "40003";

export const UNKNOWN_OUTCOME_SENTENCE =
  "It is not known whether this statement was applied. Check its outcome before you continue, and do not run it again without checking.";

export function sqlFailure(error: unknown): SqlFailure {
  if (error instanceof SQLExecutionError) {
    const { diagnostic } = error;
    const lines = [`${diagnostic.code}: ${diagnostic.message}`];
    if (typeof diagnostic.position === "number") {
      lines.push(`At character ${diagnostic.position} of the statement.`);
    }
    if (diagnostic.transaction_id) lines.push(`Transaction receipt: ${diagnostic.transaction_id}`);
    const unknownOutcome = diagnostic.code === UNKNOWN_OUTCOME;
    return {
      unknownOutcome,
      sessionEnded: diagnostic.transaction_status === "idle",
      message: unknownOutcome
        ? UNKNOWN_OUTCOME_SENTENCE
        : (sharedRequestError(error) ??
          "The server refused this statement. Its diagnostic is shown below."),
      data: lines.join("\n"),
    };
  }
  const status = statusOfError(error);
  // An answer with a 4xx status and no diagnostic is a request the server did not take up.
  if (status !== null && status >= 400 && status < 500) {
    return {
      unknownOutcome: false,
      sessionEnded: false,
      message: sharedRequestError(error) ?? "The server did not accept this request.",
      data: null,
    };
  }
  return {
    unknownOutcome: true,
    sessionEnded: false,
    message: UNKNOWN_OUTCOME_SENTENCE,
    data: null,
  };
}

// Sentences.

export const SQL_DESCRIPTION = `Run one SQL statement at a time against this instance. A result holds ${SQL_ROW_LIMIT} rows at most, and a statement is never sent twice.`;

export const SQL_BEFORE = "Run the statement to see the rows it returns.";

export const SQL_NO_ROWS = "This statement returned no rows.";

/** What the Table view says for rows that hold nothing, as SELECT * returns for a table with no declared columns. */
export function sqlNoColumns(rows: number): string {
  return `This statement returned ${count(rows, "row")} with no columns. Name the columns to return in the statement.`;
}

export const SESSION_LOCKS_SCOPE =
  "A transaction keeps its database and namespace until it is committed or rolled back.";

export function sessionNotice(session: string): string {
  return `A transaction is open in session ${session}. Commit it or roll it back before you leave: closing this page does neither.`;
}

export const UNKNOWN_OUTCOME_NOTICE =
  'The last statement was not confirmed, so new statements are held. Check whether it was applied, for example by reading the rows it changes, then choose "Allow new statements".';

/**
 * What the pages of the model playground share: a model run at the inference address in use,
 * the address parameters every page reads, the drafts kept in this browser, the
 * models a page may run, and the sentences a page shows when a run fails or
 * no model is there to run.
 *
 * A model is run with `apiRequest` against the inference address in use. A
 * refusal carries its HTTP status and the server's answer, which a page shows
 * as data under its own sentence.
 */

import type { Connection } from "@antfly/sdk";
import {
  type ApiConnection,
  apiRequest,
  sharedRequestError,
  statusOfError,
} from "@/lib/api-request";
import { draftKey, draftStore } from "@/lib/drafts";
import { downloadCommand, type Model, type ModelType } from "@/lib/models";
import { formatSearchTime } from "@/lib/search";

// The pages.

/** The seven playground pages and the gateway, by the name their address and their drafts use. */
export type ModelTool =
  | "chunk"
  | "extract"
  | "rerank"
  | "knowledge-graph"
  | "embed"
  | "read"
  | "transcribe"
  | "gateway";

/** The address parameters every page reads: the model, and the connection that runs it. */
export const MODEL_PARAM = "model";
export const CONNECTION_PARAM = "connection";

/** A time taken, as a result bar shows it: "31 ms". */
export function formatToolTime(milliseconds: number): string {
  return formatSearchTime(milliseconds);
}

/** The key the result of one run of a page is kept under in the query cache. */
export function toolQueryKey(inferenceUrl: string, tool: ModelTool, request: string) {
  return [inferenceUrl, "playground", tool, request] as const;
}

// Running a model.

/** How long to wait before the one retry of a busy model, when the server does not say. */
const BUSY_WAIT_MS = 250;
const BUSY_WAIT_LIMITS = { min: 50, max: 5_000 };

/**
 * The wait the server asks for when a model was too busy to take a request it
 * may be sent again, or null for any other failure.
 */
export function busyWait(error: unknown): number | null {
  if (statusOfError(error) !== 503) return null;
  const body = (error as { body?: unknown }).body as
    | { error?: unknown; retryable?: unknown; retry_after_ms?: unknown }
    | undefined;
  if (body?.error !== "MODEL_RESOURCE_BUSY" || body.retryable !== true) return null;
  const asked = typeof body.retry_after_ms === "number" ? body.retry_after_ms : BUSY_WAIT_MS;
  if (!Number.isFinite(asked) || asked < 0) return BUSY_WAIT_MS;
  return Math.min(BUSY_WAIT_LIMITS.max, Math.max(BUSY_WAIT_LIMITS.min, asked));
}

function wait(milliseconds: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(signal.reason ?? new DOMException("Aborted", "AbortError"));
      return;
    }
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", stop);
      resolve();
    }, milliseconds);
    const stop = () => {
      clearTimeout(timer);
      reject(signal?.reason ?? new DOMException("Aborted", "AbortError"));
    };
    signal?.addEventListener("abort", stop, { once: true });
  });
}

/**
 * Runs a model: sends one request to the inference address and returns the
 * answer's JSON. A model that answers it is busy and may be asked again is
 * asked once more, after the wait it names, and the person sees one run.
 */
export async function runModel<Answer>(
  inference: ApiConnection,
  path: string,
  body: unknown,
  signal?: AbortSignal
): Promise<Answer> {
  try {
    return await apiRequest<Answer>(inference, "POST", path, body, signal);
  } catch (error) {
    const busy = busyWait(error);
    if (busy === null) throw error;
    await wait(busy, signal);
    return apiRequest<Answer>(inference, "POST", path, body, signal);
  }
}

/** A run with the time it took, the request as it was sent and the answer as it arrived. */
export interface ModelRun<Sent, Answer> {
  sent: Sent;
  answer: Answer;
  /** How long the run took, in milliseconds. */
  took: number;
}

/** Runs a model and times it. */
export async function timedRun<Sent, Answer>(
  inference: ApiConnection,
  path: string,
  sent: Sent,
  signal?: AbortSignal
): Promise<ModelRun<Sent, Answer>> {
  const started = performance.now();
  const answer = await runModel<Answer>(inference, path, sent, signal);
  return { sent, answer, took: performance.now() - started };
}

// Failures.

/** True when the server answered that models cannot be run through its public address. */
function inferenceIsOff(error: unknown): boolean {
  if (statusOfError(error) !== 403) return false;
  const body = (error as { body?: { error?: { code?: unknown } | string } }).body;
  const code = typeof body?.error === "object" ? body.error?.code : undefined;
  return code === "PublicInferenceDisabled";
}

/**
 * What the server said when it refused or failed a run, as data for the page
 * to show under its own sentence. Null when it said nothing, or when the
 * session ended.
 */
export function toolFailureData(error: unknown): { label: string; value: string } | null {
  const status = statusOfError(error);
  if (status === null || status < 400 || status === 401) return null;
  const body = (error as { body?: unknown }).body;
  if (body === undefined || body === null || body === "") return null;
  return {
    label: "The server's message",
    value: typeof body === "string" ? body : JSON.stringify(body, null, 2),
  };
}

/** The words a page's failure sentences are made of. */
export interface ToolFailureWords {
  /** What to check when the server does not accept the request: "the query and the documents". */
  check: string;
  /** What could not be done: "The documents could not be reranked". */
  failed: string;
}

/** What to say when a run of a page fails. The sentence never holds text from the server. */
export function toolErrorMessage(words: ToolFailureWords, error: unknown): string {
  if (inferenceIsOff(error)) {
    return "This server does not run models for the console: public inference is turned off in its configuration.";
  }
  const shared = sharedRequestError(error);
  if (shared) return shared;
  switch (statusOfError(error)) {
    case 400:
    case 422:
      return `The server did not accept this request. Check ${words.check}.`;
    case 404:
      return "The model the request names was not found on this connection.";
    case 502:
      return "The model did not answer in full. Retry in a moment.";
    case 503:
      return "The model is busy. Retry in a moment.";
    default:
      return `${words.failed}. Retry in a moment.`;
  }
}

// Drafts.

function toolDraftKey(tool: ModelTool, part: string): string {
  return draftKey(`playground.${tool}.${part}`);
}

/** The form a page's person filled in and did not run, as this browser kept it. */
export function readDraft<Form>(tool: ModelTool): Partial<Form> | null {
  try {
    const kept = JSON.parse(draftStore().getItem(toolDraftKey(tool, "draft")) ?? "null");
    return kept && typeof kept === "object" && !Array.isArray(kept)
      ? (kept as Partial<Form>)
      : null;
  } catch {
    return null;
  }
}

export function keepDraft<Form>(tool: ModelTool, form: Form): void {
  try {
    draftStore().setItem(toolDraftKey(tool, "draft"), JSON.stringify(form));
  } catch {
    // A browser that keeps nothing has no draft.
  }
}

export function clearDraft(tool: ModelTool): void {
  try {
    draftStore().removeItem(toolDraftKey(tool, "draft"));
  } catch {
    // Nothing was kept.
  }
}

/** The key of a draft entered for one connection. */
function boundDraftKey(tool: ModelTool, connection: string): string {
  return toolDraftKey(tool, `draft.${encodeURIComponent(connection)}`);
}

/**
 * The draft of a page, when it was entered for the destination the page opens
 * with: each connection keeps its own, and when the address names a model the
 * draft must be for that model. A draft entered for another connection or
 * model is not filled in.
 */
export function boundDraft<Form>(
  tool: ModelTool,
  connection: string,
  model: string
): Partial<Form> | null {
  try {
    const kept = JSON.parse(draftStore().getItem(boundDraftKey(tool, connection)) ?? "null");
    if (!kept || typeof kept !== "object" || Array.isArray(kept)) return null;
    if (model && (kept as { model?: unknown }).model !== model) return null;
    return kept as Partial<Form>;
  } catch {
    return null;
  }
}

/** Keeps the draft of a page for the connection it was entered for. */
export function keepBoundDraft<Form>(tool: ModelTool, connection: string, form: Form): void {
  try {
    draftStore().setItem(boundDraftKey(tool, connection), JSON.stringify(form));
  } catch {
    // A browser that keeps nothing has no draft.
  }
}

/** Lets the draft of a page for one connection go. */
export function clearBoundDraft(tool: ModelTool, connection: string): void {
  try {
    draftStore().removeItem(boundDraftKey(tool, connection));
  } catch {
    // Nothing was kept.
  }
}

// Connections and models.

/** The connection every server has: its own inference server. */
const LOCAL_INFERENCE = "local-inference";

/** The inference connections a page can run on, the server's own first. */
export function toolConnections(providers: Connection[]): Connection[] {
  return providers
    .filter((provider) => provider.inference?.provider === "antfly")
    .sort((a, b) => {
      if (a.id === LOCAL_INFERENCE) return -1;
      if (b.id === LOCAL_INFERENCE) return 1;
      return (a.display_name ?? a.name).localeCompare(b.display_name ?? b.name);
    });
}

/** A connection's name, as the select shows it. */
export function connectionName(connection: Connection): string {
  return connection.display_name ?? connection.name;
}

/**
 * The models a page offers: those the connection lists that take the input
 * the page sends. A model that does not say what it takes is offered.
 */
export function modelsTaking<Listed extends { inputs?: string[] }>(
  models: readonly Listed[],
  input: string | undefined
): Listed[] {
  if (!input) return [...models];
  return models.filter((model) => model.inputs === undefined || model.inputs.includes(input));
}

/** The model a form starts with: the one it names, a preferred one, or the first listed. */
export function startingModel(named: string, listed: string[], preferred?: string): string {
  if (named) return named;
  if (preferred && listed.includes(preferred)) return preferred;
  return listed[0] ?? "";
}

/** A model a page suggests downloading, with the command that downloads it. */
export interface SuggestedModel {
  name: string;
  size?: string;
  /** The command that downloads it, or null for a model another connection runs. */
  command: string | null;
  connectionName: string;
}

/** The two models of a type the catalog suggests, with the commands that download them. */
export function suggestedModels(
  models: Model[],
  type: ModelType,
  capability?: string
): SuggestedModel[] {
  return models
    .filter((model) => model.type === type)
    .filter((model) => !capability || model.capabilities?.includes(capability))
    .slice(0, 2)
    .map((model) => ({
      name: model.name,
      size: model.size,
      command: downloadCommand(model),
      connectionName: model.connectionName,
    }));
}

/**
 * The sentence of the notice a page shows when its connection lists no model
 * of its type. `without` says what still works without one.
 */
export function noModelSentence(kind: string, without?: string): string {
  const first = `The connection in use lists no ${kind} model.`;
  return without
    ? `${first} ${without}`
    : `${first} Download one, or enter the name of a model the connection can run.`;
}

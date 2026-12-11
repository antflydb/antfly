/**
 * Eval sets as their pages read them: the sets this browser keeps, the files
 * a set is imported from and exported to, the evaluation of a set against a
 * table, addresses and sentences.
 *
 * Eval sets are kept in this browser's storage and belong to no table. An
 * evaluation asks the table's retrieval agent each question through
 * `@antfly/sdk`, whose refusals carry their HTTP status.
 */

import type { StatusValue } from "@antfly/design-system/console";
import {
  answerRetrieval,
  type GeneratorConfig,
  type RetrievalAgentRequest,
  type RetrievalAgentResult,
} from "@antfly/sdk";
import { sharedRequestError, statusOfError } from "@/lib/api-request";
import { askFailureData } from "@/lib/ask";
import { tablePagePath } from "@/lib/routes";
import type { TablesApi } from "@/lib/tables";

// The nouns.

/** One question with the answer that is expected. */
export interface EvalItem {
  id: string;
  question: string;
  /** The expected answer. The name is the one stored sets and exported files use. */
  referenceAnswer: string;
  /** When the item was added, as an ISO date. */
  addedAt: string;
}

export interface EvalSet {
  name: string;
  /** When the set was created, as an ISO date. */
  createdAt: string;
  items: EvalItem[];
}

// Addresses.

export function evalSetsPath(table: string): string {
  return tablePagePath(table, "evals");
}

export function createEvalSetPath(table: string): string {
  return `${evalSetsPath(table)}/new`;
}

export function importEvalSetPath(table: string): string {
  return `${evalSetsPath(table)}/import`;
}

export function evalSetPath(table: string, set: string): string {
  return `${evalSetsPath(table)}/${encodeURIComponent(set)}`;
}

export function evalItemsPath(table: string, set: string): string {
  return `${evalSetPath(table, set)}/items`;
}

export function addEvalItemPath(table: string, set: string): string {
  return `${evalItemsPath(table, set)}/new`;
}

export function evaluatePath(table: string, set: string): string {
  return `${evalSetPath(table, set)}/run`;
}

// Storage.

/** Where this browser keeps its eval sets: one object of sets by name. */
export const EVAL_SETS_STORAGE_KEY = "antfarm-eval-sets";

/** The key the eval sets are kept under in the query cache. They belong to the browser, not a server. */
export const EVAL_SETS_QUERY_KEY = ["browser", "eval-sets"] as const;

/** Why a change to the eval sets was refused. The page's sentence is chosen by `reason`. */
export class EvalSetError extends Error {
  readonly reason: "exists" | "missing" | "storage";

  constructor(reason: "exists" | "missing" | "storage") {
    super(`Eval set: ${reason}`);
    this.name = "EvalSetError";
    this.reason = reason;
  }
}

function newId(): string {
  return `${Date.now()}-${Math.random().toString(36).slice(2, 9)}`;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function readStored(): Record<string, EvalSet> {
  try {
    const stored = localStorage.getItem(EVAL_SETS_STORAGE_KEY);
    const parsed: unknown = stored ? JSON.parse(stored) : {};
    if (!isRecord(parsed)) return {};
    const sets: Record<string, EvalSet> = {};
    for (const [name, value] of Object.entries(parsed)) {
      if (!isRecord(value)) continue;
      sets[name] = {
        name,
        createdAt: typeof value.createdAt === "string" ? value.createdAt : "",
        items: Array.isArray(value.items) ? (value.items as EvalItem[]) : [],
      };
    }
    return sets;
  } catch {
    // Storage that is disabled or holds something else is no sets.
    return {};
  }
}

function writeStored(sets: Record<string, EvalSet>): void {
  try {
    localStorage.setItem(EVAL_SETS_STORAGE_KEY, JSON.stringify(sets));
  } catch {
    throw new EvalSetError("storage");
  }
}

/** Every eval set this browser keeps, by name. */
export function readEvalSets(): EvalSet[] {
  return Object.values(readStored()).sort((a, b) => a.name.localeCompare(b.name));
}

/** Creates a set with the items given, or none. */
export function createEvalSet(
  name: string,
  items: Array<{ question: string; referenceAnswer: string }> = [],
  now: Date = new Date()
): EvalSet {
  const sets = readStored();
  const trimmed = name.trim();
  if (sets[trimmed]) throw new EvalSetError("exists");
  const at = now.toISOString();
  const set: EvalSet = {
    name: trimmed,
    createdAt: at,
    items: items.map((item) => ({
      id: newId(),
      question: item.question.trim(),
      referenceAnswer: item.referenceAnswer.trim(),
      addedAt: at,
    })),
  };
  writeStored({ ...sets, [trimmed]: set });
  return set;
}

export function deleteEvalSet(name: string): void {
  const { [name]: removed, ...kept } = readStored();
  if (!removed) throw new EvalSetError("missing");
  writeStored(kept);
}

export function addEvalItem(
  name: string,
  question: string,
  referenceAnswer: string,
  now: Date = new Date()
): EvalItem {
  const sets = readStored();
  const set = sets[name];
  if (!set) throw new EvalSetError("missing");
  const item: EvalItem = {
    id: newId(),
    question: question.trim(),
    referenceAnswer: referenceAnswer.trim(),
    addedAt: now.toISOString(),
  };
  writeStored({ ...sets, [name]: { ...set, items: [...set.items, item] } });
  return item;
}

export function removeEvalItem(name: string, itemId: string): void {
  const sets = readStored();
  const set = sets[name];
  if (!set) throw new EvalSetError("missing");
  writeStored({
    ...sets,
    [name]: { ...set, items: set.items.filter((item) => item.id !== itemId) },
  });
}

// Names.

/** The names the addresses of Create and Import take. */
const RESERVED_NAMES = ["new", "import"];

export const EVAL_SET_NAME_RULE = "A name this browser has no eval set with yet.";

/** What is wrong with a name for a new set, or null. `taken` holds the names in use. */
export function evalSetNameError(value: string, taken: string[]): string | null {
  const name = value.trim();
  if (!name) return "Enter a name.";
  if (RESERVED_NAMES.includes(name.toLowerCase())) {
    return `An eval set cannot be named "${name}".`;
  }
  if (taken.includes(name)) return "This browser already has an eval set with this name.";
  return null;
}

// Files.

/** A set as its exported file holds it. Importing the file gives the same set. */
export function evalSetFileJson(set: EvalSet): string {
  return JSON.stringify(set, null, 2);
}

export function evalSetFileName(set: EvalSet): string {
  return `${set.name.replace(/[^\w.-]+/g, "-") || "eval-set"}.json`;
}

export type EvalFileFormat = "antfarm" | "promptfoo";

export const EVAL_FILE_FORMATS: Record<EvalFileFormat, string> = {
  antfarm: "An eval set exported from Antfarm",
  promptfoo: "A promptfoo test file",
};

/** What a chosen file holds. */
export interface EvalFile {
  format: EvalFileFormat;
  /** The name the file gives the set, or the file's own name. */
  name: string;
  items: Array<{ question: string; referenceAnswer: string }>;
  /** How many entries the file holds that are not a question with an expected answer. */
  skipped: number;
}

export const EVAL_FILE_HELP =
  'A JSON file: an eval set exported from Antfarm, or a promptfoo test file, which is a list of entries with "vars.question" and "vars.reference_answer".';

/**
 * Reads the text of a chosen file. Two formats are read: a set exported from
 * Antfarm, and a promptfoo list of `{ vars: { question, reference_answer } }`.
 * The result is the file's items, or the sentence that says what is wrong.
 */
export function parseEvalFile(text: string, fileName: string): EvalFile | { problem: string } {
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch {
    return { problem: "This file is not JSON." };
  }
  const fallback = fileName.replace(/\.json$/i, "").trim();
  let format: EvalFileFormat;
  let name = fallback;
  let entries: Array<{ question: unknown; referenceAnswer: unknown }>;
  if (Array.isArray(parsed)) {
    format = "promptfoo";
    entries = parsed.map((entry) => {
      const vars = isRecord(entry) && isRecord(entry.vars) ? entry.vars : {};
      return { question: vars.question, referenceAnswer: vars.reference_answer };
    });
  } else if (isRecord(parsed) && Array.isArray(parsed.items)) {
    format = "antfarm";
    if (typeof parsed.name === "string" && parsed.name.trim()) name = parsed.name.trim();
    entries = parsed.items.map((item) =>
      isRecord(item)
        ? { question: item.question, referenceAnswer: item.referenceAnswer }
        : { question: undefined, referenceAnswer: undefined }
    );
  } else {
    return {
      problem:
        "This file holds no eval set. It must be a set exported from Antfarm or a promptfoo test file.",
    };
  }
  const items = entries
    .filter((entry) => entry.question && entry.referenceAnswer)
    .map((entry) => ({
      question: String(entry.question).trim(),
      referenceAnswer: String(entry.referenceAnswer).trim(),
    }));
  if (items.length === 0) {
    return { problem: "This file holds no question with an expected answer." };
  }
  return { format, name, items, skipped: entries.length - items.length };
}

/** A small set to try an evaluation with. */
export const SAMPLE_EVAL_SET = {
  name: "Sample eval set",
  items: [
    {
      question: "What is the capital of France?",
      referenceAnswer: "Paris is the capital of France.",
    },
    {
      question: "When was the Eiffel Tower built?",
      referenceAnswer:
        "The Eiffel Tower was built between 1887 and 1889 as the entrance arch for the 1889 World's Fair.",
    },
    {
      question: "Who designed the Eiffel Tower?",
      referenceAnswer: "The Eiffel Tower was designed by Gustave Eiffel's engineering company.",
    },
  ],
};

// An evaluation.

/** The judge an evaluation uses unless the page chooses another. */
export const DEFAULT_JUDGE: GeneratorConfig = {
  provider: "openai",
  model: "gpt-4o",
  temperature: 0,
};

/** How many documents each question reads. */
const EVALUATION_RESULT_LIMIT = 10;

export interface EvaluationOptions {
  /** The vector index the question is searched in, or empty for planned full-text searches. */
  index: string;
  /** The model that answers, or null for the server's default. */
  generator: GeneratorConfig | null;
  judge: GeneratorConfig;
}

/** The request that answers one item's question and has the judge score the answer. */
export function evaluationRequest(
  table: string,
  item: EvalItem,
  options: EvaluationOptions
): RetrievalAgentRequest {
  return {
    query: item.question,
    stream: false,
    ...(options.generator ? { generator: options.generator } : {}),
    steps: {
      generation: {},
      eval: {
        evaluators: ["correctness"],
        judge: options.judge,
        ground_truth: { expectations: item.referenceAnswer },
      },
    },
    ...answerRetrieval(table, item.question, {
      semanticIndexes: options.index ? [options.index] : undefined,
      limit: EVALUATION_RESULT_LIMIT,
    }),
  };
}

export type EvaluationOutcome = "passed" | "failed" | "error";

/** How one item of an evaluation ended. */
export interface EvaluationRow {
  itemId: string;
  question: string;
  expectedAnswer: string;
  /** The answer the model gave. Empty when the request failed. */
  answer: string;
  /** From 0 to 1. */
  score: number;
  outcome: EvaluationOutcome;
  /** What the judge said about the answer, as it wrote it. */
  reasoning: string;
  /** For an item that ended in an error: the sentence that says why. */
  error: string | null;
  /** For a request that was refused or failed: what the server said, as data. */
  serverMessage: string | null;
  /** The response as it arrived, or null when none did. */
  response: RetrievalAgentResult | null;
  durationMs: number;
}

/** A judge that could not score writes its failure where its reasoning goes. */
const JUDGE_FAILURE = /^evaluation error:/i;

/** Reads what the server answered for one item. */
export function evaluationRow(
  item: EvalItem,
  result: RetrievalAgentResult | null | undefined,
  durationMs: number
): EvaluationRow {
  const correctness = result?.eval_result?.scores?.generation?.correctness;
  const reasoning = correctness?.reason ?? "";
  const judged = correctness !== undefined && !JUDGE_FAILURE.test(reasoning);
  return {
    itemId: item.id,
    question: item.question,
    expectedAnswer: item.referenceAnswer,
    answer: result?.generation ?? "",
    score: correctness?.score ?? 0,
    outcome: !judged ? "error" : correctness?.pass ? "passed" : "failed",
    reasoning,
    error: judged ? null : "The judge could not score this answer.",
    serverMessage: null,
    response: result ?? null,
    durationMs,
  };
}

/** The row of an item whose request failed. */
export function failedEvaluationRow(
  item: EvalItem,
  error: unknown,
  durationMs: number
): EvaluationRow {
  return {
    itemId: item.id,
    question: item.question,
    expectedAnswer: item.referenceAnswer,
    answer: "",
    score: 0,
    outcome: "error",
    reasoning: "",
    error: evaluationErrorMessage(error),
    serverMessage: askFailureData(error),
    response: null,
    durationMs,
  };
}

/** Answers one item's question and has the judge score the answer. */
export async function evaluateItem(
  api: TablesApi,
  table: string,
  item: EvalItem,
  options: EvaluationOptions,
  signal: AbortSignal
): Promise<EvaluationRow> {
  const started = performance.now();
  const result = await api.client.retrievalAgent(
    evaluationRequest(table, item, options),
    undefined,
    { signal }
  );
  // A request that asks for no stream is answered with the result.
  const answered = result instanceof AbortController ? null : result;
  return evaluationRow(item, answered, performance.now() - started);
}

/**
 * True for a failure every item would meet: no answer from the server, a
 * session that ended, a refusal of the person. The evaluation stops at it.
 */
export function evaluationCannotGoOn(error: unknown): boolean {
  return sharedRequestError(error) !== null && statusOfError(error) !== 429;
}

export interface EvaluationSummary {
  total: number;
  passed: number;
  failed: number;
  errors: number;
  /** From 0 to 1, over every item that finished. */
  averageScore: number;
  durationMs: number;
}

export function evaluationSummary(rows: EvaluationRow[]): EvaluationSummary {
  const count = (outcome: EvaluationOutcome) =>
    rows.filter((row) => row.outcome === outcome).length;
  return {
    total: rows.length,
    passed: count("passed"),
    failed: count("failed"),
    errors: count("error"),
    averageScore: rows.length > 0 ? rows.reduce((sum, row) => sum + row.score, 0) / rows.length : 0,
    durationMs: rows.reduce((sum, row) => sum + row.durationMs, 0),
  };
}

/** The status of one row, from the one list of this noun. */
export function evaluationStatus(outcome: EvaluationOutcome): StatusValue {
  if (outcome === "passed") return { kind: "ok", label: "Passed" };
  if (outcome === "failed") return { kind: "error", label: "Failed" };
  return { kind: "warn", label: "Error" };
}

export function formatScore(score: number): string {
  return `${Math.round(score * 100)}%`;
}

export function formatEvaluationTime(milliseconds: number): string {
  if (milliseconds < 1000) return `${Math.round(milliseconds)} ms`;
  return `${(milliseconds / 1000).toFixed(1)} s`;
}

/** The rows as JSON, with each answer and what the judge said about it. */
export function evaluationJson(
  context: { set: string; table: string },
  rows: EvaluationRow[]
): string {
  return JSON.stringify(
    {
      eval_set: context.set,
      table: context.table,
      summary: evaluationSummary(rows),
      results: rows.map((row) => ({
        question: row.question,
        expected_answer: row.expectedAnswer,
        answer: row.answer,
        score: row.score,
        result: row.outcome,
        reasoning: row.reasoning,
        duration_ms: Math.round(row.durationMs),
        ...(row.error ? { error: row.error } : {}),
      })),
    },
    null,
    2
  );
}

export const EVALUATION_VIEWS = [
  { value: "results", label: "Results" },
  { value: "table", label: "Table" },
] as const;
/** The views of an evaluation, with the Raw view the template adds. */
export type EvaluationView = (typeof EVALUATION_VIEWS)[number]["value"] | "raw";

/** The view the address names. The first view, Results, is named by none. */
export function readEvaluationView(params: URLSearchParams): EvaluationView {
  const named = params.get("view");
  return named === "table" || named === "raw" ? named : "results";
}

/** The requests an evaluation sends, one for each item, as the Raw view shows them. */
export function evaluationRequests(
  table: string,
  items: EvalItem[],
  options: EvaluationOptions
): string {
  return JSON.stringify(
    items.map((item) => evaluationRequest(table, item, options)),
    null,
    2
  );
}

/** What came back for each item, in order, as the Raw view shows it. */
export function evaluationResponses(rows: EvaluationRow[]): string | null {
  if (rows.length === 0) return null;
  return JSON.stringify(
    rows.map(
      (row) => row.response ?? (row.serverMessage ? { server_message: row.serverMessage } : null)
    ),
    null,
    2
  );
}

// Sentences.

export const EVAL_SETS_DESCRIPTION =
  "Questions with the answers you expect, to check how well a table answers. Eval sets are kept in this browser, so the same sets are listed under every table.";

export const EVAL_SETS_EMPTY =
  "No eval sets yet. An eval set is a list of questions with the answers you expect.";

export const EVAL_ITEMS_EMPTY =
  "This eval set has no items yet. An item is a question with the answer you expect.";

export const DELETE_EVAL_SET_CONSEQUENCE =
  "The eval set and its items are removed from this browser. Export the set first to keep a copy.";

export const EVALUATE_DESCRIPTION =
  "Ask this table every question of the eval set, and have a judge model score each answer against the answer you expect.";

export const EVALUATE_BEFORE =
  "Run the evaluation to see how each question of the set was answered and scored.";

export const EVALUATION_STOPPED = "Stopped. The items that finished are shown.";

export const EVALUATION_KEPT = "A result is kept only while this page is open.";

/** What to say when a change to the eval sets is refused. */
export function evalSetErrorMessage(error: unknown): string {
  if (error instanceof EvalSetError) {
    if (error.reason === "exists") return "This browser already has an eval set with this name.";
    if (error.reason === "missing") return "This eval set is no longer in this browser.";
  }
  return "The eval set could not be saved in this browser. Its storage may be full or turned off.";
}

/** What to say when an item's request fails. The sentence never holds text from the server. */
export function evaluationErrorMessage(error: unknown): string {
  const shared = sharedRequestError(error);
  if (shared) return shared;
  const status = statusOfError(error);
  if (status === 400 || status === 422) {
    return "The server did not accept this request. Check the index, the answer model and the judge model.";
  }
  if (status === 404) return "This table or the index the evaluation names no longer exists.";
  if (status === 408 || status === 504) return "The answer took too long.";
  if (status === 503) return "The server is busy. Try again in a moment.";
  return "The question could not be answered. Check that the answer model and the judge model are set up on this server.";
}

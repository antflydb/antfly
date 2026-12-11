/**
 * How the three explorers of a table read on their pages: the form each
 * request is filled in with, the request it sends, its address, how its
 * result reads and what to say when it fails.
 *
 * A search goes through `@antfly/sdk`. A model is run with `apiRequest`
 * against the inference address in use, because the SDK client runs models of
 * the data API's own server alone. A refusal carries its HTTP status.
 */

import type { ChunkResponse, IndexStatus, RerankResponse } from "@antfly/sdk";
import {
  type ApiConnection,
  ApiRequestError,
  apiRequest,
  sharedRequestError,
  statusOfError,
} from "@/lib/api-request";
import { tablePagePath } from "@/lib/routes";
import {
  formatSearchTime,
  runSearch,
  type SearchHit,
  type SearchIndex,
  type SearchRequest,
  searchErrorMessage,
  searchHits,
  vectorIndexes,
} from "@/lib/search";
import { type TablesApi, tableQueryKey } from "@/lib/tables";

/** What an explorer sends its requests with: the data API and the inference address in use. */
export interface ExplorerApi extends TablesApi {
  inference: ApiConnection;
}

/** A vector index of the table, with the model that embeds its documents. */
export interface ExplorerIndex extends SearchIndex {
  model: string | null;
}

/** The vector indexes of a table, each with its model where it names one. */
export function explorerIndexes(indexes: IndexStatus[]): ExplorerIndex[] {
  const models = new Map(
    indexes.map((index) => {
      const config = (index.config ?? {}) as { name?: string; embedder?: { model?: string } };
      return [config.name ?? "", config.embedder?.model ?? null] as const;
    })
  );
  return vectorIndexes(indexes).map((index) => ({
    ...index,
    model: models.get(index.name) ?? null,
  }));
}

/** The choice of the index select that names no vector index. */
export const FULL_TEXT = "";
export const FULL_TEXT_LABEL = "Full-text search";

// Shared pieces.

function wholeNumber(text: string, limits: { min: number; max: number }): number | null {
  const trimmed = text.trim();
  if (!/^\d+$/.test(trimmed)) return null;
  const value = Number(trimmed);
  return value >= limits.min && value <= limits.max ? value : null;
}

function fraction(text: string): number | null {
  const trimmed = text.trim();
  if (trimmed === "" || !/^(\d+|\d*\.\d+)$/.test(trimmed)) return null;
  const value = Number(trimmed);
  return value >= 0 && value <= 1 ? value : null;
}

function between(name: string, limits: { min: number; max: number }): string {
  return `Enter ${name} from ${limits.min} to ${limits.max}.`;
}

/** The search that finds the documents an explorer works on. */
function documentsRequest(index: string, query: string, limit: number): SearchRequest {
  return index
    ? { semantic_search: query, indexes: [index], limit }
    : { full_text_search: { query }, limit };
}

/** The fields whose text stands for a document when no field is named, in order. */
export const TEXT_FIELDS = [
  "text",
  "content",
  "body",
  "description",
  "summary",
  "title",
  "name",
] as const;

/** The text of a document: the named field, or the text fields it holds, or the document as JSON. */
export function documentText(
  source: Record<string, unknown> | undefined,
  field = "",
  separator = "\n\n"
): string {
  const held = source ?? {};
  if (field) {
    const value = held[field];
    if (typeof value === "string") return value;
    return value === undefined || value === null ? "" : JSON.stringify(value);
  }
  const parts = TEXT_FIELDS.map((name) => held[name]).filter(
    (value): value is string => typeof value === "string" && value.length > 0
  );
  return parts.length > 0 ? parts.join(separator) : JSON.stringify(held, null, 2);
}

/** A document as a row of a result shows it: the text that says what it is, and two more fields. */
export interface DocumentPreview {
  title: string | null;
  fields: Array<{ name: string; value: string }>;
}

/** The fields whose text names a document, in the order one is looked for. */
const TITLE_FIELDS = ["title", "name", "text", "content", "body", "description", "summary"];

/** The first text that names a document, and up to two other short text fields it holds. */
export function documentPreview(source: Record<string, unknown> | undefined): DocumentPreview {
  const held = source ?? {};
  const titleField = TITLE_FIELDS.find((name) => typeof held[name] === "string" && held[name]);
  const fields = Object.entries(held)
    .filter(
      (entry): entry is [string, string] =>
        typeof entry[1] === "string" &&
        entry[0] !== titleField &&
        !entry[0].startsWith("_") &&
        entry[1].length > 0 &&
        entry[1].length < 500
    )
    .slice(0, 2)
    .map(([name, value]) => ({ name, value }));
  return { title: titleField ? String(held[titleField]) : null, fields };
}

/** The view the template adds after a page's own. */
export const RAW_VIEW = "raw";

/**
 * What the server said when it refused or failed a request, as data for the
 * page to show under its own sentence. Null when it said nothing, or when the
 * session ended.
 */
export function explorerFailureData(error: unknown): { label: string; value: string } | null {
  const status = statusOfError(error);
  if (status === null || status < 400 || status === 401) return null;
  const body = (error as { body?: unknown }).body;
  if (body === undefined || body === null || body === "") return null;
  return {
    label: "The server's message",
    value: typeof body === "string" ? body : JSON.stringify(body, null, 2),
  };
}

/** A score as a result shows it. */
export function formatExplorerScore(score: number): string {
  return score.toFixed(4);
}

/** A score as a share of the highest score of its result, from 0 to 1. */
export function scoreShare(score: number, highest: number): number {
  if (!(highest > 0)) return 0;
  return Math.max(0, Math.min(1, score / highest));
}

/**
 * The view a result is drawn in, read from the address: one of the page's own,
 * or "Raw". The first view is the default.
 */
export function readView<View extends string>(
  params: URLSearchParams,
  views: ReadonlyArray<{ value: View }>
): View | typeof RAW_VIEW {
  const named = params.get("view");
  if (named === RAW_VIEW) return RAW_VIEW;
  return views.find((view) => view.value === named)?.value ?? (views[0] as { value: View }).value;
}

function withView(params: URLSearchParams, view: string | undefined, first: string): string {
  if (view && view !== first) params.set("view", view);
  const text = params.toString();
  return text ? `?${text}` : "";
}

// Embedding explorer.

export interface EmbeddingForm {
  index: string;
  query: string;
  limit: string;
}

export const EMBEDDING_LIMITS = { min: 1, max: 100 };

export const EMBEDDING_VIEWS = [{ value: "table", label: "Table" }] as const;
export type EmbeddingView = (typeof EMBEDDING_VIEWS)[number]["value"] | typeof RAW_VIEW;

export function defaultEmbeddingForm(index: string): EmbeddingForm {
  return { index, query: "", limit: "10" };
}

export function embeddingRequest(form: EmbeddingForm): {
  request: SearchRequest | null;
  needs: string | null;
} {
  const query = form.query.trim();
  const limit = wholeNumber(form.limit, EMBEDDING_LIMITS);
  if (!form.index) return { request: null, needs: "Choose a vector index." };
  if (!query) return { request: null, needs: "Enter a query." };
  if (limit === null) return { request: null, needs: between("a limit", EMBEDDING_LIMITS) };
  return { request: documentsRequest(form.index, query, limit), needs: null };
}

export function embeddingParams(form: EmbeddingForm): URLSearchParams {
  const params = new URLSearchParams();
  params.set("q", form.query.trim());
  params.set("index", form.index);
  params.set("limit", form.limit.trim());
  return params;
}

/** The request an address holds, or null when it holds none. */
export function readEmbeddingForm(params: URLSearchParams): EmbeddingForm | null {
  const query = params.get("q");
  if (!query) return null;
  return { index: params.get("index") ?? "", query, limit: params.get("limit") ?? "10" };
}

export function embeddingExplorerPath(
  table: string,
  form?: EmbeddingForm,
  view?: EmbeddingView
): string {
  const params = form ? embeddingParams(form) : new URLSearchParams();
  return `${tablePagePath(table, "exploreEmbeddings")}${withView(params, view, "table")}`;
}

/** One document of an embedding search, as its row shows it. */
export interface EmbeddingRow {
  rank: number;
  key: string;
  score: number;
  /** The score as a share of the highest score, from 0 to 1. */
  share: number;
  preview: DocumentPreview;
  /** What each index scored the document, when the server says. */
  indexScores: unknown;
  /**
   * The scores as the server gave them: the score, the vector distance and
   * what each index scored the document, where it says.
   */
  rawScores: Record<string, unknown>;
}

/** The scores of a hit as the server gave them. */
function rawScoresOf(hit: SearchHit): Record<string, unknown> {
  const held = hit as { _score?: unknown; _distance?: unknown; _index_scores?: unknown };
  return {
    _score: held._score ?? null,
    ...(held._distance === undefined ? {} : { _distance: held._distance }),
    ...(held._index_scores === undefined ? {} : { _index_scores: held._index_scores }),
  };
}

export function embeddingRows(hits: SearchHit[]): EmbeddingRow[] {
  const highest = Math.max(0, ...hits.map((hit) => hit._score ?? 0));
  return hits.map((hit, at) => {
    const score = hit._score ?? 0;
    return {
      rank: at + 1,
      key: hit._id ?? "",
      score,
      share: scoreShare(score, highest),
      preview: documentPreview(hit._source),
      indexScores: (hit as { _index_scores?: unknown })._index_scores ?? null,
      rawScores: rawScoresOf(hit),
    };
  });
}

/** The rows as JSON, with what each index scored the document: what "Copy documents" copies. */
export function embeddingJson(rows: EmbeddingRow[]): string {
  return JSON.stringify(
    rows.map((row) => ({
      rank: row.rank,
      key: row.key,
      score: row.score,
      ...(row.indexScores ? { index_scores: row.indexScores } : {}),
    })),
    null,
    2
  );
}

export function embeddingSummary(rows: EmbeddingRow[], index: string, took?: number): string {
  const count = `${rows.length} ${rows.length === 1 ? "document" : "documents"}`;
  const time = typeof took === "number" ? `, in ${formatSearchTime(took)}` : "";
  return `${count} nearest the query in ${index}${time}.`;
}

// Reranking explorer.

export interface RerankingForm {
  /** A vector index, or `FULL_TEXT` for a full-text search. */
  index: string;
  query: string;
  model: string;
  /** The field whose text the model reads. Empty for the document's text fields. */
  field: string;
  limit: string;
}

export const RERANKING_LIMITS = { min: 1, max: 50 };

export const RERANKING_VIEWS = [
  { value: "orders", label: "Orders" },
  { value: "table", label: "Table" },
] as const;
export type RerankingView = (typeof RERANKING_VIEWS)[number]["value"] | typeof RAW_VIEW;

/** What the address names the second step with, once it has run. */
const RERANK_STEP = "rerank";

export function defaultRerankingForm(index: string, model: string): RerankingForm {
  return { index, query: "", model, field: "", limit: "10" };
}

/** The first step: the search that finds the documents to rerank. */
export function rerankingSearch(form: RerankingForm): {
  request: SearchRequest | null;
  needs: string | null;
} {
  const query = form.query.trim();
  const limit = wholeNumber(form.limit, RERANKING_LIMITS);
  if (!query) return { request: null, needs: "Enter a query." };
  if (limit === null) return { request: null, needs: between("a limit", RERANKING_LIMITS) };
  return { request: documentsRequest(form.index, query, limit), needs: null };
}

/** The second step: the model that scores what the search found, and the text it reads. */
export interface RerankStep {
  query: string;
  model: string;
  field: string;
}

export function rerankingStep(form: RerankingForm): {
  request: RerankStep | null;
  needs: string | null;
} {
  const query = form.query.trim();
  const model = form.model.trim();
  if (!query) return { request: null, needs: "Enter a query." };
  if (!model) return { request: null, needs: "Choose a reranking model." };
  return { request: { query, model, field: form.field.trim() }, needs: null };
}

/** The address of a request, with the second step named once it has run. */
export function rerankingParams(form: RerankingForm, reranked = false): URLSearchParams {
  const params = new URLSearchParams();
  params.set("q", form.query.trim());
  if (form.index) params.set("index", form.index);
  params.set("model", form.model.trim());
  if (form.field.trim()) params.set("field", form.field.trim());
  params.set("limit", form.limit.trim());
  if (reranked) params.set("step", RERANK_STEP);
  return params;
}

export function readRerankingForm(params: URLSearchParams): RerankingForm | null {
  const query = params.get("q");
  if (!query) return null;
  return {
    index: params.get("index") ?? FULL_TEXT,
    query,
    model: params.get("model") ?? "",
    field: params.get("field") ?? "",
    limit: params.get("limit") ?? "10",
  };
}

/** True when the address holds a request whose second step has run. */
export function rerankedIn(params: URLSearchParams): boolean {
  return params.get("step") === RERANK_STEP;
}

export function rerankingExplorerPath(
  table: string,
  form?: RerankingForm,
  reranked = false
): string {
  const params = form ? rerankingParams(form, reranked) : new URLSearchParams();
  return `${tablePagePath(table, "exploreReranking")}${withView(params, undefined, "")}`;
}

/** One document in the order the search gave. */
export interface SearchOrderRow {
  key: string;
  position: number;
  score: number;
  share: number;
  preview: DocumentPreview;
}

export function searchOrderRows(hits: SearchHit[]): SearchOrderRow[] {
  const highest = Math.max(0, ...hits.map((hit) => hit._score ?? 0));
  return hits.map((hit, at) => ({
    key: hit._id ?? "",
    position: at + 1,
    score: hit._score ?? 0,
    share: scoreShare(hit._score ?? 0, highest),
    preview: documentPreview(hit._source),
  }));
}

/** One document, with where the search put it and where the model put it. */
export interface RerankingRow {
  key: string;
  position: number;
  searchPosition: number;
  /** How many places the model moved the document up. Negative is down. */
  moved: number;
  score: number;
  share: number;
  searchScore: number;
  searchShare: number;
  preview: DocumentPreview;
}

/** The documents in the order the model's scores give, each with the place the search gave it. */
export function rerankingRows(hits: SearchHit[], scores: number[]): RerankingRow[] {
  const highest = Math.max(0, ...scores);
  const highestSearch = Math.max(0, ...hits.map((hit) => hit._score ?? 0));
  return hits
    .map((hit, at) => ({ hit, searchPosition: at + 1, score: scores[at] ?? 0 }))
    .sort((a, b) => b.score - a.score || a.searchPosition - b.searchPosition)
    .map(({ hit, searchPosition, score }, at) => ({
      key: hit._id ?? "",
      position: at + 1,
      searchPosition,
      moved: searchPosition - (at + 1),
      score,
      share: scoreShare(score, highest),
      searchScore: hit._score ?? 0,
      searchShare: scoreShare(hit._score ?? 0, highestSearch),
      preview: documentPreview(hit._source),
    }));
}

/** How far the model moved a document, as a status: "Up 2", "Down 1", "Same". */
export function movedStatus(moved: number): {
  kind: "ok" | "error" | "neutral";
  label: string;
} {
  if (moved === 0) return { kind: "neutral", label: "Same" };
  return moved > 0
    ? { kind: "ok", label: `Up ${moved}` }
    : { kind: "error", label: `Down ${Math.abs(moved)}` };
}

/** What the model answered for the documents a search found. */
export interface RerankAnswer {
  /** The score of each document, in the order the search gave. */
  scores: number[];
  model: string;
  /** How long the model took, in milliseconds. */
  took: number;
  /** The request as it was sent, and the answer as it arrived. */
  sent: { model: string; query: string; documents: string[] };
  answer: RerankResponse;
}

/** Has the model score each document a search found against the query. */
export async function runRerank(
  api: ExplorerApi,
  hits: SearchHit[],
  step: RerankStep,
  signal?: AbortSignal
): Promise<RerankAnswer> {
  const started = performance.now();
  const sent = {
    model: step.model,
    query: step.query,
    // The model reads at most this much of each document.
    documents: hits.map((hit) => documentText(hit._source, step.field, " ").slice(0, 1000)),
  };
  const answer = await apiRequest<RerankResponse>(api.inference, "POST", "/rerank", sent, signal);
  const scores = [...(answer?.data ?? [])]
    .sort((a, b) => a.index - b.index)
    .map((item) => item.score);
  if (scores.length !== hits.length) {
    throw new ApiRequestError("The model scored another number of documents.", 502, answer);
  }
  return {
    scores,
    model: answer.model || step.model,
    took: performance.now() - started,
    sent,
    answer,
  };
}

/** The rows of a result as JSON: what "Copy documents" copies. */
export function rerankingJson(rows: Array<SearchOrderRow | RerankingRow>): string {
  return JSON.stringify(
    rows.map((row) =>
      "searchPosition" in row
        ? {
            position: row.position,
            key: row.key,
            rerank_score: row.score,
            search_position: row.searchPosition,
            search_score: row.searchScore,
          }
        : { position: row.position, key: row.key, search_score: row.score }
    ),
    null,
    2
  );
}

export function rerankingSummary(count: number, model: string | null): string {
  const documents = `${count} ${count === 1 ? "document" : "documents"}`;
  return model ? `${documents} reranked by ${model}.` : `${documents} found by the search.`;
}

// Chunking explorer.

/** The chunker that cuts by a number of tokens and runs no model. */
export const FIXED_CHUNKER = "fixed";
export const FIXED_CHUNKER_LABEL = "Fixed token size";

export const SEPARATORS = [
  { value: "\n\n", label: "Paragraph" },
  { value: "\n", label: "Line" },
  { value: ". ", label: "Sentence" },
  { value: " ", label: "Word" },
] as const;

/** Where the text to chunk comes from: documents of the table, or text entered in the form. */
export type ChunkingSource = "documents" | "text";

export interface ChunkingForm {
  source: ChunkingSource;
  /** The text to chunk, when the source is text. */
  text: string;
  /** A vector index, or `FULL_TEXT` for a full-text search. */
  index: string;
  query: string;
  /** The key of one document to find in place of the documents a query finds. */
  key: string;
  /** How many documents the query finds. */
  documents: string;
  /** The keys of the found documents to chunk. Null picks every one found. */
  picks: string[] | null;
  model: string;
  target: string;
  overlap: string;
  /** The value of one of `SEPARATORS`. */
  separator: string;
  maxChunks: string;
  threshold: string;
}

export const CHUNKING_LIMITS = {
  documents: { min: 1, max: 5 },
  target: { min: 0, max: 2000 },
  fixedTarget: { min: 50, max: 2000 },
  overlap: { min: 0, max: 500 },
  maxChunks: { min: 1, max: 200 },
};

export const CHUNKING_VIEWS = [
  { value: "text", label: "Text" },
  { value: "table", label: "Table" },
  { value: "configuration", label: "Configuration" },
] as const;
export type ChunkingView = (typeof CHUNKING_VIEWS)[number]["value"] | typeof RAW_VIEW;

/** What the address names the second step with, once it has run. */
const CHUNK_STEP = "chunk";

export function defaultChunkingForm(): ChunkingForm {
  return {
    source: "documents",
    text: "",
    index: FULL_TEXT,
    query: "",
    key: "",
    documents: "3",
    picks: null,
    model: FIXED_CHUNKER,
    target: "500",
    overlap: "50",
    separator: "\n\n",
    maxChunks: "50",
    threshold: "0.5",
  };
}

/** How a chunker is configured, as the API takes it. */
export interface ChunkerSettings {
  model: string;
  text: { target_tokens: number; overlap_tokens: number; separator: string };
  max_chunks: number;
  threshold?: number;
}

/** The first step: the documents to chunk, found by a search or by key. */
export interface FindRequest {
  /** The search that finds the documents, or null when one document is named by key. */
  search: SearchRequest | null;
  key: string;
}

export function findRequest(form: ChunkingForm): {
  request: FindRequest | null;
  needs: string | null;
} {
  const query = form.query.trim();
  const key = form.key.trim();
  if (!query && !key) return { request: null, needs: "Enter a query or a document key." };
  if (key) return { request: { search: null, key }, needs: null };
  const documents = wholeNumber(form.documents, CHUNKING_LIMITS.documents);
  if (documents === null) {
    return { request: null, needs: between("a number of documents", CHUNKING_LIMITS.documents) };
  }
  return {
    request: { search: documentsRequest(form.index, query, documents), key: "" },
    needs: null,
  };
}

/** The fields of a form that describe a chunker. */
export type ChunkerFields = Pick<
  ChunkingForm,
  "model" | "target" | "overlap" | "separator" | "maxChunks" | "threshold"
>;

/** The chunker the form describes. */
export function chunkerSettings(form: ChunkerFields): {
  settings: ChunkerSettings | null;
  needs: string | null;
} {
  const needs = (sentence: string) => ({ settings: null, needs: sentence });
  const model = form.model.trim();
  const fixed = model === FIXED_CHUNKER;
  if (!model) return needs("Choose a chunking model.");
  const targetLimits = fixed ? CHUNKING_LIMITS.fixedTarget : CHUNKING_LIMITS.target;
  const target = wholeNumber(form.target, targetLimits);
  if (target === null) return needs(between("target tokens", targetLimits));
  const overlap = fixed ? wholeNumber(form.overlap, CHUNKING_LIMITS.overlap) : 0;
  if (overlap === null) return needs(between("overlap tokens", CHUNKING_LIMITS.overlap));
  const maxChunks = wholeNumber(form.maxChunks, CHUNKING_LIMITS.maxChunks);
  if (maxChunks === null) return needs(between("a number of chunks", CHUNKING_LIMITS.maxChunks));
  const threshold = fixed ? undefined : fraction(form.threshold);
  if (threshold === null) return needs("Enter a threshold from 0 to 1.");
  return {
    settings: {
      model,
      text: { target_tokens: target, overlap_tokens: overlap, separator: form.separator },
      max_chunks: maxChunks,
      ...(threshold === undefined ? {} : { threshold }),
    },
    needs: null,
  };
}

/** The text a run of text chunks, or what is still needed. */
export function textRequest(form: ChunkingForm): {
  request: { text: string; settings: ChunkerSettings } | null;
  needs: string | null;
} {
  if (!form.text.trim()) return { request: null, needs: "Enter the text to chunk." };
  const { settings, needs } = chunkerSettings(form);
  return settings
    ? { request: { text: form.text, settings }, needs: null }
    : { request: null, needs };
}

/** The chunker as an index takes it, to copy into the request that creates one. */
export function chunkerConfigurationJson(settings: ChunkerSettings): string {
  return JSON.stringify(
    {
      provider: "antfly",
      strategy: settings.model === FIXED_CHUNKER ? "fixed" : "hugot",
      text: settings.text,
      max_chunks: settings.max_chunks,
      ...(settings.threshold === undefined ? {} : { threshold: settings.threshold }),
    },
    null,
    2
  );
}

const SEPARATOR_NAMES: Record<string, string> = {
  "\n\n": "paragraph",
  "\n": "line",
  ". ": "sentence",
  " ": "word",
};

/** The most characters of typed text the address holds. */
export const TEXT_ADDRESS_LIMIT = 2000;
const TEXT_DRAFT_KEY = "antfarm.chunking.text";

/**
 * Text longer than the address holds is kept whole in this browser, and the
 * address holds its start and its length. Reading the address takes the kept
 * text when it is the same text.
 */
function keepTextDraft(text: string): void {
  try {
    if (text.length > TEXT_ADDRESS_LIMIT) localStorage.setItem(TEXT_DRAFT_KEY, text);
  } catch {
    // A browser that keeps nothing still has the start of the text in the address.
  }
}

/** The typed text of an address, and whether it is the whole text. */
function addressText(params: URLSearchParams): { text: string; whole: boolean } {
  const text = params.get("text") ?? "";
  const length = Number(params.get("text-length"));
  if (!params.has("text-length") || !Number.isFinite(length)) return { text, whole: true };
  try {
    const kept = localStorage.getItem(TEXT_DRAFT_KEY);
    if (kept && kept.length === length && kept.startsWith(text)) return { text: kept, whole: true };
  } catch {
    // Fall through to the start of the text.
  }
  return { text, whole: false };
}

/** The address of a request, with the documents picked once they were chunked. */
export function chunkingParams(form: ChunkingForm, chunked = false): URLSearchParams {
  const params = new URLSearchParams();
  if (form.source === "text") {
    params.set("source", "text");
    if (form.text.length > TEXT_ADDRESS_LIMIT) {
      keepTextDraft(form.text);
      params.set("text", form.text.slice(0, TEXT_ADDRESS_LIMIT));
      params.set("text-length", `${form.text.length}`);
    } else {
      params.set("text", form.text);
    }
  } else {
    const key = form.key.trim();
    if (key) params.set("key", key);
    else {
      params.set("q", form.query.trim());
      if (form.index) params.set("index", form.index);
      params.set("documents", form.documents.trim());
    }
  }
  params.set("model", form.model.trim());
  params.set("target", form.target.trim());
  if (form.model.trim() === FIXED_CHUNKER) {
    params.set("overlap", form.overlap.trim());
    params.set("separator", SEPARATOR_NAMES[form.separator] ?? "paragraph");
  } else {
    params.set("threshold", form.threshold.trim());
  }
  params.set("chunks", form.maxChunks.trim());
  if (form.source === "documents" && chunked) {
    params.set("step", CHUNK_STEP);
    for (const key of form.picks ?? []) params.append("pick", key);
  }
  return params;
}

export function readChunkingForm(params: URLSearchParams): ChunkingForm | null {
  const source: ChunkingSource = params.get("source") === "text" ? "text" : "documents";
  const { text } = addressText(params);
  const query = params.get("q") ?? "";
  const key = params.get("key") ?? "";
  if (source === "text" ? !text : !query && !key) return null;
  const defaults = defaultChunkingForm();
  const separator = Object.entries(SEPARATOR_NAMES).find(
    ([, name]) => name === params.get("separator")
  )?.[0];
  const picks = params.getAll("pick");
  return {
    source,
    text,
    index: params.get("index") ?? FULL_TEXT,
    query,
    key,
    documents: params.get("documents") ?? defaults.documents,
    picks: params.get("step") === CHUNK_STEP ? picks : null,
    model: params.get("model") ?? defaults.model,
    target: params.get("target") ?? defaults.target,
    overlap: params.get("overlap") ?? defaults.overlap,
    separator: separator ?? defaults.separator,
    maxChunks: params.get("chunks") ?? defaults.maxChunks,
    threshold: params.get("threshold") ?? defaults.threshold,
  };
}

/**
 * True when the address holds documents that were chunked, or text, which is
 * chunked at once. Text of which this browser holds only the start is loaded
 * into the form and waits for the person to run it.
 */
export function chunkedIn(params: URLSearchParams): boolean {
  if (params.get("source") === "text") return addressText(params).whole;
  return params.get("step") === CHUNK_STEP;
}

export function chunkingExplorerPath(table: string, form?: ChunkingForm, chunked = false): string {
  const params = form ? chunkingParams(form, chunked) : new URLSearchParams();
  return `${tablePagePath(table, "exploreChunking")}${withView(params, undefined, "")}`;
}

/** One document the first step found, with the text a chunker reads. */
export interface FoundDocument {
  key: string;
  text: string;
  preview: DocumentPreview;
}

export interface FoundDocuments {
  documents: FoundDocument[];
  /** The answer of the search or the lookup, as it arrived. */
  answer: unknown;
  took: number;
}

/** About how many tokens a text holds. */
export function estimateTokens(text: string): number {
  return Math.ceil(text.length / 4);
}

/** "1,234 characters, about 309 tokens." */
export function textSize(text: string): string {
  const characters = text.length;
  return `${characters.toLocaleString("en-US")} ${characters === 1 ? "character" : "characters"}, about ${estimateTokens(text).toLocaleString("en-US")} tokens`;
}

/** Finds the documents to chunk, by a search or by key. */
export async function findDocuments(
  api: ExplorerApi,
  table: string,
  request: FindRequest,
  signal?: AbortSignal
): Promise<FoundDocuments> {
  const started = performance.now();
  if (request.search) {
    const answer = await runSearch(api, table, request.search, signal);
    return {
      documents: searchHits(answer).map((hit) => ({
        key: hit._id ?? "",
        text: documentText(hit._source),
        preview: documentPreview(hit._source),
      })),
      answer,
      took: performance.now() - started,
    };
  }
  // A key the table does not hold is a document that was not found.
  const document = await api.client.tables.lookup(table, request.key).catch((error: unknown) => {
    if (statusOfError(error) === 404) return null;
    throw error;
  });
  signal?.throwIfAborted();
  const source = (document ?? undefined) as Record<string, unknown> | undefined;
  return {
    documents: source
      ? [{ key: request.key, text: documentText(source), preview: documentPreview(source) }]
      : [],
    answer: document,
    took: performance.now() - started,
  };
}

/** The found documents a form picks: every one, until the person picks. */
export function pickedDocuments(found: FoundDocument[], picks: string[] | null): FoundDocument[] {
  return picks === null ? found : found.filter((document) => picks.includes(document.key));
}

/** One chunk of a text. */
export interface Chunk {
  id: string;
  text: string;
  start: number;
  end: number;
  /** About how many tokens the chunk holds: a quarter of its characters. */
  tokens: number;
}

/** One text with the chunks it was cut into. The key is empty for text entered in the form. */
export interface ChunkedDocument {
  key: string;
  text: string;
  chunks: Chunk[];
}

export interface ChunkingResult {
  documents: ChunkedDocument[];
  model: string;
  took: number;
  /** Each request as it was sent, and each answer as it arrived. */
  sent: Array<{ input: string; config: ChunkerSettings }>;
  answers: ChunkResponse[];
}

/** The text chunks of an answer. A chunk of media has no text and is left out. */
export function textChunks(answer: ChunkResponse | undefined): Chunk[] {
  const chunks: Chunk[] = [];
  for (const chunk of answer?.data ?? []) {
    const held = chunk as {
      id?: unknown;
      text?: unknown;
      start_char?: unknown;
      end_char?: unknown;
    };
    if (typeof held.text !== "string") continue;
    chunks.push({
      id: String(held.id ?? chunks.length),
      text: held.text,
      start: typeof held.start_char === "number" ? held.start_char : 0,
      end: typeof held.end_char === "number" ? held.end_char : held.text.length,
      tokens: estimateTokens(held.text),
    });
  }
  return chunks;
}

/**
 * The number each chunk is drawn with in its text, or null for a chunk that
 * lies inside the one before and is not drawn. A chunk that starts inside an
 * earlier one is drawn from where that one ends.
 */
export function chunkNumbers(document: ChunkedDocument): Array<number | null> {
  const order = document.chunks
    .map((chunk, at) => ({ chunk, at }))
    .sort((a, b) => a.chunk.start - b.chunk.start);
  const numbers: Array<number | null> = document.chunks.map(() => null);
  let reached = 0;
  let number = 0;
  for (const { chunk, at } of order) {
    const start = Math.max(reached, Math.max(0, chunk.start));
    const end = Math.min(document.text.length, chunk.end);
    if (end <= start) continue;
    number += 1;
    numbers[at] = number;
    reached = end;
  }
  return numbers;
}

/** Cuts each text into chunks, one request for each. */
export async function chunkTexts(
  api: ExplorerApi,
  texts: Array<{ key: string; text: string }>,
  settings: ChunkerSettings,
  signal?: AbortSignal
): Promise<ChunkingResult> {
  const started = performance.now();
  const documents: ChunkedDocument[] = [];
  const sent: ChunkingResult["sent"] = [];
  const answers: ChunkResponse[] = [];
  let model = settings.model;
  for (const { key, text } of texts) {
    const body = { input: text, config: settings };
    sent.push(body);
    const answer = await apiRequest<ChunkResponse>(api.inference, "POST", "/chunk", body, signal);
    answers.push(answer);
    model = answer?.model || model;
    documents.push({ key, text, chunks: textChunks(answer) });
  }
  return { documents, model, took: performance.now() - started, sent, answers };
}

/** The chunks of a result as JSON: what "Copy chunks" copies. */
export function chunksJson(result: ChunkingResult): string {
  return JSON.stringify(
    result.documents.map((document) => ({
      ...(document.key ? { key: document.key } : {}),
      chunks: document.chunks.map((chunk) => ({
        id: chunk.id,
        start_char: chunk.start,
        end_char: chunk.end,
        text: chunk.text,
      })),
    })),
    null,
    2
  );
}

export function chunkCount(result: ChunkingResult): number {
  return result.documents.reduce((sum, document) => sum + document.chunks.length, 0);
}

export function chunkingSummary(result: ChunkingResult): string {
  const chunks = chunkCount(result);
  const documents = result.documents.length;
  return `${chunks} ${chunks === 1 ? "chunk" : "chunks"} of ${documents} ${documents === 1 ? "text" : "texts"} by ${result.model === FIXED_CHUNKER ? "the fixed token size chunker" : result.model}, in ${formatSearchTime(result.took)}.`;
}

export function foundSummary(found: FoundDocuments): string {
  const count = found.documents.length;
  return `${count} ${count === 1 ? "document" : "documents"} found to chunk.`;
}

// Requests.

/** The key the result of one explorer request is kept under in the query cache. */
export function explorerQueryKey(
  apiUrl: string,
  table: string,
  explorer: "embeddings" | "rerank" | "find" | "chunk",
  request: string
) {
  return [...tableQueryKey(apiUrl, table), "explore", explorer, request] as const;
}

// Sentences.

export const EMBEDDING_DESCRIPTION =
  "Search this table by meaning with one vector index, and read how its documents rank.";
export const EMBEDDING_BEFORE = "Run the search to see the documents nearest the query.";
export const EMBEDDING_EMPTY = "No documents are near this query.";
export const NO_VECTOR_INDEX =
  "This table has no vector index. A vector index embeds documents so they can be searched by meaning.";

export const RERANKING_DESCRIPTION =
  "Search this table, then have a reranking model order the documents, and compare the two orders.";
export const RERANKING_BEFORE =
  "Search the documents, then rerank them to see where the model puts each one.";
export const RERANKING_EMPTY = "The search found no documents to rerank.";
export const NO_RERANKING_MODEL =
  "The inference connection in use lists no reranking model. Enter the name of a model it can run.";

export const CHUNKING_DESCRIPTION =
  "Cut documents of this table, or text you enter, into chunks, and copy the chunker configuration to use in an index.";
export const CHUNKING_BEFORE =
  "Find documents and pick the ones to chunk, or enter text, to see where each one is cut.";
export const CHUNKING_EMPTY = "No documents were found to chunk.";

export type ExplorerAction = "search" | "rerank" | "chunk" | "load";

/** True when the server answered that models cannot be run through its public address. */
function inferenceIsOff(error: unknown): boolean {
  if (statusOfError(error) !== 403) return false;
  const body = (error as { body?: { error?: { code?: unknown } | string } }).body;
  const code = typeof body?.error === "object" ? body.error?.code : undefined;
  return code === "PublicInferenceDisabled";
}

/** What to say when a request of an explorer fails. The sentence never holds text from the server. */
export function explorerErrorMessage(action: ExplorerAction, error: unknown): string {
  if (inferenceIsOff(error)) {
    return "This server does not run models for the console: public inference is turned off in its configuration.";
  }
  const shared = sharedRequestError(error);
  if (shared) return shared;
  const status = statusOfError(error);
  if (action === "load") return "The table's indexes could not be loaded. Retry in a moment.";
  if (action === "search") return searchErrorMessage("search", error);
  const noun = action === "rerank" ? "reranking" : "chunking";
  if (status === 400 || status === 422) {
    return action === "rerank"
      ? "The server did not accept this request. Check the query and the reranking model."
      : "The server did not accept this request. Check the chunking model and its settings.";
  }
  if (status === 404) {
    return `This table, an index or the ${noun} model the request names was not found.`;
  }
  if (status === 502) return "The model did not answer for every document. Retry in a moment.";
  if (status === 503) return "The server is busy. Try again in a moment.";
  return action === "rerank"
    ? "The results could not be reranked. Retry in a moment."
    : "The documents could not be chunked. Retry in a moment.";
}

/**
 * Embed: an embedding model turns a query and documents a person enters into
 * vectors, and the page ranks the documents by the cosine similarity of their
 * vectors to the query's.
 */

import type { EmbedResponse } from "@antfly/sdk";
import type { ApiConnection } from "@/lib/api-request";
import { ApiRequestError } from "@/lib/api-request";
import { scoreShare } from "@/lib/explorers";
import {
  MODEL_PARAM,
  type ModelRun,
  readAddressTexts,
  type ToolFailureWords,
  timedRun,
  writeAddressTexts,
} from "@/lib/model-playground";
import { RERANK_SAMPLE, type RerankDocument, rerankDocument } from "@/lib/playground/rerank";
import { PLAYGROUND } from "@/lib/routes";

export const EMBED_PATH = PLAYGROUND.embed;

/** One document of the form, with what tells it from the others while it is edited. */
export type EmbedDocument = RerankDocument;
export const embedDocument = rerankDocument;

export interface EmbedForm {
  model: string;
  query: string;
  documents: EmbedDocument[];
}

/** The most documents one request holds. */
export const EMBED_MOST_DOCUMENTS = 50;

/** How many dimensions of each vector the sparkline draws. */
export const SPARKLINE_DIMENSIONS = 60;

/**
 * The address parameter that hides the vectors. It changes what is shown of a
 * result without a run, so it is kept beside the view and is not part of the request.
 */
export const VECTORS_PARAM = "vectors";

/** Whether the address shows the vectors: they are shown unless it says `vectors=hidden`. */
export function readShowVectors(params: URLSearchParams): boolean {
  return params.get(VECTORS_PARAM) !== "hidden";
}

export function defaultEmbedForm(): EmbedForm {
  return { model: "", query: "", documents: [embedDocument()] };
}

/** The sample: the question about plants and the documents Rerank uses. */
export const EMBED_SAMPLE = RERANK_SAMPLE;

/** The model a form names when it names none: a small BGE model, when the connection lists one. */
export function preferredEmbedder(models: string[]): string | undefined {
  return models.find((model) => model.includes("bge-small"));
}

/** The request a form sends: the query first, then each document. */
export interface EmbedRequest {
  model: string;
  input: string[];
}

/** The request the form holds, or what it still needs. Empty documents are left out. */
export function embedRequest(form: EmbedForm): {
  request: EmbedRequest | null;
  needs: string | null;
} {
  const documents = form.documents.map((document) => document.text).filter((text) => text.trim());
  if (!form.model.trim()) return { request: null, needs: "Choose an embedding model." };
  if (!form.query.trim()) return { request: null, needs: "Enter a query." };
  if (documents.length === 0) return { request: null, needs: "Enter at least one document." };
  return { request: { model: form.model.trim(), input: [form.query, ...documents] }, needs: null };
}

// The address.

export function embedParams(form: EmbedForm): URLSearchParams {
  const params = new URLSearchParams();
  params.set("q", form.query);
  writeAddressTexts(
    params,
    "embed",
    "doc",
    form.documents.map((document) => document.text).filter((text) => text.trim())
  );
  return params;
}

/**
 * The request an address holds, or null when it holds none. An address whose
 * documents this browser does not hold whole is loaded into the form and is
 * not run.
 */
export function readEmbedForm(params: URLSearchParams): EmbedForm | null {
  const query = params.get("q");
  const { texts, whole } = readAddressTexts(params, "embed", "doc");
  if (!query || texts.length === 0 || !whole) return null;
  return {
    model: params.get(MODEL_PARAM) ?? "",
    query,
    documents: texts.map((text) => embedDocument(text)),
  };
}

/** The form an address holds whose documents are only partly in it, to be checked and run again. */
export function readPartialEmbedForm(params: URLSearchParams): EmbedForm | null {
  const query = params.get("q");
  const { texts, whole } = readAddressTexts(params, "embed", "doc");
  if (!query || whole) return null;
  return {
    model: params.get(MODEL_PARAM) ?? "",
    query,
    documents: texts.map((text) => embedDocument(text)),
  };
}

// Running.

export type EmbedRun = ModelRun<EmbedRequest, EmbedResponse>;

/** The vectors of an answer, in the order of the texts sent. */
export function embedVectors(answer: EmbedResponse | undefined): number[][] {
  return [...(answer?.data ?? [])]
    .sort((a, b) => a.index - b.index)
    .map((item) => item.embedding)
    .filter((embedding): embedding is number[] => Array.isArray(embedding));
}

export async function runEmbedTool(
  inference: ApiConnection,
  request: EmbedRequest,
  signal?: AbortSignal
): Promise<EmbedRun> {
  const run = await timedRun<EmbedRequest, EmbedResponse>(inference, "/embed", request, signal);
  if (embedVectors(run.answer).length !== request.input.length) {
    throw new ApiRequestError("The model embedded another number of texts.", 502, run.answer);
  }
  return run;
}

// The result.

/** The cosine similarity of two vectors, from -1 to 1. */
export function cosineSimilarity(a: number[], b: number[]): number {
  let dot = 0;
  let normA = 0;
  let normB = 0;
  for (let i = 0; i < Math.min(a.length, b.length); i++) {
    const x = a[i] ?? 0;
    const y = b[i] ?? 0;
    dot += x * y;
    normA += x * x;
    normB += y * y;
  }
  const denominator = Math.sqrt(normA) * Math.sqrt(normB);
  return denominator === 0 ? 0 : dot / denominator;
}

/** One document of the result, in the order of its similarity to the query. */
export interface EmbedRow {
  /** Its place by similarity, from 1. */
  rank: number;
  /** Its place in the order it was entered in, from 1. */
  position: number;
  similarity: number;
  /** The similarity as a share of the highest, from 0 to 1. */
  share: number;
  text: string;
  vector: number[];
}

export interface EmbedResult {
  query: number[];
  rows: EmbedRow[];
  /** How many dimensions each vector has. */
  dimensions: number;
}

export function embedResult(run: EmbedRun): EmbedResult {
  const [query = [], ...documents] = embedVectors(run.answer);
  const scored = documents.map((vector, at) => ({
    position: at + 1,
    similarity: cosineSimilarity(query, vector),
    text: run.sent.input[at + 1] ?? "",
    vector,
  }));
  const highest = Math.max(0, ...scored.map((item) => item.similarity));
  const rows = scored
    .sort((a, b) => b.similarity - a.similarity || a.position - b.position)
    .map((item, at) => ({
      ...item,
      rank: at + 1,
      share: scoreShare(item.similarity, highest),
    }));
  return { query, rows, dimensions: query.length };
}

/** The first dimensions of a vector the sparkline draws, and the largest of them by size. */
export function sparklineValues(vector: number[]): { values: number[]; largest: number } {
  const values = vector.slice(0, SPARKLINE_DIMENSIONS);
  return { values, largest: Math.max(0, ...values.map(Math.abs)) };
}

/** A value of a vector as the page shows it. */
export function formatVectorValue(value: number): string {
  return value.toFixed(3);
}

/** The rows as JSON: what "Copy documents" copies. */
export function embedJson(rows: EmbedRow[]): string {
  return JSON.stringify(
    rows.map((row) => ({
      rank: row.rank,
      original_position: row.position,
      similarity: row.similarity,
      document: row.text,
    })),
    null,
    2
  );
}

export function embedSummary(rows: EmbedRow[], model: string): string {
  return `${rows.length} ${rows.length === 1 ? "document" : "documents"} ranked by similarity to the query, embedded by ${model}.`;
}

// Sentences.

export const EMBED_DESCRIPTION =
  "Embed a query and documents with an embedding model, and see how close each document's vector is to the query's.";
export const EMBED_BEFORE =
  "Embedding shows the documents in the order of their cosine similarity to the query, with the start of each vector.";
export const EMBED_FAILURE: ToolFailureWords = {
  check: "the query, the documents and the embedding model",
  failed: "The documents could not be embedded",
};
export const EMBED_VIEWS = [{ value: "table", label: "Table" }] as const;

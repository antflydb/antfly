/**
 * Rerank: a reranking model scores documents a person enters against a
 * query, and the page shows the order it gives beside the order they were
 * entered in.
 */

import type { RerankResponse } from "@antfly/sdk";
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
import { PLAYGROUND } from "@/lib/routes";

export const RERANK_PATH = PLAYGROUND.rerank;

/** One document of the form, with what tells it from the others while it is edited. */
export interface RerankDocument {
  id: string;
  text: string;
}

export interface RerankForm {
  model: string;
  query: string;
  documents: RerankDocument[];
}

/** The most documents one request holds. */
export const RERANK_MOST_DOCUMENTS = 50;

let documentCount = 0;
/** What starts the IDs of this page load, so none matches one kept in a draft. */
const LOAD = Date.now().toString(36);
/** A new document of the form. */
export function rerankDocument(text = ""): RerankDocument {
  documentCount += 1;
  return { id: `document-${LOAD}-${documentCount}`, text };
}

export function defaultRerankForm(): RerankForm {
  return { model: "", query: "", documents: [rerankDocument()] };
}

/** The reranking model a server runs by itself, chosen first when it is listed. */
export const BUILT_IN_RERANKER = "antfly-builtin-reranker";

export const RERANK_SAMPLE = {
  name: "Photosynthesis",
  description: "A question about plants and six documents, some about it and some not.",
  query: "How does photosynthesis work in plants?",
  documents: [
    "Photosynthesis is the process by which green plants and certain other organisms transform light energy into chemical energy. During photosynthesis, plants capture light energy and use it to convert water and carbon dioxide into oxygen and glucose.",
    "The water cycle describes how water evaporates from the surface of the earth, rises into the atmosphere, cools and condenses into clouds, and falls back to the surface as precipitation.",
    "Chloroplasts are the organelles responsible for photosynthesis in plant cells. They contain chlorophyll, the green pigment that absorbs light energy, primarily from the blue and red wavelengths.",
    "The French Revolution was a period of radical political and societal change in France that began with the Estates General of 1789 and ended with the formation of the French Consulate in November 1799.",
    "Plants use the Calvin cycle, also known as the light-independent reactions, to convert CO2 into organic molecules. This process takes place in the stroma of chloroplasts and uses ATP and NADPH produced during the light reactions.",
    "Machine learning is a subset of artificial intelligence that enables systems to learn and improve from experience without being explicitly programmed.",
  ],
};

/** The request a form sends. */
export interface RerankRequest {
  model: string;
  query: string;
  documents: string[];
}

/** The request the form holds, or what it still needs. Empty documents are left out. */
export function rerankRequest(form: RerankForm): {
  request: RerankRequest | null;
  needs: string | null;
} {
  const documents = form.documents.map((document) => document.text).filter((text) => text.trim());
  if (!form.model.trim()) return { request: null, needs: "Choose a reranking model." };
  if (!form.query.trim()) return { request: null, needs: "Enter a query." };
  if (documents.length === 0) return { request: null, needs: "Enter at least one document." };
  return {
    request: { model: form.model.trim(), query: form.query, documents },
    needs: null,
  };
}

// The address.

export function rerankParams(form: RerankForm): URLSearchParams {
  const params = new URLSearchParams();
  params.set("q", form.query);
  writeAddressTexts(
    params,
    "rerank",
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
export function readRerankForm(params: URLSearchParams): RerankForm | null {
  const query = params.get("q");
  const { texts, whole } = readAddressTexts(params, "rerank", "doc");
  if (!query || texts.length === 0 || !whole) return null;
  return {
    model: params.get(MODEL_PARAM) ?? "",
    query,
    documents: texts.map((text) => rerankDocument(text)),
  };
}

/** The form an address holds whose documents are only partly in it, to be checked and run again. */
export function readPartialRerankForm(params: URLSearchParams): RerankForm | null {
  const query = params.get("q");
  const { texts, whole } = readAddressTexts(params, "rerank", "doc");
  if (!query || whole) return null;
  return {
    model: params.get(MODEL_PARAM) ?? "",
    query,
    documents: texts.map((text) => rerankDocument(text)),
  };
}

// Running.

export type RerankRun = ModelRun<RerankRequest, RerankResponse>;

export async function runRerankTool(
  inference: ApiConnection,
  request: RerankRequest,
  signal?: AbortSignal
): Promise<RerankRun> {
  const run = await timedRun<RerankRequest, RerankResponse>(inference, "/rerank", request, signal);
  if ((run.answer?.data ?? []).length !== request.documents.length) {
    throw new ApiRequestError("The model scored another number of documents.", 502, run.answer);
  }
  return run;
}

// The result.

/** One document of the result, in the order the model gives. */
export interface RerankRow {
  /** Its place in the model's order, from 1. */
  rank: number;
  /** Its place in the order it was entered in, from 1. */
  position: number;
  /** How many places the model moved it up (positive) or down (negative). */
  moved: number;
  score: number;
  /** The score as a share of the highest, from 0 to 1. */
  share: number;
  text: string;
}

export function rerankRows(run: RerankRun): RerankRow[] {
  const scored = [...(run.answer?.data ?? [])].map((item) => ({
    position: item.index + 1,
    score: item.score,
    text: run.sent.documents[item.index] ?? "",
  }));
  const highest = Math.max(0, ...scored.map((item) => item.score));
  return scored
    .sort((a, b) => b.score - a.score || a.position - b.position)
    .map((item, at) => ({
      rank: at + 1,
      position: item.position,
      moved: item.position - (at + 1),
      score: item.score,
      share: scoreShare(item.score, highest),
      text: item.text,
    }));
}

/** The rows as JSON: what "Copy documents" copies. */
export function rerankJson(rows: RerankRow[]): string {
  return JSON.stringify(
    rows.map((row) => ({
      rank: row.rank,
      original_position: row.position,
      score: row.score,
      document: row.text,
    })),
    null,
    2
  );
}

export function rerankSummary(rows: RerankRow[], model: string): string {
  return `${rows.length} ${rows.length === 1 ? "document" : "documents"} reranked by ${model}.`;
}

// Sentences.

export const RERANK_DESCRIPTION =
  "Score documents against a query with a reranking model, and see the order it gives them.";
export const RERANK_BEFORE =
  "Reranking shows the documents in the order the model gives them, beside the order they were entered in.";
export const RERANK_EMPTY = "The model scored no documents.";
export const RERANK_FAILURE: ToolFailureWords = {
  check: "the query, the documents and the reranking model",
  failed: "The documents could not be reranked",
};
export const RERANK_VIEWS = [{ value: "table", label: "Table" }] as const;

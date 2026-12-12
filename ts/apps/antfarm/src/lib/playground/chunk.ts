/**
 * Chunk text: a chunker cuts a text a person enters into chunks, and the page
 * shows the text with each chunk marked and the chunks listed under it. The
 * fixed token size chunker runs no model; a chunking model of the connection
 * cuts where the meaning changes.
 */

import type { ChunkResponse } from "@antfly/sdk";
import type { ApiConnection } from "@/lib/api-request";
import {
  type ChunkedDocument,
  type ChunkerFields,
  type ChunkerSettings,
  chunkerSettings,
  FIXED_CHUNKER,
  FIXED_CHUNKER_LABEL,
  SEPARATORS,
  textChunks,
} from "@/lib/explorers";
import {
  MODEL_PARAM,
  type ModelRun,
  readAddressTexts,
  type ToolFailureWords,
  timedRun,
  writeAddressTexts,
} from "@/lib/model-playground";
import { PLAYGROUND } from "@/lib/routes";

export const CHUNK_PATH = PLAYGROUND.chunk;

export interface ChunkForm extends ChunkerFields {
  text: string;
}

export function defaultChunkForm(): ChunkForm {
  return {
    model: FIXED_CHUNKER,
    text: "",
    target: "500",
    overlap: "50",
    separator: "\n\n",
    maxChunks: "50",
    threshold: "0.5",
  };
}

/** The chunker's name as the page shows it: "Fixed token size", or the model's name. */
export function chunkerName(model: string): string {
  return model === FIXED_CHUNKER ? FIXED_CHUNKER_LABEL : model;
}

export const CHUNK_SAMPLES = [
  {
    name: "Technical documentation",
    description: "Five paragraphs on how distributed databases scale and search.",
    text: `Distributed databases achieve horizontal scalability by partitioning data across multiple nodes. Each node is responsible for a subset of the data, determined by a partitioning strategy such as consistent hashing or range-based partitioning.

Replication ensures durability and availability. In a leader-follower model, writes go to the leader and are asynchronously replicated to followers. This provides eventual consistency but may result in stale reads from followers.

Consensus protocols like Raft and Paxos are used to maintain agreement across nodes. Raft simplifies the leader election process and log replication, making it more practical for production systems than classical Paxos.

Vector search adds a new dimension to distributed databases. By storing high-dimensional embeddings alongside traditional data, databases can perform semantic similarity searches. This requires specialized index structures like HNSW (Hierarchical Navigable Small World) graphs that must be distributed across nodes while maintaining search quality.

Query routing in distributed systems involves determining which nodes contain relevant data. For vector queries, this often means searching multiple shards and merging results, as the nearest neighbors may be distributed across partitions.`,
  },
  {
    name: "Wikipedia excerpt",
    description: "Four paragraphs on the history of computing hardware.",
    text: `The history of computing hardware covers the developments from early simple devices to aid calculation to modern day computers. Before the 20th century, most calculations were done by humans. Early mechanical tools to help humans with digital calculations, like the abacus, were called "calculating machines" or "calculators".

The first aids to computation were purely mechanical devices which required the operator to set up the initial values of an elementary arithmetic operation, then manipulate the device to obtain the result. The abacus was early used for arithmetic tasks. The Roman abacus was used in Babylonia as early as 2400 BC.

Charles Babbage, an English mechanical engineer and polymath, originated the concept of a programmable computer. Considered the "father of the computer", he conceptualized and invented the first mechanical computer in the early 19th century. After working on his revolutionary difference engine, designed to aid in navigational calculations, in 1833 he realized that a much more general design, an Analytical Engine, was possible.

The era of modern computing began with a flurry of development before and during World War II. Most digital computers built in this period were electromechanical. Circuit-based computers and the introduction of vacuum tubes allowed for faster and more reliable machines. The development of transistors in the late 1940s at Bell Laboratories allowed a new generation of computers to be designed with greatly reduced power consumption.`,
  },
  {
    name: "Legal contract",
    description: "Five numbered clauses of a software license agreement.",
    text: `1. GRANT OF LICENSE. Subject to the terms of this Agreement, Licensor hereby grants to Licensee a non-exclusive, non-transferable, limited license to use the Software solely for Licensee's internal business purposes.

2. RESTRICTIONS. Licensee shall not: (a) sublicense, sell, resell, transfer, assign, or otherwise dispose of or make available to any third party the Software; (b) modify or make derivative works based upon the Software; (c) reverse engineer or access the Software in order to build a competitive product or service.

3. INTELLECTUAL PROPERTY. The Software and all copies thereof are proprietary to Licensor and title thereto remains in Licensor. All applicable rights to patents, copyrights, trademarks, and trade secrets in the Software are and shall remain in Licensor.

4. CONFIDENTIALITY. Each party agrees that all code, inventions, know-how, business, technical and financial information disclosed to such party constitute the confidential property of the disclosing party. Each party shall hold in confidence and not use or disclose the other party's confidential information.

5. WARRANTY DISCLAIMER. THE SOFTWARE IS PROVIDED "AS IS" WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT.`,
  },
] as const;

/** The request a form sends. */
export interface ChunkRequest {
  input: string;
  config: ChunkerSettings;
}

/** The request the form holds, or what it still needs. */
export function chunkRequest(form: ChunkForm): {
  request: ChunkRequest | null;
  needs: string | null;
} {
  if (!form.text.trim()) return { request: null, needs: "Enter the text to chunk." };
  const { settings, needs } = chunkerSettings(form);
  return settings
    ? { request: { input: form.text, config: settings }, needs: null }
    : { request: null, needs };
}

// The address.

/** The separators by the name the address gives them: "paragraph". */
const SEPARATOR_NAMES = SEPARATORS.map((separator) => ({
  value: separator.value as string,
  name: separator.label.toLowerCase(),
}));

export function chunkParams(form: ChunkForm): URLSearchParams {
  const params = new URLSearchParams();
  writeAddressTexts(params, "chunk", "text", [form.text]);
  params.set("target", form.target.trim());
  if (form.model.trim() === FIXED_CHUNKER) {
    params.set("overlap", form.overlap.trim());
    params.set(
      "separator",
      SEPARATOR_NAMES.find((separator) => separator.value === form.separator)?.name ?? "paragraph"
    );
  } else {
    params.set("threshold", form.threshold.trim());
  }
  params.set("chunks", form.maxChunks.trim());
  return params;
}

function formOf(params: URLSearchParams, text: string): ChunkForm {
  const defaults = defaultChunkForm();
  return {
    model: params.get(MODEL_PARAM) ?? defaults.model,
    text,
    target: params.get("target") ?? defaults.target,
    overlap: params.get("overlap") ?? defaults.overlap,
    separator:
      SEPARATOR_NAMES.find((separator) => separator.name === params.get("separator"))?.value ??
      defaults.separator,
    maxChunks: params.get("chunks") ?? defaults.maxChunks,
    threshold: params.get("threshold") ?? defaults.threshold,
  };
}

/**
 * The request an address holds, or null when it holds none. An address whose
 * text this browser does not hold whole is loaded into the form and is not run.
 */
export function readChunkForm(params: URLSearchParams): ChunkForm | null {
  const { texts, whole } = readAddressTexts(params, "chunk", "text");
  const text = texts[0] ?? "";
  if (!text || !whole) return null;
  return formOf(params, text);
}

/** The form an address holds whose text is only partly in it, to be checked and run again. */
export function readPartialChunkForm(params: URLSearchParams): ChunkForm | null {
  const { texts, whole } = readAddressTexts(params, "chunk", "text");
  const text = texts[0] ?? "";
  if (!text || whole) return null;
  return formOf(params, text);
}

// Running.

export type ChunkRun = ModelRun<ChunkRequest, ChunkResponse>;

export function runChunkTool(
  inference: ApiConnection,
  request: ChunkRequest,
  signal?: AbortSignal
): Promise<ChunkRun> {
  return timedRun<ChunkRequest, ChunkResponse>(inference, "/chunk", request, signal);
}

// The result.

/** The text that was sent, with the chunks it was cut into. */
export function chunkedText(run: ChunkRun): ChunkedDocument {
  return { key: "", text: run.sent.input, chunks: textChunks(run.answer) };
}

/** The model that cut the chunks, as the answer names it. */
export function chunkModel(run: ChunkRun): string {
  return run.answer?.model || run.sent.config.model;
}

/** The chunks as JSON: what "Copy chunks" copies. */
export function chunkJson(document: ChunkedDocument): string {
  return JSON.stringify(
    document.chunks.map((chunk) => ({
      id: chunk.id,
      start_char: chunk.start,
      end_char: chunk.end,
      text: chunk.text,
    })),
    null,
    2
  );
}

export function chunkSummary(document: ChunkedDocument, model: string): string {
  const count = document.chunks.length;
  return `${count} ${count === 1 ? "chunk" : "chunks"} cut by ${model === FIXED_CHUNKER ? "the fixed token size chunker" : model}.`;
}

// Sentences.

export const CHUNK_DESCRIPTION =
  "Cut a text into chunks with the fixed token size chunker or a chunking model, and see where each chunk starts and ends.";
export const CHUNK_BEFORE =
  "Chunking shows the text with each chunk marked, and the chunks listed under it.";
export const CHUNK_EMPTY = "The chunker returned no chunks of text.";
export const CHUNK_FAILURE: ToolFailureWords = {
  check: "the text and the chunker settings",
  failed: "The text could not be chunked",
};
export const CHUNK_WITHOUT_MODEL = "The fixed token size chunker still cuts text by length.";
export const CHUNK_VIEWS = [
  { value: "text", label: "Text" },
  { value: "table", label: "Table" },
] as const;

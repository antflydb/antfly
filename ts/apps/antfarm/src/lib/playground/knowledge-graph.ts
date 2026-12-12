/**
 * Knowledge graph: an extraction model that finds relations reads a text a
 * person enters, and the page draws the entities it finds as nodes and the
 * relations between them as edges. Blank lines split the text into documents,
 * and an entity found in several documents is one node.
 */

import type { ApiConnection } from "@/lib/api-request";
import { ApiRequestError } from "@/lib/api-request";
import {
  MODEL_PARAM,
  type ModelRun,
  readAddressTexts,
  type ToolFailureWords,
  timedRun,
  writeAddressTexts,
} from "@/lib/model-playground";
import { PLAYGROUND } from "@/lib/routes";

export const KNOWLEDGE_GRAPH_PATH = PLAYGROUND.knowledgeGraph;

export const DEFAULT_ENTITY_LABELS = ["person", "organization", "location", "date"];
export const DEFAULT_RELATION_LABELS = ["founded", "works_at", "located_in", "ceo_of", "acquired"];
export const DEFAULT_THRESHOLD = "0.85";

export interface KnowledgeGraphForm {
  model: string;
  text: string;
  entities: string[];
  relations: string[];
  /** How alike two names must be for the resolver to merge them, from 0 to 1, as typed. */
  threshold: string;
  typeMustMatch: boolean;
  deduplicateRelations: boolean;
  trackProvenance: boolean;
}

export function defaultKnowledgeGraphForm(): KnowledgeGraphForm {
  return {
    model: "",
    text: "",
    entities: [...DEFAULT_ENTITY_LABELS],
    relations: [...DEFAULT_RELATION_LABELS],
    threshold: DEFAULT_THRESHOLD,
    typeMustMatch: true,
    deduplicateRelations: true,
    trackProvenance: true,
  };
}

export const KNOWLEDGE_GRAPH_SAMPLE = {
  name: "Tech companies",
  description: "Three short documents about people, companies and acquisitions.",
  text: [
    "Elon Musk founded SpaceX in 2002. He is also the CEO of Tesla.",
    "SpaceX is headquartered in Hawthorne, California.",
    "Tesla acquired SolarCity in 2016 and is based in Austin, Texas.",
  ].join("\n\n"),
};

/** A label as a form keeps it: trimmed and lower case. */
export function cleanLabel(label: string): string {
  return label.trim().toLowerCase();
}

/** The labels with one more, unless it is empty or already there. */
export function addLabel(labels: string[], label: string): string[] {
  const clean = cleanLabel(label);
  return clean && !labels.includes(clean) ? [...labels, clean] : labels;
}

/** The documents a text holds: the parts between blank lines, trimmed, empty ones left out. */
export function splitDocuments(text: string): string[] {
  return text
    .split(/\n\s*\n/)
    .map((part) => part.trim())
    .filter((part) => part.length > 0);
}

// Models.

/** A model the connection lists, as the page reads it. */
export interface ListedExtractor {
  name: string;
  inputs?: string[];
  capabilities?: string[];
}

/** The extractors that take text and find relations. One that does not say what it can do is offered. */
export function relationModels(models: readonly ListedExtractor[]): string[] {
  return models
    .filter((model) => model.inputs === undefined || model.inputs.includes("text"))
    .filter((model) => !model.capabilities || model.capabilities.includes("relations"))
    .map((model) => model.name);
}

/**
 * True for a model that finds entities without types (REBEL): it is sent the
 * one type ENTITY, and the relation names alone. The server says so with the
 * capability `untyped_entities`; a server that does not is known by the
 * model's name.
 */
export function findsUntypedEntities(model: string, listed: readonly ListedExtractor[]): boolean {
  const info = listed.find((entry) => entry.name === model);
  if (info?.capabilities?.includes("untyped_entities")) return true;
  return (model.split("/").at(-1) ?? "").toLowerCase().includes("rebel");
}

/** The relation name of a typed relation label ("person::works_at::organization"). */
export function untypedRelationName(label: string): string {
  const parts = label.split("::");
  return parts.length === 3 ? (parts[1] ?? label) : label;
}

// The request.

export interface KnowledgeGraphRequest {
  model: string;
  inputs: Array<{ content: string }>;
  schema: { relations: Array<{ type: string }>; entities: string[] };
  options: {
    include_confidence: true;
    include_spans: true;
    resolver: {
      similarity_threshold: number;
      type_must_match: boolean;
      min_entity_confidence: number;
      min_relation_confidence: number;
      deduplicate_relations: boolean;
      track_provenance: boolean;
    };
  };
}

/** Reads a threshold as typed: a number from 0 to 1, or null. */
export function readThreshold(text: string): number | null {
  if (!text.trim()) return null;
  const value = Number(text);
  return Number.isFinite(value) && value >= 0 && value <= 1 ? value : null;
}

/**
 * The request the form holds, or what it still needs. `untyped` is true for
 * a model that finds entities without types.
 */
export function knowledgeGraphRequest(
  form: KnowledgeGraphForm,
  untyped: boolean
): { request: KnowledgeGraphRequest | null; needs: string | null } {
  const model = form.model.trim();
  const documents = splitDocuments(form.text);
  const threshold = readThreshold(form.threshold);
  if (!model) return { request: null, needs: "Choose a model that finds relations." };
  if (documents.length === 0) return { request: null, needs: "Enter a text." };
  if (!untyped && form.entities.length === 0) {
    return { request: null, needs: "Add at least one entity label." };
  }
  if (threshold === null) {
    return { request: null, needs: "Enter a similarity threshold from 0 to 1." };
  }
  return {
    request: {
      model,
      inputs: documents.map((content) => ({ content })),
      schema: {
        relations: form.relations.map((type) => ({
          type: untyped ? untypedRelationName(type) : type,
        })),
        entities: untyped ? ["ENTITY"] : form.entities,
      },
      options: {
        include_confidence: true,
        include_spans: true,
        resolver: {
          similarity_threshold: threshold,
          type_must_match: form.typeMustMatch,
          min_entity_confidence: 0,
          min_relation_confidence: 0,
          deduplicate_relations: form.deduplicateRelations,
          track_provenance: form.trackProvenance,
        },
      },
    },
    needs: null,
  };
}

// The address.

const OFF = "no";

export function knowledgeGraphParams(form: KnowledgeGraphForm): URLSearchParams {
  const params = new URLSearchParams();
  writeAddressTexts(params, "knowledge-graph", "text", form.text.trim() ? [form.text] : []);
  for (const label of form.entities) params.append("entity", label);
  // An empty value says the labels were all taken away; none at all means the defaults.
  if (form.entities.length === 0) params.set("entity", "");
  for (const label of form.relations) params.append("relation", label);
  if (form.relations.length === 0) params.set("relation", "");
  params.set("threshold", form.threshold);
  if (!form.typeMustMatch) params.set("type-must-match", OFF);
  if (!form.deduplicateRelations) params.set("deduplicate", OFF);
  if (!form.trackProvenance) params.set("provenance", OFF);
  return params;
}

function labelsOf(params: URLSearchParams, name: string, fallback: string[]): string[] {
  if (!params.has(name)) return [...fallback];
  return params
    .getAll(name)
    .map(cleanLabel)
    .filter((label, at, all) => label && all.indexOf(label) === at);
}

function formOf(params: URLSearchParams, text: string): KnowledgeGraphForm {
  return {
    model: params.get(MODEL_PARAM) ?? "",
    text,
    entities: labelsOf(params, "entity", DEFAULT_ENTITY_LABELS),
    relations: labelsOf(params, "relation", DEFAULT_RELATION_LABELS),
    threshold: params.get("threshold") ?? DEFAULT_THRESHOLD,
    typeMustMatch: params.get("type-must-match") !== OFF,
    deduplicateRelations: params.get("deduplicate") !== OFF,
    trackProvenance: params.get("provenance") !== OFF,
  };
}

/**
 * The request an address holds, or null when it holds none. An address whose
 * text this browser does not hold whole is loaded into the form and is not run.
 */
export function readKnowledgeGraphForm(params: URLSearchParams): KnowledgeGraphForm | null {
  const { texts, whole } = readAddressTexts(params, "knowledge-graph", "text");
  if (texts.length === 0 || !whole) return null;
  return formOf(params, texts[0] ?? "");
}

/** The form an address holds whose text is only partly in it, to be checked and run again. */
export function readPartialKnowledgeGraphForm(params: URLSearchParams): KnowledgeGraphForm | null {
  const { texts, whole } = readAddressTexts(params, "knowledge-graph", "text");
  if (texts.length === 0 || whole) return null;
  return formOf(params, texts[0] ?? "");
}

// Running.

/** The answer of an extraction model, as this page reads it. */
export interface KnowledgeGraphAnswer {
  model?: string;
  data?: Array<{
    entities?: Array<{ text: string; label: string; start?: number; end?: number; score?: number }>;
    relations?: Array<{
      type: string;
      source?: { entity_index?: number };
      target?: { entity_index?: number };
      score?: number;
    }>;
  }>;
}

export type KnowledgeGraphRun = ModelRun<KnowledgeGraphRequest, KnowledgeGraphAnswer>;

export async function runKnowledgeGraphTool(
  inference: ApiConnection,
  request: KnowledgeGraphRequest,
  signal?: AbortSignal
): Promise<KnowledgeGraphRun> {
  const run = await timedRun<KnowledgeGraphRequest, KnowledgeGraphAnswer>(
    inference,
    "/extract",
    request,
    signal
  );
  if (!Array.isArray(run.answer?.data) || run.answer.data.length !== request.inputs.length) {
    throw new ApiRequestError("The model read another number of documents.", 502, run.answer);
  }
  return run;
}

// The result.

/** An entity, once for every document it was found in. */
export interface GraphNodeRow {
  id: string;
  name: string;
  type: string;
  /** The highest confidence it was found with, from 0 to 1. */
  confidence: number;
  /** The documents it was found in, from 1. */
  documents: number[];
}

/** A relation between two entities, as one document holds it. */
export interface GraphEdgeRow {
  id: string;
  source: string;
  target: string;
  sourceName: string;
  targetName: string;
  type: string;
  /** From 0 to 1; 0 when the model gave none. */
  confidence: number;
  /** The document it was found in, from 1. */
  document: number;
}

export interface KnowledgeGraph {
  nodes: GraphNodeRow[];
  edges: GraphEdgeRow[];
}

/**
 * The graph of an answer. An entity is one node for each name and type, in
 * any case, across documents, named as it was found with the highest
 * confidence. A relation whose ends are not entities of its document is left
 * out.
 */
export function buildKnowledgeGraph(answer: KnowledgeGraphAnswer): KnowledgeGraph {
  const byKey = new Map<string, GraphNodeRow>();
  const keyOf = (entity: { text: string; label: string }) =>
    `${entity.text.toLowerCase()}::${entity.label.toLowerCase()}`;
  const data = answer.data ?? [];
  data.forEach((item, at) => {
    for (const entity of item.entities ?? []) {
      const key = keyOf(entity);
      const score = entity.score ?? 0;
      const held = byKey.get(key);
      if (!held) {
        byKey.set(key, {
          id: `node-${byKey.size}`,
          name: entity.text,
          type: entity.label,
          confidence: score,
          documents: [at + 1],
        });
        continue;
      }
      if (score > held.confidence) {
        held.confidence = score;
        held.name = entity.text;
      }
      if (!held.documents.includes(at + 1)) held.documents.push(at + 1);
    }
  });
  const edges: GraphEdgeRow[] = [];
  data.forEach((item, at) => {
    for (const relation of item.relations ?? []) {
      const from = item.entities?.[relation.source?.entity_index ?? -1];
      const to = item.entities?.[relation.target?.entity_index ?? -1];
      const source = from ? byKey.get(keyOf(from)) : undefined;
      const target = to ? byKey.get(keyOf(to)) : undefined;
      if (!source || !target) continue;
      edges.push({
        id: `edge-${edges.length}`,
        source: source.id,
        target: target.id,
        sourceName: source.name,
        targetName: target.name,
        type: relation.type,
        confidence: relation.score ?? 0,
        document: at + 1,
      });
    }
  });
  // The names of the ends are read after every entity is named.
  const names = new Map([...byKey.values()].map((node) => [node.id, node.name]));
  for (const edge of edges) {
    edge.sourceName = names.get(edge.source) ?? edge.sourceName;
    edge.targetName = names.get(edge.target) ?? edge.targetName;
  }
  return { nodes: [...byKey.values()], edges };
}

/** A confidence as the page shows it: "98.2%". */
export function formatConfidence(confidence: number): string {
  return `${(confidence * 100).toFixed(1)}%`;
}

/** The graph as JSON: what "Copy graph" copies. */
export function knowledgeGraphJson(graph: KnowledgeGraph): string {
  return JSON.stringify(
    {
      nodes: graph.nodes.map((node) => ({
        id: node.id,
        name: node.name,
        type: node.type,
        confidence: node.confidence,
        documents: node.documents,
      })),
      edges: graph.edges.map((edge) => ({
        source: edge.source,
        target: edge.target,
        type: edge.type,
        confidence: edge.confidence,
        document: edge.document,
      })),
    },
    null,
    2
  );
}

function count(n: number, one: string, many: string): string {
  return `${n} ${n === 1 ? one : many}`;
}

export function knowledgeGraphSummary(graph: KnowledgeGraph, model: string): string {
  return `${count(graph.nodes.length, "node", "nodes")} and ${count(graph.edges.length, "edge", "edges")} found by ${model}.`;
}

/** What the text field says under it: how many documents and characters it holds. */
export function textNote(text: string): string {
  const documents = splitDocuments(text).length;
  return `Blank lines split the text into documents. ${count(documents, "document", "documents")}, ${count(text.length, "character", "characters")}.`;
}

/** The colors entity types are drawn in, in the order the types are first found. */
export const TYPE_TONES = [
  { fill: "fill-chart-1", swatch: "bg-chart-1" },
  { fill: "fill-chart-6", swatch: "bg-chart-6" },
  { fill: "fill-chart-4", swatch: "bg-chart-4" },
  { fill: "fill-chart-3", swatch: "bg-chart-3" },
  { fill: "fill-chart-5", swatch: "bg-chart-5" },
] as const;
/** The color of every type after those. */
export const OTHER_TONE = { fill: "fill-chart-2", swatch: "bg-chart-2" } as const;

/** Each entity type with its color, in the order the types are first found. */
export function typeTones(
  nodes: readonly GraphNodeRow[]
): Record<string, { label: string; fill: string; swatch: string }> {
  const types = [...new Set(nodes.map((node) => node.type))];
  return Object.fromEntries(
    types.map((type, at) => {
      const tone = TYPE_TONES[at] ?? OTHER_TONE;
      // The legend names the shared color once.
      const label = at < TYPE_TONES.length ? type : at === TYPE_TONES.length ? "Other types" : "";
      return [type, { label, ...tone }];
    })
  );
}

// Sentences.

export const KNOWLEDGE_GRAPH_DESCRIPTION =
  "Find the entities in a text and the relations between them with an extraction model, and see them as a graph.";
export const KNOWLEDGE_GRAPH_BEFORE =
  "Building a graph draws each entity the model finds as a node and each relation as an edge between two of them.";
export const KNOWLEDGE_GRAPH_EMPTY = "The model found no entities in the text.";
export const KNOWLEDGE_GRAPH_FAILURE: ToolFailureWords = {
  check: "the text, the labels and the model",
  failed: "The graph could not be built",
};
export const KNOWLEDGE_GRAPH_VIEWS = [
  { value: "graph", label: "Graph" },
  { value: "table", label: "Table" },
] as const;

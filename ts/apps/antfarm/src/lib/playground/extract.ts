/**
 * Extract: an extraction model finds the entities a person names by label in
 * a text, or fills a schema of structures and fields from it, and the page
 * shows each entity marked in the text or the values found for each field.
 */

import type { ApiConnection } from "@/lib/api-request";
import { ApiRequestError } from "@/lib/api-request";
import {
  MODEL_PARAM,
  type ModelRun,
  type ToolFailureWords,
  timedRun,
} from "@/lib/model-playground";
import { PLAYGROUND } from "@/lib/routes";

export const EXTRACT_PATH = PLAYGROUND.extract;

/** What the model is asked for: entities by label, or the fields of a schema. */
export type ExtractMode = "entities" | "structured";

/** The type of a field of a structure: one value, or several. */
export type ExtractFieldType = "str" | "list";

export interface ExtractField {
  id: string;
  name: string;
  type: ExtractFieldType;
}

export interface ExtractStructure {
  id: string;
  name: string;
  fields: ExtractField[];
}

export interface ExtractForm {
  model: string;
  mode: ExtractMode;
  text: string;
  /** The entity labels, for entities. */
  labels: string[];
  /** The schema, for structured data. */
  structures: ExtractStructure[];
  /** The lowest confidence the model keeps a value at, in percent, for structured data. */
  threshold: string;
  /** For structured data: the model gives each value its confidence. */
  confidence: boolean;
  /** For structured data: the model gives each value its place in the text. */
  spans: boolean;
}

let partCount = 0;
/** What starts the IDs of this page load, so none matches one kept in a draft. */
const LOAD = Date.now().toString(36);
function partId(kind: string): string {
  partCount += 1;
  return `${kind}-${LOAD}-${partCount}`;
}

export function extractField(name = "", type: ExtractFieldType = "str"): ExtractField {
  return { id: partId("field"), name, type };
}

export function extractStructure(
  name = "",
  fields: Array<[string, ExtractFieldType]> = [["", "str"]]
): ExtractStructure {
  return {
    id: partId("structure"),
    name,
    fields: fields.map(([field, type]) => extractField(field, type)),
  };
}

export const DEFAULT_LABELS = ["person", "organization", "location"];
export const DEFAULT_THRESHOLD = "30";
export const DEFAULT_LOWEST = "50";
/**
 * The address parameter of the lowest confidence shown. It filters the result
 * without a run, so it is kept beside the view and is not part of the request.
 */
export const LOWEST_PARAM = "lowest";

/** The lowest confidence shown that an address holds, or the default. */
export function readLowest(params: URLSearchParams): string {
  return params.get(LOWEST_PARAM) ?? DEFAULT_LOWEST;
}

export function defaultExtractForm(): ExtractForm {
  return {
    model: "",
    mode: "entities",
    text: "",
    labels: [...DEFAULT_LABELS],
    structures: [
      extractStructure("person", [
        ["name", "str"],
        ["age", "str"],
        ["company", "str"],
      ]),
    ],
    threshold: DEFAULT_THRESHOLD,
    confidence: false,
    spans: false,
  };
}

/** A label as the form keeps it: trimmed and lower case. */
export function normalLabel(label: string): string {
  return label.trim().toLowerCase();
}

// Samples.

export interface ExtractSample {
  name: string;
  description: string;
  mode: ExtractMode;
  text: string;
  labels?: string[];
  structures?: Array<{ name: string; fields: Array<[string, ExtractFieldType]> }>;
}

export const EXTRACT_SAMPLES: ExtractSample[] = [
  {
    name: "Tech news",
    description: "Entities: companies, people, places, products and dates.",
    mode: "entities",
    text: "Apple Inc. announced that Tim Cook will be visiting the new headquarters in Cupertino, California next Monday. The company plans to unveil several new products, including the iPhone 16 and MacBook Pro. Meanwhile, Google's CEO Sundar Pichai confirmed that the search giant is expanding its AI research team in London. Microsoft and Amazon are also investing heavily in artificial intelligence, with Jeff Bezos recently stating that AWS will double its machine learning capabilities by 2025.",
    labels: ["person", "organization", "location", "product", "date"],
  },
  {
    name: "Scientific text",
    description: "Entities: researchers, institutions, technologies, diseases and genes.",
    mode: "entities",
    text: "The CRISPR-Cas9 gene editing system, developed by Jennifer Doudna and Emmanuelle Charpentier at UC Berkeley and the Max Planck Institute, has revolutionized molecular biology. Their 2020 Nobel Prize in Chemistry recognized the potential of this technology for treating genetic diseases like sickle cell anemia and cystic fibrosis. Recent clinical trials at Massachusetts General Hospital have shown promising results using CRISPR to target the BCL11A gene in patients with beta-thalassemia.",
    labels: ["person", "organization", "technology", "disease", "gene"],
  },
  {
    name: "Product review",
    description: "Entities: products, brands, features, specifications and prices.",
    mode: "entities",
    text: "The Sony WH-1000XM5 wireless headphones deliver exceptional noise cancellation powered by the V1 processor. Priced at $399, they compete directly with the Bose QuietComfort Ultra and Apple AirPods Max. The 30-hour battery life and multipoint Bluetooth 5.2 connectivity make them ideal for commuters. Sony's LDAC codec support enables high-resolution audio streaming up to 990 kbps, surpassing the standard SBC and AAC codecs used by most competitors.",
    labels: ["product", "brand", "feature", "specification", "price"],
  },
  {
    name: "People and companies",
    description: "Structured data: each person's name, age, company and role.",
    mode: "structured",
    text: "John Smith is a 35-year-old software engineer who works at Google in Mountain View. He graduated from Stanford University in 2012 with a degree in Computer Science. His colleague Jane Doe, age 29, is a product manager at the same company. She previously worked at Meta for three years.",
    structures: [
      {
        name: "person",
        fields: [
          ["name", "str"],
          ["age", "str"],
          ["company", "str"],
          ["role", "str"],
        ],
      },
    ],
  },
];

/** The form with a sample loaded into it. The model and the other settings stay. */
export function withSample(form: ExtractForm, sample: ExtractSample): ExtractForm {
  return {
    ...form,
    mode: sample.mode,
    text: sample.text,
    labels: sample.labels ? [...sample.labels] : form.labels,
    structures: sample.structures
      ? sample.structures.map((structure) => extractStructure(structure.name, structure.fields))
      : form.structures,
  };
}

// The request.

export interface ExtractRequest {
  model: string;
  inputs: Array<{ content: string }>;
  schema:
    | { entities: string[] }
    | { structures: Record<string, { fields: Record<string, ExtractFieldType> }> };
  options: { include_confidence: boolean; include_spans: boolean; threshold?: number };
}

/** A percentage the form holds as text, as a share from 0 to 1, or null when it is not one. */
export function percentShare(text: string): number | null {
  if (!text.trim()) return null;
  const value = Number(text);
  if (!Number.isFinite(value) || value < 0 || value > 100) return null;
  return value / 100;
}

function hasRepeats(names: string[]): boolean {
  return new Set(names).size !== names.length;
}

/** The request the form holds, or what it still needs. */
export function extractRequest(form: ExtractForm): {
  request: ExtractRequest | null;
  needs: string | null;
} {
  const model = form.model.trim();
  if (!model) return { request: null, needs: "Choose an extraction model." };
  if (!form.text.trim()) return { request: null, needs: "Enter the text to extract from." };
  const inputs = [{ content: form.text }];
  if (form.mode === "entities") {
    if (form.labels.length === 0) return { request: null, needs: "Add at least one entity label." };
    return {
      request: {
        model,
        inputs,
        schema: { entities: [...form.labels] },
        // Marking the entities in the text needs where each is and how sure the model is.
        options: { include_confidence: true, include_spans: true },
      },
      needs: null,
    };
  }
  if (form.structures.length === 0) {
    return { request: null, needs: "Add at least one structure." };
  }
  const names = form.structures.map((structure) => structure.name.trim());
  if (names.some((name) => !name)) return { request: null, needs: "Name every structure." };
  if (hasRepeats(names)) return { request: null, needs: "Give each structure its own name." };
  const structures: Record<string, { fields: Record<string, ExtractFieldType> }> = {};
  for (const structure of form.structures) {
    const fields = structure.fields.map((field) => field.name.trim());
    if (fields.length === 0 || fields.some((name) => !name)) {
      return { request: null, needs: `Name every field of ${structure.name.trim()}.` };
    }
    if (hasRepeats(fields)) {
      return {
        request: null,
        needs: `Give each field of ${structure.name.trim()} its own name.`,
      };
    }
    structures[structure.name.trim()] = {
      fields: Object.fromEntries(structure.fields.map((field) => [field.name.trim(), field.type])),
    };
  }
  const threshold = percentShare(form.threshold);
  if (threshold === null) {
    return { request: null, needs: "Enter a threshold from 0 to 100 percent." };
  }
  return {
    request: {
      model,
      inputs,
      schema: { structures },
      options: {
        threshold,
        include_confidence: form.confidence,
        include_spans: form.spans,
      },
    },
    needs: null,
  };
}

// The address.

/** Parameters an older address held the text in. They are not read, and are taken out of the address. */
export const EXTRACT_OLD_PARAMS = ["text", "text-length"];

/** A schema as the address holds it: each structure's name with its fields' names and types. */
function schemaText(structures: ExtractStructure[]): string {
  return JSON.stringify(
    structures.map((structure) => [
      structure.name,
      structure.fields.map((field) => [field.name, field.type]),
    ])
  );
}

/**
 * The address of a request: the labels, or the schema and its options. The
 * text stays in the form and its draft.
 */
export function extractParams(form: ExtractForm): URLSearchParams {
  const params = new URLSearchParams();
  if (form.mode === "structured") params.set("mode", "structured");
  if (form.mode === "entities") {
    for (const label of form.labels) params.append("label", label);
  } else {
    params.set("schema", schemaText(form.structures));
    params.set("threshold", form.threshold);
    if (form.confidence) params.set("confidence", "true");
    if (form.spans) params.set("spans", "true");
  }
  return params;
}

/** The schema the address holds, or null when it holds none that can be read. */
function readSchema(text: string | null): ExtractStructure[] | null {
  if (!text) return null;
  try {
    const parsed = JSON.parse(text) as unknown;
    if (!Array.isArray(parsed)) return null;
    const structures: ExtractStructure[] = [];
    for (const entry of parsed) {
      if (!Array.isArray(entry) || typeof entry[0] !== "string" || !Array.isArray(entry[1])) {
        return null;
      }
      const fields: Array<[string, ExtractFieldType]> = [];
      for (const field of entry[1] as unknown[]) {
        if (!Array.isArray(field) || typeof field[0] !== "string") return null;
        fields.push([field[0], field[1] === "list" ? "list" : "str"]);
      }
      structures.push(extractStructure(entry[0], fields));
    }
    return structures;
  } catch {
    return null;
  }
}

/**
 * The request an address holds, with the text of `held`, or null when it holds
 * none. Without a form held it is null: the address alone is not a request. A
 * held form with no text gives the settings, and the text is still to enter.
 * A schema the same as the held form's keeps the held structures.
 */
export function readExtractForm(
  params: URLSearchParams,
  held: ExtractForm | null
): ExtractForm | null {
  if (!held) return null;
  const base = defaultExtractForm();
  const form: ExtractForm = {
    ...base,
    model: params.get(MODEL_PARAM) ?? "",
    text: held.text,
    mode: params.get("mode") === "structured" ? "structured" : "entities",
  };
  if (form.mode === "entities") {
    const labels = params.getAll("label").map(normalLabel).filter(Boolean);
    if (labels.length === 0) return null;
    return {
      ...form,
      labels: [...new Set(labels)],
    };
  }
  const schema = params.get("schema");
  const structures =
    schema !== null && schema === schemaText(held.structures)
      ? held.structures
      : readSchema(schema);
  if (!structures || structures.length === 0) return null;
  return {
    ...form,
    structures,
    threshold: params.get("threshold") ?? DEFAULT_THRESHOLD,
    confidence: params.get("confidence") === "true",
    spans: params.get("spans") === "true",
  };
}

// Running.

export interface ExtractEntity {
  text: string;
  label: string;
  start: number;
  end: number;
  score: number;
}

/** One value the model found for a field. */
export interface ExtractValue {
  value: string;
  score?: number;
  start?: number;
  end?: number;
}

export interface ExtractAnswer {
  object?: string;
  model?: string;
  data?: Array<{
    id?: string;
    entities?: ExtractEntity[];
    structures?: Record<string, Array<Record<string, ExtractValue | ExtractValue[]>>>;
  }>;
}

export type ExtractRun = ModelRun<ExtractRequest, ExtractAnswer>;

export async function runExtractTool(
  inference: ApiConnection,
  request: ExtractRequest,
  signal?: AbortSignal
): Promise<ExtractRun> {
  const run = await timedRun<ExtractRequest, ExtractAnswer>(inference, "/extract", request, signal);
  if (!Array.isArray(run.answer?.data) || run.answer.data.length !== request.inputs.length) {
    throw new ApiRequestError("The model answered for another number of texts.", 502, run.answer);
  }
  return run;
}

/** True when the run asked for entities, false when it asked for structured data. */
export function ranEntities(run: ExtractRun): boolean {
  return "entities" in run.sent.schema;
}

// The result: entities.

/** Every entity the model found, in the order they stand in the text. */
export function foundEntities(run: ExtractRun): ExtractEntity[] {
  return [...(run.answer.data?.[0]?.entities ?? [])].sort(
    (a, b) => a.start - b.start || a.end - b.end
  );
}

/** The entities at or above the lowest confidence shown. A lowest that is not a percentage shows every one. */
export function shownEntities(entities: ExtractEntity[], lowest: string): ExtractEntity[] {
  const share = percentShare(lowest) ?? 0;
  return entities.filter((entity) => entity.score >= share);
}

/** How many entities of each label are shown, the most first. */
export function labelCounts(entities: ExtractEntity[]): Array<{ label: string; count: number }> {
  const counts = new Map<string, number>();
  for (const entity of entities) counts.set(entity.label, (counts.get(entity.label) ?? 0) + 1);
  return [...counts.entries()]
    .map(([label, count]) => ({ label, count }))
    .sort((a, b) => b.count - a.count || a.label.localeCompare(b.label));
}

/** A confidence as the page shows it: "98.2%". */
export function formatConfidence(score: number): string {
  return `${(score * 100).toFixed(1)}%`;
}

/** A place in the text as the page shows it: "26 to 34". */
export function formatPosition(start: number, end: number): string {
  return `${start} to ${end}`;
}

/** The entities shown, as JSON: what "Copy entities" copies. */
export function entitiesJson(entities: ExtractEntity[]): string {
  return JSON.stringify(entities, null, 2);
}

export function entitiesSummary(shown: number, found: number, model: string): string {
  const noun = (count: number) => (count === 1 ? "entity" : "entities");
  return shown === found
    ? `${found} ${noun(found)} found by ${model}.`
    : `${shown} of ${found} ${noun(found)} found by ${model} shown.`;
}

// The result: structured data.

/** One value of one field of one instance of a structure. */
export interface ExtractDataRow {
  structure: string;
  /** Which instance of the structure, from 1. */
  instance: number;
  field: string;
  value: string;
  score?: number;
  start?: number;
  end?: number;
}

/** The structures the model filled, each with its instances, in the order of the schema. */
export function foundStructures(
  run: ExtractRun
): Array<{ name: string; fields: string[]; instances: Array<Record<string, ExtractValue[]>> }> {
  const asked = "structures" in run.sent.schema ? run.sent.schema.structures : {};
  const found = run.answer.data?.[0]?.structures ?? {};
  const names = [...Object.keys(asked), ...Object.keys(found).filter((name) => !(name in asked))];
  return names.map((name) => {
    const instances = (found[name] ?? []).map((instance) =>
      Object.fromEntries(
        Object.entries(instance).map(([field, value]) => [
          field,
          (Array.isArray(value) ? value : [value]).filter(
            (item): item is ExtractValue => !!item && typeof item === "object"
          ),
        ])
      )
    );
    const fields = [
      ...Object.keys(asked[name]?.fields ?? {}),
      ...instances.flatMap((instance) => Object.keys(instance)),
    ];
    return { name, fields: [...new Set(fields)], instances };
  });
}

export function dataRows(run: ExtractRun): ExtractDataRow[] {
  return foundStructures(run).flatMap((structure) =>
    structure.instances.flatMap((instance, at) =>
      structure.fields.flatMap((field) =>
        (instance[field] ?? []).map((value) => ({
          structure: structure.name,
          instance: at + 1,
          field,
          value: value.value,
          score: value.score,
          start: value.start,
          end: value.end,
        }))
      )
    )
  );
}

/** How many instances the model found, of every structure. */
export function instanceCount(run: ExtractRun): number {
  return foundStructures(run).reduce((sum, structure) => sum + structure.instances.length, 0);
}

/** The structures found, as JSON: what "Copy data" copies. */
export function dataJson(run: ExtractRun): string {
  return JSON.stringify(run.answer.data?.[0]?.structures ?? {}, null, 2);
}

export function dataSummary(instances: number, model: string): string {
  return `${instances} ${instances === 1 ? "instance" : "instances"} found by ${model}.`;
}

// Sentences.

export const EXTRACT_DESCRIPTION =
  "Find entities in a text by their labels, or fill a schema from it, with an extraction model.";
export const EXTRACT_BEFORE = {
  entities:
    "Extracting entities marks each entity the model finds in the text, with its label and confidence.",
  structured:
    "Extracting data shows the values the model finds in the text for each field of the schema.",
} as const;
export const EXTRACT_EMPTY = {
  entities: "The model found no entities with these labels in the text.",
  structured: "The model found nothing in the text for this schema.",
} as const;
export const EXTRACT_FAILURE: ToolFailureWords = {
  check: "the text, the labels or the schema, and the extraction model",
  failed: "Nothing could be extracted from the text",
};
export const EXTRACT_VIEWS = [
  { value: "text", label: "Text" },
  { value: "table", label: "Table" },
  { value: "json", label: "JSON" },
] as const;
export const RUN_LABEL = {
  entities: "Extract entities",
  structured: "Extract data",
} as const;

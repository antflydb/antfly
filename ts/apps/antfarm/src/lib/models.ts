/**
 * Models as their pages read them: what each connection lists, the instances
 * the inference server has loaded, the addresses and the sentences. A model
 * is read from the connections of this instance, and is added from the
 * command line.
 *
 * Instances are read and changed with `apiRequest` at the inference address
 * of this server. A refusal carries its HTTP status, which the page's
 * sentence is chosen by.
 */

import type { StatusValue } from "@antfly/design-system/console";
import type { Connection, components } from "@antfly/sdk";
import {
  type ApiConnection,
  apiRequest,
  sharedRequestError,
  statusOfError,
} from "@/lib/api-request";
import { huggingFaceRepoId } from "@/lib/huggingface-model-ref";
import { INFERENCE_MODEL_GROUP_TYPES, INFERENCE_MODEL_GROUPS } from "@/lib/inference-model-tasks";
import { GATEWAY_PATH, MODELS_PATH, modelPath, PLAYGROUND } from "@/lib/routes";

export type ModelType =
  | "embedder"
  | "reranker"
  | "chunker"
  | "extractor"
  | "rewriter"
  | "generator"
  | "reader"
  | "transcriber"
  | "decider"
  | "synthesizer"
  | "predictor";

export type QuantizationType = "f32" | "f16" | "i8" | "i8-st" | "i4" | "i4-cuda";

export type Backend = "native" | "metal" | "cuda" | "xla" | "wasm";

/** The connection that stands for the inference server of this instance. */
export const LOCAL_CONNECTION = "local-inference";
/** The connection that stands for the models the inference gateway names. */
export const GATEWAY_CONNECTION = "named-inference";

export interface Model {
  /** The model's place in the address: its type, its connection and its name. */
  id: string;
  name: string;
  connectionId: string;
  connectionName: string;
  provider: string;
  /** The name the connection knows the model by. */
  source: string;
  /** The model's page on Hugging Face, or empty. */
  sourceUrl: string;
  type: ModelType;
  description: string;
  capabilities?: string[];
  inputs?: string[];
  /** True for a model `antfly inference pull` can download. */
  allowDownloads?: boolean;
  variants: QuantizationType[];
  backends?: Backend[];
  architecture?: string;
  size?: string;
  /** True when the connection can run the model now. */
  inRegistry: boolean;
  freshness?: string;
}

// Types.

interface ModelTypeInfo {
  type: ModelType;
  /** The type as a column and a filter name it. */
  name: string;
  /** One sentence saying what a model of this type does. */
  description: string;
  /** The playground page that tries a model of this type. */
  playground?: string;
}

/** The model types, in the order the Type filter lists them. */
export const MODEL_TYPES: ModelTypeInfo[] = [
  {
    type: "embedder",
    name: "Embedder",
    description:
      "An embedder turns text or an image into a vector, so that documents can be searched by meaning.",
    playground: PLAYGROUND.embed,
  },
  {
    type: "reranker",
    name: "Reranker",
    description:
      "A reranker reads a query with each document a search found and scores how well the document answers it.",
    playground: PLAYGROUND.rerank,
  },
  {
    type: "chunker",
    name: "Chunker",
    description: "A chunker cuts a long document into pieces that each keep one topic.",
    playground: PLAYGROUND.chunk,
  },
  {
    type: "extractor",
    name: "Extractor",
    description:
      "An extractor finds entities, relations and answers in text, for the labels a request names.",
    playground: PLAYGROUND.extract,
  },
  {
    type: "generator",
    name: "Generator",
    description: "A generator writes text: answers, summaries and calls to tools.",
  },
  {
    type: "reader",
    name: "Reader",
    description: "A reader reads the text of an image or a scanned document.",
    playground: PLAYGROUND.read,
  },
  {
    type: "transcriber",
    name: "Transcriber",
    description: "A transcriber turns speech into text.",
    playground: PLAYGROUND.transcribe,
  },
  {
    type: "decider",
    name: "Decider",
    description: "A decider answers a typed question with a choice and a probability.",
  },
  {
    type: "synthesizer",
    name: "Synthesizer",
    description: "A synthesizer turns text into speech.",
  },
  {
    type: "predictor",
    name: "Predictor",
    description: "A predictor answers from the features its schema names.",
  },
  {
    type: "rewriter",
    name: "Rewriter",
    description: "A rewriter turns one text into another, such as a question from a passage.",
  },
];

const TYPE_INFO = new Map(MODEL_TYPES.map((info) => [info.type, info]));

export function modelTypeName(type: ModelType): string {
  return TYPE_INFO.get(type)?.name ?? type;
}

export function modelTypeDescription(type: string): string | null {
  return TYPE_INFO.get(type as ModelType)?.description ?? null;
}

// Addresses.

export { MODELS_PATH, modelPath };

/**
 * Who publishes a model: the owner of its Hugging Face repository ("google"
 * for google/embeddinggemma), or else the provider of its connection.
 */
export function modelPublisher(model: Pick<Model, "source" | "provider">): string {
  const owner = huggingFaceRepoId(model.source)?.split("/")[0];
  return (owner || model.provider).toLowerCase();
}

/** Models narrowed by its filters, which the address holds. */
export function modelsPath(filters: {
  q?: string;
  type?: string;
  connection?: string;
  provider?: string;
}): string {
  const params = new URLSearchParams();
  if (filters.q?.trim()) params.set("q", filters.q);
  if (filters.type) params.set("type", filters.type);
  if (filters.connection) params.set("connection", filters.connection);
  if (filters.provider) params.set("provider", filters.provider);
  const search = params.toString();
  return search ? `${MODELS_PATH}?${search}` : MODELS_PATH;
}

/** The playground pages by their address, with the name the console gives each. */
const PLAYGROUND_NAMES: Record<string, string> = {
  [PLAYGROUND.chunk]: "Chunk text",
  [PLAYGROUND.embed]: "Embed",
  [PLAYGROUND.extract]: "Extract",
  [PLAYGROUND.knowledgeGraph]: "Knowledge graph",
  [PLAYGROUND.read]: "Read image",
  [PLAYGROUND.rerank]: "Rerank",
  [PLAYGROUND.transcribe]: "Transcribe",
};

/**
 * The pages a model can be run on, each opened with the model and its
 * connection chosen: the playground page for its type, Knowledge graph too
 * for an extractor that finds relations, or the gateway for a model of the gateway.
 */
export function modelPageLinks(model: Model): Array<{ label: string; href: string }> {
  if (model.connectionId === GATEWAY_CONNECTION) {
    return [
      {
        label: "Open in Inference gateway",
        href: `${GATEWAY_PATH}?model=${encodeURIComponent(model.source)}`,
      },
    ];
  }
  const playground = TYPE_INFO.get(model.type)?.playground;
  if (!playground || !model.inRegistry || model.provider !== "antfly") return [];
  const pages: string[] = [playground];
  if (
    model.type === "extractor" &&
    (!model.capabilities || model.capabilities.includes("relations"))
  ) {
    pages.push(PLAYGROUND.knowledgeGraph);
  }
  const query = `model=${encodeURIComponent(model.source)}&connection=${encodeURIComponent(model.connectionId)}`;
  return pages.map((path) => ({
    label: `Open in ${PLAYGROUND_NAMES[path]}`,
    href: `${path}?${query}`,
  }));
}

// What the connections list.

function modelId(type: ModelType, name: string): string {
  return `${type}-${name}`
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "-")
    .replace(/^-|-$/g, "");
}

function isHuggingFaceRef(name: string): boolean {
  return name.includes("/") && !name.startsWith("/") && !name.includes("://");
}

/** Every model the inference connections list, one for each type a connection lists it under. */
export function modelsOfConnections(connections: Connection[]): Model[] {
  const models: Model[] = [];
  const seen = new Set<string>();
  for (const connection of connections) {
    const inference = connection.inference;
    if (!inference?.models) continue;
    const connectionName = connection.display_name ?? connection.name;
    const gateway = connection.id === GATEWAY_CONNECTION;
    for (const group of INFERENCE_MODEL_GROUPS) {
      if (group === "rewriters") continue;
      const kind = INFERENCE_MODEL_GROUP_TYPES[group];
      const type: ModelType =
        kind === "other" ? "generator" : kind === "classifier" ? "decider" : kind;
      for (const listed of inference.models[group] ?? []) {
        const id = modelId(type, `${connection.id}-${listed.name}`);
        if (seen.has(id)) continue;
        seen.add(id);
        models.push({
          id,
          name: listed.display_name ?? listed.name,
          connectionId: connection.id,
          connectionName,
          provider: inference.provider,
          source: listed.name,
          sourceUrl:
            !gateway && isHuggingFaceRef(listed.name)
              ? `https://huggingface.co/${listed.name}`
              : "",
          type,
          description: `${modelTypeName(type)} model of ${connectionName}.`,
          capabilities: listed.capabilities,
          inputs: listed.inputs,
          allowDownloads: inference.provider === "antfly",
          variants: [],
          inRegistry: connection.status === "connected" || gateway,
          freshness: gateway ? "configured" : "cached",
        });
      }
    }
  }
  return models;
}

/** True for the chunking mode the server has without a model. */
export function isBuiltIn(model: Model): boolean {
  return model.type === "chunker" && model.source === "fixed";
}

/** True for a model its provider loads and unloads. */
export function isProviderModel(model: Model): boolean {
  return model.connectionId !== LOCAL_CONNECTION;
}

/** The status of a model: Ready, Configured or Not downloaded. */
export function modelStatus(model: Model): StatusValue {
  if (!model.inRegistry) return { kind: "neutral", label: "Not downloaded" };
  if (model.freshness === "configured") return { kind: "info", label: "Configured" };
  return { kind: "ok", label: "Ready" };
}

const STATUS_ORDER = ["Ready", "Configured", "Not downloaded"];

export function modelStatusOrder(model: Model): number {
  return STATUS_ORDER.indexOf(modelStatus(model).label);
}

const CAPABILITY_NAMES: Record<string, string> = {
  labels: "Named entities",
  zeroshot: "Labels without training",
  relations: "Relations",
  answers: "Answers",
};

export function capabilityName(capability: string): string {
  const named = CAPABILITY_NAMES[capability];
  if (named) return named;
  const words = capability.replaceAll(/[_.]/g, " ");
  return `${words.charAt(0).toUpperCase()}${words.slice(1)}`;
}

const HARDWARE_OF_BACKEND: Record<Backend, string[]> = {
  native: ["CPU"],
  metal: ["Apple silicon"],
  cuda: ["NVIDIA GPU"],
  xla: ["Google TPU", "NVIDIA GPU", "CPU"],
  wasm: ["CPU"],
};

const HARDWARE_ORDER = ["NVIDIA GPU", "Apple silicon", "Google TPU", "CPU"];

/** The hardware a model's backends run on, or null when the connection does not say. */
export function hardwareTargets(backends: Backend[] | undefined): string | null {
  if (!backends || backends.length === 0) return null;
  const targets = new Set(backends.flatMap((backend) => HARDWARE_OF_BACKEND[backend] ?? []));
  return HARDWARE_ORDER.filter((target) => targets.has(target)).join(", ") || null;
}

// Variants and the command that downloads one.

export interface ModelVariant {
  type: QuantizationType;
  name: string;
  description: string;
  recommended: boolean;
}

const VARIANTS: Array<Omit<ModelVariant, "recommended"> & { generatorOnly?: boolean }> = [
  { type: "f32", name: "Float32", description: "Full precision. The largest and most exact." },
  { type: "f16", name: "Float16", description: "Half precision. Suits ARM64 and Apple silicon." },
  { type: "i8", name: "INT8", description: "8-bit integers. The smallest and fastest." },
  {
    type: "i8-st",
    name: "INT8 static",
    description: "8-bit integers, calibrated on sample data.",
  },
  { type: "i4", name: "INT4", description: "4-bit integers, for generators.", generatorOnly: true },
  {
    type: "i4-cuda",
    name: "INT4 CUDA",
    description: "4-bit integers for NVIDIA GPUs, for generators.",
    generatorOnly: true,
  },
];

/** The variant to download when none is asked for: Float16, then Float32, then INT8. */
export function recommendedVariant(available: QuantizationType[]): QuantizationType | undefined {
  for (const preferred of ["f16", "f32", "i8"] as const) {
    if (available.includes(preferred)) return preferred;
  }
  return available[0];
}

/** The variants a model can be downloaded as. */
export function modelVariants(model: Model): ModelVariant[] {
  const recommended = recommendedVariant(model.variants);
  return VARIANTS.filter(
    (variant) =>
      model.variants.includes(variant.type) &&
      (!variant.generatorOnly || model.type === "generator")
  ).map(({ type, name, description }) => ({
    type,
    name,
    description,
    recommended: type === recommended,
  }));
}

const VARIANT_CLI_NAMES: Record<QuantizationType, string> = {
  f32: "fp32",
  f16: "fp16",
  i8: "int8",
  "i8-st": "int8-static",
  i4: "int4",
  "i4-cuda": "int4-cuda",
};

/** A name as a shell takes it: letters, numbers, dashes, underscores, dots, slashes and colons. */
function shellSafe(text: string): string {
  return text.replace(/[^a-zA-Z0-9\-_./:]/g, "");
}

/**
 * The command that downloads a model in one variant: the recommended one
 * unless another is named. Null for a model the command line cannot download.
 */
export function downloadCommand(
  model: Model,
  variant: QuantizationType | undefined = recommendedVariant(model.variants)
): string | null {
  if (model.allowDownloads !== true || model.sourceUrl === "") return null;
  const source = shellSafe(model.source);
  if (model.inRegistry) {
    return variant
      ? `antfly inference pull ${source}:${variant}`
      : `antfly inference pull ${source}`;
  }
  const command = `antfly inference pull ${source} --type ${model.type}`;
  return variant ? `${command} --variant ${VARIANT_CLI_NAMES[variant]}` : command;
}

// Instances.

export type ModelInstance = components["schemas"]["InferenceModelInstance"];
type ModelInstanceList = components["schemas"]["InferenceModelInstanceList"];

export function modelInstancesQueryKey(inferenceUrl: string) {
  return [inferenceUrl, "model-instances"] as const;
}

/** The task a model of a type is loaded under, or null for a type that cannot be loaded. */
export function instanceTask(type: string): ModelInstance["tasks"][number] | null {
  switch (type) {
    case "decider":
      return "classifier";
    case "embedder":
    case "generator":
    case "reranker":
    case "chunker":
    case "classifier":
    case "rewriter":
    case "reader":
    case "transcriber":
    case "extractor":
      return type;
    default:
      return null;
  }
}

/**
 * The instances the inference server has loaded, or null for a server that
 * has no instance controls.
 */
export async function listModelInstances(
  inference: ApiConnection,
  signal?: AbortSignal
): Promise<ModelInstance[] | null> {
  try {
    const list = await apiRequest<ModelInstanceList | undefined>(
      inference,
      "GET",
      "/models/instances",
      undefined,
      signal
    );
    return list?.data ?? [];
  } catch (error) {
    const status = statusOfError(error);
    if (status === 404 || status === 405) return null;
    throw error;
  }
}

export async function loadModelInstance(
  inference: ApiConnection,
  model: Pick<Model, "type" | "source">
): Promise<void> {
  await apiRequest(inference, "POST", "/models/instances", {
    task: instanceTask(model.type),
    model: model.source,
  });
}

export async function unloadModelInstance(inference: ApiConnection, id: string): Promise<void> {
  await apiRequest(inference, "DELETE", `/models/instances/${encodeURIComponent(id)}`);
}

/** The instances of one model. */
export function instancesOfModel(instances: ModelInstance[], model: Model): ModelInstance[] {
  const task = instanceTask(model.type);
  if (!task) return [];
  return instances.filter(
    (instance) => instance.model === model.source && instance.tasks.includes(task)
  );
}

/** The status of an instance: Loading, In use or Loaded. */
export function instanceStatus(instance: ModelInstance): StatusValue {
  if (instance.state === "loading") return { kind: "warn", label: "Loading" };
  if (instance.active_handles > 0) return { kind: "info", label: "In use" };
  return { kind: "ok", label: "Loaded" };
}

/** Why an instance cannot be unloaded now, or undefined when it can. */
export function unloadUnavailable(instance: ModelInstance): string | undefined {
  if (instance.unloadable) return undefined;
  if (instance.startup_managed) {
    return "This instance started with the server. Change the server's configuration to unload it.";
  }
  if (instance.unload_blocked_reason === "loading") {
    return "This instance is still loading. Unload it when it has loaded.";
  }
  if (instance.unload_blocked_reason === "in_use") {
    return "This instance is running a request. Unload it when it is idle.";
  }
  return "This instance cannot be unloaded now.";
}

/**
 * Why "Load model" is absent, as one sentence for the page, or null when the
 * model can be loaded here.
 */
export function loadAbsentReason(model: Model, supported: boolean): string | null {
  if (isBuiltIn(model)) return "This chunking mode is built in and loads no model.";
  if (isProviderModel(model)) return "The provider of this model loads and unloads it.";
  if (!supported || instanceTask(model.type) === null) {
    return "This server loads the model when a request first uses it.";
  }
  return null;
}

// Hugging Face.

/** The API of Hugging Face. Its model list answers a name it does not have with an empty list. */
const HUGGING_FACE: ApiConnection = { apiUrl: "https://huggingface.co/api" };

export interface HuggingFaceStats {
  downloads: number;
  likes: number;
}

export function huggingFaceStatsQueryKey(repo: string) {
  return ["huggingface.co", "model", repo] as const;
}

/**
 * How often a model was downloaded from Hugging Face and liked there, or
 * null when Hugging Face lists no model by that name.
 */
export async function getHuggingFaceStats(
  repo: string,
  signal?: AbortSignal
): Promise<HuggingFaceStats | null> {
  const listed = await apiRequest<Array<{ id?: string; downloads?: number; likes?: number }>>(
    HUGGING_FACE,
    "GET",
    `/models?search=${encodeURIComponent(repo)}&limit=20`,
    undefined,
    signal
  );
  const found = (Array.isArray(listed) ? listed : []).find(
    (entry) => entry.id?.toLowerCase() === repo.toLowerCase()
  );
  return found ? { downloads: found.downloads ?? 0, likes: found.likes ?? 0 } : null;
}

/** The Hugging Face repository of a model, or null for a model that is not from there. */
export function huggingFaceRepo(model: Model): string | null {
  return model.sourceUrl ? huggingFaceRepoId(model.source) : null;
}

// Sentences.

export const MODELS_DESCRIPTION =
  "The models this instance can run, from its own inference server and from its connections.";
export const MODELS_EMPTY =
  "No models yet. Models come from this instance's connections and from `antfly inference pull`.";

/** The sentence for a failed request. Text from the server is never shown. */
export function modelErrorMessage(
  action: "load" | "instances" | "start" | "unload",
  error: unknown
): string {
  const shared = sharedRequestError(error);
  if (shared) return shared;
  const status = statusOfError(error);
  switch (action) {
    case "load":
      return "The models could not be loaded. Check the connections of this instance, then retry.";
    case "instances":
      return "The loaded instances could not be read. Retry in a moment.";
    case "start":
      if (status === 404)
        return "The inference server does not have this model. Download it, then retry.";
      if (status === 409) return "The model is already being loaded.";
      if (status === 507 || status === 503) {
        return "The inference server has no room to load this model. Unload another model, then retry.";
      }
      return "The model could not be loaded. Retry in a moment.";
    case "unload":
      if (status === 404) return "This instance is no longer loaded.";
      if (status === 409) return "This instance is running a request. Unload it when it is idle.";
      return "The instance could not be unloaded. Retry in a moment.";
  }
}

/**
 * Inference gateway: a request a person writes as JSON, sent to one of the
 * gateway's operations with a model named by its public ID. The response is
 * shown as it arrives, or as an audio player for an audio response.
 *
 * The request is sent through the shared client of `@antfly/sdk`, which sends
 * with `sessionFetch` and hands back the response unread, so a streamed
 * answer is read here as it arrives.
 */

import type { AntflyClient, InferenceGatewayModel, InferenceGatewayOperation } from "@antfly/sdk";
import { ApiRequestError, statusOfError } from "@/lib/api-request";
import { draftKey, memoryDraftStore } from "@/lib/drafts";
import { busyWait, MODEL_PARAM, toolErrorMessage, toolFailureData } from "@/lib/model-playground";
import { GATEWAY_PATH as PATH } from "@/lib/routes";

export const GATEWAY_PATH = PATH;

// The operations and their samples.

/** A one-pixel PNG, as a data URL. */
const PIXEL =
  "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR4nGP4z8DwHwAFAAH/iZk9HQAAAABJRU5ErkJggg==";

const SAMPLES: Record<InferenceGatewayOperation, Record<string, unknown>> = {
  "chat/completions": { messages: [{ role: "user", content: "Hello" }] },
  decisions: {
    input: "Please refund my order",
    questions: [
      { name: "refund", type: "predicate", instructions: "Does the customer request a refund?" },
    ],
  },
  embeddings: { input: ["Hello world"] },
  embed: { input: ["Hello world"] },
  rerank: { query: "Hello", documents: ["Hello world", "Goodbye"] },
  chunk: { input: "First paragraph.\n\nSecond paragraph." },
  read: { images: [{ url: PIXEL }] },
  extract: {
    inputs: [{ id: "0", content: "Ada works at Antfly" }],
    schema: { entities: ["person", "organization"] },
  },
  rewrite: { inputs: ["Please rewrite this sentence."] },
  dictate: { audio: "<base64 audio>" },
  synthesize: { text: "Hello from Antfly", format: "mp3" },
  predict: { input: [[5.1, 3.5, 1.4, 0.2]] },
  generate: { messages: [{ role: "user", content: "Hello" }] },
  "generate/batch": {
    requests: [{ custom_id: "example", body: { messages: [{ role: "user", content: "Hello" }] } }],
  },
};

/** The operations, in the order the select lists them. */
export const GATEWAY_OPERATIONS = Object.keys(SAMPLES) as InferenceGatewayOperation[];

/** What each operation's sample holds, as "Load sample" says it. */
export const GATEWAY_SAMPLE_LINES: Record<InferenceGatewayOperation, string> = {
  "chat/completions": "One chat message, streamed when the model streams.",
  decisions: "A question about a customer's message.",
  embeddings: "One text to embed, in the OpenAI shape.",
  embed: "One text to embed.",
  rerank: "A query and two documents to score.",
  chunk: "Two paragraphs to cut into chunks.",
  read: "A one-pixel image to read, or audio for a transcription model to fill in.",
  extract: "The people and organizations in a sentence.",
  rewrite: "A sentence to rewrite.",
  dictate: "Audio to dictate. Fill in the data.",
  synthesize: "A sentence to speak as MP3 audio.",
  predict: "One row of four numbers, as an iris classifier takes.",
  generate: "One chat message.",
  "generate/batch": "A batch that holds one chat request.",
};

const DECISION_IMAGE_SAMPLE = {
  input: [
    {
      role: "user",
      content: [
        { type: "input_text", text: "Inspect this image." },
        { type: "input_image", image_url: PIXEL, detail: "auto" },
      ],
    },
  ],
  questions: [{ name: "red", type: "predicate", instructions: "Is this image red?" }],
};

/** The operation a model's task is sent to when the person has not chosen one. */
const TASK_OPERATION: Record<string, InferenceGatewayOperation> = {
  generate: "chat/completions",
  decide: "decisions",
  embed: "embeddings",
  rerank: "rerank",
  chunk: "chunk",
  read: "read",
  extract: "extract",
  rewrite: "rewrite",
  transcribe: "read",
  synthesize: "synthesize",
  predict: "predict",
};

/** True for a model that turns speech into text. */
function transcribes(model?: InferenceGatewayModel): boolean {
  return model?.task === "transcribe" || !!model?.id.startsWith("transcribers/");
}

/**
 * The sample request of an operation, for the model chosen. A chat request
 * streams only when the catalog says the model streams; a model it does not
 * list, or one whose streaming is unknown, gets `stream: false`.
 */
export function gatewaySample(
  operation: InferenceGatewayOperation,
  model?: InferenceGatewayModel
): string {
  const sample =
    operation === "read" && transcribes(model)
      ? { audio: "<base64 audio>", audio_options: {} }
      : operation === "chat/completions"
        ? { ...SAMPLES[operation], stream: model?.gateway_capabilities?.streaming === "supported" }
        : SAMPLES[operation];
  return JSON.stringify(sample, null, 2);
}

/** True for a deciding model, which the decision image and batch samples are for. */
export function decides(model?: InferenceGatewayModel): boolean {
  return model?.task === "decide";
}

/** True for a deciding model that reads images. */
export function decidesImages(model?: InferenceGatewayModel): boolean {
  return decides(model) && model?.gateway_capabilities?.images === "supported";
}

/** The decision sample with an image. */
export function decisionImageSample(): string {
  return JSON.stringify(DECISION_IMAGE_SAMPLE, null, 2);
}

/** The decision sample as an ordered batch of two inputs, with an image when the model reads them. */
export function decisionBatchSample(model?: InferenceGatewayModel): string {
  const { input, ...question } = decidesImages(model) ? DECISION_IMAGE_SAMPLE : SAMPLES.decisions;
  return JSON.stringify(
    {
      ...question,
      inputs: [
        { id: "first", input },
        { id: "second", input },
      ],
    },
    null,
    2
  );
}

// The form.

export interface GatewayForm {
  /** The model's public ID, or for a batch the model of requests that name none. */
  model: string;
  operation: InferenceGatewayOperation;
  /** The request as the person writes it, without its model. */
  request: string;
  /** True until the person chooses an operation: the model's task chooses it. */
  automaticOperation: boolean;
  /** True while the request is a sample the person has not edited, which a model change replaces. */
  requestIsSample: boolean;
  /**
   * The name of another sample the request holds unedited, as "Load sample"
   * names it: "decisions with an image". Null for any other request.
   */
  sample: string | null;
}

/** The form for a model, with the sample of its operation. */
export function defaultGatewayForm(
  model = "",
  catalog: readonly InferenceGatewayModel[] = []
): GatewayForm {
  return gatewayModelDefaults(
    {
      model,
      operation: "chat/completions",
      request: gatewaySample("chat/completions"),
      automaticOperation: true,
      requestIsSample: true,
      sample: null,
    },
    model,
    catalog
  );
}

/**
 * The form with another model. The model's task chooses the operation until
 * the person chooses one, and the sample follows the model until the person
 * edits the request.
 */
export function gatewayModelDefaults(
  form: GatewayForm,
  model: string,
  catalog: readonly InferenceGatewayModel[]
): GatewayForm {
  const target = catalog.find((entry) => entry.id === model);
  const operation =
    form.automaticOperation && target?.task
      ? (TASK_OPERATION[target.task] ?? form.operation)
      : form.operation;
  return {
    ...form,
    model,
    operation,
    request: form.requestIsSample ? gatewaySample(operation, target) : form.request,
    sample: model === form.model ? form.sample : null,
  };
}

/** The form with an operation the person chose, and that operation's sample. */
export function gatewayOperation(
  form: GatewayForm,
  operation: InferenceGatewayOperation,
  catalog: readonly InferenceGatewayModel[]
): GatewayForm {
  return {
    ...form,
    operation,
    automaticOperation: false,
    request: gatewaySample(
      operation,
      catalog.find((entry) => entry.id === form.model)
    ),
    requestIsSample: true,
    sample: null,
  };
}

/** The form with a request the person wrote. It belongs to the operation in use from then on. */
export function gatewayEdited(form: GatewayForm, request: string): GatewayForm {
  return { ...form, request, requestIsSample: false, automaticOperation: false, sample: null };
}

/** The samples a decision model offers besides its operation's own, by the name "Load sample" gives them. */
export const DECISION_IMAGE = "decisions with an image";
export const DECISION_BATCH = "decisions in a batch";

/** The form with one of the decision samples, which belongs to "decisions". */
export function gatewayDecisionSample(
  form: GatewayForm,
  name: typeof DECISION_IMAGE | typeof DECISION_BATCH,
  model?: InferenceGatewayModel
): GatewayForm {
  const request = name === DECISION_IMAGE ? decisionImageSample() : decisionBatchSample(model);
  return { ...gatewayEdited(form, request), operation: "decisions", sample: name };
}

// The request.

function object(value: unknown): value is Record<string, unknown> {
  return !!value && typeof value === "object" && !Array.isArray(value);
}

/**
 * The request as it is sent, with the model where the operation takes it: in
 * the request, in `generator.model` for a generated decision or extraction,
 * and in each request of a batch that names none. Throws the sentence that
 * says what is wrong with it.
 */
export function inferenceGatewayRequest(
  operation: InferenceGatewayOperation,
  json: string,
  selectedModel: string
): Record<string, unknown> {
  let request: unknown;
  try {
    request = JSON.parse(json);
  } catch {
    throw new Error("The request is not valid JSON.");
  }
  if (!object(request)) throw new Error("The request is a JSON object.");
  const model = selectedModel.trim();
  if (operation !== "generate/batch") {
    if (!model) throw new Error("Enter a model's ID, or choose one the server lists.");
    const generated =
      (operation === "decisions" && request.decision_method === "generated") ||
      (operation === "extract" && request.method === "generated");
    if (generated) {
      if ("model" in request) {
        throw new Error("A generated task names its model in generator.model, not in model.");
      }
      if (!object(request.generator)) throw new Error("A generated task needs a generator object.");
      return { ...request, generator: { ...request.generator, model } };
    }
    return { ...request, model };
  }
  if ("model" in request) throw new Error("A batch names the model in each request's body.");
  if (!Array.isArray(request.requests) || request.requests.length === 0) {
    throw new Error("A batch needs at least one request in requests.");
  }
  return {
    ...request,
    requests: request.requests.map((item, index) => {
      if (!object(item) || !object(item.body)) {
        throw new Error(`Batch request ${index + 1} needs a body object.`);
      }
      const supplied = item.body.model;
      const itemModel = supplied == null ? model : supplied;
      if (typeof itemModel !== "string" || !itemModel.trim()) {
        throw new Error(`Batch request ${index + 1} needs a model, or enter a default model.`);
      }
      return { ...item, body: { ...item.body, model: itemModel } };
    }),
  };
}

/** The request the form sends, or the sentence that says what it still needs. */
export function gatewayRequest(form: GatewayForm): {
  body: Record<string, unknown> | null;
  needs: string | null;
} {
  try {
    return { body: inferenceGatewayRequest(form.operation, form.request, form.model), needs: null };
  } catch (error) {
    return { body: null, needs: error instanceof Error ? error.message : String(error) };
  }
}

/** The path an operation is sent to, as the operation field says it. */
export function gatewayOperationPath(operation: InferenceGatewayOperation): string {
  return operation === "predict" ? "/ml/v1/predict" : `/ai/v1/${operation}`;
}

// The address.

const OPERATION_PARAM = "op";
const SAMPLE_PARAM = "sample";

/**
 * Parameters an older address held the request's JSON in. The address never
 * holds it now: they are not read, and are taken out of the address.
 */
export const GATEWAY_OLD_PARAMS = ["body", "body-length"];

/**
 * The address of a request that was run, without its model, which is added:
 * the operation, and the name of the sample when the request is one the person
 * has not edited. The request's JSON is never in the address.
 */
export function gatewayParams(form: GatewayForm): URLSearchParams {
  const params = new URLSearchParams();
  params.set(OPERATION_PARAM, form.operation);
  const sample = form.requestIsSample ? form.operation : form.sample;
  if (sample) params.set(SAMPLE_PARAM, sample);
  return params;
}

/**
 * The request an address holds, or null when it holds none. A sample the
 * address names is filled in for the model. Any other request takes its JSON
 * from `held`, the form the page holds, and is null without one.
 */
export function readGatewayForm(
  params: URLSearchParams,
  held: GatewayForm | null,
  catalog: readonly InferenceGatewayModel[] = []
): GatewayForm | null {
  const operation = params.get(OPERATION_PARAM) as InferenceGatewayOperation | null;
  if (!operation || !GATEWAY_OPERATIONS.includes(operation)) return null;
  const model = params.get(MODEL_PARAM) ?? "";
  const base: GatewayForm = {
    model,
    operation,
    request: "",
    automaticOperation: false,
    requestIsSample: false,
    sample: null,
  };
  const target = catalog.find((entry) => entry.id === model);
  const sample = params.get(SAMPLE_PARAM);
  if (sample === operation) {
    return { ...base, request: gatewaySample(operation, target), requestIsSample: true };
  }
  if (operation === "decisions" && (sample === DECISION_IMAGE || sample === DECISION_BATCH)) {
    return gatewayDecisionSample(base, sample, target);
  }
  if (!held) return null;
  if (held.requestIsSample) {
    return { ...base, request: gatewaySample(operation, target), requestIsSample: true };
  }
  return { ...base, request: held.request };
}

// The draft. A request body can hold a provider's API key, so the draft is
// kept in this page's memory and never in the browser's storage: it stays
// while the page is open, and is gone when the page is loaded again.

const GATEWAY_DRAFT = "playground.gateway.draft";

/** Keeps the gateway's form for as long as the page is open. */
export function keepGatewayDraft(form: GatewayForm): void {
  memoryDraftStore().setItem(draftKey(GATEWAY_DRAFT), JSON.stringify(form));
}

/** Lets the gateway's draft go. */
export function clearGatewayDraft(): void {
  memoryDraftStore().removeItem(draftKey(GATEWAY_DRAFT));
}

/**
 * The draft of the gateway's form kept while the page is open, when it is for
 * the model the address names. An address that names no model takes the
 * draft's.
 */
export function gatewayDraft(params: URLSearchParams): GatewayForm | null {
  let kept: Partial<GatewayForm> | null;
  try {
    kept = JSON.parse(memoryDraftStore().getItem(draftKey(GATEWAY_DRAFT)) ?? "null");
  } catch {
    return null;
  }
  if (!kept || typeof kept !== "object") return null;
  if (typeof kept.request !== "string" || typeof kept.model !== "string") return null;
  const named = params.get(MODEL_PARAM);
  if (named !== null && named !== kept.model) return null;
  const operation = GATEWAY_OPERATIONS.includes(kept.operation as InferenceGatewayOperation)
    ? (kept.operation as InferenceGatewayOperation)
    : "chat/completions";
  return {
    model: kept.model,
    operation,
    request: kept.request,
    automaticOperation: kept.automaticOperation === true,
    requestIsSample: kept.requestIsSample === true,
    sample: typeof kept.sample === "string" ? kept.sample : null,
  };
}

// Running.

/** The most text of a response the page shows, and the most audio. */
export const GATEWAY_TEXT_LIMIT = 2 << 20;
export const GATEWAY_AUDIO_LIMIT = 64 << 20;

/** A response larger than the page shows. */
export class GatewayLimitError extends Error {
  readonly kind: "text" | "audio";

  constructor(kind: "text" | "audio") {
    super(kind === "text" ? "Response exceeded 2 MiB" : "Audio exceeded 64 MiB");
    this.kind = kind;
    this.name = "GatewayLimitError";
  }
}

/** A response as it arrived. */
export interface GatewayResponse {
  operation: InferenceGatewayOperation;
  /** The request as it was sent. */
  sent: Record<string, unknown>;
  /** The model the request names, or empty for a batch whose requests each name one. */
  model: string;
  status: number;
  contentType: string;
  /** The gateway's ID of the invocation, from `x-request-id`. */
  requestId: string | null;
  /** The text of the response, formatted when it is JSON. Empty for audio. */
  text: string;
  /** The audio of an audio response. */
  audio: Blob | null;
  /** How many bytes arrived. */
  size: number;
  /** How long the response took to arrive, in milliseconds. */
  took: number;
  /** True when the person stopped the response before all of it arrived. */
  stopped: boolean;
}

/** The wait before a busy model is asked again, or null, for a failure in the shape the playground pages or the gateway give it. */
function busyOf(status: number, body: unknown): number | null {
  if (object(body) && object(body.error) && typeof body.error.code === "string") {
    const nested = { error: body.error.code, ...body.error, retryable: body.error.retryable };
    return busyWait(new ApiRequestError("", status, nested));
  }
  return busyWait(new ApiRequestError("", status, body));
}

async function readText(response: Response, limit: number): Promise<string> {
  const reader = response.body?.getReader();
  if (!reader) return "";
  const decoder = new TextDecoder();
  let text = "";
  let size = 0;
  try {
    for (;;) {
      const next = await reader.read();
      if (next.done) break;
      size += next.value.byteLength;
      if (size > limit) break;
      text += decoder.decode(next.value, { stream: true });
    }
    return text + decoder.decode();
  } finally {
    await reader.cancel().catch(() => undefined);
  }
}

function wait(milliseconds: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal.aborted) {
      reject(signal.reason ?? new DOMException("Aborted", "AbortError"));
      return;
    }
    const timer = setTimeout(() => {
      signal.removeEventListener("abort", stop);
      resolve();
    }, milliseconds);
    const stop = () => {
      clearTimeout(timer);
      reject(signal.reason ?? new DOMException("Aborted", "AbortError"));
    };
    signal.addEventListener("abort", stop, { once: true });
  });
}

/**
 * Sends a request and reads the response. Text is handed to `onText` as it
 * arrives. A refusal is thrown as an `ApiRequestError` with its status, the
 * server's answer and the request ID. A model that answers it is busy and may
 * be asked again is asked once more, after the wait it names.
 * When the person stops a response after some of its text arrived, that
 * text is returned with `stopped` set.
 */
export async function runGateway(
  client: Pick<AntflyClient, "inference">,
  operation: InferenceGatewayOperation,
  sent: Record<string, unknown>,
  model: string,
  signal: AbortSignal,
  onText: (text: string) => void
): Promise<GatewayResponse> {
  const started = performance.now();
  let response = await client.inference.invoke(operation, sent, signal);
  if (!response.ok) {
    const failure = await gatewayFailure(response);
    const busy = busyOf(response.status, failure.body);
    if (busy === null) throw failure;
    await wait(busy, signal);
    response = await client.inference.invoke(operation, sent, signal);
    if (!response.ok) throw await gatewayFailure(response);
  }
  const contentType = response.headers.get("content-type") ?? "";
  const base = {
    operation,
    sent,
    model,
    status: response.status,
    contentType,
    requestId: response.headers.get("x-request-id"),
  };
  const reader = response.body?.getReader();
  const audio = contentType.startsWith("audio/");
  const chunks: Uint8Array<ArrayBuffer>[] = [];
  const decoder = new TextDecoder();
  let text = "";
  let size = 0;
  let stopped = false;
  if (reader) {
    try {
      for (;;) {
        const next = await reader.read();
        if (next.done) break;
        size += next.value.byteLength;
        if (audio) {
          if (size > GATEWAY_AUDIO_LIMIT) throw new GatewayLimitError("audio");
          chunks.push(new Uint8Array(next.value));
        } else {
          if (size > GATEWAY_TEXT_LIMIT) throw new GatewayLimitError("text");
          text += decoder.decode(next.value, { stream: true });
          onText(text);
        }
      }
      if (!audio) text += decoder.decode();
    } catch (error) {
      // What arrived before the person stopped the response is theirs to read.
      if (!signal.aborted || audio || !text) throw error;
      stopped = true;
    } finally {
      await reader.cancel().catch(() => undefined);
    }
  }
  if (!audio && !stopped && !contentType.includes("text/event-stream")) {
    try {
      text = JSON.stringify(JSON.parse(text), null, 2);
    } catch {
      // Text that is not JSON is shown as it arrived.
    }
  }
  return {
    ...base,
    text,
    audio: audio ? new Blob(chunks, { type: contentType || "audio/mpeg" }) : null,
    size,
    took: performance.now() - started,
    stopped,
  };
}

/** A refused request as an error with its status, the server's answer and the request ID. */
async function gatewayFailure(response: Response): Promise<GatewayRefusal> {
  const text = await readText(response, GATEWAY_TEXT_LIMIT);
  let body: unknown = text || undefined;
  try {
    body = text ? JSON.parse(text) : undefined;
  } catch {
    // An answer that is not JSON is kept as text.
  }
  return new GatewayRefusal(response.status, body, response.headers.get("x-request-id"));
}

/** A request the gateway refused or failed. */
export class GatewayRefusal extends ApiRequestError {
  readonly requestId: string | null;

  constructor(status: number, body: unknown, requestId: string | null) {
    super(`HTTP ${status}`, status, body);
    this.requestId = requestId;
    this.name = "GatewayRefusal";
  }
}

// Failures.

const FAILURE = {
  check: "the operation, the model's ID and the JSON request",
  failed: "The request could not be run",
};

/** What to say when a request fails. The sentence never holds text from the server. */
export function gatewayErrorMessage(error: unknown): string {
  if (error instanceof GatewayLimitError) {
    return error.kind === "text"
      ? "The response is larger than the 2 MiB the console shows. Use the SDK for larger responses."
      : "The audio is larger than the 64 MiB the console plays. Use the SDK for longer audio.";
  }
  if (statusOfError(error) === 404) {
    return "The server has no model with this ID for this operation. Check the model's ID.";
  }
  return toolErrorMessage(FAILURE, error);
}

/** What the server said, with the request ID, as data under the sentence. */
export function gatewayFailureData(error: unknown): { label: string; value: string } | null {
  const data = toolFailureData(error);
  const requestId = error instanceof GatewayRefusal ? error.requestId : null;
  if (!data) return null;
  return requestId ? { ...data, value: `Request ID ${requestId}\n\n${data.value}` } : data;
}

// The result.

/** A number of bytes as it is read: "512 B", "1.2 KB", "3.4 MB". */
export function formatBytes(bytes: number): string {
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`;
  return `${(bytes / (1024 * 1024)).toFixed(1)} MB`;
}

/** The response as "Raw" shows it: its text, or what the audio is. */
export function gatewayRawResponse(response: GatewayResponse): string {
  if (response.audio) {
    return `${response.contentType || "audio"} audio, ${formatBytes(response.size)}`;
  }
  return response.text;
}

/** The language a response's text is colored as. */
export function gatewayLanguage(text: string): "json" | "text" {
  return /^\s*[[{]/.test(text) ? "json" : "text";
}

export function gatewaySummary(response: GatewayResponse): string {
  const what = response.audio ? "Audio" : "Response";
  const from = response.model ? ` from ${response.model}` : "";
  return response.stopped ? `${what}${from}, stopped.` : `${what}${from}.`;
}

// Sentences.

export const GATEWAY_DESCRIPTION =
  "Run a configured model or generation chain by its public ID, with a request written as JSON.";
export const GATEWAY_BEFORE =
  "Running a request shows the response as it arrives, or an audio player for audio.";
export const GATEWAY_EMPTY = "The server answered with an empty response.";
export const GATEWAY_OFF =
  "This server does not run models for the console: public inference is turned off in its configuration. Indexing and queries still run their models.";
export const GATEWAY_VIEWS = [{ value: "response", label: "Response" }] as const;

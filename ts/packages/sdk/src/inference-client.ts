import { trimTrailingSlashes } from "./trim-trailing-slashes.js";
/**
 * Inference SDK Client
 * Provides a high-level interface for interacting with the Inference ML inference API
 */

import createClient, { type Client } from "openapi-fetch";
import { readLimitedResponseBytes, readLimitedResponseText } from "./client.js";
import {
  decodeNumericDenseFrame,
  NUMERIC_RESPONSE_ACCEPT,
  NUMERIC_RESPONSE_MEDIA_TYPE,
} from "./inference-codec.js";
import type {
  ChunkConfig,
  ChunkEmbeddingContext,
  ChunkEmbeddingRequest,
  ChunkEmbeddingResponse,
  ChunkEmbeddingStreamEvent,
  ChunkResponse,
  ClassificationResult,
  ContextDiagnostics,
  ContextPrepareRequest,
  ContextPrepareResponse,
  DecideRequest,
  DecideResponse,
  EmbedInput,
  EmbedOptions,
  EmbedResponse,
  EntityExtractionResult,
  ExtractRequest,
  ExtractResponse,
  ExtractV2Request,
  GenerateChunk,
  GeneratedExtractRequest,
  GenerateRequest,
  GenerateResponse,
  InferenceConfig,
  InferenceError,
  ModelsResponse,
  RequestOptions,
  RerankDocument,
  RerankResponse,
  RewriteResponse,
  TransientCapacityError,
} from "./inference-types.js";
import type { components, paths } from "./public-api.js";
import { RequestAdmission } from "./request-admission.js";
import { parseSSEFrames } from "./sse.js";
import { awaitResponse, decodedResponseStream } from "./streaming-response.js";

function validateContextAttestation(
  request: Omit<GenerateRequest, "stream">,
  diagnostics: ContextDiagnostics
): void {
  if (request.context_management !== undefined) {
    if (diagnostics.policy !== request.context_management.mode) {
      throw new Error("Generation server attested a different context policy");
    }
    if (request.context_management.checkpoint !== undefined && !diagnostics.checkpoint_applied) {
      throw new Error("Generation server did not attest the requested checkpoint");
    }
  }
  if (request.kv_cache !== undefined) {
    if (diagnostics.kv_cache_mode !== request.kv_cache.mode) {
      throw new Error("Generation server attested a different KV cache policy");
    }
    if (diagnostics.kv_cache_version !== (request.kv_cache.version ?? "v1")) {
      throw new Error("Generation server attested a different KV cache version");
    }
  }
}

const MAX_INFERENCE_JSON_RESPONSE_BYTES = 16 << 20;
const MAX_GENERATION_RESPONSE_BYTES = MAX_INFERENCE_JSON_RESPONSE_BYTES;
const MAX_INFERENCE_ERROR_BYTES = 1 << 20;
const DEFAULT_MAX_BINARY_RESPONSE_BYTES = 64 << 20;

export class InferenceAPIError extends Error {
  constructor(
    readonly status: number,
    readonly code: string | undefined,
    detail: string,
    readonly retryable: boolean | undefined,
    readonly inputIndex?: number,
    readonly stage?: string,
    readonly responseHeaders?: Record<string, string>,
    readonly budget?: string,
    readonly requiredBytes?: number,
    readonly limitBytes?: number
  ) {
    super(`inference request failed (${status}): ${detail}`);
    this.name = "InferenceAPIError";
  }
}

type CompatibleTransientCapacityError = Omit<TransientCapacityError, "reason"> & {
  reason: TransientCapacityError["reason"] | "request_queue";
};

/** Structured temporary-capacity failure with an actionable backoff delay. */
export class InferenceCapacityError extends InferenceAPIError {
  readonly code: string;
  readonly reason: CompatibleTransientCapacityError["reason"];
  readonly retryAfterMs: number;
  readonly retryable = true as const;

  constructor(details: CompatibleTransientCapacityError, responseHeaders?: Record<string, string>) {
    super(
      503,
      details.error,
      `${details.message} (${details.error})`,
      true,
      undefined,
      undefined,
      responseHeaders
    );
    this.name = "InferenceCapacityError";
    this.code = details.error;
    this.reason = details.reason;
    this.retryAfterMs = details.retry_after_ms;
  }
}

export function isTransientCapacityError(
  value: unknown
): value is CompatibleTransientCapacityError {
  if (typeof value !== "object" || value === null) return false;
  const candidate = value as Record<string, unknown>;
  return (
    typeof candidate.error === "string" &&
    typeof candidate.message === "string" &&
    (candidate.reason === "inference_capacity" ||
      candidate.reason === "inference_admission" ||
      candidate.reason === "request_queue") &&
    candidate.retryable === true &&
    typeof candidate.retry_after_ms === "number" &&
    Number.isFinite(candidate.retry_after_ms) &&
    candidate.retry_after_ms > 0
  );
}

/** A recognized transient transport failure, without request URLs or raw causes. */
export class InferenceTransportError extends Error {
  readonly retryable = true;
  constructor(readonly code: string) {
    super(`Inference transport failed (${code})`);
    this.name = "InferenceTransportError";
  }

  /** Recognize runtime connection errors without classifying arbitrary TypeErrors. */
  static from(error: unknown): InferenceTransportError | undefined {
    const seen = new Set<unknown>();
    let current: unknown = error;
    for (let depth = 0; depth < 16 && current instanceof Error && !seen.has(current); depth++) {
      if (current instanceof InferenceTransportError) return current;
      seen.add(current);
      const code = "code" in current ? current.code : undefined;
      if (typeof code === "string" && TRANSIENT_TRANSPORT_CODES.has(code)) {
        return new InferenceTransportError(code);
      }
      current = "cause" in current ? current.cause : undefined;
    }
    return undefined;
  }
}

const TRANSIENT_TRANSPORT_CODES = new Set([
  "ECONNRESET",
  "ECONNREFUSED",
  "ETIMEDOUT",
  "EAI_AGAIN",
  "ENETUNREACH",
  "EHOSTUNREACH",
  "EPIPE",
  "UND_ERR_SOCKET",
  "UND_ERR_CONNECT_TIMEOUT",
  "UND_ERR_HEADERS_TIMEOUT",
  "UND_ERR_BODY_TIMEOUT",
]);

async function fetchInference(
  input: RequestInfo | URL,
  init?: RequestInit,
  send: typeof fetch = globalThis.fetch
): Promise<Response> {
  const signal = init?.signal ?? (input instanceof Request ? input.signal : undefined);
  try {
    return await send(input, init);
  } catch (error) {
    signal?.throwIfAborted();
    throw InferenceTransportError.from(error) ?? error;
  }
}

export class InferenceClient {
  // The embedding and reranking operations also describe a negotiated binary
  // response; naming the media type keeps each `data` typed as its JSON body,
  // which is what the Accept header below asks for.
  private client: Client<paths, "application/json">;
  private baseUrl: string;
  private headers: Record<string, string>;
  private maxBinaryResponseBytes: number;
  private readonly admission: RequestAdmission;

  constructor(config: InferenceConfig) {
    this.admission = RequestAdmission.forClient(config.requestAdmission);
    this.baseUrl = normalizeBaseUrl(config.baseUrl);
    this.headers = {
      "Content-Type": "application/json",
      ...config.headers,
    };
    this.maxBinaryResponseBytes =
      config.maxBinaryResponseBytes ?? DEFAULT_MAX_BINARY_RESPONSE_BYTES;
    if (!Number.isSafeInteger(this.maxBinaryResponseBytes) || this.maxBinaryResponseBytes <= 0) {
      throw new Error("maxBinaryResponseBytes must be a positive safe integer");
    }

    this.client = this.admission.wrapClient(
      createClient<paths, "application/json">({
        baseUrl: this.baseUrl,
        headers: {
          ...this.headers,
          Accept: "application/json",
        },
        fetch: (request) =>
          fetchLimitedInferenceResponse(request, this.maxBinaryResponseBytes, (input, init) =>
            fetchInference(input, init, this.admission.fetch)
          ),
      }),
      (send) => (request) =>
        fetchLimitedInferenceResponse(request, this.maxBinaryResponseBytes, (input, init) =>
          fetchInference(input, init, send)
        )
    );
  }

  /** Each call owns its headers; protocol negotiation stays with the selected decoder. */
  private requestHeaders(overrides: RequestOptions["headers"], accept: string): Headers {
    const headers = new Headers(this.headers);
    for (const [name, value] of Object.entries(overrides ?? {})) {
      if (value !== undefined) headers.set(name, value);
    }
    headers.set("Accept", accept);
    return headers;
  }

  /** Close the admission owner. Explicitly shared owners close for every client. */
  close(): void {
    this.admission.close();
  }

  /** Generate one non-streaming chat completion. */
  async generate(
    request: Omit<GenerateRequest, "stream">,
    options?: RequestOptions
  ): Promise<GenerateResponse> {
    const response = await this.admission.prepare(
      options?.signal ?? undefined,
      (send) =>
        send(`${this.baseUrl}/ai/v1/generate`, {
          method: "POST",
          headers: this.requestHeaders(options?.headers, "application/json"),
          body: JSON.stringify({ ...request, stream: false }),
          signal: options?.signal,
        }),
      fetchInference
    );
    if (!response.ok) throw await inferenceAPIErrorResponse(response);
    const { text, truncated } = await readLimitedResponseText(
      response,
      MAX_GENERATION_RESPONSE_BYTES
    );
    if (truncated) {
      throw new Error(`Generation response exceeded ${MAX_GENERATION_RESPONSE_BYTES} bytes`);
    }
    let result: GenerateResponse;
    try {
      result = JSON.parse(text) as GenerateResponse;
    } catch (error) {
      const detail = error instanceof Error ? error.message : String(error);
      throw new Error(`Generation returned invalid JSON: ${detail}`);
    }
    if (
      (request.context_management !== undefined || request.kv_cache !== undefined) &&
      result.context === undefined
    ) {
      throw new Error("Generation server did not attest the requested context policy");
    }
    if (result.context !== undefined) validateContextAttestation(request, result.context);
    return result;
  }

  /** Inspect or prepare bounded chat context before generation. */
  async prepareChatContext(
    request: ContextPrepareRequest,
    options?: RequestOptions
  ): Promise<ContextPrepareResponse> {
    const response = await this.admission.prepare(
      options?.signal ?? undefined,
      (send) =>
        send(`${this.baseUrl}/ai/v1/generate/context/prepare`, {
          method: "POST",
          headers: this.requestHeaders(options?.headers, "application/json"),
          body: JSON.stringify(request),
          signal: options?.signal,
        }),
      fetchInference
    );
    if (!response.ok) throw await inferenceAPIErrorResponse(response);
    const { text, truncated } = await readLimitedResponseText(
      response,
      MAX_GENERATION_RESPONSE_BYTES
    );
    if (truncated) {
      throw new Error(
        `Context preparation response exceeded ${MAX_GENERATION_RESPONSE_BYTES} bytes`
      );
    }
    try {
      return JSON.parse(text) as ContextPrepareResponse;
    } catch (error) {
      const detail = error instanceof Error ? error.message : String(error);
      throw new Error(`Context preparation returned invalid JSON: ${detail}`);
    }
  }

  /** Open and validate SSE headers without waiting for the first event or token. */
  async openGenerateStream(
    request: Omit<GenerateRequest, "stream">,
    options?: RequestOptions
  ): Promise<ReadableStream<GenerateChunk>> {
    options?.signal?.throwIfAborted();
    const response = await awaitResponse(
      this.admission.prepare(
        options?.signal ?? undefined,
        (send) =>
          send(`${this.baseUrl}/ai/v1/generate`, {
            method: "POST",
            headers: this.requestHeaders(options?.headers, "text/event-stream"),
            body: JSON.stringify({ ...request, stream: true }),
            signal: options?.signal,
          }),
        fetchInference
      ),
      options?.signal
    );
    if (!response.ok) throw await inferenceAPIErrorResponse(response, options?.signal);

    const contentType = response.headers
      .get("content-type")
      ?.split(";", 1)[0]
      ?.trim()
      .toLowerCase();
    if (contentType !== "text/event-stream") {
      void response.body?.cancel().catch(() => {});
      throw new Error(
        `Generation stream returned content type ${JSON.stringify(response.headers.get("content-type") ?? "")}`
      );
    }
    if (!response.body) throw new Error("Generation stream returned an empty body");

    return decodedResponseStream(
      response.body,
      (bytes) => this.decodeGenerateStream(bytes, request),
      options?.signal
    );
  }

  /** Stream chat-completion chunks until the server sends the [DONE] sentinel. */
  async *generateStream(
    request: Omit<GenerateRequest, "stream">,
    options?: RequestOptions
  ): AsyncGenerator<GenerateChunk, void, void> {
    const stream = await this.openGenerateStream(request, options);
    const reader = stream.getReader();
    try {
      while (true) {
        const next = await reader.read();
        if (next.done) return;
        yield next.value;
      }
    } finally {
      await reader.cancel().catch(() => {});
      reader.releaseLock();
    }
  }

  private async *decodeGenerateStream(
    body: ReadableStream<Uint8Array>,
    request: Omit<GenerateRequest, "stream">
  ): AsyncGenerator<GenerateChunk, void, void> {
    const requiresContextAttestation =
      request.context_management !== undefined || request.kv_cache !== undefined;
    let sawContextAttestation = false;
    for await (const frame of parseSSEFrames(body)) {
      if (frame.event === "error") throw inferenceStreamError(frame.data);
      if (frame.data.trim() === "[DONE]") {
        if (requiresContextAttestation && !sawContextAttestation) {
          throw new Error("Generation server did not attest the requested context policy");
        }
        return;
      }
      try {
        const chunk = JSON.parse(frame.data) as GenerateChunk;
        if (chunk.context !== undefined) {
          validateContextAttestation(request, chunk.context);
          sawContextAttestation = true;
        } else if (
          requiresContextAttestation &&
          !sawContextAttestation &&
          chunk.choices.length > 0
        ) {
          throw new Error(
            "Generation server emitted content before attesting the requested context policy"
          );
        }
        yield chunk;
      } catch (error) {
        const detail = error instanceof Error ? error.message : String(error);
        throw new Error(`Generation stream returned invalid JSON: ${detail}`);
      }
    }
    throw new Error("Generation stream ended before [DONE]");
  }

  /**
   * Generate embeddings for text or multimodal content
   *
   * @param model - Name of the embedder model (e.g., "bge-small-en-v1.5")
   * @param input - Text string, array of strings, or array of content parts (for multimodal)
   * @param options - Optional parameters
   * @returns EmbedResponse with model name and embedding vectors
   *
   * @example Text embedding (single string)
   * ```typescript
   * const result = await client.embed("bge-small-en-v1.5", "hello world");
   * console.log(result.embeddings[0]); // [0.0123, -0.0456, ...]
   * ```
   *
   * @example Text embedding (multiple strings)
   * ```typescript
   * const result = await client.embed("bge-small-en-v1.5", ["hello", "world"]);
   * console.log(result.embeddings.length); // 2
   * ```
   *
   * @example Multimodal embedding (CLIP)
   * ```typescript
   * const result = await client.embed("clip-vit-base-patch32", [
   *   { type: "text", text: "a photo of a cat" },
   *   { type: "image_url", image_url: { url: "data:image/png;base64,..." } }
   * ]);
   * ```
   */
  async embed(model: string, input: EmbedInput, options?: EmbedOptions): Promise<EmbedResponse> {
    const { data, error, response } = await this.client.POST("/ai/v1/embed", {
      body: {
        model,
        input,
        truncate: options?.truncate,
        task_type: options?.task_type,
        dimensions: options?.dimensions,
        instruction: options?.instruction,
        error_policy: options?.error_policy,
      },
      parseAs: "json",
      signal: options?.signal,
      headers: this.requestHeaders(options?.headers, "application/json"),
    });
    if (!response.ok) throw inferenceAPIError(response.status, error, retryHeaders(response));
    if (!data) throw new Error("Embed failed: unexpected empty response");
    // The current API contract returns the OpenAI-compatible JSON shape.
    return data as EmbedResponse;
  }

  /**
   * Generate dense embeddings as a plain array of vectors.
   *
   * The request asks for the packed numeric frame, which keeps every float out
   * of JSON text, and reads the JSON body when the server answers with that
   * instead -- an older server, or a model whose vectors are sparse.
   * Per-input failures throw; use embed() to inspect indexed results and errors.
   *
   * @param model - Name of the embedder model (e.g., "bge-small-en-v1.5")
   * @param input - Text string, array of strings, or array of content parts (for multimodal)
   * @param options - Optional parameters
   * @returns 2D array of embedding vectors
   *
   * @example
   * ```typescript
   * const embeddings = await client.embedDense("bge-small-en-v1.5", ["hello", "world"]);
   * console.log(embeddings[0]); // [0.0123, -0.0456, ...]
   * ```
   */
  async embedDense(model: string, input: EmbedInput, options?: EmbedOptions): Promise<number[][]> {
    const response = await this.admission.prepare(
      options?.signal ?? undefined,
      (send) =>
        send(`${this.baseUrl}/ai/v1/embed`, {
          method: "POST",
          signal: options?.signal,
          headers: this.requestHeaders(options?.headers, NUMERIC_RESPONSE_ACCEPT),
          body: JSON.stringify({
            model,
            input,
            truncate: options?.truncate,
            task_type: options?.task_type,
            dimensions: options?.dimensions,
            instruction: options?.instruction,
            error_policy: options?.error_policy,
          }),
        }),
      fetchInference
    );

    if (!response.ok) throw await inferenceAPIErrorResponse(response);

    const contentType = responseMediaType(response);
    if (contentType !== "application/json" && contentType !== NUMERIC_RESPONSE_MEDIA_TYPE) {
      await response.body?.cancel();
      throw new Error(`Unexpected embedding response content type ${JSON.stringify(contentType)}`);
    }
    const maxResponseBytes =
      contentType === "application/json"
        ? Math.min(this.maxBinaryResponseBytes, MAX_INFERENCE_JSON_RESPONSE_BYTES)
        : this.maxBinaryResponseBytes;
    const { bytes, truncated } = await readLimitedResponseBytes(response, maxResponseBytes);
    if (truncated) {
      throw new Error(`Embedding response exceeded ${maxResponseBytes} bytes`);
    }

    switch (contentType) {
      case "application/json":
        return denseEmbeddingsFromJSON(bytes);
      case NUMERIC_RESPONSE_MEDIA_TYPE:
        return decodeNumericDenseFrame(bytes);
    }
  }

  /**
   * Chunk text into smaller segments
   *
   * @param text - Text to chunk
   * @param config - Optional chunking configuration
   * @param options - Optional request options (e.g., abort signal)
   * @returns ChunkResponse with array of chunks and metadata
   *
   * @example Fixed chunking
   * ```typescript
   * const result = await client.chunk("This is a long document...", {
   *   model: "fixed",
   *   text: { target_tokens: 500, overlap_tokens: 50 }
   * });
   * for (const chunk of result.chunks) {
   *   console.log(chunk.text, chunk.start_char, chunk.end_char);
   * }
   * ```
   *
   * @example Semantic chunking
   * ```typescript
   * const result = await client.chunk("This is a long document...", {
   *   model: "chonky-mmbert-small-multilingual-1",
   *   threshold: 0.5
   * });
   * ```
   *
   * @example With abort signal
   * ```typescript
   * const controller = new AbortController();
   * const result = await client.chunk("Long text...", { model: "fixed" }, {
   *   signal: controller.signal
   * });
   * // Call controller.abort() to cancel the request
   * ```
   */
  async chunk(
    text: string,
    config?: ChunkConfig,
    options?: RequestOptions
  ): Promise<ChunkResponse> {
    const { data, error, response } = await this.client.POST("/ai/v1/chunk", {
      body: {
        input: text,
        config,
      },
      signal: options?.signal,
      headers: this.requestHeaders(options?.headers, "application/json"),
    });
    if (!response.ok) throw inferenceAPIError(response.status, error, retryHeaders(response));
    if (!data) throw new Error("Chunk failed: unexpected empty response");
    if (data.object !== "list") throw new Error("Unexpected chunk response type");
    return data;
  }

  /** Plan and optionally embed text, PDF, image, GIF, audio or video chunks. */
  async chunkAndEmbed(
    request: ChunkEmbeddingRequest,
    options?: RequestOptions
  ): Promise<ChunkEmbeddingResponse> {
    const { data, error, response } = await this.client.POST("/ai/v1/chunk", {
      body: { ...request, stream: false },
      signal: options?.signal,
      headers: this.requestHeaders(options?.headers, "application/json"),
    });
    if (!response.ok) throw inferenceAPIError(response.status, error, retryHeaders(response));
    if (data?.object !== "chunk.embedding.list")
      throw new Error("Unexpected chunk embedding response");
    return data;
  }

  /** A stream is confirmed only after its terminal coverage record is yielded. */
  async *chunkAndEmbedStream(
    request: ChunkEmbeddingRequest,
    options?: RequestOptions
  ): AsyncGenerator<ChunkEmbeddingStreamEvent> {
    const response = await this.admission.prepare(
      options?.signal ?? undefined,
      (send) =>
        send(`${this.baseUrl}/ai/v1/chunk`, {
          method: "POST",
          headers: this.requestHeaders(options?.headers, "application/x-ndjson"),
          body: JSON.stringify({ ...request, stream: true }),
          signal: options?.signal,
        }),
      fetchInference
    );
    if (!response.ok)
      throw inferenceAPIError(
        response.status,
        await readLimitedResponseText(response, MAX_INFERENCE_ERROR_BYTES)
      );
    if (
      response.headers.get("content-type")?.split(";", 1)[0]?.trim() !== "application/x-ndjson" ||
      !response.body
    ) {
      await response.body?.cancel().catch(() => {});
      throw new Error("Expected chunk embedding NDJSON stream");
    }
    let plan: string | undefined = request.continuation?.slice(0, 64);
    let next: number | undefined = request.continuation
      ? Number(request.continuation.slice(65))
      : 0;
    let context: ChunkEmbeddingContext | undefined;
    for await (const value of parseChunkEmbeddingLines(response.body)) {
      if (value.object === "chunk.embedding.start") {
        const header = value.context;
        if (
          context ||
          !header ||
          !/^[0-9a-f]{64}$/.test(header.plan_id) ||
          !/^[0-9a-f]{64}$/.test(header.model_identity) ||
          !/^[0-9a-f]{64}$/.test(header.model_revision) ||
          !/^[0-9a-f]{64}$/.test(header.source_fingerprint) ||
          header.model !== request.embedding.model ||
          header.start_ordinal !== next ||
          (plan !== undefined && plan !== header.plan_id) ||
          (request.embedding.model_identity !== undefined &&
            request.embedding.model_identity !== header.model_identity)
        )
          throw new Error("Invalid chunk stream context");
        context = header;
        plan = header.plan_id;
        yield value;
      } else if (value.object === "chunk.embedding") {
        if (!context) throw new Error("Missing chunk stream context");
        const descriptor = value.data.descriptor;
        const prefix = descriptor.id.slice(0, 64);
        if (
          !/^[0-9a-f]{64}$/.test(prefix) ||
          descriptor.id !== `${prefix}:${descriptor.ordinal}` ||
          !Number.isSafeInteger(descriptor.ordinal) ||
          descriptor.ordinal < 0 ||
          (plan !== undefined && plan !== prefix) ||
          (next !== undefined && next !== descriptor.ordinal)
        )
          throw new Error("Invalid chunk stream identity or order");
        plan = prefix;
        next = descriptor.ordinal + 1;
        yield value;
      } else if (value.object === "chunk.embedding.complete") {
        if (
          !context ||
          value.response.model_identity !== context.model_identity ||
          value.response.model_revision !== context.model_revision ||
          value.response.source_fingerprint !== context.source_fingerprint ||
          value.response.source_version !== context.source_version ||
          value.response.model !== context.model ||
          value.response.task_type !== context.task_type ||
          value.response.start_ordinal !== context.start_ordinal ||
          (context.dimensions != null && value.response.dimensions !== context.dimensions) ||
          (plan !== undefined && value.response.plan_id !== plan) ||
          (next !== undefined && value.response.covered_through_ordinal !== next)
        )
          throw new Error("Chunk terminal coverage does not match delivered results");
        yield value;
        return;
      } else throw new Error("Unknown chunk stream event");
    }
    throw new Error("Chunk stream ended before terminal coverage");
  }

  /**
   * Rerank documents by relevance to a query
   *
   * Each document is a string or an array of text and image content parts.
   * Documents with images need a multimodal reranker (ColQwen or Qwen3-VL);
   * other models reject them.
   *
   * @param model - Name of the reranker model (e.g., "bge-reranker-v2-m3")
   * @param query - Search query for relevance scoring
   * @param documents - Documents to rerank, rendered to text or content parts
   * @returns RerankResponse with one relevance score per document
   *
   * @example
   * ```typescript
   * const result = await client.rerank(
   *   "bge-reranker-v2-m3",
   *   "machine learning applications",
   *   [
   *     "Introduction to Machine Learning: This guide covers...",
   *     "Deep Learning Fundamentals: Neural networks are...",
   *     "Cooking recipes for beginners"
   *   ]
   * );
   * // result.data[i].score is the relevance of documents[result.data[i].index]
   * ```
   */
  async rerank(
    model: string,
    query: string,
    documents: RerankDocument[],
    options?: RequestOptions
  ): Promise<RerankResponse> {
    const { data, error, response } = await this.client.POST("/ai/v1/rerank", {
      signal: options?.signal,
      headers: this.requestHeaders(options?.headers, "application/json"),
      body: {
        model,
        query,
        documents,
      },
    });
    if (!response.ok) throw inferenceAPIError(response.status, error, retryHeaders(response));
    if (!data) throw new Error("Rerank failed: unexpected empty response");
    return data;
  }

  /**
   * Extract structured data from text using GLiNER2 models
   *
   * @param model - Name of the extractor model (e.g., "antflydb/gliner2-base-v1")
   * @param texts - Array of texts to extract from
   * @param schema - Extraction schema mapping structure names to field definitions
   * @param options - Optional parameters
   * @returns ExtractResponse with structured results per input text
   *
   * @example
   * ```typescript
   * const result = await client.extract(
   *   "antflydb/gliner2-base-v1",
   *   ["John Smith is 30 years old and works at Google."],
   *   { person: ["name::str", "age::str", "company::str"] }
   * );
   * ```
   */
  async extract(
    model: string,
    texts: string[],
    schema: Record<string, string[]>,
    options?: {
      threshold?: number;
      flatNer?: boolean;
      includeConfidence?: boolean;
      includeSpans?: boolean;
    }
  ): Promise<ExtractResponse> {
    return this.extractRaw({
      model,
      inputs: texts.map((content, index) => ({ id: String(index), content })),
      schema: { structures: structureSchema(schema) },
      options: {
        threshold: options?.threshold,
        flat_ner: options?.flatNer,
        include_confidence: options?.includeConfidence,
        include_spans: options?.includeSpans,
      },
    });
  }

  /** Read images, complete PDF/PPTX documents, or audio with a capable model. */
  async read(
    request: components["schemas"]["InferenceReadRequest"]
  ): Promise<components["schemas"]["InferenceReadResponse"]> {
    const { data, error, response } = await this.client.POST("/ai/v1/read", { body: request });
    if (!response.ok) throw inferenceAPIError(response.status, error, retryHeaders(response));
    if (!data) throw new Error("Read failed: unexpected empty response");
    return data;
  }

  /**
   * Run the canonical schema-driven extraction API.
   */
  async extractRaw(request: ExtractRequest): Promise<ExtractResponse> {
    const expectedModel = request.model;
    const expectedIds =
      request.schema_version === 2
        ? (request.inputs ?? request.documents)?.map((input) => input.id)
        : undefined;
    const { data, error, response } = await this.client.POST("/ai/v1/extract", {
      body: request,
    });
    if (!response.ok) throw inferenceAPIError(response.status, error, retryHeaders(response));
    if (!data) throw new Error("Extract failed: unexpected empty response");
    if (request.schema_version === 2) {
      validateExtractionV2Response(data, expectedModel, expectedIds);
    }
    return data;
  }

  /** Extract source-grounded mentions with a registered generator. */
  async extractGenerated(request: GeneratedExtractRequest): Promise<ExtractResponse> {
    const { data, error, response } = await this.client.POST("/ai/v1/extract", {
      body: request,
    });
    if (!response.ok) throw inferenceAPIError(response.status, error, retryHeaders(response));
    if (!data) throw new Error("Extract failed: unexpected empty response");
    return data;
  }

  /** Strict mixed-task extraction with complete per-input schema/options replacements. */
  async extractV2(request: ExtractV2Request): Promise<ExtractResponse> {
    return this.extractRaw({ ...request, schema_version: 2 });
  }

  /** Answer named typed questions about one state. */
  async decide(request: DecideRequest): Promise<DecideResponse> {
    const { data, error, response } = await this.client.POST("/ai/v1/decisions", {
      body: request,
    });
    if (!response.ok) throw inferenceAPIError(response.status, error, retryHeaders(response));
    if (!data) throw new Error("Decide failed: unexpected empty response");
    return data;
  }

  /**
   * Classify text through the canonical /ai/v1/extract endpoint.
   */
  async classify(
    model: string,
    texts: string[],
    labels: string[],
    options?: {
      multiLabel?: boolean;
      threshold?: number;
      includeConfidence?: boolean;
      hypothesisTemplate?: string;
      topK?: number;
    }
  ): Promise<ClassificationResult[]> {
    const response = await this.extractRaw({
      model,
      inputs: texts.map((content, index) => ({ id: String(index), content })),
      schema: {
        classifications: [
          {
            name: "classification",
            labels,
            multi_label: options?.multiLabel,
            hypothesis_template: options?.hypothesisTemplate,
            top_k: options?.topK,
          },
        ],
      },
      options: {
        threshold: options?.threshold,
        include_confidence: options?.includeConfidence ?? true,
      },
    });

    return response.data.map((item, index) => ({
      index,
      classifications: (item.classifications ?? []).map((classification) => ({
        label: classification.label,
        score: classification.score,
      })),
    }));
  }

  /**
   * Extract named entities through the canonical /ai/v1/extract endpoint.
   */
  async extractEntities(
    model: string,
    texts: string[],
    labels: string[],
    options?: {
      threshold?: number;
      includeConfidence?: boolean;
      includeSpans?: boolean;
    }
  ): Promise<EntityExtractionResult[]> {
    const response = await this.extractRaw({
      model,
      inputs: texts.map((content, index) => ({ id: String(index), content })),
      schema: {
        entities: labels,
      },
      options: {
        threshold: options?.threshold,
        flat_ner: true,
        include_confidence: options?.includeConfidence ?? true,
        include_spans: options?.includeSpans ?? true,
      },
    });

    return response.data.map((item, index) => ({
      index,
      entities: (item.entities ?? []).map((entity) => ({
        text: entity.text,
        label: entity.label,
        score: entity.score,
        start: entity.start,
        end: entity.end,
      })),
    }));
  }

  /**
   * Rewrite/transform text using Seq2Seq models
   *
   * @param model - Name of the rewriter model (e.g., "lmqg/flan-t5-small-squad-qg")
   * @param inputs - Array of input texts to rewrite
   * @returns RewriteResponse with transformed texts
   *
   * @example
   * ```typescript
   * const result = await client.rewrite(
   *   "lmqg/flan-t5-small-squad-qg",
   *   ["generate question: The Eiffel Tower is in <hl> Paris <hl>."]
   * );
   * ```
   */
  async rewrite(model: string, inputs: string[]): Promise<RewriteResponse> {
    const { data, error, response } = await this.client.POST("/ai/v1/rewrite", {
      body: {
        model,
        inputs,
      },
    });
    if (!response.ok) throw inferenceAPIError(response.status, error, retryHeaders(response));
    if (!data) throw new Error("Rewrite failed: unexpected empty response");
    return data;
  }

  /** Dictate a recorded clip using a runtime model or named transcriber. */
  async dictate(
    request: Omit<components["schemas"]["InferenceDictateRequest"], "stream">,
    options?: RequestOptions
  ): Promise<components["schemas"]["InferenceDictateResponse"]> {
    const { data, error, response } = await this.client.POST("/ai/v1/dictate", {
      body: { ...request, stream: false },
      headers: this.requestHeaders(options?.headers, "application/json"),
      signal: options?.signal,
    });
    if (!response.ok) throw inferenceAPIError(response.status, error, retryHeaders(response));
    if (!data) throw new Error("Dictation returned an empty response");
    return data;
  }

  /** Stream raw transcription followed by cleanup; rejects incomplete streams. */
  async *dictateStream(
    request: Omit<components["schemas"]["InferenceDictateRequest"], "stream">,
    options?: RequestOptions
  ): AsyncGenerator<components["schemas"]["InferenceDictationEvent"], void, void> {
    const response = await this.admission.prepare(
      options?.signal ?? undefined,
      (send) =>
        send(`${this.baseUrl}/ai/v1/dictate`, {
          method: "POST",
          headers: this.requestHeaders(options?.headers, "text/event-stream"),
          body: JSON.stringify({ ...request, stream: true }),
          signal: options?.signal,
        }),
      fetchInference
    );
    if (!response.ok) throw await inferenceAPIErrorResponse(response);
    if (!response.headers.get("content-type")?.toLowerCase().startsWith("text/event-stream")) {
      await response.body?.cancel();
      throw new Error("Dictation did not return an event stream");
    }
    if (!response.body) throw new Error("Dictation returned an empty stream");
    let recognized = false;
    let completed = false;
    for await (const frame of parseSSEFrames(response.body)) {
      if (frame.data.trim() === "[DONE]") {
        if (!completed) throw new Error("Dictation stream ended before completion");
        return;
      }
      if (frame.event === "error") throw inferenceStreamError(frame.data);
      const event = JSON.parse(frame.data) as components["schemas"]["InferenceDictationEvent"];
      if (event.type === "error") {
        throw new Error(event.message ?? event.error ?? "Dictation failed");
      }
      if (event.type === "dictation.transcript") {
        if (recognized || completed || typeof event.transcript?.text !== "string") {
          throw new Error("Invalid dictation transcript lifecycle");
        }
        recognized = true;
      } else if (event.type === "dictation.delta") {
        if (!recognized || completed || typeof event.delta !== "string") {
          throw new Error("Invalid dictation delta lifecycle");
        }
      } else if (event.type === "dictation.completed") {
        if (!recognized || completed || typeof event.text !== "string") {
          throw new Error("Invalid dictation completion lifecycle");
        }
        completed = true;
      }
      yield event;
    }
    throw new Error("Dictation stream closed without [DONE]");
  }

  /** Read source audio with backend-specific recognition options. */
  async readAudio(
    audio: string,
    options: Omit<components["schemas"]["InferenceReadRequest"], "audio">
  ): Promise<components["schemas"]["InferenceReadResponse"]> {
    return this.read({ ...options, audio });
  }

  /**
   * List available models
   *
   * @returns ModelsResponse with lists of available embedders, chunkers, and rerankers
   *
   * @example
   * ```typescript
   * const models = await client.listModels();
   * console.log("Embedders:", models.embedders);
   * console.log("Chunkers:", models.chunkers);
   * console.log("Rerankers:", models.rerankers);
   * ```
   */
  async listModels(): Promise<ModelsResponse> {
    const { data, error, response } = await this.client.GET("/ai/v1/models");
    if (!response.ok) throw inferenceAPIError(response.status, error, retryHeaders(response));
    if (!data) throw new Error("List models failed: unexpected empty response");
    return data;
  }

  /** Inspect the shared model cache without extending idle deadlines. */
  async listModelInstances(
    options?: RequestOptions
  ): Promise<components["schemas"]["InferenceModelInstanceList"]> {
    const { data, error, response } = await this.client.GET("/ai/v1/models/instances", {
      signal: options?.signal,
      headers: this.requestHeaders(options?.headers, "application/json"),
    });
    if (!response.ok) throw inferenceAPIError(response.status, error, retryHeaders(response));
    if (!data) throw new Error("List model instances failed: unexpected empty response");
    return data;
  }

  /** Prepare an instance for a task. Normal eviction remains enabled. */
  async loadModelInstance(
    request: components["schemas"]["InferenceModelInstanceLoadRequest"],
    options?: RequestOptions
  ): Promise<components["schemas"]["InferenceModelInstance"]> {
    const { data, error, response } = await this.client.POST("/ai/v1/models/instances", {
      body: request,
      signal: options?.signal,
      headers: this.requestHeaders(options?.headers, "application/json"),
    });
    if (!response.ok) throw inferenceAPIError(response.status, error, retryHeaders(response));
    if (!data) throw new Error("Load model instance failed: unexpected empty response");
    return data;
  }

  /** Evict an exact incarnation; stale IDs never select a replacement. */
  async unloadModelInstance(
    instanceId: string,
    options?: RequestOptions
  ): Promise<components["schemas"]["InferenceModelInstanceUnloadResponse"]> {
    const { data, error, response } = await this.client.DELETE(
      "/ai/v1/models/instances/{instance_id}",
      {
        params: { path: { instance_id: instanceId } },
        signal: options?.signal,
        headers: this.requestHeaders(options?.headers, "application/json"),
      }
    );
    if (!response.ok) throw inferenceAPIError(response.status, error, retryHeaders(response));
    if (!data) throw new Error("Unload model instance failed: unexpected empty response");
    return data;
  }

  /**
   * Get the underlying OpenAPI client for advanced use cases
   */
  getRawClient() {
    return this.client;
  }
}

function validateExtractionV2Response(
  response: unknown,
  expectedModel: string,
  expectedIds?: readonly (string | undefined)[]
): void {
  if (typeof response !== "object" || response === null || Array.isArray(response)) {
    throw new Error("Invalid extraction v2 response: expected an extraction object");
  }
  const envelope = response as Record<string, unknown>;
  if (envelope.object !== "extraction" || envelope.schema_version !== 2) {
    throw new Error("Invalid extraction v2 response: object or schema version");
  }
  if (envelope.model !== expectedModel) {
    throw new Error("Invalid extraction v2 response: model mismatch");
  }
  if (
    !Array.isArray(envelope.data) ||
    (expectedIds !== undefined && envelope.data.length !== expectedIds.length)
  ) {
    throw new Error("Invalid extraction v2 response: item cardinality");
  }
  for (let index = 0; index < envelope.data.length; index++) {
    const row: unknown = envelope.data[index];
    if (typeof row !== "object" || row === null || Array.isArray(row)) {
      throw new Error(`Invalid extraction v2 response: item ${index} must be an object`);
    }
    const item = row as Record<string, unknown>;
    const hasId = Object.getOwnPropertyDescriptor(item, "id") !== undefined;
    if (
      (hasId && typeof item.id !== "string") ||
      (expectedIds !== undefined && item.id !== expectedIds[index])
    ) {
      throw new Error(`Invalid extraction v2 response: item ${index} id mismatch`);
    }
  }
}

function inferenceStreamError(data: string): Error {
  let payload: unknown;
  try {
    payload = JSON.parse(data);
  } catch {
    // Older servers and unclassified errors retain plain-text SSE frames.
  }
  if (typeof payload === "object" && payload !== null) {
    const error = payload as Partial<InferenceError>;
    if (typeof error.error === "string" || typeof error.message === "string") {
      // The transport has already returned 200; classification is in the body.
      return inferenceAPIError(200, error);
    }
  }
  return new Error(`Generation stream failed: ${data}`);
}

function inferenceAPIError(
  status: number,
  error: InferenceError | unknown,
  responseHeaders?: Record<string, string>
): InferenceAPIError {
  if (status === 503 && isTransientCapacityError(error)) {
    return new InferenceCapacityError(error, responseHeaders);
  }
  const payload =
    typeof error === "object" && error !== null ? (error as Partial<InferenceError>) : {};
  // The gateway's generic failure path (httpx_handler.zig's gatewayFailure --
  // used for source-reference resolution failures such as a stale version,
  // a disallowed host, or exhausted fetch capacity) nests {message, type,
  // code} under `error` instead of a flat string; unwrap it so `.code` still
  // carries the real Zig error name (e.g. "InferenceSourceMismatch").
  const nested =
    typeof payload.error === "object" && payload.error !== null
      ? (payload.error as { code?: unknown; message?: unknown })
      : undefined;
  const code =
    typeof payload.error === "string"
      ? payload.error
      : typeof nested?.code === "string"
        ? nested.code
        : undefined;
  const message =
    typeof payload.message === "string"
      ? payload.message
      : typeof nested?.message === "string"
        ? nested.message
        : undefined;
  const retryable = typeof payload.retryable === "boolean" ? payload.retryable : undefined;
  const detail =
    message && message !== code
      ? `${message}${code ? ` (${code})` : ""}`
      : message || code || "Unknown inference error";
  const inputIndex =
    typeof payload.input_index === "number" &&
    Number.isSafeInteger(payload.input_index) &&
    payload.input_index >= 0
      ? payload.input_index
      : undefined;
  const stage = typeof payload.stage === "string" ? payload.stage : undefined;
  const budget = typeof payload.budget === "string" ? payload.budget : undefined;
  const validBytes = (value: unknown): number | undefined =>
    typeof value === "number" && Number.isSafeInteger(value) && value >= 0 ? value : undefined;
  return new InferenceAPIError(
    status,
    code,
    detail,
    retryable,
    inputIndex,
    stage,
    responseHeaders,
    budget,
    validBytes(payload.required_bytes),
    validBytes(payload.limit_bytes)
  );
}

// Retain only valid retry metadata, never arbitrary response headers or bodies.
function retryHeaders(response: Response): Record<string, string> {
  const headers: Record<string, string> = {};
  for (const name of ["retry-after-ms", "retry-after"]) {
    const value = response.headers.get(name);
    if (value === null) continue;
    if (/^\d+(?:\.\d+)?$/.test(value) && Number.isFinite(Number(value))) headers[name] = value;
    else if (
      name === "retry-after" &&
      /^(Mon|Tue|Wed|Thu|Fri|Sat|Sun),/.test(value) &&
      Number.isFinite(Date.parse(value))
    )
      headers[name] = new Date(value).toUTCString();
  }
  return headers;
}

async function inferenceAPIErrorResponse(
  response: Response,
  signal?: AbortSignal
): Promise<InferenceAPIError> {
  const { text, truncated } = await readLimitedResponseText(
    response,
    MAX_INFERENCE_ERROR_BYTES,
    signal
  );
  let error: unknown = {
    error: text.trim() || response.statusText || `HTTP ${response.status}`,
  };
  try {
    error = JSON.parse(text) as unknown;
  } catch {
    // Report the bounded text body when the peer did not return the documented JSON shape.
  }
  if (truncated) {
    error = {
      error: `${response.statusText || `HTTP ${response.status}`} (response body exceeded ${MAX_INFERENCE_ERROR_BYTES} bytes)`,
    };
  }
  return inferenceAPIError(response.status, error, retryHeaders(response));
}

function responseMediaType(response: Response): string {
  const [mediaType = ""] = (response.headers.get("content-type") ?? "").split(";", 1);
  return mediaType.trim().toLowerCase();
}

function requestAcceptsEventStream(request: Request): boolean {
  return (request.headers.get("accept") ?? "")
    .split(",")
    .some((value) => value.split(";", 1)[0]?.trim().toLowerCase() === "text/event-stream");
}

async function fetchLimitedInferenceResponse(
  request: Request,
  maxBinaryResponseBytes: number,
  fetchRequest: typeof globalThis.fetch
): Promise<Response> {
  const response = await fetchRequest(request);
  if (!response.body) return response;

  const mediaType = responseMediaType(response);
  if (response.ok && mediaType === "text/event-stream" && requestAcceptsEventStream(request)) {
    return response;
  }

  const limit = !response.ok
    ? MAX_INFERENCE_ERROR_BYTES
    : mediaType === NUMERIC_RESPONSE_MEDIA_TYPE || mediaType === "application/octet-stream"
      ? maxBinaryResponseBytes
      : MAX_INFERENCE_JSON_RESPONSE_BYTES;
  const tooLarge = new Error(`Inference response exceeded ${limit} bytes`);
  const contentLength = response.headers.get("content-length");
  if (contentLength !== null && /^\d+$/.test(contentLength) && Number(contentLength) > limit) {
    try {
      await response.body.cancel(tooLarge);
    } catch {
      // Preserve the response-size error when cancellation itself fails.
    }
    throw tooLarge;
  }

  let total = 0;
  const body = response.body.pipeThrough(
    new TransformStream<Uint8Array, Uint8Array>({
      transform(chunk, controller) {
        if (chunk.byteLength > limit - total) throw tooLarge;
        total += chunk.byteLength;
        controller.enqueue(chunk);
      },
    })
  );
  const limited = new Response(body, {
    status: response.status,
    statusText: response.statusText,
    headers: response.headers,
  });
  Object.defineProperties(limited, {
    url: { value: response.url },
    redirected: { value: response.redirected },
    type: { value: response.type },
  });
  return limited;
}

function denseEmbeddingsFromJSON(bytes: Uint8Array): number[][] {
  let value: unknown;
  try {
    value = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes)) as unknown;
  } catch (error) {
    const detail = error instanceof Error ? error.message : String(error);
    throw new Error(`Embedding response returned invalid JSON: ${detail}`);
  }

  if (typeof value !== "object" || value === null) {
    throw new Error("Embedding JSON response must be an object");
  }
  const envelope = value as { data?: unknown; errors?: unknown };
  if (Array.isArray(envelope.errors) && envelope.errors.length > 0) {
    throw new Error(
      "Embedding response contains per-input failures; use embed() to inspect indexed results and errors"
    );
  }
  const data = envelope.data;
  if (!Array.isArray(data)) {
    throw new Error("Embedding JSON response is missing the data array");
  }

  const embeddings: number[][] = [];
  let dimension: number | undefined;
  for (const [index, item] of data.entries()) {
    if (typeof item !== "object" || item === null) {
      throw new Error(`Embedding JSON response item ${index} must be an object`);
    }
    const embedding = (item as { embedding?: unknown }).embedding;
    if (!Array.isArray(embedding)) {
      throw new Error(`Embedding JSON response item ${index} is not a dense vector`);
    }
    if (
      embedding.some((component) => typeof component !== "number" || !Number.isFinite(component))
    ) {
      throw new Error(`Embedding JSON response item ${index} contains a non-finite number`);
    }
    if (embedding.length === 0) {
      throw new Error(`Embedding JSON response item ${index} has zero dimension`);
    }
    if (dimension === undefined) {
      dimension = embedding.length;
    } else if (embedding.length !== dimension) {
      throw new Error(
        `Embedding JSON response item ${index} has dimension ${embedding.length}, expected ${dimension}`
      );
    }
    embeddings.push(embedding as number[]);
  }
  return embeddings;
}

function structureSchema(schema: Record<string, string[]>) {
  return Object.fromEntries(
    Object.entries(schema).map(([name, fields]) => [
      name,
      {
        fields: Object.fromEntries(fields.map((field) => parseStructureField(field))),
      },
    ])
  );
}

function parseStructureField(field: string): [string, string] {
  const parts = field.split("::");
  const name = parts[0]?.trim();
  if (!name) throw new Error(`Invalid extraction field: ${field}`);
  const kind = parts[1]?.trim();
  return [name, kind === "list" ? "list" : "str"];
}

function normalizeBaseUrl(baseUrl: string): string {
  const trimmed = trimTrailingSlashes(baseUrl.trim());

  if (trimmed === "" || trimmed === "/") {
    return "";
  }

  if (trimmed.endsWith("/ai/v1")) {
    return trimmed.slice(0, -"/ai/v1".length);
  }

  if (trimmed.endsWith("/api")) {
    return trimmed.slice(0, -4);
  }

  return trimmed;
}

async function* parseChunkEmbeddingLines(
  body: ReadableStream<Uint8Array>
): AsyncGenerator<ChunkEmbeddingStreamEvent> {
  const reader = body.getReader();
  const decoder = new TextDecoder("utf-8", { fatal: true });
  let pending = "";
  let bytes = 0;
  try {
    while (true) {
      const { value, done } = await reader.read();
      if (done) {
        if (pending.trim()) throw new Error("Truncated chunk stream record");
        return;
      }
      let start = 0;
      for (let offset = 0; offset < value.length; offset++) {
        if (value[offset] !== 10) continue;
        const part = value.subarray(start, offset);
        bytes += part.length;
        if (bytes > MAX_INFERENCE_JSON_RESPONSE_BYTES)
          throw new Error("Chunk stream record exceeds response limit");
        const line = pending + decoder.decode(part, { stream: false });
        pending = "";
        bytes = 0;
        start = offset + 1;
        if (!line.trim()) continue;
        const event = JSON.parse(line);
        if (event.object === "chunk.embedding.error")
          throw new Error(`Chunk stream initialization failed: ${event.code}`);
        yield event as ChunkEmbeddingStreamEvent;
      }
      const tail = value.subarray(start);
      bytes += tail.length;
      if (bytes > MAX_INFERENCE_JSON_RESPONSE_BYTES)
        throw new Error("Chunk stream record exceeds response limit");
      pending += decoder.decode(tail, { stream: true });
    }
  } finally {
    await reader.cancel();
    reader.releaseLock();
  }
}

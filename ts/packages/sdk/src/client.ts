import { answerRetrieval } from "./answer-retrieval.js";
import { AntflyHTTPError, AntflyResponseError } from "./errors.js";
import { encodeGraphParameter } from "./graph-wire.js";
import {
  SeriesImportError,
  type SeriesQueryOptions,
  type SeriesRange,
  seriesBatch,
  seriesQuery,
  seriesRead,
  seriesResults,
  seriesTimestampNanoseconds,
} from "./time-series.js";
/**
 * Antfly SDK Client
 * Provides a high-level interface for interacting with the Antfly API
 */

import createClient, { type Client, type Middleware } from "openapi-fetch";
import { validateGraphQueryIdentifiers } from "./graph-identifiers.js";
import { validateGraphQueryResponses } from "./graph-results.js";
import { validateCreateIndexRequestRelationships } from "./index-config.js";
import {
  validateIndexMaintenanceRequest,
  validateIndexMaintenanceResponse,
} from "./index-maintenance.js";
import { InferenceCapacityError, isTransientCapacityError } from "./inference-client.js";
import {
  createMemoryClient,
  type MemoryCallOptions,
  type MemoryEpisodeQuery,
  type MemoryHistoryQuery,
  type MemoryListQuery,
  type MemoryPageQuery,
  type MemoryPaths,
  type MemoryRememberInput,
  type MemorySchemas,
  type MemoryScopeOptions,
  memoryMutationHeaders,
  memoryScopeHeaders,
  type OrdinaryPaths,
} from "./memory.js";
import type { components, paths } from "./public-api.js";
import { RequestAdmission } from "./request-admission.js";
import {
  sqlCatalogObjectKinds,
  sqlCatalogOperationKinds,
  sqlCatalogOperationStates,
} from "./sql-catalog-contract.generated.js";
import { parseSSEFrames } from "./sse.js";
import type {
  AntflyAuth,
  AntflyConfig,
  ArtifactModelReplacement,
  BackupRequest,
  BatchRequest,
  BatchResult,
  ChatAgentConfig,
  ChatAgentTurnResult,
  ChatGPTAccount,
  ChatGPTBegin,
  ChatGPTOutcome,
  ChatMessage,
  ChatStreamCallbacks,
  ClusterBackupRequest,
  ClusterBackupResponse,
  ClusterRestoreRequest,
  ClusterStatus,
  CommittedMutationOutcome,
  ConnectionsResponse,
  CreatedIndex,
  CreateIndexRequest,
  CreateTableRequest,
  CreateUserRequest,
  DocumentArtifactManifest,
  DocumentArtifactManifestList,
  DocumentArtifactReprocessJob,
  DocumentArtifactReprocessJobStartRequest,
  DocumentArtifactReprocessResponse,
  DocumentArtifactTableReprocessRequest,
  DocumentArtifactTableReprocessResponse,
  EnrichmentConfig,
  GlobalQueryRequest,
  GraphCatalogEntry,
  GraphDefinition,
  GraphQueryRequest,
  GraphQueryResult,
  GraphWriteStatus,
  IndexMaintenanceRequest,
  IndexMaintenanceResponse,
  IndexPublicationStatus,
  IndexStatus,
  LinearMergeRequest,
  LinearMergeResult,
  MultiBatchRequest,
  MultiBatchResult,
  Permission,
  QueryBuilderRequest,
  QueryBuilderResult,
  QueryRequest,
  QueryResponses,
  QueryResult,
  RelationalConstraintRetirementRequest,
  RelationalConstraintRetryRequest,
  RelationalConstraintRetryResponse,
  RelationalConstraintStatus,
  RelationalRowMutationRequest,
  RelationalRowQueryRequest,
  ResearchAgentRequest,
  ResearchAgentResult,
  ResearchAgentStreamCallbacks,
  ResearchFinding,
  ResearchJob,
  ResearchJobAdvanceRequest,
  ResearchJobStartRequest,
  ResearchPlanProgress,
  ResearchReflection,
  ResearchSectionProgress,
  ResearchSubQuestionStartedProgress,
  ResearchVerification,
  ResourceType,
  RestoreJob,
  RestoreRequest,
  RetrievalAgentRequest,
  RetrievalAgentResult,
  RetrievalAgentStreamCallbacks,
  RunResearchJobOptions,
  ScanKeysRequest,
  SchemaValidationStatus,
  SQLCatalogOperationReceipt,
  SQLConnectionOpenRequest,
  SQLConnectionResponse,
  SQLDiagnostic,
  SQLNotificationPage,
  SQLNotificationPollRequest,
  SQLPreparedExecutionRequest,
  SQLPreparedResponse,
  SQLPrepareRequest,
  SQLRequest,
  SQLResponse,
  Table,
  TableArtifactEnrichmentList,
  TableQueryRequest,
  TableSchema,
  TableStatus,
  User,
  WriteOptions,
} from "./types.js";

export interface RestoreOptions {
  /** Stable key used to safely retry creation of the same restore job. */
  idempotencyKey?: string;
}

function uncertainRestore(reason: string): AntflyResponseError {
  return new AntflyResponseError(
    `Restore admission is uncertain (${reason}). Reconcile the restore using the original idempotency key.`
  );
}

const nativeRestoreFields = [
  "destination_primary_key_policy_id",
  "native_manifest_sha256",
  "manifest_policy_generation",
  "manifest_repository_id",
  "manifest_mldsa_key_sha256",
  "manifest_slhdsa_key_sha256",
] as const;

function validRestoreIdentity(job: RestoreJob): boolean {
  return (
    typeof job.job_id === "string" &&
    /^[1-9][0-9]{0,18}$/.test(job.job_id) &&
    Number.isSafeInteger(job.created_at_ms) &&
    ["table", "cluster"].includes(job.scope) &&
    ["queued", "running", "succeeded", "failed", "cancelled"].includes(job.phase)
  );
}

function validRestoreManifest(job: RestoreJob): boolean {
  if (typeof job !== "object" || !job) return false;
  const pin = job.table_manifest_sha256;
  return (
    pin === undefined ||
    (typeof pin === "string" &&
      /^[0-9a-f]{64}$/.test(pin) &&
      validRestoreIdentity(job) &&
      job.scope === "table" &&
      nativeRestoreFields.every((field) => job[field] === undefined))
  );
}

function verifyPinnedRestore(
  job: RestoreJob | undefined,
  request: RestoreRequest,
  key?: string
): void {
  if (!job) throw uncertainRestore("invalid restore job response");
  if (job.destination_primary_key_policy_id !== request.destination_primary_key_policy_id) {
    throw uncertainRestore("destination key policy mismatch");
  }
  // The API returns a catalog display name, which can differ from the request path.
  if (
    job.scope !== "table" ||
    job.backup_id !== request.backup_id ||
    typeof job.job_id !== "string" ||
    !job.job_id.trim() ||
    (request.table_manifest_sha256 === undefined && job.table_name === undefined) ||
    (job.table_name !== undefined &&
      (typeof job.table_name !== "string" || !job.table_name.trim())) ||
    (key !== undefined && job.idempotency_key !== key)
  ) {
    throw uncertainRestore("restore job identity mismatch");
  }
  if (request.table_manifest_sha256 === undefined && !validSignedManifest(job)) {
    throw uncertainRestore("invalid signed manifest identity");
  }
}

function validSignedManifest(job: RestoreJob): boolean {
  const validPin = (value: unknown) =>
    typeof value === "string" && /^[0-9a-f]{64}$/.test(value) && value !== "0".repeat(64);
  // JSON decodes the uint64 generation as a number. Rounded values cannot identify a policy.
  const generation = job.manifest_policy_generation;
  const digests = [
    job.native_manifest_sha256,
    job.manifest_mldsa_key_sha256,
    job.manifest_slhdsa_key_sha256,
  ];
  const emptySha256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
  return (
    typeof job.destination_primary_key_policy_id === "string" &&
    /^[0-9a-f]{32}$/.test(job.destination_primary_key_policy_id) &&
    job.destination_primary_key_policy_id !== "0".repeat(32) &&
    typeof generation === "number" &&
    Number.isSafeInteger(generation) &&
    generation > 0 &&
    validPin(job.manifest_repository_id) &&
    digests.every((digest) => validPin(digest) && digest !== emptySha256)
  );
}

function checkRestoreProgress(job: RestoreJob): void {
  if (
    !validRestoreManifest(job) ||
    !validRestoreIdentity(job) ||
    (job.destination_primary_key_policy_id !== undefined && !validSignedManifest(job))
  ) {
    throw new AntflyResponseError("Invalid restore job identity or manifest pins");
  }
}

/** Compare a poll, cancellation or replay with the original admission. Worker attempts may change. */
export function verifyRestoreProgress(initial: RestoreJob, observed: RestoreJob): void {
  checkRestoreProgress(initial);
  checkRestoreProgress(observed);
  for (const field of [
    "job_id",
    "created_at_ms",
    "backup_id",
    "scope",
    "table_name",
    "idempotency_key",
    "table_manifest_sha256",
    ...nativeRestoreFields,
  ] as const) {
    if (initial[field] !== observed[field]) {
      throw new AntflyResponseError("Restore job identity or manifest pins changed");
    }
  }
}

function validSQLCatalogReceipt(value: unknown): value is SQLCatalogOperationReceipt {
  if (typeof value !== "object" || value === null) return false;
  const receipt = value as SQLCatalogOperationReceipt;
  return (
    sqlCatalogObjectKinds.includes(receipt.kind) &&
    sqlCatalogOperationKinds.includes(receipt.operation) &&
    sqlCatalogOperationStates.includes(receipt.state) &&
    [receipt.database, receipt.namespace, receipt.name, receipt.recovery_token].every(
      (field) => typeof field === "string" && field.length > 0
    ) &&
    new TextEncoder().encode(receipt.recovery_token).length <= 8192 &&
    [receipt.object_id, receipt.generation, receipt.catalog_revision].every(
      (field) =>
        field === undefined ||
        (typeof field === "string" &&
          /^(0|[1-9][0-9]{0,19})$/.test(field) &&
          BigInt(field) <= 18446744073709551615n)
    )
  );
}

export interface GraphDiagnostic {
  /** Server-confirmed write disposition for a failed statement. */
  write_outcome?: "not_started" | "aborted" | "committed" | "unknown";
  code: string;
  message: string;
  /** UTF-8 byte offsets into the submitted query. */
  span?: { start: number; end: number };
}

export class GraphExecutionError extends Error {
  constructor(
    public readonly status: number,
    public readonly diagnostic: GraphDiagnostic
  ) {
    super(`Graph query failed (${diagnostic.code}): ${diagnostic.message}`);
    this.name = "GraphExecutionError";
  }
}

export class SQLExecutionError extends Error {
  constructor(
    public readonly status: number,
    public readonly diagnostic: SQLDiagnostic,
    public readonly catalogReceipt?: SQLCatalogOperationReceipt
  ) {
    super(`SQL execution failed (${diagnostic.code}): ${diagnostic.message}`);
    this.name = "SQLExecutionError";
  }
}

export interface SchemaMutationOptions {
  expectedVersion?: number;
  /** Build and atomically publish a fresh generation through a durable restore job. */
  rewrite?: boolean;
  /** Reuse this key when retrying the same rewrite admission after a lost response. */
  idempotencyKey?: string;
}

function schemaMutationParams(tableName: string, options?: SchemaMutationOptions) {
  return {
    params: {
      path: { tableName },
      ...(options?.rewrite === undefined ? {} : { query: { rewrite: options.rewrite } }),
    },
    headers:
      options?.expectedVersion === undefined && options?.idempotencyKey === undefined
        ? undefined
        : {
            ...(options.expectedVersion === undefined
              ? {}
              : { "If-Match": `"schema-${options.expectedVersion}"` }),
            ...(options.idempotencyKey === undefined
              ? {}
              : { "Idempotency-Key": options.idempotencyKey }),
          },
  };
}

export interface QueryExecutionOptions {
  signal?: AbortSignal;
}

function validateTableQueryRequest(request: QueryRequest, tableName: string, index?: number): void {
  if (request.table === undefined) return;
  const requestLabel = index === undefined ? "request" : `requests[${index}]`;
  throw new Error(
    `Table query ${requestLabel}.table must be omitted; the route already selects table ${JSON.stringify(tableName)}`
  );
}

function validateGlobalQueryRequest(
  request: QueryRequest,
  index?: number
): asserts request is GlobalQueryRequest {
  if (typeof request.table === "string" && request.table.length > 0) return;
  const requestLabel = index === undefined ? "request" : `requests[${index}]`;
  throw new Error(`Global query ${requestLabel}.table must be a non-empty string`);
}

export interface RestoreJobListOptions {
  limit?: number;
  cursor?: string;
  phase?: RestoreJob["phase"];
  scope?: RestoreJob["scope"];
}

export interface RestoreJobPage {
  jobs: RestoreJob[];
  next_cursor?: string;
}

type LookupFilter = Record<string, unknown> | string;

function encodeLookupFilter(filter: LookupFilter | undefined): string | undefined {
  if (filter === undefined) return undefined;
  if (typeof filter === "string") {
    if (!filter.trim()) throw new TypeError("A document filter cannot be empty");
    return filter;
  }
  if (!filter || typeof filter !== "object" || Array.isArray(filter)) {
    throw new TypeError("A document filter must be a JSON object or JSON text");
  }
  return JSON.stringify(filter, (_, value) => {
    if (typeof value === "number" && !Number.isSafeInteger(value)) {
      throw new RangeError("Use JSON text for document filter integers outside the safe range");
    }
    if (value === undefined || typeof value === "symbol" || typeof value === "function") {
      throw new TypeError("Cannot omit a document filter operand");
    }
    return value;
  });
}

export interface IndexOperations {
  list(tableName: string, scope?: { database: string; namespace: string }): Promise<IndexStatus[]>;
  get(tableName: string, indexName: string): Promise<IndexStatus>;
  /** Observe a retained exact job without replaying DDL; published is not current query readiness. */
  publication(
    tableName: string,
    indexName: string,
    token: string,
    options?: QueryExecutionOptions & { scope?: { database: string; namespace: string } }
  ): Promise<IndexPublicationStatus>;
  create(tableName: string, indexName: string, config: CreateIndexRequest): Promise<CreatedIndex>;
  drop(tableName: string, indexName: string): Promise<true>;
  /** Resume the identical proof request after a partial/lost acknowledgement; proofs are never refreshed automatically. */
  retry(
    tableName: string,
    indexName: string,
    request: IndexMaintenanceRequest,
    options?: QueryExecutionOptions
  ): Promise<IndexMaintenanceResponse>;
  /** Primary-authoritative repair; selected owner admissions are not one global transaction. */
  repair(
    tableName: string,
    indexName: string,
    request: IndexMaintenanceRequest,
    options?: QueryExecutionOptions
  ): Promise<IndexMaintenanceResponse>;
}

export const QUERY_TEMPORARILY_UNAVAILABLE_CODES = [
  "doc_identity_unavailable",
  "read_requires_primary",
  "standby_read_unavailable",
  "distributed_query_unavailable",
  "storage_read_temporarily_unavailable",
  "index_rebuilding",
  "query_embedding_temporarily_unavailable",
  "reranker_temporarily_unavailable",
  "generator_outbound_overloaded",
  "decision_provider_unavailable",
] as const satisfies readonly components["schemas"]["QueryTemporarilyUnavailableError"]["code"][];

export type QueryTemporarilyUnavailableCode = (typeof QUERY_TEMPORARILY_UNAVAILABLE_CODES)[number];

export const INDEX_MUTATION_TEMPORARILY_UNAVAILABLE_CODES = [
  "index_capability_upgrade_pending",
  "index_probe_unavailable",
] as const;

export type IndexMutationTemporarilyUnavailableCode =
  (typeof INDEX_MUTATION_TEMPORARILY_UNAVAILABLE_CODES)[number];

/** A retryable index mutation admission or validation failure. */
export class IndexMutationTemporarilyUnavailableError extends Error {
  readonly status = 503 as const;
  readonly retryable = true as const;

  constructor(
    message: string,
    readonly code: IndexMutationTemporarilyUnavailableCode,
    readonly retryAfterSeconds: number | undefined
  ) {
    super(message);
    this.name = "IndexMutationTemporarilyUnavailableError";
  }
}

/** A retryable query dependency or read-availability failure. */
export class QueryTemporarilyUnavailableError extends Error {
  readonly status = 503 as const;
  readonly retryable = true as const;

  constructor(
    message: string,
    readonly code: QueryTemporarilyUnavailableCode,
    readonly retryAfterSeconds: number | undefined
  ) {
    super(message);
    this.name = "QueryTemporarilyUnavailableError";
  }
}

/** A retryable storage-admission rejection with an actionable delay. */
export class StorageResourceExhaustedError extends Error {
  readonly status = 429 as const;
  readonly code = "storage_resource_exhausted" as const;
  readonly retryable = true as const;

  constructor(
    message: string,
    readonly retryAfterMs: number,
    readonly retryAfterSeconds: number | undefined
  ) {
    super(message);
    this.name = "StorageResourceExhaustedError";
  }
}

/** Another advance call already holds the lease for this research job. */
export class ResearchJobAdvanceConflictError extends Error {
  readonly status = 409 as const;
  readonly retryable = true as const;

  constructor(
    message: string,
    readonly retryAfterSeconds: number | undefined
  ) {
    super(message);
    this.name = "ResearchJobAdvanceConflictError";
  }
}

/** The source artifact changed while a hierarchy traversal cursor was in use. */
export class HierarchyCursorStaleError extends Error {
  readonly status = 409 as const;
  readonly code = "hierarchy_cursor_stale" as const;
  readonly action = "restart_hierarchy_traversal" as const;
  readonly restartWithout = "search_after" as const;
  readonly retryable = false as const;

  constructor(message: string) {
    super(message);
    this.name = "HierarchyCursorStaleError";
  }
}

export const DEFAULT_WRITE_MAX_REQUEST_BYTES = 64 << 20;
// Match api/public_limits.zig. Findings carry a raw-key cursor and may return
// one oversized finding; keep these allowances scoped to the findings endpoint.
const MAX_PRIVACY_CURSOR_BYTES = 3 + Math.ceil(((DEFAULT_WRITE_MAX_REQUEST_BYTES + 137) * 4) / 3);
const MAX_PRIVACY_FINDINGS_REQUEST_BYTES =
  MAX_PRIVACY_CURSOR_BYTES + 6 * DEFAULT_WRITE_MAX_REQUEST_BYTES + 8192;
const MAX_PRIVACY_FINDINGS_RESPONSE_BYTES =
  MAX_PRIVACY_CURSOR_BYTES + 7 * DEFAULT_WRITE_MAX_REQUEST_BYTES + 8 * 1024 * 1024 + 8192;

export const DEFAULT_WRITE_MAX_RESPONSE_BYTES = 1 << 20;
const MAX_ERROR_RESPONSE_BYTES = 1 << 20;
const MODEL_REPLACEMENT_PATH = "/db/v1/tables/{tableName}/artifacts/{artifactName}/enrichment";
const MODEL_REPLACEMENT_MAX_BYTES = 1 << 20;

export function authorizationHeader(auth: AntflyAuth | undefined): string | undefined {
  if (!auth) return undefined;
  if (!("type" in auth)) return `Basic ${btoa(`${auth.username}:${auth.password}`)}`;

  switch (auth.type) {
    case "basic":
      return `Basic ${btoa(`${auth.username}:${auth.password}`)}`;
    case "apiKey":
      return `ApiKey ${btoa(`${auth.keyId}:${auth.keySecret}`)}`;
    case "token":
      return `Bearer ${auth.token}`;
  }
}

type UserOperations = {
  getCurrentUser: () => Promise<CurrentUser | undefined>;
  list: () => Promise<UserSummary[] | undefined>;
  get: (userName: string) => Promise<User | undefined>;
  create: (userName: string, request: CreateUserRequest) => Promise<User | undefined>;
  delete: (userName: string) => Promise<boolean>;
  updatePassword: (userName: string, newPassword: string) => Promise<SuccessMessage | undefined>;
  getPermissions: (userName: string) => Promise<Permission[] | undefined>;
  addPermission: (userName: string, permission: Permission) => Promise<SuccessMessage | undefined>;
  removePermission: (
    userName: string,
    resource: string,
    resourceType: ResourceType
  ) => Promise<boolean>;
};

type CurrentUser = {
  username?: string;
  permissions?: Permission[];
  metadata?: Record<string, unknown> | null;
};

type UserSummary = {
  username?: string;
};

type SuccessMessage = {
  message?: string;
};

type ClusterTopology =
  paths["/db/v1/cluster"]["get"]["responses"][200]["content"]["application/json"];

function apiErrorMessage(error: unknown, fallback = "unknown error"): string {
  if (!error) return fallback;
  if (typeof error === "string") return error.trim() || fallback;
  if (error && typeof error === "object") {
    const fields = error as {
      error?: unknown;
      detail?: unknown;
      message?: unknown;
      title?: unknown;
    };
    for (const value of [fields.error, fields.detail, fields.message, fields.title]) {
      if (typeof value === "string" && value.trim()) return value;
    }
    try {
      return JSON.stringify(error);
    } catch {
      return fallback;
    }
  }
  return String(error);
}

function errorMessage(error: unknown): string {
  return apiErrorMessage(error);
}

function queryError(prefix: string, error: unknown, response: Response | undefined): Error {
  if (response?.status === 503 && isTransientCapacityError(error)) {
    return new InferenceCapacityError(error);
  }
  const stale = error && typeof error === "object" ? (error as Record<string, unknown>) : undefined;
  if (
    response?.status === 409 &&
    stale?.error === "hierarchy_cursor_stale" &&
    stale.action === "restart_hierarchy_traversal" &&
    stale.restart_without === "search_after" &&
    stale.retryable === false
  ) {
    const detail =
      typeof stale.message === "string" && stale.message.trim()
        ? stale.message.trim()
        : errorMessage(error);
    return new HierarchyCursorStaleError(`${prefix}: ${detail}`);
  }
  const message = `${prefix}: ${errorMessage(error)}`;
  const code = error && typeof error === "object" ? (error as { code?: unknown }).code : undefined;
  if (
    response?.status === 503 &&
    typeof code === "string" &&
    (QUERY_TEMPORARILY_UNAVAILABLE_CODES as readonly string[]).includes(code) &&
    (error as { retryable?: unknown }).retryable === true
  ) {
    const retryAfter = Number.parseInt(response?.headers.get("Retry-After") ?? "", 10);
    const retryAfterSeconds =
      Number.isSafeInteger(retryAfter) && retryAfter > 0 ? retryAfter : undefined;
    return new QueryTemporarilyUnavailableError(
      message,
      code as QueryTemporarilyUnavailableCode,
      retryAfterSeconds
    );
  }
  // A refusal keeps its HTTP status and body, so a caller can tell one from another.
  if (response) return new AntflyHTTPError(message, response.status, error, response.headers);
  return new Error(message);
}

/**
 * The error for a request the server refused, with its HTTP status, or
 * undefined for a request it accepted. A refusal without a body is still one.
 * The response headers give the error its retry delay and, for a mutation,
 * whether it is unknown if the change was applied.
 */
function refusal(
  prefix: string,
  error: unknown,
  response: Response | undefined
): AntflyHTTPError | undefined {
  if (!error && (!response || response.ok)) return undefined;
  return new AntflyHTTPError(
    `${prefix}: ${apiErrorMessage(error, `HTTP ${response?.status ?? "unknown"}`)}`,
    response?.status ?? 0,
    error,
    response?.headers
  );
}

function indexMutationError(prefix: string, error: unknown, response: Response | undefined): Error {
  const detail =
    error && typeof error === "object" ? (error as Record<string, unknown>) : undefined;
  const code = detail?.error;
  const message = `${prefix}: ${apiErrorMessage(error)}`;
  if (
    response?.status === 503 &&
    typeof code === "string" &&
    (INDEX_MUTATION_TEMPORARILY_UNAVAILABLE_CODES as readonly string[]).includes(code) &&
    detail?.retryable === true
  ) {
    const retryAfter = Number.parseInt(response.headers.get("Retry-After") ?? "", 10);
    return new IndexMutationTemporarilyUnavailableError(
      message,
      code as IndexMutationTemporarilyUnavailableCode,
      Number.isSafeInteger(retryAfter) && retryAfter > 0 ? retryAfter : undefined
    );
  }
  return new AntflyHTTPError(message, response?.status ?? 0, error, response?.headers);
}

function normalizedWriteOptions(
  options?: WriteOptions
): Required<Pick<WriteOptions, "maxRequestBytes" | "maxResponseBytes">> &
  Pick<WriteOptions, "signal"> {
  return {
    maxRequestBytes:
      options?.maxRequestBytes && options.maxRequestBytes > 0
        ? options.maxRequestBytes
        : DEFAULT_WRITE_MAX_REQUEST_BYTES,
    maxResponseBytes:
      options?.maxResponseBytes && options.maxResponseBytes > 0
        ? options.maxResponseBytes
        : DEFAULT_WRITE_MAX_RESPONSE_BYTES,
    signal: options?.signal,
  };
}

function encodeBoundedJSON(value: unknown, maxBytes: number, relational = false): string {
  const encoded = JSON.stringify(value, relational ? relationalNumberReplacer : undefined);
  if (new TextEncoder().encode(encoded).byteLength > maxBytes) {
    throw new Error(`encoded request exceeded ${maxBytes} bytes`);
  }
  return encoded;
}

/** Typed cells and predicate operands must not silently acquire a different
 * integer value on the wire. JavaScript bigint is not a JSON number either;
 * callers needing the full int64 domain can use a lossless JSON raw value. */
function relationalNumberReplacer(_key: string, value: unknown): unknown {
  if (typeof value === "number") {
    if (!Number.isFinite(value) || (Number.isInteger(value) && !Number.isSafeInteger(value))) {
      throw new Error(
        "Relational numbers must be finite; integer values must be safe JavaScript integers or lossless JSON raw values"
      );
    }
  }
  return value;
}

export async function readLimitedResponseBytes(
  response: Response,
  maxBytes: number,
  signal?: AbortSignal
): Promise<{ bytes: Uint8Array<ArrayBuffer>; truncated: boolean }> {
  if (!response.body) {
    signal?.throwIfAborted();
    return { bytes: new Uint8Array(0), truncated: false };
  }

  const reader = response.body.getReader();
  const cancel = () => {
    void reader.cancel().catch(() => {});
  };
  signal?.addEventListener("abort", cancel, { once: true });
  if (signal?.aborted) cancel();
  // Store bytes as they arrive. Small views can pin large transport buffers,
  // and a streaming adapter may reuse a buffer on its next pull.
  let bytes = new Uint8Array(0);
  const limit = Math.floor(maxBytes) || 0;
  let total = 0;
  let finished = false;

  try {
    while (true) {
      signal?.throwIfAborted();
      const { done, value } = await reader.read();
      signal?.throwIfAborted();
      if (done) {
        finished = true;
        break;
      }
      if (value.byteLength === 0) continue;
      const take = Math.min(value.byteLength, limit - total);
      if (take <= 0) break;
      const required = total + take;
      if (required > bytes.byteLength) {
        const grown = new Uint8Array(Math.min(limit, Math.max(required, bytes.byteLength * 2)));
        grown.set(bytes);
        bytes = grown;
      }
      bytes.set(take === value.byteLength ? value : value.subarray(0, take), total);
      total = required;
      if (take < value.byteLength) break;
    }
  } finally {
    signal?.removeEventListener("abort", cancel);
    // A tee's cancellation can wait for another consumer indefinitely.
    // Start cleanup here and let the transport hold any lease until it settles.
    if (!finished && !signal?.aborted) cancel();
    reader.releaseLock();
  }

  return {
    bytes: total === bytes.byteLength ? bytes : bytes.subarray(0, total),
    truncated: !finished,
  };
}

export async function readLimitedResponseText(
  response: Response,
  maxBytes: number,
  signal?: AbortSignal
): Promise<{ text: string; truncated: boolean }> {
  const { bytes, truncated } = await readLimitedResponseBytes(response, maxBytes, signal);
  return { text: new TextDecoder().decode(bytes), truncated };
}

// openapi-fetch buffers refusals even in stream mode. Bound them and
// explicit non-stream formats before automatic parsing. Install this only
// for replacement calls so ordinary reads pay no extra middleware cost.
const modelResponseLimit: Middleware = {
  async onResponse({ request, response, options }) {
    if (!response.body || (response.ok && options.parseAs === "stream")) return;
    const { bytes, truncated } = await readLimitedResponseBytes(
      response,
      MODEL_REPLACEMENT_MAX_BYTES,
      request.signal
    );
    if (truncated) {
      const message = "Artifact replacement response exceeded 1 MiB";
      if (response.ok) throw new AntflyResponseError(message);
      throw new AntflyHTTPError(message, response.status, undefined, response.headers);
    }
    const bounded = new Response(bytes, response);
    Object.defineProperties(bounded, {
      url: { value: response.url },
      redirected: { value: response.redirected },
      type: { value: response.type },
    });
    return bounded;
  },
};

// Preserve openapi-fetch's public path-dependent types. Both JSON entry
// points consume the body exactly once, before returning typed success.
function installArtifactModelTransport(client: Client<paths>): void {
  type Options = {
    parseAs?: string;
    signal?: AbortSignal;
    middleware?: Middleware[];
    [key: string]: unknown;
  };
  type Result = { data?: unknown; error?: unknown; response: Response };
  type Send = (options: Options) => Promise<Result>;
  const send = async (invoke: Send, options?: Options): Promise<Result> => {
    const json = options?.parseAs === undefined || options.parseAs === "json";
    const result = await invoke({
      ...options,
      redirect: "error",
      ...(json ? { parseAs: "stream" } : {}),
      middleware: [...(options?.middleware ?? []), modelResponseLimit],
    });
    const { response } = result;
    if (!json || !response.ok) return result;
    const { text, truncated } = await readLimitedResponseText(
      response,
      MODEL_REPLACEMENT_MAX_BYTES,
      options?.signal
    );
    if (truncated) throw new AntflyResponseError("Artifact replacement response exceeded 1 MiB");
    let data: unknown;
    try {
      data = parseJSON<unknown>(text);
    } catch {
      throw new AntflyResponseError("Expected a JSON artifact replacement response");
    }
    if (response.status === 200) {
      if (
        !data ||
        typeof data !== "object" ||
        Array.isArray(data) ||
        Object.keys(data).length !== 0
      )
        throw new AntflyResponseError("Expected an empty artifact replacement object");
    } else if (
      response.status !== 202 ||
      !data ||
      typeof data !== "object" ||
      !("job_id" in data) ||
      typeof data.job_id !== "number" ||
      !Number.isSafeInteger(data.job_id) ||
      data.job_id <= 0
    ) {
      throw new AntflyResponseError("Expected an artifact reprocess job with a valid ID");
    }
    return { ...result, data };
  };
  const patch = client.PATCH as unknown as (path: string, options?: Options) => Promise<Result>;
  const request = client.request as unknown as (
    method: string,
    path: string,
    options?: Options
  ) => Promise<Result>;
  Object.assign(client, {
    PATCH(path: string, options?: Options) {
      return path === MODEL_REPLACEMENT_PATH
        ? send((init) => patch(path, init), options)
        : patch(path, options);
    },
    request(method: string, path: string, options?: Options) {
      return path === MODEL_REPLACEMENT_PATH && method.toUpperCase() === "PATCH"
        ? send((init) => request(method, path, init), options)
        : request(method, path, options);
    },
  });
}

function parseJSON<T>(text: string): T {
  return JSON.parse(text) as T;
}

/** Join ordinary work, but let cancellation release a caller waiting on user
 * code. Both handlers stay attached so a late rejection is always observed. */
function waitForSeriesStep<T>(
  step: () => T | PromiseLike<T>,
  signal: AbortSignal | undefined,
  aborted: () => void
): Promise<T> {
  if (!signal) return Promise.resolve().then(step);
  return new Promise((resolve, reject) => {
    let settled = false;
    const finish = (complete: () => void) => {
      if (settled) return;
      settled = true;
      signal.removeEventListener("abort", onAbort);
      complete();
    };
    const onAbort = () =>
      finish(() => {
        aborted();
        reject(signal.reason);
      });
    signal.addEventListener("abort", onAbort, { once: true });
    if (signal.aborted) return onAbort();
    try {
      Promise.resolve(step()).then(
        (value) => finish(() => resolve(value)),
        (cause) => finish(() => reject(cause))
      );
    } catch (cause) {
      finish(() => reject(cause));
    }
  });
}

/** Resolves after `ms`, or rejects immediately/on abort when `signal` fires. */
function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  if (signal?.aborted) {
    return Promise.reject(signal.reason);
  }
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(timer);
      reject(signal?.reason);
    };
    signal?.addEventListener("abort", onAbort, { once: true });
  });
}

/** A literal table name uses default.public; scoped names are explicit. */
export type PrivacyTableTarget = string | components["schemas"]["CatalogTableTarget"];

const diagnosticSourceID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

function validDiagnosticSourceID(id: unknown): id is string {
  return (
    typeof id === "string" &&
    id.length === 36 &&
    diagnosticSourceID.test(id) &&
    id !== "00000000-0000-0000-0000-000000000000"
  );
}

function validDiagnosticTime(value: unknown): boolean {
  if (typeof value !== "string") return false;
  try {
    seriesTimestampNanoseconds(value);
    return true;
  } catch {
    return false;
  }
}

/** Current Cloud source diagnostics; advisory and never content authority. */
export interface SourceDiagnostic {
  source_id: string;
  name: string;
  provider: string;
  status: {
    state: string;
    reason: string;
    incident_cause?: string;
    connection_owner?: string;
    access_valid_until?: string;
    observed_at: string;
    syncing: boolean;
    partial?: boolean;
  };
}

export class AntflyClient {
  private client: Client<paths>;
  private memoryTransport?: Client<MemoryPaths>;
  private config: AntflyConfig;
  private readonly admission: Pick<RequestAdmission, "prepare" | "fetch" | "wrapClient" | "close">;

  constructor(config: AntflyConfig) {
    const owner = RequestAdmission.forClient(config.requestAdmission);
    const transport = config.fetch;
    // A custom fetch replaces the transport of every request, streamed or not.
    // The admission owner may be shared, so the transport stays with this client.
    this.admission = transport
      ? {
          prepare: (signal, build) => owner.prepare(signal, build, transport),
          fetch: (input, init) => {
            const signal =
              init?.signal !== undefined
                ? init.signal
                : input instanceof Request
                  ? input.signal
                  : undefined;
            return owner.prepare(signal ?? undefined, (send) => send(input, init), transport);
          },
          wrapClient: (client, decorate) => owner.wrapClient(client, decorate, transport),
          close: () => owner.close(),
        }
      : owner;
    this.config = {
      ...config,
      baseUrl: normalizeBaseUrl(config.baseUrl),
    };
    this.client = this.buildClient();
  }

  private async readSourceDiagnosticJSON<T>(
    table: string,
    suffix: string,
    options?: WriteOptions
  ): Promise<T> {
    if (!table || table === "." || table === "..") throw new Error("Invalid diagnostic table");
    const path = `/db/v1/tables/${encodeURIComponent(table)}/source-status${suffix}`;
    // A slow source or discovery page must not consume the next request's budget.
    const controller = new AbortController();
    const signal = options?.signal;
    signal?.throwIfAborted();
    const abort = () => controller.abort(signal?.reason);
    signal?.addEventListener("abort", abort, { once: true });
    const timeout = setTimeout(
      () => controller.abort(new DOMException("Source diagnostic timed out", "TimeoutError")),
      5000
    );
    try {
      const response = await this.admission.prepare(controller.signal ?? undefined, (send) =>
        send(this.url(path), {
          method: "GET",
          headers: this.requestHeaders(),
          credentials: "same-origin",
          redirect: "error",
          signal: controller.signal,
        })
      );
      if (!response.ok) {
        void response.body?.cancel().catch(() => {});
        throw new AntflyHTTPError(
          `Source diagnostic failed: ${response.status}`,
          response.status,
          undefined,
          response.headers
        );
      }
      const limit = Math.min(16 * 1024, normalizedWriteOptions(options).maxResponseBytes);
      const { text, truncated } = await readLimitedResponseText(response, limit, controller.signal);
      if (truncated) throw new Error("Source diagnostic exceeded the response limit");
      return parseJSON<T>(text);
    } finally {
      clearTimeout(timeout);
      signal?.removeEventListener("abort", abort);
    }
  }

  /** Discover currently visible Microsoft sources, including withdrawn publications. */
  async sourceDiagnosticIDs(table: string, options?: WriteOptions): Promise<string[]> {
    const ids: string[] = [];
    let after = "";
    while (true) {
      const page = await this.readSourceDiagnosticJSON<{
        source_ids: string[];
        next_after?: string;
      }>(table, after ? `?after=${after}` : "", options);
      if (!page || !Array.isArray(page.source_ids) || page.source_ids.length > 50)
        throw new Error("Source discovery response is invalid");
      let previous = after;
      for (const id of page.source_ids) {
        if (!validDiagnosticSourceID(id) || id <= previous)
          throw new Error("Source discovery response is invalid");
        previous = id;
      }
      ids.push(...page.source_ids);
      if (page.next_after === undefined || page.next_after === "") return ids;
      if (
        typeof page.next_after !== "string" ||
        page.source_ids.length !== 50 ||
        page.next_after !== previous
      )
        throw new Error("Source discovery cursor is invalid");
      after = page.next_after;
    }
  }

  /** Read current Cloud diagnostics under the same table/source audience as search. */
  async sourceDiagnostic(
    table: string,
    sourceId: string,
    options?: WriteOptions
  ): Promise<SourceDiagnostic> {
    if (!validDiagnosticSourceID(sourceId)) throw new Error("Source diagnostic ID is invalid");
    const data = await this.readSourceDiagnosticJSON<SourceDiagnostic>(
      table,
      `/${sourceId}`,
      options
    );
    if (
      !data ||
      data.source_id !== sourceId ||
      data.provider !== "microsoft_365" ||
      typeof data.name !== "string" ||
      !data.status ||
      typeof data.status.state !== "string" ||
      typeof data.status.reason !== "string" ||
      !validDiagnosticTime(data.status.observed_at) ||
      typeof data.status.syncing !== "boolean" ||
      (data.status.partial !== undefined && typeof data.status.partial !== "boolean") ||
      (data.status.connection_owner !== undefined &&
        typeof data.status.connection_owner !== "string") ||
      (data.status.incident_cause !== undefined &&
        typeof data.status.incident_cause !== "string") ||
      (data.status.access_valid_until !== undefined &&
        !validDiagnosticTime(data.status.access_valid_until))
    ) {
      throw new Error("Source status response is invalid");
    }
    return data;
  }

  /** Normalized endpoint used by this client, without credentials. */
  get baseUrl(): string {
    return this.config.baseUrl;
  }

  /** Close the admission owner, waking queued work. Active bodies retain their slots. */
  close(): void {
    this.admission.close();
  }

  /** Typed ordinary endpoints, including system catalog lifecycle routes. */
  get api(): Client<OrdinaryPaths> {
    return this.client as unknown as Client<OrdinaryPaths>;
  }

  /** Typed native memory endpoints with exact integers and the current auth configuration. */
  get memoryApi(): Client<MemoryPaths> {
    if (!this.memoryTransport) {
      this.memoryTransport = this.admission.wrapClient(
        createMemoryClient(
          normalizeBaseUrl(this.config.baseUrl),
          this.requestHeaders(),
          this.admission.fetch
        )
      );
    }
    return this.memoryTransport;
  }

  /**
   * Build the Authorization header value from the auth config.
   * Returns undefined if no auth is configured.
   */
  private getAuthHeader(): string | undefined {
    return authorizationHeader(this.config.auth);
  }

  /**
   * Build the openapi-fetch client with current config.
   */
  private buildClient(): Client<paths> {
    this.memoryTransport = undefined;
    const headers: Record<string, string> = {
      "Content-Type": "application/json",
      ...this.config.headers,
    };

    const authHeader = this.getAuthHeader();
    if (authHeader) {
      headers.Authorization = authHeader;
    }

    const client = createClient<paths>({
      baseUrl: normalizeBaseUrl(this.config.baseUrl),
      headers,
      fetch: this.admission.fetch,
      bodySerializer: (body) => {
        if (typeof body === "string") {
          return body;
        }
        return JSON.stringify(body);
      },
    });
    // A graph query can mutate data. Protect wrappers and the typed API alike,
    // including catalog mutations, without changing unrelated read requests.
    client.use({
      onRequest({ schemaPath, request }) {
        // A redirect can replay a backup or restore under a different authority.
        // Apply this to typed namespace operations and convenience methods alike.
        if (schemaPath.startsWith("/db/v1/") && /\/(?:backups?|restore)(?:\/|$)/.test(schemaPath)) {
          return new Request(request, { redirect: "error", credentials: "omit" });
        }
        if (
          schemaPath === "/db/v1/graphs/{graphName}/query" ||
          (schemaPath === "/db/v1/graphs/{graphName}" &&
            ["POST", "PUT", "DELETE"].includes(request.method))
        )
          return new Request(request, { redirect: "error" });
      },
    });
    installArtifactModelTransport(client);
    return this.admission.wrapClient(client);
  }

  private requestHeaders(extra?: Record<string, string>): Record<string, string> {
    const headers: Record<string, string> = {
      "Content-Type": "application/json",
      ...this.config.headers,
      ...extra,
    };

    const authHeader = this.getAuthHeader();
    if (authHeader) {
      headers.Authorization = authHeader;
    }

    return headers;
  }

  /**
   * Native temporal memory. All calls share the client's authenticated transport.
   * Every helper takes optional scope options (`database`, `namespace`, `branch`);
   * mutations also take `idempotencyKey` (a random UUID when omitted). Passing a
   * string where options are accepted is the legacy positional idempotency key.
   */
  readonly memory = {
    /** Create a space from a `{ space, config }` body (POST). */
    create: (
      body: MemorySchemas["MemoryCreateSpaceRequest"],
      options?: string | MemoryCallOptions
    ) =>
      this.memoryApi.POST("/memory/v1/spaces", {
        body,
        params: { header: memoryMutationHeaders(options) },
      }),
    /** Create `space` at its own path (PUT) with an optional config. */
    put: (
      space: string,
      config: MemorySchemas["MemorySpaceConfig"] = {},
      options?: string | MemoryCallOptions
    ) =>
      this.memoryApi.PUT("/memory/v1/spaces/{space}", {
        body: config,
        params: { path: { space }, header: memoryMutationHeaders(options) },
      }),
    inspect: (space: string, options?: MemoryScopeOptions & { cursor?: string; limit?: number }) =>
      this.memoryApi.GET("/memory/v1/spaces/{space}", {
        params: {
          path: { space },
          query: { cursor: options?.cursor, limit: options?.limit },
          header: memoryScopeHeaders(options),
        },
      }),
    /** Replace the space configuration at `expected_revision`. */
    configure: (
      space: string,
      body: MemorySchemas["MemoryConfigureRequest"],
      options?: string | MemoryCallOptions
    ) =>
      this.memoryApi.PATCH("/memory/v1/spaces/{space}", {
        body,
        params: { path: { space }, header: memoryMutationHeaders(options) },
      }),
    observe: (
      space: string,
      body: MemorySchemas["MemoryObservationRequest"],
      options?: string | MemoryCallOptions
    ) =>
      this.memoryApi.POST("/memory/v1/spaces/{space}/observations", {
        body,
        params: { path: { space }, header: memoryMutationHeaders(options) },
      }),
    /**
     * Observe one text evidence item (id defaults to a random UUID). Assertions
     * without `evidence` cite it. The result carries the `evidenceId` used.
     */
    remember: async (
      space: string,
      input: MemoryRememberInput,
      options?: string | MemoryCallOptions
    ) => {
      const { text, id, sourceId, evidence, assertions, ...observation } = input;
      const headers = memoryMutationHeaders(options);
      const evidenceId =
        id ??
        (typeof options === "string" || options?.idempotencyKey !== undefined
          ? Array.from(
              new Uint8Array(
                await globalThis.crypto.subtle.digest(
                  "SHA-256",
                  new TextEncoder().encode(`antfly-memory-remember:${headers["Idempotency-Key"]}`)
                )
              ),
              (byte) => byte.toString(16).padStart(2, "0")
            ).join("")
          : globalThis.crypto.randomUUID());
      const result = await this.memory.observe(
        space,
        {
          ...observation,
          ...(id === undefined ? { scoped_evidence_ids: true } : {}),
          evidence: [
            {
              ...evidence,
              id: evidenceId,
              text,
              ...(sourceId === undefined ? {} : { source_id: sourceId }),
            },
          ],
          ...(assertions
            ? {
                assertions: assertions.map((assertion) => ({
                  ...assertion,
                  evidence: assertion.evidence ?? [{ id: evidenceId }],
                })),
              }
            : {}),
        },
        {
          ...(typeof options === "string" ? {} : options),
          idempotencyKey: headers["Idempotency-Key"],
        }
      );
      return { ...result, evidenceId: result.data?.evidence_ids?.[0] ?? evidenceId };
    },
    assertions: (
      space: string,
      body: MemorySchemas["MemoryAssertionRequest"],
      options?: string | MemoryCallOptions
    ) =>
      this.memoryApi.POST("/memory/v1/spaces/{space}/assertions", {
        body,
        params: { path: { space }, header: memoryMutationHeaders(options) },
      }),
    recall: (
      space: string,
      body: MemorySchemas["MemoryRecallRequest"],
      options?: MemoryScopeOptions
    ) =>
      this.memoryApi.POST("/memory/v1/spaces/{space}/recall", {
        body,
        params: { path: { space }, header: memoryScopeHeaders(options) },
      }),
    /** Small session-start context: pinned and high-utility memories within a token budget. */
    brief: (
      space: string,
      body: MemorySchemas["MemoryBriefRequest"] = {},
      options?: MemoryScopeOptions
    ) =>
      this.memoryApi.POST("/memory/v1/spaces/{space}/brief", {
        body,
        params: { path: { space }, header: memoryScopeHeaders(options) },
      }),
    /** Read-only review of duplicates, conflicts and stale memories; changes nothing. */
    consolidate: (
      space: string,
      body: MemorySchemas["MemoryConsolidationRequest"] = {},
      options?: MemoryScopeOptions
    ) =>
      this.memoryApi.POST("/memory/v1/spaces/{space}/consolidation", {
        body,
        params: { path: { space }, header: memoryScopeHeaders(options) },
      }),
    /** Record memory IDs actually consumed; reuse idempotencyKey on retries. */
    access: (space: string, memoryIds: string[], options?: string | MemoryCallOptions) =>
      this.memoryApi.POST("/memory/v1/spaces/{space}/accesses", {
        body: { memory_ids: memoryIds },
        params: { path: { space }, header: memoryMutationHeaders(options) },
      }),
    usage: (space: string, id: string, options?: MemoryScopeOptions) =>
      this.memoryApi.GET("/memory/v1/spaces/{space}/memories/{id}/usage", {
        params: { path: { space, id }, header: memoryScopeHeaders(options) },
      }),
    /** Create review proposals, leaving acceptance to the curator verdict flow. */
    prepareConsolidation: (
      space: string,
      body: MemorySchemas["MemoryConsolidationRequest"] = {},
      options?: string | MemoryCallOptions
    ) =>
      this.memoryApi.POST("/memory/v1/spaces/{space}/consolidation-proposals", {
        body,
        params: { path: { space }, header: memoryMutationHeaders(options) },
      }),
    /** Prioritize a memory in the brief within its item and byte limits. */
    pin: (space: string, id: string, options?: MemoryCallOptions & { reason?: string }) =>
      this.memoryApi.POST("/memory/v1/spaces/{space}/pins", {
        body: { id, pinned: true, ...(options?.reason ? { reason: options.reason } : {}) },
        params: { path: { space }, header: memoryMutationHeaders(options) },
      }),
    unpin: (space: string, id: string, options?: MemoryCallOptions & { reason?: string }) =>
      this.memoryApi.POST("/memory/v1/spaces/{space}/pins", {
        body: { id, pinned: false, ...(options?.reason ? { reason: options.reason } : {}) },
        params: { path: { space }, header: memoryMutationHeaders(options) },
      }),
    /** Record whether a task that used `used_memory_ids` succeeded; feeds recall utility. */
    outcome: (
      space: string,
      body: MemorySchemas["MemoryOutcome"],
      options?: string | MemoryCallOptions
    ) =>
      this.memoryApi.POST("/memory/v1/spaces/{space}/outcomes", {
        body,
        params: { path: { space }, header: memoryMutationHeaders(options) },
      }),
    list: (space: string, query?: MemoryListQuery, options?: MemoryScopeOptions) =>
      this.memoryApi.GET("/memory/v1/spaces/{space}/memories", {
        params: { path: { space }, query, header: memoryScopeHeaders(options) },
      }),
    explain: (
      space: string,
      id: string,
      body: MemorySchemas["MemoryExplainRequest"] = {},
      options?: MemoryScopeOptions
    ) =>
      this.memoryApi.POST("/memory/v1/spaces/{space}/memories/{id}/explain", {
        body,
        params: { path: { space, id }, header: memoryScopeHeaders(options) },
      }),
    explainResource: (
      space: string,
      body: MemorySchemas["MemoryExplainRequest"],
      options?: MemoryScopeOptions
    ) =>
      this.memoryApi.POST("/memory/v1/spaces/{space}/explain", {
        body,
        params: { path: { space }, header: memoryScopeHeaders(options) },
      }),
    get: (space: string, id: string, options?: MemoryScopeOptions) =>
      this.memoryApi.GET("/memory/v1/spaces/{space}/memories/{id}", {
        params: { path: { space, id }, header: memoryScopeHeaders(options) },
      }),
    history: (
      space: string,
      id: string,
      query?: MemoryHistoryQuery,
      options?: MemoryScopeOptions
    ) =>
      this.memoryApi.GET("/memory/v1/spaces/{space}/memories/{id}/history", {
        params: { path: { space, id }, query, header: memoryScopeHeaders(options) },
      }),
    evidence: (space: string, id: string, options?: MemoryScopeOptions) =>
      this.memoryApi.GET("/memory/v1/spaces/{space}/evidence/{id}", {
        params: { path: { space, id }, header: memoryScopeHeaders(options) },
      }),
    entities: (space: string, query?: MemoryPageQuery, options?: MemoryScopeOptions) =>
      this.memoryApi.GET("/memory/v1/spaces/{space}/entities", {
        params: { path: { space }, query, header: memoryScopeHeaders(options) },
      }),
    entity: (space: string, id: string, options?: MemoryScopeOptions) =>
      this.memoryApi.GET("/memory/v1/spaces/{space}/entities/{id}", {
        params: { path: { space, id }, header: memoryScopeHeaders(options) },
      }),
    episodes: (space: string, query?: MemoryEpisodeQuery, options?: MemoryScopeOptions) =>
      this.memoryApi.GET("/memory/v1/spaces/{space}/episodes", {
        params: { path: { space }, query, header: memoryScopeHeaders(options) },
      }),
    episode: (
      space: string,
      id: string,
      query?: MemoryEpisodeQuery,
      options?: MemoryScopeOptions
    ) =>
      this.memoryApi.GET("/memory/v1/spaces/{space}/episodes/{id}", {
        params: { path: { space, id }, query, header: memoryScopeHeaders(options) },
      }),
    /** Poll the change feed from `cursor` (or `start`). */
    changes: (
      space: string,
      body: MemorySchemas["MemoryChangeRequest"] = {},
      options?: MemoryScopeOptions
    ) =>
      this.memoryApi.POST("/memory/v1/spaces/{space}/changes", {
        body,
        params: { path: { space }, header: memoryScopeHeaders(options) },
      }),
    correct: (
      space: string,
      body: MemorySchemas["MemoryCorrection"],
      options?: string | MemoryCallOptions
    ) =>
      this.memoryApi.POST("/memory/v1/spaces/{space}/corrections", {
        body,
        params: { path: { space }, header: memoryMutationHeaders(options) },
      }),
    forget: (
      space: string,
      body: MemorySchemas["MemoryForgetRequest"],
      options?: string | MemoryCallOptions
    ) =>
      this.memoryApi.POST("/memory/v1/spaces/{space}/forget", {
        body,
        params: { path: { space }, header: memoryMutationHeaders(options) },
      }),
    /** Run space maintenance as a durable operation. */
    maintain: (space: string, options?: string | MemoryCallOptions) =>
      this.memoryApi.POST("/memory/v1/spaces/{space}/maintenance", {
        params: { path: { space }, header: memoryMutationHeaders(options) },
      }),
    operation: (space: string, id: string, options?: MemoryScopeOptions) =>
      this.memoryApi.GET("/memory/v1/spaces/{space}/operations/{id}", {
        params: { path: { space, id }, header: memoryScopeHeaders(options) },
      }),
    advance: (space: string, id: string, options?: string | MemoryCallOptions) =>
      this.memoryApi.POST("/memory/v1/spaces/{space}/operations/{id}", {
        params: { path: { space, id }, header: memoryMutationHeaders(options) },
      }),
  };

  /** Personal ChatGPT registrations. OAuth credentials never enter this client. */
  readonly chatgpt = {
    accounts: (signal?: AbortSignal) =>
      this.personalRequest<{ accounts: ChatGPTAccount[] }>(
        "/db/v1/connections/chatgpt/accounts",
        "GET",
        undefined,
        signal
      ),
    authorize: (connectionId?: string, signal?: AbortSignal) =>
      this.personalRequest<ChatGPTBegin>(
        "/db/v1/connections/chatgpt/authorize",
        "POST",
        connectionId ? { connection_id: connectionId } : {},
        signal
      ),
    attempt: (attemptId: string, signal?: AbortSignal) =>
      this.personalRequest<ChatGPTOutcome>(
        `/db/v1/connections/chatgpt/attempts/${encodeURIComponent(attemptId)}`,
        "GET",
        undefined,
        signal
      ),
    models: (connectionId: string, signal?: AbortSignal) =>
      this.personalRequest<{
        models: { slug: string; display_name: string; visibility: string }[];
      }>(
        `/db/v1/connections/${encodeURIComponent(connectionId)}/chatgpt/models`,
        "GET",
        undefined,
        signal
      ),
    disconnect: (connectionId: string, signal?: AbortSignal) =>
      this.personalRequest<{ revocation_confirmed: boolean }>(
        `/db/v1/connections/${encodeURIComponent(connectionId)}/chatgpt/disconnect`,
        "POST",
        {},
        signal
      ),
  };

  /** Table-scoped privacy administration, sharing this client's authentication. */
  readonly privacy = {
    get: (table: PrivacyTableTarget, signal?: AbortSignal) =>
      this.privacyRequest<components["schemas"]["PrivacyStatus"]>(
        table,
        "",
        "GET",
        undefined,
        undefined,
        signal
      ),
    put: (
      table: PrivacyTableTarget,
      policy: components["schemas"]["PrivacyPolicy"],
      options?: { ifMatch?: string; signal?: AbortSignal }
    ) =>
      this.privacyRequest<components["schemas"]["PrivacyStatus"]>(
        table,
        "",
        "PUT",
        policy,
        options?.ifMatch,
        options?.signal
      ),
    preview: (
      table: PrivacyTableTarget,
      request: components["schemas"]["PrivacyPreviewRequest"],
      signal?: AbortSignal
    ) =>
      this.privacyRequest<components["schemas"]["PrivacyPreview"]>(
        table,
        "/preview",
        "POST",
        request,
        undefined,
        signal
      ),
    startScan: (
      table: PrivacyTableTarget,
      request: components["schemas"]["PrivacyScanRequest"] = {},
      signal?: AbortSignal
    ) =>
      this.privacyRequest<components["schemas"]["PrivacyScan"]>(
        table,
        "/scans",
        "POST",
        request,
        undefined,
        signal
      ),
    getScan: (table: PrivacyTableTarget, scan: string, signal?: AbortSignal) =>
      this.privacyRequest<components["schemas"]["PrivacyScan"]>(
        table,
        `/scans/${encodeURIComponent(scan)}`,
        "GET",
        undefined,
        undefined,
        signal
      ),
    findings: (
      table: PrivacyTableTarget,
      options?: {
        cursor?: string;
        document?: string;
        field?: string;
        category?: string;
        policy_version?: string;
        limit?: number;
        signal?: AbortSignal;
      }
    ) => {
      const { signal, ...body } = options ?? {};
      return this.privacyRequest<components["schemas"]["PrivacyFindingsPage"]>(
        table,
        "/findings",
        "POST",
        body,
        undefined,
        signal
      );
    },
  };

  private async privacyRequest<T>(
    table: PrivacyTableTarget,
    suffix: string,
    method: "GET" | "POST" | "PUT",
    body?: unknown,
    ifMatch?: string,
    signal?: AbortSignal
  ): Promise<{ data: T; etag?: string }> {
    const tablePath =
      typeof table === "string"
        ? `/tables/${encodeURIComponent(table)}`
        : `/databases/${encodeURIComponent(table.database ?? "default")}/namespaces/${encodeURIComponent(table.namespace ?? "public")}/tables/${encodeURIComponent(table.table)}`;
    const response = await this.admission.prepare(signal ?? undefined, (send) =>
      send(this.url(`/db/v1${tablePath}/privacy${suffix}`), {
        method,
        headers: this.requestHeaders(ifMatch === undefined ? undefined : { "If-Match": ifMatch }),
        ...(body === undefined
          ? {}
          : {
              body: encodeBoundedJSON(
                body,
                suffix === "/findings"
                  ? MAX_PRIVACY_FINDINGS_REQUEST_BYTES
                  : DEFAULT_WRITE_MAX_REQUEST_BYTES,
                false
              ),
            }),
        signal,
        credentials: "same-origin",
        redirect: "error",
      })
    );
    const result = await readLimitedResponseText(
      response,
      response.ok
        ? suffix === "/findings"
          ? MAX_PRIVACY_FINDINGS_RESPONSE_BYTES
          : 32 * 1024 * 1024
        : MAX_ERROR_RESPONSE_BYTES
    );
    let parsed: unknown;
    try {
      parsed = parseJSON<unknown>(result.text);
    } catch {
      if (!response.ok)
        throw new AntflyHTTPError(
          "Privacy request failed",
          response.status,
          result.text,
          response.headers
        );
      throw new AntflyResponseError("Privacy response was not valid JSON");
    }
    if (!response.ok)
      throw new AntflyHTTPError(
        apiErrorMessage(parsed, "Privacy request failed"),
        response.status,
        parsed,
        response.headers
      );
    if (result.truncated)
      throw new AntflyResponseError("Privacy response exceeded the response limit");
    return { data: parsed as T, etag: response.headers.get("ETag") ?? undefined };
  }

  private async personalRequest<T>(
    path: string,
    method: "GET" | "POST",
    body?: unknown,
    signal?: AbortSignal
  ): Promise<T> {
    const response = await this.admission.prepare(signal ?? undefined, (send) =>
      send(this.url(path), {
        method,
        headers: this.requestHeaders(),
        ...(body === undefined ? {} : { body: JSON.stringify(body) }),
        signal,
        credentials: "same-origin",
        redirect: "error",
      })
    );
    const { text, truncated } = await readLimitedResponseText(
      response,
      response.ok ? 1024 * 1024 : MAX_ERROR_RESPONSE_BYTES
    );
    if (truncated) throw new Error("ChatGPT connection response exceeded its size limit");
    if (!response.ok) {
      let code = "ChatGPTRequestFailed";
      try {
        code = (JSON.parse(text) as { error_code?: string }).error_code ?? code;
      } catch {
        /* status remains authoritative */
      }
      throw new ChatGPTConnectionError(response.status, code);
    }
    return parseJSON<T>(text);
  }

  private url(path: string): string {
    return `${normalizeBaseUrl(this.config.baseUrl)}${path}`;
  }

  private async requestBoundedJSON<T>(
    path: string,
    body: unknown,
    options: WriteOptions | undefined,
    errorPrefix: string,
    marshalErrorPrefix: string,
    relational = false,
    errorFactory?: (status: number, body: unknown) => Error | undefined,
    redirect?: RequestRedirect,
    method: "POST" | "DELETE" | "GET" = "POST",
    credentials?: RequestCredentials,
    extraHeaders?: Record<string, string>
  ): Promise<{ data?: T; text: string; status: number }> {
    const opts = normalizedWriteOptions(options);
    let encodedBody: string | undefined;
    if (method === "POST") {
      try {
        encodedBody = encodeBoundedJSON(body, opts.maxRequestBytes, relational);
      } catch (error) {
        throw new Error(`${marshalErrorPrefix}: ${(error as Error).message}`);
      }
    }

    const response = await this.admission.prepare(opts.signal ?? undefined, (send) =>
      send(this.url(path), {
        method,
        headers: this.requestHeaders(extraHeaders),
        body: encodedBody,
        signal: opts.signal,
        ...(redirect ? { redirect } : {}),
        ...(credentials ? { credentials } : {}),
      })
    );

    if (!response.ok) {
      const { text, truncated } = await readLimitedResponseText(response, MAX_ERROR_RESPONSE_BYTES);
      let message = apiErrorMessage(text);
      let errorBody: unknown;
      try {
        errorBody = parseJSON<unknown>(text);
        message = apiErrorMessage(errorBody, message);
      } catch {
        // Non-JSON error bodies are reported as-is below.
      }
      if (truncated) {
        message = `${message} (response body exceeded ${MAX_ERROR_RESPONSE_BYTES} bytes)`;
      }
      if (!truncated && errorFactory) {
        const structured = errorFactory(response.status, errorBody);
        if (structured) throw structured;
      }
      throw new AntflyHTTPError(
        `${errorPrefix}: ${response.status} ${message}`,
        response.status,
        errorBody
      );
    }

    const { text, truncated } = await readLimitedResponseText(response, opts.maxResponseBytes);
    if (truncated) {
      throw new Error(`${errorPrefix} response exceeded ${opts.maxResponseBytes} bytes`);
    }
    if (!text.trim()) {
      return { text, status: response.status };
    }
    return { data: parseJSON<T>(text), text, status: response.status };
  }

  /**
   * Update authentication credentials.
   * Accepts any auth type: basic (username/password), apiKey, or token.
   * For backwards compat, calling setAuth(username, password) still works.
   */
  setAuth(auth: AntflyAuth): void;
  setAuth(username: string, password: string): void;
  setAuth(authOrUsername: AntflyAuth | string, password?: string) {
    if (typeof authOrUsername === "string" && password !== undefined) {
      this.config.auth = { username: authOrUsername, password };
    } else {
      this.config.auth = authOrUsername as AntflyAuth;
    }
    this.client = this.buildClient();
  }

  /**
   * Get cluster status
   */
  async getStatus(): Promise<ClusterStatus> {
    const { data, error } = await this.client.GET("/db/v1/status");
    if (error) throw new Error(`Failed to get status: ${errorMessage(error)}`);
    if (!data) throw new Error("Failed to get status: response body was empty");
    return data;
  }

  /**
   * Get cluster topology and data placement status.
   */
  async getClusterStatus(): Promise<ClusterTopology | undefined> {
    const { data, error } = await this.client.GET("/db/v1/cluster");
    if (error) throw new Error(`Failed to get cluster: ${errorMessage(error)}`);
    return data;
  }

  /** Named inference uses the same authentication as database requests.
   * Mutations are issued once; callers control retry policy and cancellation.
   * A streamed Response remains owned by its caller until consumed/canceled.
   */
  inference = {
    models: async (signal?: AbortSignal): Promise<InferenceGatewayCatalog> => {
      const response = await this.admission.prepare(signal ?? undefined, (send) =>
        send(this.url("/ai/v1/models"), {
          headers: this.requestHeaders({ Accept: "application/json" }),
          signal,
        })
      );
      if (!response.ok) throw new Error(`Inference catalog failed (${response.status})`);
      const { text, truncated } = await readLimitedResponseText(response, 16 << 20);
      if (truncated) throw new Error("Inference catalog exceeded its size limit");
      return JSON.parse(text) as InferenceGatewayCatalog;
    },
    invoke: (
      operation: InferenceGatewayOperation,
      body: Record<string, unknown>,
      signal?: AbortSignal
    ): Promise<Response> =>
      this.admission.prepare(signal ?? undefined, (send) =>
        send(this.url(operation === "predict" ? "/ml/v1/predict" : `/ai/v1/${operation}`), {
          method: "POST",
          headers: this.requestHeaders(),
          body: JSON.stringify(body),
          signal,
        })
      ),
  };

  connections = {
    /**
     * List configured external connections (inference providers, web search,
     * external IO, CDC sources). Pass `include: ["models"]` to
     * live-query each inference provider's model listing API.
     * Returns undefined when the server predates the endpoint.
     */
    list: async (params?: {
      types?: string[];
      include?: "models"[];
      refresh?: boolean;
      signal?: AbortSignal;
    }): Promise<ConnectionsResponse | undefined> => {
      const query: { types?: string; include?: string; refresh?: string } = {};
      if (params?.types?.length) query.types = params.types.join(",");
      if (params?.include?.length) query.include = params.include.join(",");
      if (params?.refresh) query.refresh = "true";
      const { data, error, response } = await this.client.GET("/db/v1/connections", {
        params: { query },
        signal: params?.signal,
      });
      if (response?.status === 404) return undefined;
      if (error) throw new Error(`Failed to list connections: ${errorMessage(error)}`);
      return data;
    },
  };

  /**
   * Private helper for query requests to avoid code duplication
   */
  private async performQuery(
    path: "/db/v1/query" | "/db/v1/tables/{tableName}/query",
    request: QueryRequest,
    tableName?: string,
    options?: QueryExecutionOptions
  ): Promise<QueryResponses | undefined> {
    if (path === "/db/v1/tables/{tableName}/query" && tableName !== undefined) {
      validateTableQueryRequest(request, tableName);
    }
    validateGraphQueryIdentifiers(request.graph ?? request.graph_queries);
    if (path === "/db/v1/tables/{tableName}/query" && tableName !== undefined) {
      const { data, error, response } = await this.client.POST("/db/v1/tables/{tableName}/query", {
        params: { path: { tableName } },
        body: request,
        ...(options?.signal ? { signal: options.signal } : {}),
      });
      if (error) throw queryError("Table query failed", error, response);
      validateGraphQueryResponses(data as QueryResponses, [request], tableName);
      return data as QueryResponses;
    } else {
      validateGlobalQueryRequest(request);
      const { data, error, response } = await this.client.POST("/db/v1/query", {
        body: request,
        ...(options?.signal ? { signal: options.signal } : {}),
      });
      if (error) throw queryError("Query failed", error, response);
      validateGraphQueryResponses(data as QueryResponses, [request]);
      return data as QueryResponses;
    }
  }

  /**
   * Private helper for multiquery requests to avoid code duplication
   */
  private async performMultiquery(
    path: "/db/v1/query" | "/db/v1/tables/{tableName}/query",
    requests: QueryRequest[],
    tableName?: string
  ): Promise<QueryResponses | undefined> {
    if (path === "/db/v1/tables/{tableName}/query" && tableName !== undefined) {
      for (const [index, request] of requests.entries()) {
        validateTableQueryRequest(request, tableName, index);
      }
    }
    for (const request of requests)
      validateGraphQueryIdentifiers(request.graph ?? request.graph_queries);
    const encodeBody = () => `${requests.map((request) => JSON.stringify(request)).join("\n")}\n`;

    if (path === "/db/v1/tables/{tableName}/query" && tableName !== undefined) {
      const { data, error, response } = await this.client.POST("/db/v1/tables/{tableName}/query", {
        params: { path: { tableName } },
        get body() {
          return encodeBody();
        },
        headers: {
          "Content-Type": "application/x-ndjson",
        },
      });
      if (error) throw queryError("Table multi-query failed", error, response);
      validateGraphQueryResponses(data as QueryResponses, requests, tableName);
      return data as QueryResponses;
    } else {
      const { data, error, response } = await this.client.POST("/db/v1/query", {
        get body() {
          return encodeBody();
        },
        headers: {
          "Content-Type": "application/x-ndjson",
        },
      });
      if (error) throw queryError("Multi-query failed", error, response);
      validateGraphQueryResponses(data as QueryResponses, requests);
      return data as QueryResponses;
    }
  }

  private async sqlRequest<T>(
    path: string,
    request: unknown,
    options?: WriteOptions,
    method: "POST" | "DELETE" | "GET" = "POST",
    extraHeaders?: Record<string, string>
  ): Promise<T | undefined> {
    const { data } = await this.requestBoundedJSON<T>(
      path,
      request,
      {
        ...options,
        maxRequestBytes: Math.min(normalizedWriteOptions(options).maxRequestBytes, 4 << 20),
        maxResponseBytes: Math.min(
          options?.maxResponseBytes && options.maxResponseBytes > 0
            ? options.maxResponseBytes
            : 16 << 20,
          16 << 20
        ),
      },
      "SQL execution failed",
      "Invalid SQL request",
      true,
      (status, body) => {
        if (typeof body !== "object" || body === null) return undefined;
        const receipt = (body as SQLResponse).catalog_receipt;
        if (validSQLCatalogReceipt(receipt)) {
          const diagnostic = receipt.diagnostic;
          return new SQLExecutionError(
            status,
            {
              ...(diagnostic &&
              typeof diagnostic.code === "string" &&
              diagnostic.code.length === 5 &&
              typeof diagnostic.message === "string"
                ? diagnostic
                : {
                    code: "40003",
                    message:
                      "SQL catalog outcome is unknown; observe the recovery token without replaying DDL",
                  }),
              retryable: false,
            },
            receipt
          );
        }
        const diagnostic = body as SQLDiagnostic;
        if (
          typeof diagnostic.code !== "string" ||
          diagnostic.code.length !== 5 ||
          typeof diagnostic.message !== "string"
        )
          return undefined;
        return new SQLExecutionError(status, diagnostic);
      },
      "error",
      method,
      "omit",
      extraHeaders
    );
    return data;
  }

  private sqlResponse(data: SQLResponse | undefined): SQLResponse {
    if (!data || !Array.isArray(data.columns) || !Array.isArray(data.rows)) {
      throw new Error("Invalid SQL response");
    }
    if (data.rows.length > 4096) throw new Error("SQL response exceeds 4096 rows");
    for (const row of data.rows) {
      if (!Array.isArray(row) || row.length !== data.columns.length) {
        throw new Error("SQL row width differs from column metadata");
      }
    }
    return data;
  }

  /** Execute one statement with bounded transport and no automatic mutation retries. */
  async executeSQL(request: SQLRequest, options?: WriteOptions): Promise<SQLResponse> {
    return this.sqlResponse(await this.sqlRequest<SQLResponse>("/db/v1/sql", request, options));
  }

  /** Observe a retained catalog outcome. Never resubmit uncertain DDL. */
  async getSQLCatalogOperation(
    recoveryToken: string,
    options?: WriteOptions
  ): Promise<SQLCatalogOperationReceipt> {
    if (
      typeof recoveryToken !== "string" ||
      !recoveryToken.length ||
      new TextEncoder().encode(recoveryToken).length > 8192
    ) {
      throw new Error("SQL recovery token must contain 1..8192 bytes");
    }
    const receipt = await this.sqlRequest<SQLCatalogOperationReceipt>(
      "/db/v1/sql/operations/status",
      { recovery_token: recoveryToken },
      options
    );
    if (!validSQLCatalogReceipt(receipt) || receipt.recovery_token !== recoveryToken) {
      throw new Error("Invalid SQL catalog receipt");
    }
    return receipt;
  }

  /** Open a durable, principal-bound SQL connection on this API node. Keep its owner for routing. */
  async openSQLConnection(
    request: SQLConnectionOpenRequest = {},
    options?: WriteOptions
  ): Promise<SQLConnectionResponse> {
    const data = await this.sqlRequest<SQLConnectionResponse>(
      "/db/v1/sql/connections",
      request,
      options
    );
    if (
      !data ||
      typeof data.connection_id !== "string" ||
      !/^[0-9a-f]{32}$/.test(data.connection_id) ||
      typeof data.owner_node_id !== "string" ||
      !/^(0|[1-9][0-9]{0,19})$/.test(data.owner_node_id) ||
      !Number.isSafeInteger(data.expires_at_ms) ||
      data.expires_at_ms <= 0 ||
      typeof data.database !== "string" ||
      !data.database ||
      typeof data.namespace !== "string" ||
      !data.namespace
    )
      throw new Error("Invalid SQL connection response");
    return data;
  }

  /** Receive committed LISTEN events. Retain the cursor and acknowledge only consumed pages. */
  async pollSQLNotifications(
    connectionId: string,
    request: SQLNotificationPollRequest = {},
    options?: WriteOptions
  ): Promise<SQLNotificationPage> {
    if (!/^[0-9a-f]{32}$/.test(connectionId))
      throw new Error("SQL connection ID must be 32 lowercase hexadecimal characters");
    if (
      request.acknowledge !== undefined &&
      (typeof request.acknowledge !== "string" || !/^[0-9a-f]{20}$/.test(request.acknowledge))
    )
      throw new Error("Invalid SQL notification acknowledgement cursor");
    if (
      request.limit !== undefined &&
      (!Number.isInteger(request.limit) || request.limit < 1 || request.limit > 128)
    )
      throw new Error("SQL notification limit must be between 1 and 128");
    const page = await this.sqlRequest<SQLNotificationPage>(
      `/db/v1/sql/connections/${connectionId}/notifications`,
      request,
      { ...options, maxResponseBytes: Math.min(options?.maxResponseBytes ?? 1 << 20, 1 << 20) }
    );
    const encoder = new TextEncoder();
    let bytes = 0;
    if (
      !page ||
      !Array.isArray(page.notifications) ||
      page.notifications.length > (request.limit ?? 128) ||
      typeof page.pending !== "boolean" ||
      (page.cursor !== undefined &&
        (typeof page.cursor !== "string" || !/^[0-9a-f]{20}$/.test(page.cursor))) ||
      (page.notifications.length > 0 && page.cursor === undefined)
    )
      throw new Error("Invalid SQL notification page");
    for (const event of page.notifications) {
      if (
        !event ||
        typeof event.channel !== "string" ||
        typeof event.payload !== "string" ||
        event.channel.includes("\0") ||
        event.payload.includes("\0") ||
        !Number.isInteger(event.sender_pid) ||
        event.sender_pid <= 0 ||
        event.sender_pid > 2147483647
      )
        throw new Error("Invalid SQL notification event");
      const channelBytes = encoder.encode(event.channel).length;
      const payloadBytes = encoder.encode(event.payload).length;
      bytes += channelBytes + payloadBytes;
      if (channelBytes < 1 || channelBytes > 63 || payloadBytes > 7999 || bytes > 65536)
        throw new Error("SQL notification page exceeds delivery bounds");
    }
    return page;
  }

  /** Close an idle SQL connection on its owner. Unknown mutation outcomes are never replayed. */
  async closeSQLConnection(connectionId: string, options?: WriteOptions): Promise<void> {
    if (!/^[0-9a-f]{32}$/.test(connectionId))
      throw new Error("SQL connection ID must be 32 lowercase hexadecimal characters");
    const data = await this.sqlRequest<Record<string, never>>(
      `/db/v1/sql/connections/${encodeURIComponent(connectionId)}`,
      undefined,
      options,
      "DELETE"
    );
    // Older servers serialized the empty acknowledgment as [] rather than {}.
    // Neither form carries data; reject nonempty or scalar acknowledgments.
    if (!data || typeof data !== "object" || Object.keys(data).length !== 0)
      throw new Error("Invalid SQL connection close response");
  }

  /** Read a durable SQL transaction receipt without retrying or replaying its mutation. */
  async getSQLTransactionOutcome(
    transactionId: string,
    options?: WriteOptions
  ): Promise<{
    transaction_id: string;
    disposition: components["schemas"]["TransactionSessionStatus"]["disposition"];
  }> {
    if (!/^[0-9a-f]{32}$/.test(transactionId))
      throw new Error("SQL transaction ID must be 32 lowercase hexadecimal characters");
    const data = await this.sqlRequest<components["schemas"]["TransactionSessionDetailsResponse"]>(
      `/db/v1/transactions/${transactionId}`,
      undefined,
      options,
      "GET"
    );
    if (
      !data ||
      data.transaction_id !== transactionId ||
      ![
        "active",
        "outcome_unknown",
        "committed",
        "committed_pending",
        "committed_repair_required",
        "aborted",
      ].includes(data.disposition)
    )
      throw new Error("Invalid SQL transaction outcome response");
    return { transaction_id: data.transaction_id, disposition: data.disposition };
  }

  /**
   * Bind a durable, owner-bound statement without executing it. The resource survives
   * transaction commit; keep its owner_node_id and expires_at_ms for routing and cleanup.
   * Creation is never retried or redirected automatically.
   */
  async prepareSQL(
    request: SQLPrepareRequest,
    options?: WriteOptions
  ): Promise<SQLPreparedResponse> {
    const data = await this.sqlRequest<SQLPreparedResponse>(
      "/db/v1/sql/prepared",
      request,
      options
    );
    if (
      !data ||
      typeof data.prepared_id !== "string" ||
      !data.prepared_id ||
      !Number.isSafeInteger(data.expires_at_ms) ||
      typeof data.owner_node_id !== "string" ||
      !/^[0-9]{1,20}$/.test(data.owner_node_id) ||
      !Array.isArray(data.parameter_types) ||
      !Array.isArray(data.columns)
    )
      throw new Error("Invalid prepared SQL response");
    return data;
  }

  /** Execute on the resource owner; reconcile ambiguous outcomes instead of replaying. */
  async executePreparedSQL(
    preparedId: string,
    request: SQLPreparedExecutionRequest = {},
    options?: WriteOptions
  ): Promise<SQLResponse> {
    if (!preparedId) throw new Error("Prepared SQL resource ID is required");
    return this.sqlResponse(
      await this.sqlRequest<SQLResponse>(
        `/db/v1/sql/prepared/${encodeURIComponent(preparedId)}/execute`,
        request,
        options
      )
    );
  }

  /** Release an owner-bound resource; connection-bound resources require their connection ID. */
  async closePreparedSQL(
    preparedId: string,
    options?: WriteOptions & { connectionId?: string }
  ): Promise<void> {
    if (!preparedId) throw new Error("Prepared SQL resource ID is required");
    if (options?.connectionId !== undefined && !/^[0-9a-fA-F]{32}$/.test(options.connectionId))
      throw new Error("SQL connection ID must be 32 hexadecimal characters");
    const data = await this.sqlRequest<Record<string, never>>(
      `/db/v1/sql/prepared/${encodeURIComponent(preparedId)}`,
      undefined,
      options,
      "DELETE",
      options?.connectionId !== undefined
        ? { "X-Antfly-SQL-Connection-Id": options.connectionId }
        : undefined
    );
    if (
      !data ||
      Array.isArray(data) ||
      typeof data !== "object" ||
      Object.keys(data).length !== 0
    ) {
      throw new Error("Invalid prepared SQL close response");
    }
  }

  /**
   * Global query operations
   */
  async query(
    request: GlobalQueryRequest,
    options?: QueryExecutionOptions
  ): Promise<QueryResult | undefined> {
    const data = await this.performQuery("/db/v1/query", request, undefined, options);
    // The global query returns QueryResponses, extract the first result
    return data?.responses?.[0];
  }

  /** Import bounded sequential batches. An error stops the import; committed
   * earlier batches remain committed. No automatic ambiguous-write retry occurs.
   */
  async writeSeries(
    table: string,
    timestamp: string,
    readings:
      | AsyncIterable<{ id: string; document: Record<string, unknown> }>
      | Iterable<{ id: string; document: Record<string, unknown> }>,
    options?: WriteOptions & {
      batchSize?: number;
      syncLevel?: BatchRequest["sync_level"];
      onBatch?: (outcome: BatchResult, submitted: number) => void | Promise<void>;
    }
  ) {
    const batchSize = options?.batchSize ?? 500;
    if (!Number.isInteger(batchSize) || batchSize < 1 || batchSize > 1000)
      throw new RangeError("batchSize must be 1–1000");
    let batch: { id: string; document: Record<string, unknown> }[] = [];
    let submitted = 0;
    let committedPendingBatches = 0;
    let repairRequiredBatches = 0;
    let lastOutcome: BatchResult | undefined;
    const state: { phase: "source" | "validation" | "submission" | "callback" | "aborted" } = {
      phase: "source",
    };
    let pendingIds: string[] = [];
    type Reading = { id: string; document: Record<string, unknown> };
    let iterator: AsyncIterator<Reading> | Iterator<Reading> | undefined;
    let sourceDone = false;
    const aborted = () => {
      state.phase = "aborted";
    };
    const checkAbort = () => {
      if (options?.signal?.aborted) {
        state.phase = "aborted";
        options.signal.throwIfAborted();
      }
    };
    const flush = async () => {
      if (!batch.length) return;
      checkAbort();
      state.phase = "validation";
      const request = { ...seriesBatch(batch, timestamp), sync_level: options?.syncLevel };
      state.phase = "submission";
      pendingIds = Object.keys(request.inserts ?? {});
      const outcome = await this.tables.batchWithOptions(table, request, options);
      submitted += batch.length;
      lastOutcome = outcome;
      if (outcome.status === "committed_pending") committedPendingBatches++;
      if (outcome.status === "committed_repair_required") repairRequiredBatches++;
      batch = [];
      pendingIds = [];
      state.phase = "callback";
      if (options?.onBatch)
        await waitForSeriesStep(
          () => options.onBatch!(outcome, submitted),
          options.signal,
          aborted
        );
      state.phase = "source";
    };
    try {
      checkAbort();
      const asyncIterator = (readings as AsyncIterable<Reading>)[Symbol.asyncIterator];
      const synchronous = asyncIterator == null;
      iterator = synchronous
        ? (readings as Iterable<Reading>)[Symbol.iterator]()
        : asyncIterator.call(readings);
      while (true) {
        checkAbort();
        const next = await waitForSeriesStep(() => iterator!.next(), options?.signal, aborted);
        if (next.done) {
          sourceDone = true;
          break;
        }
        // Match for-await's AsyncFromSyncIterator value unwrapping.
        const reading = synchronous
          ? await waitForSeriesStep(() => next.value, options?.signal, aborted)
          : next.value;
        batch.push(reading);
        checkAbort();
        if (batch.length === batchSize) await flush();
      }
      await flush();
    } catch (cause) {
      const failure = new SeriesImportError(submitted, pendingIds, cause, {
        phase: state.phase,
        bufferedIds:
          state.phase === "submission"
            ? []
            : batch.flatMap((reading) => {
                try {
                  const id = reading?.id;
                  return typeof id === "string" ? [id] : [];
                } catch {
                  return [];
                }
              }),
        mayHaveCommitted: state.phase === "submission",
        committedPendingBatches,
        repairRequiredBatches,
        lastOutcome,
      });
      if (iterator && !sourceDone) {
        try {
          // Invoke return even when next is still pending. An uncooperative
          // source may never finish closing; abort must still release the caller.
          const closing = Promise.resolve(iterator.return?.());
          if (options?.signal?.aborted) void closing.catch(() => {});
          else
            await waitForSeriesStep(
              () => closing,
              options?.signal,
              () => {}
            );
        } catch {
          // Iterator cleanup must not replace the original import failure.
        }
      }
      throw failure;
    }
    return { submitted, committedPendingBatches, repairRequiredBatches, lastOutcome };
  }

  /** Latest N for an explicit bounded selection of series, with four requests
   * in flight at most. Each result retains its independent snapshot cursor.
   */
  async latestSeries(
    request: Omit<SeriesRange, "dimensions"> & {
      table: string;
      series: Record<string, string>[];
      limit?: number;
    },
    options?: QueryExecutionOptions
  ) {
    if (request.series.length > 100) throw new RangeError("Select at most 100 series");
    // Validate the complete selection before starting any network work.
    const requests = request.series.map((dimensions) => seriesRead({ ...request, dimensions }));
    const results: QueryResult[] = new Array(requests.length);
    const stop = new AbortController();
    const signal = options?.signal ? AbortSignal.any([options.signal, stop.signal]) : stop.signal;
    signal.throwIfAborted();
    let next = 0;
    let failed = false;
    let failure: unknown;
    // Each worker absorbs its error so Promise.all joins every in-flight call.
    // The first failure closes admission and cancels siblings, preserving its cause.
    await Promise.all(
      Array.from({ length: Math.min(4, requests.length) }, async () => {
        while (!failed && next < requests.length) {
          try {
            signal.throwIfAborted();
            const index = next++;
            results[index] = this.requireSeriesResult(
              await this.query(requests[index]!, { ...options, signal })
            );
          } catch (cause) {
            if (!failed) {
              failed = true;
              failure = cause;
              stop.abort(cause);
            }
          }
        }
      })
    );
    if (failed) throw failure;
    signal.throwIfAborted();
    return results;
  }

  /** Query bucketed series using the ordinary JSON query and aggregation API. */
  async series(request: SeriesQueryOptions, options?: QueryExecutionOptions) {
    const result = this.requireSeriesResult(await this.query(seriesQuery(request), options));
    return { series: seriesResults(result, request.fill), result };
  }

  private requireSeriesResult(result: QueryResult | undefined): QueryResult {
    if (!result) throw new Error("Time-series query returned no result");
    if (result.error || (result.status !== undefined && result.status >= 400))
      throw new AntflyResponseError(
        `Time-series query failed (${result.status ?? "unknown"}): ${result.error ?? "unsuccessful query result"}`
      );
    return result;
  }

  /**
   * Execute multiple queries in a single request
   */
  async multiquery(requests: GlobalQueryRequest[]): Promise<QueryResponses | undefined> {
    for (const [index, request] of requests.entries()) validateGlobalQueryRequest(request, index);
    return this.performMultiquery("/db/v1/query", requests);
  }

  /**
   * Private helper for Retrieval Agent requests to handle streaming and non-streaming responses
   */
  private async performRetrievalAgent(
    request: RetrievalAgentRequest,
    callbacks?: RetrievalAgentStreamCallbacks,
    options?: QueryExecutionOptions
  ): Promise<RetrievalAgentResult | AbortController> {
    options?.signal?.throwIfAborted();
    const headers: Record<string, string> = {
      "Content-Type": "application/json",
      Accept: "text/event-stream, application/json",
    };

    // Add auth header if configured
    const authHeader = this.getAuthHeader();
    if (authHeader) {
      headers.Authorization = authHeader;
    }

    // Merge with any additional headers
    Object.assign(headers, this.config.headers);

    const abortController = new AbortController();
    const signal = options?.signal
      ? AbortSignal.any([abortController.signal, options.signal])
      : abortController.signal;
    const response = await this.admission.prepare(signal ?? undefined, (send) =>
      send(`${normalizeBaseUrl(this.config.baseUrl)}/db/v1/agents/retrieval`, {
        method: "POST",
        headers,
        body: JSON.stringify(request),
        signal,
      })
    );

    if (!response.ok) {
      const errorText = await response.text();
      let error: unknown = errorText;
      try {
        error = JSON.parse(errorText);
      } catch {
        // Older servers may return plain text.
      }
      throw queryError("Retrieval agent request failed", error, response);
    }

    if (!response.body) {
      throw new Error("Response body is null");
    }

    // Check content type to determine response format
    const contentType = response.headers.get("content-type") || "";
    const isJSON = contentType.includes("application/json");

    // Handle JSON response (non-streaming)
    if (isJSON) {
      const result = (await response.json()) as RetrievalAgentResult;
      signal.throwIfAborted();
      return result;
    }

    if (contentType.split(";", 1)[0]?.trim().toLowerCase() !== "text/event-stream") {
      await response.body.cancel();
      throw new Error("Retrieval agent returned an unsupported content type");
    }

    // A JSON caller must not leave an unexpected stream open.
    if (!callbacks) {
      await response.body.cancel();
      return abortController;
    }

    const stream = response.body;
    // The controller is returned immediately; terminal failures are delivered
    // through onError, including read errors, malformed frames, and early EOF.
    void (async () => {
      try {
        for await (const frame of parseSSEFrames(stream, "Retrieval agent")) {
          if (signal.aborted) return;
          switch (frame.event) {
            case "classification":
              callbacks.onClassification?.(JSON.parse(frame.data));
              break;
            case "reasoning":
              callbacks.onReasoning?.(JSON.parse(frame.data));
              break;
            case "hit":
              callbacks.onHit?.(JSON.parse(frame.data));
              break;
            case "generation":
              callbacks.onGeneration?.(JSON.parse(frame.data));
              break;
            case "context_management":
              callbacks.onContextManagement?.(JSON.parse(frame.data));
              break;
            case "step_started":
              callbacks.onStepStarted?.(JSON.parse(frame.data));
              break;
            case "step_progress":
              callbacks.onStepProgress?.(JSON.parse(frame.data));
              break;
            case "step_completed":
              callbacks.onStepCompleted?.(JSON.parse(frame.data));
              break;
            case "tool_mode":
              callbacks.onToolMode?.(JSON.parse(frame.data));
              break;
            case "followup":
              callbacks.onFollowup?.(JSON.parse(frame.data));
              break;
            case "eval":
              callbacks.onEvalResult?.(JSON.parse(frame.data));
              break;
            case "done": {
              const result = JSON.parse(frame.data);
              if (result === null || typeof result !== "object" || Array.isArray(result)) {
                throw new Error("Retrieval agent returned an invalid done result");
              }
              if (
                typeof result.generation_confidence === "number" &&
                typeof result.context_relevance === "number"
              ) {
                callbacks.onConfidence?.({
                  generation_confidence: result.generation_confidence,
                  context_relevance: result.context_relevance,
                });
              }
              callbacks.onDone?.(result);
              return;
            }
            case "error": {
              const parsed = JSON.parse(frame.data);
              if (isTransientCapacityError(parsed)) throw new InferenceCapacityError(parsed);
              const message =
                parsed !== null && typeof parsed === "object" && parsed.error
                  ? String(parsed.error)
                  : String(parsed);
              throw new Error(message);
            }
          }
        }
        throw new Error("Retrieval agent stream ended before done");
      } catch (error) {
        if (!signal.aborted) {
          const detail = error instanceof Error ? error : new Error(String(error));
          callbacks.onErrorDetail?.(detail);
          callbacks.onError?.(detail.message);
        }
      }
    })();

    return abortController;
  }

  /**
   * Run the retrieval agent and return one complete JSON result.
   *
   * Use streamRetrievalAgent when incremental events are required. Keeping the
   * two response modes separate avoids runtime shape checks on the result.
   */
  async retrievalAgent(
    request: RetrievalAgentRequest,
    callbacks?: undefined,
    options?: QueryExecutionOptions
  ): Promise<RetrievalAgentResult>;
  /**
   * @deprecated Use streamRetrievalAgent(request, callbacks). This overload is
   * retained for source compatibility and will be removed in a future major release.
   */
  async retrievalAgent(
    request: RetrievalAgentRequest,
    callbacks: RetrievalAgentStreamCallbacks,
    options?: QueryExecutionOptions
  ): Promise<AbortController>;
  async retrievalAgent(
    request: RetrievalAgentRequest,
    callbacks?: RetrievalAgentStreamCallbacks,
    options?: QueryExecutionOptions
  ): Promise<RetrievalAgentResult | AbortController> {
    if (callbacks) return this.streamRetrievalAgent(request, callbacks, options);
    const result = await this.performRetrievalAgent(
      { ...request, stream: false },
      undefined,
      options
    );
    if (result instanceof AbortController) {
      result.abort();
      throw new Error("Retrieval agent returned a stream for a JSON request");
    }
    return result;
  }

  /** Run the retrieval agent as an SSE stream. */
  async streamRetrievalAgent(
    request: RetrievalAgentRequest,
    callbacks: RetrievalAgentStreamCallbacks,
    options?: QueryExecutionOptions
  ): Promise<AbortController> {
    const result = await this.performRetrievalAgent(
      { ...request, stream: true },
      callbacks,
      options
    );
    if (result instanceof AbortController) return result;

    // A proxy or older server may still answer with JSON. Preserve the complete
    // result rather than dropping it, while keeping the streaming return shape.
    callbacks.onDone?.(result);
    return new AbortController();
  }

  /**
   * Private helper for Research Agent requests to handle streaming and non-streaming responses
   */
  private async performResearchAgent(
    request: ResearchAgentRequest,
    callbacks?: ResearchAgentStreamCallbacks,
    signal?: AbortSignal
  ): Promise<ResearchAgentResult | AbortController> {
    const headers: Record<string, string> = {
      "Content-Type": "application/json",
      Accept: "text/event-stream, application/json",
    };

    // Add auth header if configured
    const authHeader = this.getAuthHeader();
    if (authHeader) {
      headers.Authorization = authHeader;
    }

    // Merge with any additional headers
    Object.assign(headers, this.config.headers);

    const abortController = new AbortController();
    // A caller signal aborts the request too, including while it connects.
    if (signal) {
      if (signal.aborted) abortController.abort(signal.reason);
      else
        signal.addEventListener("abort", () => abortController.abort(signal.reason), {
          once: true,
        });
    }
    const response = await this.admission.prepare(abortController.signal ?? undefined, (send) =>
      send(`${normalizeBaseUrl(this.config.baseUrl)}/db/v1/agents/research`, {
        method: "POST",
        headers,
        body: JSON.stringify(request),
        signal: abortController.signal,
      })
    );

    if (!response.ok) {
      const errorText = await response.text();
      let error: unknown = errorText;
      try {
        error = JSON.parse(errorText);
      } catch {
        // Older servers may return plain text.
      }
      throw queryError("Research agent request failed", error, response);
    }

    if (!response.body) {
      throw new Error("Response body is null");
    }

    // Check content type to determine response format
    const contentType = response.headers.get("content-type") || "";
    const isJSON = contentType.includes("application/json");

    // Handle JSON response (non-streaming)
    if (isJSON) {
      const result = (await response.json()) as ResearchAgentResult;
      return result;
    }

    if (contentType.split(";", 1)[0]?.trim().toLowerCase() !== "text/event-stream") {
      await response.body.cancel();
      throw new Error("Research agent returned an unsupported content type");
    }

    // A JSON caller must not leave an unexpected stream open.
    if (!callbacks) {
      await response.body.cancel();
      return abortController;
    }

    const stream = response.body;
    // The controller is returned immediately; terminal failures are delivered
    // through onError, including read errors, malformed frames, and early EOF.
    void (async () => {
      try {
        for await (const frame of parseSSEFrames(stream, "Research agent")) {
          if (abortController.signal.aborted) return;
          switch (frame.event) {
            case "generation":
              callbacks.onGeneration?.(JSON.parse(frame.data));
              break;
            case "context_management":
              callbacks.onContextManagement?.(JSON.parse(frame.data));
              break;
            case "step_started":
              callbacks.onStepStarted?.(JSON.parse(frame.data));
              break;
            case "step_progress": {
              const progress = JSON.parse(frame.data) as { phase?: string } & Record<
                string,
                unknown
              >;
              switch (progress.phase) {
                case "plan":
                  callbacks.onPlan?.(progress as unknown as ResearchPlanProgress);
                  break;
                case "sub_question_started":
                  callbacks.onSubQuestionStarted?.(
                    progress as unknown as ResearchSubQuestionStartedProgress
                  );
                  break;
                case "finding":
                  callbacks.onFinding?.(progress as unknown as ResearchFinding);
                  break;
                case "reflection":
                  callbacks.onReflection?.(progress as unknown as ResearchReflection);
                  break;
                case "section":
                  callbacks.onSection?.(progress as unknown as ResearchSectionProgress);
                  break;
                case "verification":
                  callbacks.onVerification?.(progress as unknown as ResearchVerification);
                  break;
              }
              break;
            }
            case "step_completed":
              callbacks.onStepCompleted?.(JSON.parse(frame.data));
              break;
            case "done": {
              const result = JSON.parse(frame.data);
              if (
                result === null ||
                typeof result !== "object" ||
                Array.isArray(result) ||
                typeof result.status !== "string"
              ) {
                throw new Error("Research agent returned an invalid done result");
              }
              callbacks.onDone?.(result);
              return;
            }
            case "error": {
              const parsed = JSON.parse(frame.data);
              if (isTransientCapacityError(parsed)) throw new InferenceCapacityError(parsed);
              const message =
                parsed !== null && typeof parsed === "object" && parsed.error
                  ? String(parsed.error)
                  : String(parsed);
              throw new Error(message);
            }
          }
        }
        throw new Error("Research agent stream ended before done");
      } catch (error) {
        if (!abortController.signal.aborted) {
          const detail = error instanceof Error ? error : new Error(String(error));
          callbacks.onErrorDetail?.(detail);
          callbacks.onError?.(detail.message);
        }
      }
    })();

    return abortController;
  }

  /**
   * Run the research agent and return one complete JSON result.
   *
   * Use streamResearchAgent when incremental plan/finding/report events are
   * required. For runs that may exceed one request's wall-clock budget, use
   * startResearchJob/advanceResearchJob or the runResearchJob convenience.
   */
  async researchAgent(
    request: ResearchAgentRequest,
    options: { signal?: AbortSignal } = {}
  ): Promise<ResearchAgentResult> {
    const result = await this.performResearchAgent(
      { ...request, stream: false },
      undefined,
      options.signal
    );
    if (result instanceof AbortController) {
      result.abort();
      throw new Error("Research agent returned a stream for a JSON request");
    }
    return result;
  }

  /** Run the research agent as an SSE stream. */
  async streamResearchAgent(
    request: ResearchAgentRequest,
    callbacks: ResearchAgentStreamCallbacks,
    options: { signal?: AbortSignal } = {}
  ): Promise<AbortController> {
    const result = await this.performResearchAgent(
      { ...request, stream: true },
      callbacks,
      options.signal
    );
    if (result instanceof AbortController) return result;

    // A proxy or older server may still answer with JSON. Preserve the complete
    // result rather than dropping it, while keeping the streaming return shape.
    callbacks.onDone?.(result);
    return new AbortController();
  }

  /**
   * Start a durable research job. The job advances one bounded phase at a
   * time via advanceResearchJob and survives server restarts.
   */
  async startResearchJob(
    request: ResearchJobStartRequest,
    options?: Pick<RunResearchJobOptions, "signal">
  ): Promise<ResearchJob> {
    const { data, error } = await this.client.POST("/db/v1/agents/research/jobs", {
      body: request,
      signal: options?.signal,
    });
    if (error) {
      throw new Error(`Failed to start research job: ${apiErrorMessage(error)}`);
    }
    if (!data) throw new Error("Failed to start research job: unexpected empty response");
    return data;
  }

  /** Get a durable research job's current state and latest checkpointed result. */
  async getResearchJob(
    jobId: string,
    options?: Pick<RunResearchJobOptions, "signal">
  ): Promise<ResearchJob> {
    const { data, error } = await this.client.GET("/db/v1/agents/research/jobs/{jobId}", {
      params: { path: { jobId } },
      signal: options?.signal,
    });
    if (error) {
      throw new Error(`Failed to get research job: ${apiErrorMessage(error)}`);
    }
    if (!data) throw new Error("Failed to get research job: unexpected empty response");
    return data;
  }

  /**
   * Advance a durable research job by up to `request.max_phases` phases.
   * Throws ResearchJobAdvanceConflictError (409) when another advance call
   * currently holds the job's lease.
   */
  async advanceResearchJob(
    jobId: string,
    request?: ResearchJobAdvanceRequest,
    options?: Pick<RunResearchJobOptions, "signal">
  ): Promise<ResearchJob> {
    const { data, error, response } = await this.client.POST(
      "/db/v1/agents/research/jobs/{jobId}/advance",
      {
        params: { path: { jobId } },
        body: request,
        signal: options?.signal,
      }
    );
    if (error) {
      if (response?.status === 409) {
        const retryAfter = Number.parseInt(response.headers.get("Retry-After") ?? "", 10);
        const retryAfterSeconds =
          Number.isSafeInteger(retryAfter) && retryAfter > 0 ? retryAfter : undefined;
        throw new ResearchJobAdvanceConflictError(
          `Failed to advance research job: ${apiErrorMessage(error)}`,
          retryAfterSeconds
        );
      }
      throw new Error(`Failed to advance research job: ${apiErrorMessage(error)}`);
    }
    if (!data) throw new Error("Failed to advance research job: unexpected empty response");
    return data;
  }

  /** Cancel a durable research job. Returns the job unchanged if already terminal. */
  async cancelResearchJob(jobId: string): Promise<ResearchJob> {
    const { data, error } = await this.client.POST("/db/v1/agents/research/jobs/{jobId}/cancel", {
      params: { path: { jobId } },
    });
    if (error) {
      throw new Error(`Failed to cancel research job: ${apiErrorMessage(error)}`);
    }
    if (!data) throw new Error("Failed to cancel research job: unexpected empty response");
    return data;
  }

  /**
   * Start a durable research job and advance it until it reaches a terminal
   * state (succeeded, failed or cancelled). A 409 from a concurrent advance
   * is treated as "someone else is advancing": this waits Retry-After (or 1s)
   * and polls with getResearchJob instead of racing another advance call.
   */
  async runResearchJob(
    request: ResearchAgentRequest,
    options?: RunResearchJobOptions
  ): Promise<ResearchJob> {
    const advanceRequest: ResearchJobAdvanceRequest | undefined =
      options?.maxPhasesPerAdvance === undefined
        ? undefined
        : { max_phases: options.maxPhasesPerAdvance };

    options?.signal?.throwIfAborted();
    let job = await this.startResearchJob({ request }, options);
    options?.onJob?.(job);

    while (job.state === "queued" || job.state === "running") {
      options?.signal?.throwIfAborted();
      try {
        job = await this.advanceResearchJob(job.job_id, advanceRequest, options);
      } catch (error) {
        if (error instanceof ResearchJobAdvanceConflictError) {
          const delayMs = (error.retryAfterSeconds ?? 1) * 1000;
          await sleep(delayMs, options?.signal);
          job = await this.getResearchJob(job.job_id, options);
          options?.onJob?.(job);
          continue;
        }
        throw error;
      }
      options?.onJob?.(job);
    }

    return job;
  }

  /**
   * Chat Agent - Multi-turn conversational retrieval with message history management.
   * Wraps the retrieval agent with automatic message accumulation.
   * @param userMessage - The user's message for this turn
   * @param config - Chat configuration (generator, table, indexes, etc.)
   * @param history - Previous conversation messages (pass result.messages from prior turns)
   * @param callbacks - Optional streaming callbacks including chat-specific events
   * @returns For streaming: { abortController, messages } where messages resolves on completion
   *          and rejects on terminal stream errors, premature EOF, or abort.
   *          For non-streaming: { result, messages }
   */
  async chatAgent(
    userMessage: string,
    config: ChatAgentConfig,
    history: ChatMessage[] = [],
    callbacks?: ChatStreamCallbacks
  ): Promise<
    ChatAgentTurnResult | { abortController: AbortController; messages: Promise<ChatMessage[]> }
  > {
    // Build retrieval agent request with conversation history
    const request: RetrievalAgentRequest = {
      query: userMessage,
      ...answerRetrieval(config.table, userMessage, {
        ...config,
        maxInternalIterations:
          config.maxInternalIterations ?? (config.semanticIndexes?.length ? 5 : undefined),
      }),
      generator: config.generator,
      messages: [...history, { role: "user", content: userMessage }],
      stream: !!callbacks,
      agent_knowledge: config.agentKnowledge,
    };

    request.steps = config.steps ?? {
      generation: config.systemPrompt ? { system_prompt: config.systemPrompt } : {},
    };
    const generationRequested = request.steps.generation !== undefined;

    if (callbacks) {
      // Streaming mode: accumulate answer and emit chat-specific callbacks
      let answerText = "";
      let resolveMessages: (msgs: ChatMessage[]) => void;
      let rejectMessages: (error: Error) => void;
      let settled = false;
      let removeAbortListener = () => {};
      const messagesPromise = new Promise<ChatMessage[]>((resolve, reject) => {
        resolveMessages = resolve;
        rejectMessages = reject;
      });
      // A terminal frame can arrive before the turn handle reaches the caller.
      // Mark that early rejection handled while returning the original promise.
      void messagesPromise.catch(() => {});
      const failMessages = (error: Error) => {
        if (settled) return;
        settled = true;
        removeAbortListener();
        rejectMessages(error);
      };

      const wrappedCallbacks: RetrievalAgentStreamCallbacks = {
        ...callbacks,
        onGeneration: (chunk: string) => {
          answerText += chunk;
          callbacks.onGeneration?.(chunk);
        },
        onDone: (data) => {
          // The terminal result also covers JSON fallback and streams without
          // generation deltas. Prefer its complete answer and conversation.
          answerText = data.generation ?? answerText;
          if (generationRequested && data.status === "completed" && !answerText.trim()) {
            const error = new Error("Retrieval completed without generating an answer.");
            failMessages(error);
            callbacks.onErrorDetail?.(error);
            callbacks.onError?.(error.message);
            return;
          }
          const updatedMessages: ChatMessage[] = data.messages?.length
            ? data.messages
            : [
                ...history,
                { role: "user", content: userMessage },
                ...(answerText ? [{ role: "assistant" as const, content: answerText }] : []),
              ];
          settled = true;
          removeAbortListener();
          resolveMessages(updatedMessages);
          callbacks.onAssistantMessage?.(answerText);
          callbacks.onMessagesUpdated?.(updatedMessages);
          callbacks.onDone?.(data);
        },
        onErrorDetail: (error) => {
          failMessages(error);
          callbacks.onErrorDetail?.(error);
        },
      };

      const abortController = await this.streamRetrievalAgent(request, wrappedCallbacks);
      const { signal } = abortController;
      const onAbort = () =>
        failMessages(
          signal.reason instanceof Error
            ? signal.reason
            : new DOMException("Chat turn aborted", "AbortError")
        );
      if (signal.aborted) onAbort();
      else if (!settled) {
        signal.addEventListener("abort", onAbort, { once: true });
        removeAbortListener = () => signal.removeEventListener("abort", onAbort);
      }

      return { abortController, messages: messagesPromise };
    }

    // Non-streaming mode
    const result = await this.retrievalAgent(request);
    if (generationRequested && result.status === "completed" && !result.generation?.trim()) {
      throw new Error("Retrieval completed without generating an answer.");
    }

    // Use server-provided messages or build from response
    const updatedMessages: ChatMessage[] = result.messages?.length
      ? result.messages
      : [
          ...history,
          { role: "user", content: userMessage },
          ...(result.generation
            ? [{ role: "assistant" as const, content: result.generation }]
            : []),
        ];

    return { result, messages: updatedMessages };
  }

  /**
   * Query Builder Agent - Translates natural language into structured search queries
   * Uses an LLM to generate optimized Bleve queries from user intent
   * @param request - Query builder request with intent and optional table/schema context
   * @returns Promise with QueryBuilderResult containing the generated query, explanation, and confidence
   */
  async queryBuilderAgent(
    request: QueryBuilderRequest,
    options?: QueryExecutionOptions
  ): Promise<QueryBuilderResult> {
    const { data, error, response } = await this.client.POST("/db/v1/agents/query-builder", {
      body: request,
      ...(options?.signal ? { signal: options.signal } : {}),
    });
    if (error) throw queryError("Query builder agent failed", error, response);
    // biome-ignore lint/style/noNonNullAssertion: data is guaranteed defined after error check
    return data! as unknown as QueryBuilderResult;
  }

  /**
   * Perform a cross-table batch operation atomically.
   */
  async multiBatch(request: MultiBatchRequest): Promise<MultiBatchResult> {
    return this.multiBatchWithOptions(request);
  }

  /**
   * Perform a cross-table batch operation with request and response size bounds.
   */
  async multiBatchWithOptions(
    request: MultiBatchRequest,
    options?: WriteOptions
  ): Promise<MultiBatchResult> {
    const { data } = await this.requestBoundedJSON<MultiBatchResult>(
      "/db/v1/batch",
      request,
      options,
      "Multi-batch operation failed",
      "marshalling multi-batch request"
    );
    return data ?? {};
  }

  /**
   * Perform a stateless linear merge against a table.
   */
  async linearMerge(tableName: string, request: LinearMergeRequest): Promise<LinearMergeResult> {
    return this.linearMergeWithOptions(tableName, request);
  }

  /**
   * Perform a stateless linear merge with request and response size bounds.
   */
  async linearMergeWithOptions(
    tableName: string,
    request: LinearMergeRequest,
    options?: WriteOptions
  ): Promise<LinearMergeResult> {
    const { data } = await this.requestBoundedJSON<LinearMergeResult>(
      `/db/v1/tables/${encodeURIComponent(tableName)}/merge`,
      request,
      options,
      "Linear merge operation failed",
      "marshalling linear merge request"
    );
    if (!data) throw new Error("Linear merge operation failed: unexpected empty response");
    return data;
  }

  /**
   * Table operations
   */
  /** Named mappings from document tables and graph indexes to Cypher labels and types. */
  graphs = {
    execute: async (
      graphName: string,
      request: GraphQueryRequest,
      options: { signal?: AbortSignal } = {}
    ): Promise<GraphQueryResult> => {
      if (request.parameters !== undefined && request.typed_parameters !== undefined)
        throw new Error("Choose parameters or typed_parameters");
      const { parameters, ...body } = request;
      const { data, error, response } = await this.client.POST("/db/v1/graphs/{graphName}/query", {
        params: { path: { graphName } },
        body: {
          ...body,
          ...(parameters !== undefined
            ? { typed_parameters: encodeGraphParameter(parameters) }
            : {}),
        },
        signal: options.signal,
      });
      if (error) {
        const input = error as unknown as Record<string, unknown>;
        const raw = input.span as { start?: unknown; end?: unknown } | undefined;
        const span =
          raw &&
          typeof raw.start === "number" &&
          Number.isSafeInteger(raw.start) &&
          raw.start >= 0 &&
          typeof raw.end === "number" &&
          Number.isSafeInteger(raw.end) &&
          raw.end >= raw.start
            ? { start: raw.start, end: raw.end }
            : undefined;
        const writeOutcome = ["not_started", "aborted", "committed", "unknown"].includes(
          String(input.write_outcome)
        )
          ? (input.write_outcome as GraphDiagnostic["write_outcome"])
          : undefined;
        throw new GraphExecutionError(response.status, {
          code: typeof input.code === "string" ? input.code : "GraphExecutionFailed",
          message: apiErrorMessage(error),
          ...(span ? { span } : {}),
          ...(writeOutcome ? { write_outcome: writeOutcome } : {}),
        });
      }
      if (data === undefined || data.wire_version !== 1)
        throw new Error("Graph query returned an unsupported result format");
      return data as GraphQueryResult;
    },
    /** Inspect an admitted graph write after cancellation or a lost response. */
    writeStatus: async (
      transactionId: string,
      options: { signal?: AbortSignal } = {}
    ): Promise<GraphWriteStatus> => {
      if (!/^[0-9a-f]{32}$/i.test(transactionId))
        throw new Error("Invalid graph write transaction ID");
      const { data, error } = await this.client.GET("/db/v1/transactions/{transaction_id}/status", {
        params: { path: { transaction_id: transactionId } },
        signal: options.signal,
      });
      if (error) throw new Error(`Failed to inspect graph write: ${apiErrorMessage(error)}`);
      if (data === undefined) throw new Error("Failed to inspect graph write: empty response");
      return data;
    },
    list: async (): Promise<GraphCatalogEntry[]> => {
      const { data, error } = await this.client.GET("/db/v1/graphs");
      if (error) throw new Error(`Failed to list graphs: ${apiErrorMessage(error)}`);
      if (data === undefined) throw new Error("Failed to list graphs: empty response");
      return data;
    },
    get: async (graphName: string): Promise<GraphCatalogEntry> => {
      const { data, error } = await this.client.GET("/db/v1/graphs/{graphName}", {
        params: { path: { graphName } },
      });
      if (error) throw new Error(`Failed to get graph: ${apiErrorMessage(error)}`);
      if (data === undefined) throw new Error("Failed to get graph: empty response");
      return data;
    },
    create: async (
      graphName: string,
      definition: GraphDefinition
    ): Promise<GraphCatalogEntry | CommittedMutationOutcome> => {
      const { data, error } = await this.client.POST("/db/v1/graphs/{graphName}", {
        params: { path: { graphName } },
        body: definition,
      });
      if (error) throw new Error(`Failed to create graph: ${apiErrorMessage(error)}`);
      if (data === undefined) throw new Error("Failed to create graph: empty response");
      return data;
    },
    drop: async (graphName: string): Promise<CommittedMutationOutcome | undefined> => {
      const { data, error, response } = await this.client.DELETE("/db/v1/graphs/{graphName}", {
        params: { path: { graphName } },
      });
      if (error) throw new Error(`Failed to drop graph: ${apiErrorMessage(error)}`);
      if (response.status === 202) {
        if (!data) throw new Error("Failed to drop graph: empty pending response");
        return data;
      }
      return undefined;
    },
    update: async (
      graphName: string,
      expectedRevision: string,
      definition: GraphDefinition
    ): Promise<GraphCatalogEntry | CommittedMutationOutcome> => {
      const { data, error, response } = await this.client.PUT("/db/v1/graphs/{graphName}", {
        params: { path: { graphName } },
        body: { expected_revision: expectedRevision, definition },
      });
      if (response.status === 409)
        throw new Error("Graph definition changed; reload the catalog before saving your edits.");
      if (error) throw new Error(`Failed to update graph: ${apiErrorMessage(error)}`);
      if (data === undefined) throw new Error("Failed to update graph: empty response");
      return data;
    },
  };

  tables = {
    /** Observe an exact schema job without replaying DDL, including after a restart. */
    schemaPublication: async (
      tableName: string,
      token: string,
      options?: QueryExecutionOptions & { scope?: { database: string; namespace: string } }
    ): Promise<SchemaValidationStatus> => {
      if (token.length !== 182 || !/^[A-Za-z0-9_-]{182}$/.test(token))
        throw new Error("Invalid schema validation token");
      let prefix = "/db/v1";
      if (options?.scope) {
        prefix += `/databases/${encodeURIComponent(options.scope.database)}/namespaces/${encodeURIComponent(options.scope.namespace)}`;
      }
      const { data, status } = await this.requestBoundedJSON<SchemaValidationStatus>(
        `${prefix}/tables/${encodeURIComponent(tableName)}/schema/publication`,
        undefined,
        { signal: options?.signal, maxResponseBytes: 16 * 1024 },
        "Failed to observe schema validation",
        "Encoding schema validation",
        false,
        undefined,
        undefined,
        "GET",
        undefined,
        { "X-Antfly-Schema-Validation-Token": token }
      );
      if (
        status !== 200 ||
        !data ||
        data.schema_validation_token !== token ||
        !["admission_unknown", "pending", "succeeded", "failed", "canceled"].includes(data.state) ||
        !Number.isInteger(data.active_schema_version) ||
        data.active_schema_version < 0 ||
        data.active_schema_version > 0xffffffff ||
        (data.state === "succeeded" &&
          (data.phase !== "succeeded" ||
            !Number.isInteger(data.owner_count) ||
            (data.owner_count ?? 0) < 1 ||
            (data.owner_count ?? 0) > 4096 ||
            data.owner_count !== data.ready ||
            data.owner_count !== data.installed ||
            data.owner_count !== data.released))
      )
        throw new Error("Schema validation response identity or completion mismatch");
      return data;
    },
    /**
     * List all tables
     */
    list: async (params?: { prefix?: string; pattern?: string }): Promise<TableStatus[]> => {
      const { data, error, response } = await this.client.GET("/db/v1/tables", {
        params: params ? { query: params } : undefined,
      });
      const refused = refusal("Failed to list tables", error, response);
      if (refused) throw refused;
      if (data === undefined) {
        throw new Error(
          `Failed to list tables: HTTP ${response?.status ?? "unknown"} without table data`
        );
      }
      return data;
    },

    /**
     * Get table details and status
     */
    get: async (
      tableName: string,
      scope?: { database: string; namespace: string }
    ): Promise<Table | undefined> => {
      const { data, error, response } = scope
        ? await this.client.GET(
            "/db/v1/databases/{databaseName}/namespaces/{namespaceName}/tables/{tableName}",
            {
              params: {
                path: { tableName, databaseName: scope.database, namespaceName: scope.namespace },
              },
            }
          )
        : await this.client.GET("/db/v1/tables/{tableName}", {
            params: { path: { tableName } },
          });
      if (!response.ok)
        throw new AntflyHTTPError(
          `Failed to get table: ${apiErrorMessage(error)}`,
          response.status,
          error
        );
      return data;
    },

    /**
     * Create a new table
     */
    create: async (
      tableName: string,
      config: CreateTableRequest = {}
    ): Promise<Table | CommittedMutationOutcome> => {
      for (const [indexName, indexConfig] of Object.entries(config.indexes ?? {})) {
        try {
          validateCreateIndexRequestRelationships(indexConfig);
        } catch (error) {
          const detail = error instanceof Error ? error.message : String(error);
          throw new TypeError(`Invalid index ${JSON.stringify(indexName)}: ${detail}`);
        }
      }
      const { data, error, response } = await this.client.POST("/db/v1/tables/{tableName}", {
        params: { path: { tableName } },
        body: config,
      });
      if (error) {
        throw indexMutationError("Failed to create table", error, response);
      }
      if (!data) throw new Error("Failed to create table: unexpected empty response");
      return data;
    },

    /**
     * Drop a table
     */
    drop: async (tableName: string): Promise<true | CommittedMutationOutcome> => {
      const { data, error, response } = await this.client.DELETE("/db/v1/tables/{tableName}", {
        params: { path: { tableName } },
      });
      const refused = refusal("Failed to drop table", error, response);
      if (refused) throw refused;
      if (response.status === 202) {
        if (!data) throw new Error("Failed to drop table: unexpected empty pending response");
        return data as CommittedMutationOutcome;
      }
      return true;
    },

    /** Replace the complete schema for a table. */
    replaceSchema: async (
      tableName: string,
      config: TableSchema,
      options?: SchemaMutationOptions
    ): Promise<Table | CommittedMutationOutcome | RestoreJob> => {
      const { data, error, response } = await this.client.PUT("/db/v1/tables/{tableName}/schema", {
        ...schemaMutationParams(tableName, options),
        body: config,
      });
      const refused = refusal("Failed to replace table schema", error, response);
      if (refused) throw refused;
      if (!data) throw new Error("Failed to replace table schema: unexpected empty response");
      return data;
    },

    /** Apply an RFC 7396 JSON Merge Patch without replacing unrelated fields. */
    patchSchema: async (
      tableName: string,
      patch: Record<string, unknown>,
      options?: SchemaMutationOptions
    ): Promise<Table | CommittedMutationOutcome | RestoreJob> => {
      const { data, error } = await this.client.PATCH("/db/v1/tables/{tableName}/schema", {
        ...schemaMutationParams(tableName, options),
        body: patch,
      });
      if (error) throw new Error(`Failed to patch table schema: ${error.error}`);
      if (!data) throw new Error("Failed to patch table schema: unexpected empty response");
      return data;
    },

    /**
     * Query a specific table
     */
    query: async (
      tableName: string,
      request: TableQueryRequest,
      options?: QueryExecutionOptions
    ) => {
      return this.performQuery("/db/v1/tables/{tableName}/query", request, tableName, options);
    },

    /**
     * Execute multiple queries on a specific table
     */
    multiquery: async (tableName: string, requests: TableQueryRequest[]) => {
      return this.performMultiquery("/db/v1/tables/{tableName}/query", requests, tableName);
    },

    /**
     * Perform batch operations on a table
     */
    batch: async (tableName: string, request: BatchRequest): Promise<BatchResult> => {
      return this.tables.batchWithOptions(tableName, request);
    },

    /**
     * Perform batch operations on a table with request and response size bounds.
     */
    batchWithOptions: async (
      tableName: string,
      request: BatchRequest,
      options?: WriteOptions
    ): Promise<BatchResult> => {
      const { data } = await this.requestBoundedJSON<BatchResult>(
        `/db/v1/tables/${encodeURIComponent(tableName)}/batch`,
        request,
        options,
        "Batch operation failed",
        "marshalling batch request"
      );
      if (!data)
        throw new AntflyResponseError(
          "Batch operation failed: missing mutation outcome; do not blindly retry"
        );
      return data;
    },

    rows: {
      /** One bounded NDJSON page. Raw text preserves int64 cells for a lossless
       * JSON parser; ordinary JSON.parse would round integers above 2^53. */
      queryRaw: async (
        tableName: string,
        request: RelationalRowQueryRequest,
        signal?: AbortSignal
      ): Promise<string> => {
        const response = await this.admission.prepare(signal ?? undefined, (send) =>
          send(this.url(`/db/v1/tables/${encodeURIComponent(tableName)}/rows/query`), {
            method: "POST",
            headers: this.requestHeaders(),
            body: encodeBoundedJSON(request, DEFAULT_WRITE_MAX_REQUEST_BYTES, true),
            signal,
          })
        );
        const { text, truncated } = await readLimitedResponseText(
          response,
          response.ok ? 16 * 1024 * 1024 : MAX_ERROR_RESPONSE_BYTES
        );
        if (truncated) throw new Error("Relational row query exceeded its response byte limit");
        if (!response.ok)
          throw new Error(
            `Relational row query failed: ${response.status} ${apiErrorMessage(text)}`
          );
        return text;
      },

      /** Atomic schema- and version-conditional mutations; ambiguous results
       * are never retried automatically. */
      mutate: async (
        tableName: string,
        request: RelationalRowMutationRequest,
        options?: WriteOptions
      ): Promise<BatchResult> => {
        const { data } = await this.requestBoundedJSON<BatchResult>(
          `/db/v1/tables/${encodeURIComponent(tableName)}/rows/mutate`,
          request,
          options,
          "Relational mutation failed",
          "marshalling relational mutation",
          true
        );
        if (!data) throw new Error("Relational mutation returned no commit outcome");
        return data;
      },
    },

    constraints: {
      /** Start a durable constraint drain; acceptance is not publication. */
      retire: async (
        tableName: string,
        request: RelationalConstraintRetirementRequest,
        options?: WriteOptions
      ): Promise<RelationalConstraintRetryResponse> => {
        const { data: result } = await this.requestBoundedJSON<RelationalConstraintRetryResponse>(
          `/db/v1/tables/${encodeURIComponent(tableName)}/constraints/retire`,
          request,
          options,
          "Constraint retirement failed",
          "marshalling constraint retirement",
          true
        );
        if (result?.status !== "accepted")
          throw new Error("Constraint retirement returned no acceptance outcome");
        return result;
      },
      /** Admin repair preserves FK/UNIQUE checks; activation must be failed. */
      repair: async (
        tableName: string,
        request: RelationalRowMutationRequest,
        options?: WriteOptions
      ): Promise<BatchResult> => {
        const { data: result } = await this.requestBoundedJSON<BatchResult>(
          `/db/v1/tables/${encodeURIComponent(tableName)}/constraints/repair`,
          request,
          options,
          "Constraint repair failed",
          "marshalling constraint repair",
          true
        );
        if (!result) throw new Error("Constraint repair returned no commit outcome");
        return result;
      },
      /** Idempotently restart failed owners; inspect status for completion. */
      retry: async (
        tableName: string,
        request: RelationalConstraintRetryRequest,
        options?: WriteOptions
      ): Promise<RelationalConstraintRetryResponse> => {
        const { data: result } = await this.requestBoundedJSON<RelationalConstraintRetryResponse>(
          `/db/v1/tables/${encodeURIComponent(tableName)}/constraints/retry`,
          request,
          options,
          "Constraint retry failed",
          "marshalling constraint retry",
          true
        );
        if (!result) throw new Error("Constraint retry returned no acceptance outcome");
        return result;
      },
      /** Distributed UNIQUE/FK coverage; local CHECK validation is separate. */
      status: async (tableName: string): Promise<RelationalConstraintStatus> => {
        const { data, error } = await this.client.GET(
          "/db/v1/tables/{tableName}/constraints/status",
          {
            params: { path: { tableName } },
          }
        );
        if (error || !data) throw new Error(`Constraint status failed: ${apiErrorMessage(error)}`);
        return data;
      },
    },

    /**
     * Backup a table
     */
    backup: async (tableName: string, request: BackupRequest) => {
      const { data, error, response } = await this.client.POST("/db/v1/tables/{tableName}/backup", {
        params: { path: { tableName } },
        body: request,
      });
      const refused = refusal("Backup failed", error, response);
      if (refused) throw refused;
      if (!data) throw new AntflyResponseError("Backup failed: unexpected empty response");
      return data;
    },

    /**
     * Restore a table from backup
     */
    restore: async (
      tableName: string,
      request: RestoreRequest,
      options?: RestoreOptions
    ): Promise<RestoreJob> => {
      // Verify against the identity submitted even if the caller reuses the request.
      const body = { ...request };
      const policy = body.destination_primary_key_policy_id;
      const tablePin = body.table_manifest_sha256;
      if (
        policy !== undefined &&
        (typeof policy !== "string" || !/^[0-9a-f]{32}$/.test(policy) || policy === "0".repeat(32))
      ) {
        throw new TypeError("Invalid destination primary key policy ID");
      }
      if (tablePin !== undefined) {
        if (typeof tablePin !== "string" || !/^[0-9a-f]{64}$/.test(tablePin)) {
          throw new TypeError("Invalid table manifest SHA-256");
        }
        if (policy !== undefined) {
          throw new TypeError(
            "Table manifest SHA-256 cannot be combined with a destination key policy"
          );
        }
      }
      const pinned = policy !== undefined || tablePin !== undefined;
      const key = options?.idempotencyKey;
      const { data, error, response } = await this.client
        .POST("/db/v1/tables/{tableName}/restore", {
          params: { path: { tableName } },
          ...(key ? { headers: { "Idempotency-Key": key } } : {}),
          body,
        })
        .catch((cause: unknown) => {
          if (pinned && cause instanceof SyntaxError) {
            throw uncertainRestore("invalid restore job response");
          }
          throw cause;
        });
      const refused = refusal("Restore failed", error, response);
      if (refused) throw refused;
      if (data && (!validRestoreManifest(data) || data.table_manifest_sha256 !== tablePin)) {
        throw uncertainRestore("table manifest SHA-256 mismatch");
      }
      if (pinned) {
        if (response.status !== 202) throw uncertainRestore("unexpected restore status");
        verifyPinnedRestore(data, body, key);
      }
      if (!data) throw new Error("Restore failed: unexpected empty response");
      return data;
    },

    /**
     * Lookup a specific key in a table
     * @param tableName - Name of the table
     * @param key - Key of the record to lookup
     * @param options - Optional parameters
     * @param options.fields - Comma-separated list of fields to include (e.g., "title,author,metadata.tags")
     * @param options.decrypt - Request authorized protected fields on a managed document table.
     * Omit fields to request all protected fields allowed by the caller's roles.
     * @param options.filterQuery - Public managed fields only. Pass an object or raw JSON text.
     * @param options.scope - Explicit database and namespace for this read.
     */
    lookup: async (
      tableName: string,
      key: string,
      options?: {
        fields?: string;
        decrypt?: boolean;
        filterQuery?: LookupFilter;
        filter_query?: LookupFilter;
        scope?: { database: string; namespace: string };
      }
    ) => {
      const fields = options?.fields;
      const decrypt = options?.decrypt === true;
      const scope = options?.scope;
      if (scope !== undefined && (!scope?.database || !scope.namespace)) {
        throw new TypeError("Document lookup requires both database and namespace");
      }
      if (options?.filterQuery !== undefined && options.filter_query !== undefined) {
        throw new TypeError("Specify only one document filter");
      }
      const filter = encodeLookupFilter(
        options?.filterQuery !== undefined ? options.filterQuery : options?.filter_query
      );
      if (
        (decrypt || filter !== undefined) &&
        fields !== undefined &&
        (typeof fields !== "string" || fields.split(",").some((path) => !path.trim()))
      ) {
        throw new TypeError("Managed lookups require nonempty field paths");
      }
      const query =
        fields || decrypt || filter !== undefined
          ? {
              ...(fields && { fields }),
              ...(decrypt && { decrypt }),
              ...(filter !== undefined && { filter_query: filter }),
            }
          : undefined;
      const { data, error, response } = scope
        ? await this.client.GET(
            "/db/v1/databases/{databaseName}/namespaces/{namespaceName}/tables/{tableName}/documents/{key}",
            {
              params: {
                path: {
                  databaseName: scope.database,
                  namespaceName: scope.namespace,
                  tableName,
                  key,
                },
                query,
              },
            }
          )
        : await this.client.GET("/db/v1/tables/{tableName}/documents/{key}", {
            params: { path: { tableName, key }, query },
          });
      if (!response.ok)
        throw new AntflyHTTPError(
          `Key lookup failed: ${apiErrorMessage(error)}`,
          response?.status ?? 0,
          error
        );
      return data;
    },

    artifacts: {
      /**
       * List table-level generated artifact enrichment definitions.
       */
      listEnrichments: async (
        tableName: string,
        options?: QueryExecutionOptions
      ): Promise<TableArtifactEnrichmentList | undefined> => {
        const { data, error, response } = await this.client.GET(
          "/db/v1/tables/{tableName}/artifacts",
          {
            params: {
              path: { tableName },
            },
            ...(options?.signal ? { signal: options.signal } : {}),
          }
        );
        const refused = refusal("Failed to list artifact enrichments", error, response);
        if (refused) throw refused;
        return data;
      },

      /**
       * Register or replace a table-level generated artifact enrichment.
       */
      putEnrichment: async (
        tableName: string,
        artifactName: string,
        config: EnrichmentConfig
      ): Promise<unknown> => {
        const { data, error, response } = await this.client.PUT(
          "/db/v1/tables/{tableName}/artifacts/{artifactName}/enrichment",
          {
            params: {
              path: { tableName, artifactName },
            },
            body: config,
          }
        );
        const refused = refusal("Failed to put artifact enrichment", error, response);
        if (refused) throw refused;
        return data;
      },

      /**
       * Delete a table-level generated artifact enrichment.
       */
      deleteEnrichment: async (tableName: string, artifactName: string): Promise<unknown> => {
        const { data, error, response } = await this.client.DELETE(
          "/db/v1/tables/{tableName}/artifacts/{artifactName}/enrichment",
          {
            params: {
              path: { tableName, artifactName },
            },
          }
        );
        const refused = refusal("Failed to delete artifact enrichment", error, response);
        if (refused) throw refused;
        return data;
      },

      /**
       * List derived artifact manifests attached to a document.
       */
      list: async (
        tableName: string,
        key: string,
        detail: "summary" | "raw" = "summary",
        options?: QueryExecutionOptions
      ): Promise<DocumentArtifactManifestList | undefined> => {
        const { data, error, response } = await this.client.GET(
          "/db/v1/tables/{tableName}/documents/{key}/artifacts",
          {
            params: {
              path: { tableName, key },
              query: { detail },
            },
            ...(options?.signal ? { signal: options.signal } : {}),
          }
        );
        const refused = refusal("Failed to list document artifacts", error, response);
        if (refused) throw refused;
        return data;
      },

      /**
       * Get a single derived artifact manifest for a document.
       */
      get: async (
        tableName: string,
        key: string,
        artifactName: string,
        detail: "summary" | "raw" = "raw",
        options?: QueryExecutionOptions
      ): Promise<DocumentArtifactManifest | undefined> => {
        const { data, error, response } = await this.client.GET(
          "/db/v1/tables/{tableName}/documents/{key}/artifacts/{artifactName}",
          {
            params: {
              path: { tableName, key, artifactName },
              query: { detail },
            },
            ...(options?.signal ? { signal: options.signal } : {}),
          }
        );
        const refused = refusal("Failed to get document artifact", error, response);
        if (refused) throw refused;
        return data;
      },

      /**
       * Reprocess one derived artifact for one document.
       */
      reprocessDocument: async (
        tableName: string,
        key: string,
        artifactName: string
      ): Promise<DocumentArtifactReprocessResponse | undefined> => {
        const { data, error, response } = await this.client.POST(
          "/db/v1/tables/{tableName}/documents/{key}/artifacts/{artifactName}/reprocess",
          {
            params: {
              path: { tableName, key, artifactName },
            },
          }
        );
        const refused = refusal("Failed to reprocess document artifact", error, response);
        if (refused) throw refused;
        return data;
      },

      /**
       * Run one bounded table-wide reprocess pass for an artifact.
       */
      reprocessRange: async (
        tableName: string,
        artifactName: string,
        request: DocumentArtifactTableReprocessRequest = {}
      ): Promise<DocumentArtifactTableReprocessResponse | undefined> => {
        const { data, error, response } = await this.client.POST(
          "/db/v1/tables/{tableName}/artifacts/{artifactName}/reprocess",
          {
            params: {
              path: { tableName, artifactName },
            },
            body: request,
          }
        );
        const refused = refusal("Failed to reprocess table artifact range", error, response);
        if (refused) throw refused;
        return data;
      },

      /** Replace an artifact model binding. A requested reprocess job starts queued. */
      replaceModel: async (
        tableName: string,
        artifactName: string,
        request: ArtifactModelReplacement
      ): Promise<DocumentArtifactReprocessJob | undefined> => {
        const { data, error, response } = await this.client.PATCH(MODEL_REPLACEMENT_PATH, {
          params: { path: { tableName, artifactName } },
          body: request,
        });
        const refused = refusal("Failed to replace artifact model", error, response);
        if (refused) throw refused;
        return response.status === 202 ? (data as DocumentArtifactReprocessJob) : undefined;
      },

      /**
       * Start a durable table-wide artifact reprocess job.
       */
      startReprocessJob: async (
        tableName: string,
        artifactName: string,
        request: DocumentArtifactReprocessJobStartRequest = {}
      ): Promise<DocumentArtifactReprocessJob | undefined> => {
        const { data, error, response } = await this.client.POST(
          "/db/v1/tables/{tableName}/artifacts/{artifactName}/reprocess-jobs",
          {
            params: {
              path: { tableName, artifactName },
            },
            body: request,
          }
        );
        const refused = refusal("Failed to start artifact reprocess job", error, response);
        if (refused) throw refused;
        return data;
      },

      getReprocessJob: async (
        tableName: string,
        artifactName: string,
        jobId: string,
        options?: QueryExecutionOptions
      ): Promise<DocumentArtifactReprocessJob | undefined> => {
        const { data, error, response } = await this.client.GET(
          "/db/v1/tables/{tableName}/artifacts/{artifactName}/reprocess-jobs/{jobId}",
          {
            params: {
              path: { tableName, artifactName, jobId },
            },
            ...(options?.signal ? { signal: options.signal } : {}),
          }
        );
        const refused = refusal("Failed to load artifact reprocess job", error, response);
        if (refused) throw refused;
        return data;
      },

      advanceReprocessJob: async (
        tableName: string,
        artifactName: string,
        jobId: string
      ): Promise<DocumentArtifactReprocessJob | undefined> => {
        const { data, error, response } = await this.client.POST(
          "/db/v1/tables/{tableName}/artifacts/{artifactName}/reprocess-jobs/{jobId}/advance",
          {
            params: {
              path: { tableName, artifactName, jobId },
            },
          }
        );
        const refused = refusal("Failed to advance artifact reprocess job", error, response);
        if (refused) throw refused;
        return data;
      },

      cancelReprocessJob: async (
        tableName: string,
        artifactName: string,
        jobId: string
      ): Promise<DocumentArtifactReprocessJob | undefined> => {
        const { data, error, response } = await this.client.POST(
          "/db/v1/tables/{tableName}/artifacts/{artifactName}/reprocess-jobs/{jobId}/cancel",
          {
            params: {
              path: { tableName, artifactName, jobId },
            },
          }
        );
        const refused = refusal("Failed to cancel artifact reprocess job", error, response);
        if (refused) throw refused;
        return data;
      },
    },

    /**
     * Scan keys in a table within a key range
     * Returns documents as an async iterable, streaming results as NDJSON.
     * An optional signal cancels queue admission and pending response reads.
     * @param tableName - Name of the table
     * @param request - Scan request with optional key range, field projection, and filtering
     * @returns AsyncGenerator yielding documents with their keys
     */
    scan: (
      tableName: string,
      request?: ScanKeysRequest,
      options?: QueryExecutionOptions
    ): AsyncGenerator<{ _id: string; [key: string]: unknown }> => {
      const config = this.config;
      const admission = this.admission;
      const authHeader = this.getAuthHeader();

      async function* scanGenerator(): AsyncGenerator<{ _id: string; [key: string]: unknown }> {
        options?.signal?.throwIfAborted();
        const headers: Record<string, string> = {
          "Content-Type": "application/json",
          Accept: "application/x-ndjson",
        };

        // Add auth header if configured
        if (authHeader) {
          headers.Authorization = authHeader;
        }

        // Merge with any additional headers
        Object.assign(headers, config.headers);

        const response = await admission.prepare(options?.signal ?? undefined, (send) =>
          send(`${normalizeBaseUrl(config.baseUrl)}/db/v1/tables/${tableName}/documents`, {
            method: "POST",
            headers,
            body: JSON.stringify(request || {}),
            signal: options?.signal,
          })
        );

        if (!response.ok) {
          const errorText = await response.text();
          throw new Error(`Scan failed: ${response.status} ${errorText}`);
        }

        if (!response.body) {
          throw new Error("Response body is null");
        }

        const reader = response.body.getReader();
        const decoder = new TextDecoder();
        let buffer = "";

        try {
          while (true) {
            options?.signal?.throwIfAborted();
            const { done, value } = await reader.read();
            options?.signal?.throwIfAborted();
            if (done) break;

            buffer += decoder.decode(value, { stream: true });
            const lines = buffer.split("\n");
            buffer = lines.pop() || "";

            for (const line of lines) {
              if (line.trim()) {
                options?.signal?.throwIfAborted();
                yield JSON.parse(line);
              }
            }
          }

          // Handle any remaining content in buffer
          if (buffer.trim()) {
            options?.signal?.throwIfAborted();
            yield JSON.parse(buffer);
          }
        } finally {
          try {
            await reader.cancel();
          } catch {
            // Preserve the original parse/read error when cancellation fails.
          } finally {
            reader.releaseLock();
          }
        }
      }

      return scanGenerator();
    },

    /**
     * Scan keys in a table and collect all results into an array
     * Convenience method that consumes the scan AsyncGenerator
     * @param tableName - Name of the table
     * @param request - Scan request with optional key range, field projection, and filtering
     * @returns Promise with array of all matching documents
     */
    scanAll: async (
      tableName: string,
      request?: ScanKeysRequest,
      options?: QueryExecutionOptions
    ): Promise<Array<{ _id: string; [key: string]: unknown }>> => {
      const results: Array<{ _id: string; [key: string]: unknown }> = [];
      for await (const doc of this.tables.scan(tableName, request, options)) {
        results.push(doc);
      }
      return results;
    },
  };

  /**
   * Submit one cluster backup. Inspect status and the individual table results
   * before using the backup. A processed request can have an ambiguous outcome.
   */
  async clusterBackup(request: ClusterBackupRequest): Promise<ClusterBackupResponse> {
    const { data, error, response } = await this.client.POST("/db/v1/backup", { body: request });
    const refused = refusal("Cluster backup failed", error, response);
    if (refused) throw refused;
    if (
      !data ||
      data.backup_id !== request.backup_id ||
      !Array.isArray(data.tables) ||
      !["completed", "successful", "partial", "failed", "ambiguous"].includes(data.status)
    ) {
      throw new AntflyResponseError(
        "Invalid cluster backup response. Reconcile the backup ID before retrying."
      );
    }
    return data;
  }

  /** Durable cluster restore job operations. */
  restoreJobs = {
    startCluster: async (
      request: ClusterRestoreRequest,
      options?: RestoreOptions
    ): Promise<RestoreJob> => {
      const { data, error, response } = await this.client.POST("/db/v1/restore", {
        ...(options?.idempotencyKey
          ? { headers: { "Idempotency-Key": options.idempotencyKey } }
          : {}),
        body: request,
      });
      const refused = refusal("Cluster restore failed", error, response);
      if (refused) throw refused;
      if (!data) throw new Error("Cluster restore failed: unexpected empty response");
      if (data.table_manifest_sha256 !== undefined)
        throw uncertainRestore("unexpected cluster table manifest");
      return data;
    },

    /** Poll once and check the result against the original accepted job. */
    getProgress: async (initial: RestoreJob): Promise<RestoreJob> => {
      const accepted = { ...initial };
      checkRestoreProgress(accepted);
      const observed = await this.restoreJobs.get(accepted.job_id);
      verifyRestoreProgress(accepted, observed);
      return observed;
    },

    get: async (jobId: string): Promise<RestoreJob> => {
      const { data, error } = await this.client.GET("/db/v1/restore/jobs/{job_id}", {
        params: { path: { job_id: jobId } },
      });
      if (error) throw new Error(`Get restore job failed: ${error.error}`);
      if (!data) throw new Error("Get restore job failed: unexpected empty response");
      if (data.job_id !== jobId) throw new AntflyResponseError("Restore job ID mismatch");
      if (!validRestoreManifest(data))
        throw new AntflyResponseError("Invalid restore job manifest");
      return data;
    },

    list: async (options: RestoreJobListOptions = {}): Promise<RestoreJobPage> => {
      const { data, error } = await this.client.GET("/db/v1/restore/jobs", {
        params: { query: options },
      });
      if (error) throw new Error(`List restore jobs failed: ${error.error}`);
      if (!data) throw new Error("List restore jobs failed: unexpected empty response");
      if (!data.jobs.every(validRestoreManifest))
        throw new AntflyResponseError("Invalid restore job manifest");
      return data;
    },

    listAll: async (options: Omit<RestoreJobListOptions, "cursor"> = {}): Promise<RestoreJob[]> => {
      const jobs: RestoreJob[] = [];
      const seen = new Set<string>();
      let cursor: string | undefined;
      do {
        const page = await this.restoreJobs.list({ ...options, cursor });
        jobs.push(...page.jobs);
        cursor = page.next_cursor;
        if (cursor) {
          if (seen.has(cursor))
            throw new Error(`List restore jobs returned a repeated cursor: ${cursor}`);
          seen.add(cursor);
        }
      } while (cursor);
      return jobs;
    },

    cancel: async (jobId: string): Promise<RestoreJob> => {
      const { data, error } = await this.client.DELETE("/db/v1/restore/jobs/{job_id}", {
        params: { path: { job_id: jobId } },
      });
      if (error) throw new Error(`Cancel restore job failed: ${error.error}`);
      if (!data) throw new Error("Cancel restore job failed: unexpected empty response");
      if (data.job_id !== jobId) throw new AntflyResponseError("Restore job ID mismatch");
      if (!validRestoreManifest(data))
        throw new AntflyResponseError("Invalid restore job manifest");
      return data;
    },
  };

  /**
   * Index operations
   */
  private async maintainIndex(
    action: "retry" | "repair",
    tableName: string,
    indexName: string,
    request: IndexMaintenanceRequest,
    options?: QueryExecutionOptions
  ): Promise<IndexMaintenanceResponse> {
    const groups = validateIndexMaintenanceRequest(request);
    // Keep the submitted proof and its acknowledgement expectation stable even
    // when the caller reuses/mutates their request while awaiting this operation.
    const body = { ...request, owners: request.owners.map((owner) => ({ ...owner })) };
    const { data, status } = await this.requestBoundedJSON<IndexMaintenanceResponse>(
      `/db/v1/tables/${encodeURIComponent(tableName)}/indexes/${encodeURIComponent(indexName)}/${action}`,
      body,
      { signal: options?.signal, maxRequestBytes: 128 * 1024, maxResponseBytes: 32 * 1024 },
      `Failed to ${action} index; resubmit identical proofs after an ambiguous acknowledgement`,
      "Encoding index maintenance"
    );
    if (status !== 200)
      throw new Error(
        "Invalid index maintenance acknowledgement status; resubmit identical proofs"
      );
    return validateIndexMaintenanceResponse(data, groups);
  }

  resolvers = {
    list: async (tableName: string, options?: { signal?: AbortSignal }) => {
      const { data, error } = await this.client.GET("/db/v1/tables/{tableName}/resolvers", {
        signal: options?.signal,
        params: { path: { tableName } },
      });
      if (error) throw new Error(`listResolvers: ${error.error}`);
      if (!data) throw new Error("listResolvers: empty response");
      return data;
    },
    get: async (tableName: string, resolverName: string, options?: { signal?: AbortSignal }) => {
      const { data, error } = await this.client.GET(
        "/db/v1/tables/{tableName}/resolvers/{resolverName}",
        { signal: options?.signal, params: { path: { tableName, resolverName } } }
      );
      if (error) throw new Error(`getResolver: ${error.error}`);
      if (!data) throw new Error("getResolver: empty response");
      return data;
    },
    drop: async (tableName: string, resolverName: string, options?: { signal?: AbortSignal }) => {
      const { data, error } = await this.client.DELETE(
        "/db/v1/tables/{tableName}/resolvers/{resolverName}",
        { signal: options?.signal, params: { path: { tableName, resolverName } } }
      );
      if (error) throw new Error(`dropResolverIdentity: ${error.error}`);
      if (!data) throw new Error("dropResolverIdentity: empty response");
      return data;
    },
    render: async (
      tableName: string,
      resolverName: string,
      body: components["schemas"]["ResolverRenderRequest"],
      options?: { signal?: AbortSignal }
    ) => {
      const { data, error } = await this.client.POST(
        "/db/v1/tables/{tableName}/resolvers/{resolverName}:render",
        { signal: options?.signal, params: { path: { tableName, resolverName } }, body }
      );
      if (error) throw new Error(`renderResolverKey: ${error.error}`);
      if (!data) throw new Error("renderResolverKey: empty response");
      return data;
    },
    resolve: async (
      tableName: string,
      resolverName: string,
      body: components["schemas"]["ResolverResolveRequest"],
      options?: { signal?: AbortSignal }
    ) => {
      const { data, error } = await this.client.POST(
        "/db/v1/tables/{tableName}/resolvers/{resolverName}:resolve",
        { signal: options?.signal, params: { path: { tableName, resolverName } }, body }
      );
      if (error) throw new Error(`resolveResolverQuery: ${error.error}`);
      if (!data) throw new Error("resolveResolverQuery: empty response");
      return data;
    },
    namespace: async (
      tableName: string,
      resolverName: string,
      body: components["schemas"]["ResolverNamespaceRequest"],
      options?: { signal?: AbortSignal }
    ) => {
      const { data, error } = await this.client.POST(
        "/db/v1/tables/{tableName}/resolvers/{resolverName}:namespace",
        { signal: options?.signal, params: { path: { tableName, resolverName } }, body }
      );
      if (error) throw new Error(`setResolverNamespace: ${error.error}`);
      if (!data) throw new Error("setResolverNamespace: empty response");
      return data;
    },
    redirects: async (
      tableName: string,
      resolverName: string,
      options?: { signal?: AbortSignal }
    ) => {
      const { data, error } = await this.client.GET(
        "/db/v1/tables/{tableName}/resolvers/{resolverName}/redirects",
        { signal: options?.signal, params: { path: { tableName, resolverName } } }
      );
      if (error) throw new Error(`listResolverRedirects: ${error.error}`);
      if (!data) throw new Error("listResolverRedirects: empty response");
      return data;
    },
    merge: async (
      tableName: string,
      resolverName: string,
      body: components["schemas"]["ResolverMergeRequest"],
      options?: { signal?: AbortSignal }
    ) => {
      const { data, error } = await this.client.POST(
        "/db/v1/tables/{tableName}/resolvers/{resolverName}/redirects",
        { signal: options?.signal, params: { path: { tableName, resolverName } }, body }
      );
      if (error) throw new Error(`mergeResolverKeys: ${error.error}`);
      if (!data) throw new Error("mergeResolverKeys: empty response");
      return data;
    },
    unmerge: async (
      tableName: string,
      resolverName: string,
      key: string,
      body: components["schemas"]["ResolverUnmergeRequest"],
      query?: { pin_distinct?: boolean },
      options?: { signal?: AbortSignal }
    ) => {
      const { data, error } = await this.client.DELETE(
        "/db/v1/tables/{tableName}/resolvers/{resolverName}/redirects/{key}",
        { signal: options?.signal, params: { path: { tableName, resolverName, key }, query }, body }
      );
      if (error) throw new Error(`unmergeResolverKey: ${error.error}`);
      if (!data) throw new Error("unmergeResolverKey: empty response");
      return data;
    },
    suppressions: async (
      tableName: string,
      resolverName: string,
      options?: { signal?: AbortSignal }
    ) => {
      const { data, error } = await this.client.GET(
        "/db/v1/tables/{tableName}/resolvers/{resolverName}/suppressions",
        { signal: options?.signal, params: { path: { tableName, resolverName } } }
      );
      if (error) throw new Error(`listResolverSuppressions: ${error.error}`);
      if (!data) throw new Error("listResolverSuppressions: empty response");
      return data;
    },
    suppress: async (
      tableName: string,
      resolverName: string,
      body: components["schemas"]["ResolverSuppressionRequest"],
      options?: { signal?: AbortSignal }
    ) => {
      const { data, error } = await this.client.POST(
        "/db/v1/tables/{tableName}/resolvers/{resolverName}/suppressions",
        { signal: options?.signal, params: { path: { tableName, resolverName } }, body }
      );
      if (error) throw new Error(`suppressResolverKeys: ${error.error}`);
      if (!data) throw new Error("suppressResolverKeys: empty response");
      return data;
    },
    unsuppress: async (
      tableName: string,
      resolverName: string,
      key: string,
      body: components["schemas"]["ResolverUnmergeRequest"],
      options?: { signal?: AbortSignal }
    ) => {
      const { data, error } = await this.client.DELETE(
        "/db/v1/tables/{tableName}/resolvers/{resolverName}/suppressions/{key}",
        { signal: options?.signal, params: { path: { tableName, resolverName, key } }, body }
      );
      if (error) throw new Error(`unsuppressResolverKey: ${error.error}`);
      if (!data) throw new Error("unsuppressResolverKey: empty response");
      return data;
    },
    reviews: async (
      tableName: string,
      resolverName: string,
      query?: { cursor?: string; limit?: number },
      options?: { signal?: AbortSignal }
    ) => {
      const { data, error } = await this.client.GET(
        "/db/v1/tables/{tableName}/resolvers/{resolverName}/reviews",
        { signal: options?.signal, params: { path: { tableName, resolverName }, query } }
      );
      if (error) throw new Error(`listResolverReviews: ${error.error}`);
      if (!data) throw new Error("listResolverReviews: empty response");
      return data;
    },
    review: async (
      tableName: string,
      resolverName: string,
      reviewId: string,
      body: components["schemas"]["ResolverReviewDecision"],
      options?: { signal?: AbortSignal }
    ) => {
      const { data, error } = await this.client.POST(
        "/db/v1/tables/{tableName}/resolvers/{resolverName}/reviews/{reviewId}",
        { signal: options?.signal, params: { path: { tableName, resolverName, reviewId } }, body }
      );
      if (error) throw new Error(`reviewResolverMention: ${error.error}`);
      if (!data) throw new Error("reviewResolverMention: empty response");
      return data;
    },
  };

  curationProposals = {
    create: async (
      tableName: string,
      body: components["schemas"]["CurationProposalRequest"],
      options?: { signal?: AbortSignal }
    ) => {
      const { data, error } = await this.client.POST(
        "/db/v1/tables/{tableName}/curation/proposals",
        { signal: options?.signal, params: { path: { tableName } }, body }
      );
      if (error) throw new Error(`curationProposals.create: ${error.error}`);
      if (!data) throw new Error("curationProposals.create: empty response");
      return data;
    },
    list: async (
      tableName: string,
      query?: { state?: string; action?: string; cursor?: string; limit?: number },
      options?: { signal?: AbortSignal }
    ) => {
      const { data, error } = await this.client.GET(
        "/db/v1/tables/{tableName}/curation/proposals",
        { signal: options?.signal, params: { path: { tableName }, query } }
      );
      if (error) throw new Error(`curationProposals.list: ${error.error}`);
      if (!data) throw new Error("curationProposals.list: empty response");
      return data;
    },
    get: async (tableName: string, proposalId: string, options?: { signal?: AbortSignal }) => {
      const { data, error } = await this.client.GET(
        "/db/v1/tables/{tableName}/curation/proposals/{proposalId}",
        { signal: options?.signal, params: { path: { tableName, proposalId } } }
      );
      if (error) throw new Error(`curationProposals.get: ${error.error}`);
      if (!data) throw new Error("curationProposals.get: empty response");
      return data;
    },
    accept: async (
      tableName: string,
      proposalId: string,
      body: components["schemas"]["CurationProposalDecisionRequest"] = {},
      options?: { signal?: AbortSignal }
    ) => {
      const { data, error } = await this.client.POST(
        "/db/v1/tables/{tableName}/curation/proposals/{proposalId}:accept",
        { signal: options?.signal, params: { path: { tableName, proposalId } }, body }
      );
      if (error) throw new Error(`curationProposals.accept: ${error.error}`);
      if (!data) throw new Error("curationProposals.accept: empty response");
      return data;
    },
    reject: async (
      tableName: string,
      proposalId: string,
      body: components["schemas"]["CurationProposalDecisionRequest"] = {},
      options?: { signal?: AbortSignal }
    ) => {
      const { data, error } = await this.client.POST(
        "/db/v1/tables/{tableName}/curation/proposals/{proposalId}:reject",
        { signal: options?.signal, params: { path: { tableName, proposalId } }, body }
      );
      if (error) throw new Error(`curationProposals.reject: ${error.error}`);
      if (!data) throw new Error("curationProposals.reject: empty response");
      return data;
    },
  };

  entities = {
    distinct: async (
      tableName: string,
      key: string,
      body: components["schemas"]["EntityDistinctRequest"],
      options?: { signal?: AbortSignal }
    ) => {
      const { data, error } = await this.client.POST(
        "/db/v1/tables/{tableName}/entities/{key}:distinct",
        { signal: options?.signal, params: { path: { tableName, key } }, body }
      );
      if (error) throw new Error(`pinEntitiesDistinct: ${error.error}`);
      if (!data) throw new Error("pinEntitiesDistinct: empty response");
      return data;
    },
    progress: async (
      tableName: string,
      key: string,
      query?: { limit?: number; cursor?: string },
      options?: { signal?: AbortSignal }
    ) => {
      const { data, error } = await this.client.GET(
        "/db/v1/tables/{tableName}/entities/{key}/progress",
        { signal: options?.signal, params: { path: { tableName, key }, query } }
      );
      if (error) throw new Error(`listEntityResolverProgress: ${error.error}`);
      if (!data) throw new Error("listEntityResolverProgress: empty response");
      return data;
    },
    state: async (tableName: string, key: string, options?: { signal?: AbortSignal }) => {
      const { data, error } = await this.client.GET(
        "/db/v1/tables/{tableName}/entities/{key}/redirects",
        { signal: options?.signal, params: { path: { tableName, key } } }
      );
      if (error) throw new Error(`listEntityResolverState: ${error.error}`);
      if (!data) throw new Error("listEntityResolverState: empty response");
      return data;
    },
    merge: async (
      tableName: string,
      key: string,
      body: components["schemas"]["EntityMergeRequest"],
      options?: { signal?: AbortSignal }
    ) => {
      const { data, error } = await this.client.POST(
        "/db/v1/tables/{tableName}/entities/{key}:merge",
        { signal: options?.signal, params: { path: { tableName, key } }, body }
      );
      if (error) throw new Error(`mergeEntity: ${error.error}`);
      if (!data) throw new Error("mergeEntity: empty response");
      return data;
    },
    unmerge: async (
      tableName: string,
      key: string,
      body: components["schemas"]["ResolverUnmergeRequest"],
      options?: { signal?: AbortSignal }
    ) => {
      const { data, error } = await this.client.POST(
        "/db/v1/tables/{tableName}/entities/{key}:unmerge",
        { signal: options?.signal, params: { path: { tableName, key } }, body }
      );
      if (error) throw new Error(`unmergeEntity: ${error.error}`);
      if (!data) throw new Error("unmergeEntity: empty response");
      return data;
    },
    suppress: async (
      tableName: string,
      key: string,
      body: components["schemas"]["EntitySuppressRequest"],
      options?: { signal?: AbortSignal }
    ) => {
      const { data, error } = await this.client.POST(
        "/db/v1/tables/{tableName}/entities/{key}:suppress",
        { signal: options?.signal, params: { path: { tableName, key } }, body }
      );
      if (error) throw new Error(`suppressEntity: ${error.error}`);
      if (!data) throw new Error("suppressEntity: empty response");
      return data;
    },
    unsuppress: async (
      tableName: string,
      key: string,
      body: components["schemas"]["ResolverUnmergeRequest"],
      options?: { signal?: AbortSignal }
    ) => {
      const { data, error } = await this.client.POST(
        "/db/v1/tables/{tableName}/entities/{key}:unsuppress",
        { signal: options?.signal, params: { path: { tableName, key } }, body }
      );
      if (error) throw new Error(`unsuppressEntity: ${error.error}`);
      if (!data) throw new Error("unsuppressEntity: empty response");
      return data;
    },
  };

  namespaceResolvers = {
    list: async (
      databaseName: string,
      namespaceName: string,
      tableName: string,
      options?: { signal?: AbortSignal }
    ) => {
      const { data, error } = await this.client.GET(
        "/db/v1/databases/{databaseName}/namespaces/{namespaceName}/tables/{tableName}/resolvers",
        { signal: options?.signal, params: { path: { databaseName, namespaceName, tableName } } }
      );
      if (error) throw new Error(`listResolvers: ${error.error}`);
      if (!data) throw new Error("listResolvers: empty response");
      return data;
    },
    get: async (
      databaseName: string,
      namespaceName: string,
      tableName: string,
      resolverName: string,
      options?: { signal?: AbortSignal }
    ) => {
      const { data, error } = await this.client.GET(
        "/db/v1/databases/{databaseName}/namespaces/{namespaceName}/tables/{tableName}/resolvers/{resolverName}",
        {
          signal: options?.signal,
          params: { path: { databaseName, namespaceName, tableName, resolverName } },
        }
      );
      if (error) throw new Error(`getResolver: ${error.error}`);
      if (!data) throw new Error("getResolver: empty response");
      return data;
    },
    drop: async (
      databaseName: string,
      namespaceName: string,
      tableName: string,
      resolverName: string,
      options?: { signal?: AbortSignal }
    ) => {
      const { data, error } = await this.client.DELETE(
        "/db/v1/databases/{databaseName}/namespaces/{namespaceName}/tables/{tableName}/resolvers/{resolverName}",
        {
          signal: options?.signal,
          params: { path: { databaseName, namespaceName, tableName, resolverName } },
        }
      );
      if (error) throw new Error(`dropResolverIdentity: ${error.error}`);
      if (!data) throw new Error("dropResolverIdentity: empty response");
      return data;
    },
    render: async (
      databaseName: string,
      namespaceName: string,
      tableName: string,
      resolverName: string,
      body: components["schemas"]["ResolverRenderRequest"],
      options?: { signal?: AbortSignal }
    ) => {
      const { data, error } = await this.client.POST(
        "/db/v1/databases/{databaseName}/namespaces/{namespaceName}/tables/{tableName}/resolvers/{resolverName}:render",
        {
          signal: options?.signal,
          params: { path: { databaseName, namespaceName, tableName, resolverName } },
          body,
        }
      );
      if (error) throw new Error(`renderResolverKey: ${error.error}`);
      if (!data) throw new Error("renderResolverKey: empty response");
      return data;
    },
    resolve: async (
      databaseName: string,
      namespaceName: string,
      tableName: string,
      resolverName: string,
      body: components["schemas"]["ResolverResolveRequest"],
      options?: { signal?: AbortSignal }
    ) => {
      const { data, error } = await this.client.POST(
        "/db/v1/databases/{databaseName}/namespaces/{namespaceName}/tables/{tableName}/resolvers/{resolverName}:resolve",
        {
          signal: options?.signal,
          params: { path: { databaseName, namespaceName, tableName, resolverName } },
          body,
        }
      );
      if (error) throw new Error(`resolveResolverQuery: ${error.error}`);
      if (!data) throw new Error("resolveResolverQuery: empty response");
      return data;
    },
    namespace: async (
      databaseName: string,
      namespaceName: string,
      tableName: string,
      resolverName: string,
      body: components["schemas"]["ResolverNamespaceRequest"],
      options?: { signal?: AbortSignal }
    ) => {
      const { data, error } = await this.client.POST(
        "/db/v1/databases/{databaseName}/namespaces/{namespaceName}/tables/{tableName}/resolvers/{resolverName}:namespace",
        {
          signal: options?.signal,
          params: { path: { databaseName, namespaceName, tableName, resolverName } },
          body,
        }
      );
      if (error) throw new Error(`setResolverNamespace: ${error.error}`);
      if (!data) throw new Error("setResolverNamespace: empty response");
      return data;
    },
    redirects: async (
      databaseName: string,
      namespaceName: string,
      tableName: string,
      resolverName: string,
      options?: { signal?: AbortSignal }
    ) => {
      const { data, error } = await this.client.GET(
        "/db/v1/databases/{databaseName}/namespaces/{namespaceName}/tables/{tableName}/resolvers/{resolverName}/redirects",
        {
          signal: options?.signal,
          params: { path: { databaseName, namespaceName, tableName, resolverName } },
        }
      );
      if (error) throw new Error(`listResolverRedirects: ${error.error}`);
      if (!data) throw new Error("listResolverRedirects: empty response");
      return data;
    },
    merge: async (
      databaseName: string,
      namespaceName: string,
      tableName: string,
      resolverName: string,
      body: components["schemas"]["ResolverMergeRequest"],
      options?: { signal?: AbortSignal }
    ) => {
      const { data, error } = await this.client.POST(
        "/db/v1/databases/{databaseName}/namespaces/{namespaceName}/tables/{tableName}/resolvers/{resolverName}/redirects",
        {
          signal: options?.signal,
          params: { path: { databaseName, namespaceName, tableName, resolverName } },
          body,
        }
      );
      if (error) throw new Error(`mergeResolverKeys: ${error.error}`);
      if (!data) throw new Error("mergeResolverKeys: empty response");
      return data;
    },
    unmerge: async (
      databaseName: string,
      namespaceName: string,
      tableName: string,
      resolverName: string,
      key: string,
      body: components["schemas"]["ResolverUnmergeRequest"],
      query?: { pin_distinct?: boolean },
      options?: { signal?: AbortSignal }
    ) => {
      const { data, error } = await this.client.DELETE(
        "/db/v1/databases/{databaseName}/namespaces/{namespaceName}/tables/{tableName}/resolvers/{resolverName}/redirects/{key}",
        {
          signal: options?.signal,
          params: { path: { databaseName, namespaceName, tableName, resolverName, key }, query },
          body,
        }
      );
      if (error) throw new Error(`unmergeResolverKey: ${error.error}`);
      if (!data) throw new Error("unmergeResolverKey: empty response");
      return data;
    },
    suppressions: async (
      databaseName: string,
      namespaceName: string,
      tableName: string,
      resolverName: string,
      options?: { signal?: AbortSignal }
    ) => {
      const { data, error } = await this.client.GET(
        "/db/v1/databases/{databaseName}/namespaces/{namespaceName}/tables/{tableName}/resolvers/{resolverName}/suppressions",
        {
          signal: options?.signal,
          params: { path: { databaseName, namespaceName, tableName, resolverName } },
        }
      );
      if (error) throw new Error(`listResolverSuppressions: ${error.error}`);
      if (!data) throw new Error("listResolverSuppressions: empty response");
      return data;
    },
    suppress: async (
      databaseName: string,
      namespaceName: string,
      tableName: string,
      resolverName: string,
      body: components["schemas"]["ResolverSuppressionRequest"],
      options?: { signal?: AbortSignal }
    ) => {
      const { data, error } = await this.client.POST(
        "/db/v1/databases/{databaseName}/namespaces/{namespaceName}/tables/{tableName}/resolvers/{resolverName}/suppressions",
        {
          signal: options?.signal,
          params: { path: { databaseName, namespaceName, tableName, resolverName } },
          body,
        }
      );
      if (error) throw new Error(`suppressResolverKeys: ${error.error}`);
      if (!data) throw new Error("suppressResolverKeys: empty response");
      return data;
    },
    unsuppress: async (
      databaseName: string,
      namespaceName: string,
      tableName: string,
      resolverName: string,
      key: string,
      body: components["schemas"]["ResolverUnmergeRequest"],
      options?: { signal?: AbortSignal }
    ) => {
      const { data, error } = await this.client.DELETE(
        "/db/v1/databases/{databaseName}/namespaces/{namespaceName}/tables/{tableName}/resolvers/{resolverName}/suppressions/{key}",
        {
          signal: options?.signal,
          params: { path: { databaseName, namespaceName, tableName, resolverName, key } },
          body,
        }
      );
      if (error) throw new Error(`unsuppressResolverKey: ${error.error}`);
      if (!data) throw new Error("unsuppressResolverKey: empty response");
      return data;
    },
    reviews: async (
      databaseName: string,
      namespaceName: string,
      tableName: string,
      resolverName: string,
      query?: { cursor?: string; limit?: number },
      options?: { signal?: AbortSignal }
    ) => {
      const { data, error } = await this.client.GET(
        "/db/v1/databases/{databaseName}/namespaces/{namespaceName}/tables/{tableName}/resolvers/{resolverName}/reviews",
        {
          signal: options?.signal,
          params: { path: { databaseName, namespaceName, tableName, resolverName }, query },
        }
      );
      if (error) throw new Error(`listResolverReviews: ${error.error}`);
      if (!data) throw new Error("listResolverReviews: empty response");
      return data;
    },
    review: async (
      databaseName: string,
      namespaceName: string,
      tableName: string,
      resolverName: string,
      reviewId: string,
      body: components["schemas"]["ResolverReviewDecision"],
      options?: { signal?: AbortSignal }
    ) => {
      const { data, error } = await this.client.POST(
        "/db/v1/databases/{databaseName}/namespaces/{namespaceName}/tables/{tableName}/resolvers/{resolverName}/reviews/{reviewId}",
        {
          signal: options?.signal,
          params: { path: { databaseName, namespaceName, tableName, resolverName, reviewId } },
          body,
        }
      );
      if (error) throw new Error(`reviewResolverMention: ${error.error}`);
      if (!data) throw new Error("reviewResolverMention: empty response");
      return data;
    },
  };

  namespaceCurationProposals = {
    create: async (
      databaseName: string,
      namespaceName: string,
      tableName: string,
      body: components["schemas"]["CurationProposalRequest"],
      options?: { signal?: AbortSignal }
    ) => {
      const { data, error } = await this.client.POST(
        "/db/v1/databases/{databaseName}/namespaces/{namespaceName}/tables/{tableName}/curation/proposals",
        {
          signal: options?.signal,
          params: { path: { databaseName, namespaceName, tableName } },
          body,
        }
      );
      if (error) throw new Error(`namespaceCurationProposals.create: ${error.error}`);
      if (!data) throw new Error("namespaceCurationProposals.create: empty response");
      return data;
    },
    list: async (
      databaseName: string,
      namespaceName: string,
      tableName: string,
      query?: { state?: string; action?: string; cursor?: string; limit?: number },
      options?: { signal?: AbortSignal }
    ) => {
      const { data, error } = await this.client.GET(
        "/db/v1/databases/{databaseName}/namespaces/{namespaceName}/tables/{tableName}/curation/proposals",
        {
          signal: options?.signal,
          params: { path: { databaseName, namespaceName, tableName }, query },
        }
      );
      if (error) throw new Error(`namespaceCurationProposals.list: ${error.error}`);
      if (!data) throw new Error("namespaceCurationProposals.list: empty response");
      return data;
    },
    get: async (
      databaseName: string,
      namespaceName: string,
      tableName: string,
      proposalId: string,
      options?: { signal?: AbortSignal }
    ) => {
      const { data, error } = await this.client.GET(
        "/db/v1/databases/{databaseName}/namespaces/{namespaceName}/tables/{tableName}/curation/proposals/{proposalId}",
        {
          signal: options?.signal,
          params: { path: { databaseName, namespaceName, tableName, proposalId } },
        }
      );
      if (error) throw new Error(`namespaceCurationProposals.get: ${error.error}`);
      if (!data) throw new Error("namespaceCurationProposals.get: empty response");
      return data;
    },
    accept: async (
      databaseName: string,
      namespaceName: string,
      tableName: string,
      proposalId: string,
      body: components["schemas"]["CurationProposalDecisionRequest"] = {},
      options?: { signal?: AbortSignal }
    ) => {
      const { data, error } = await this.client.POST(
        "/db/v1/databases/{databaseName}/namespaces/{namespaceName}/tables/{tableName}/curation/proposals/{proposalId}:accept",
        {
          signal: options?.signal,
          params: { path: { databaseName, namespaceName, tableName, proposalId } },
          body,
        }
      );
      if (error) throw new Error(`namespaceCurationProposals.accept: ${error.error}`);
      if (!data) throw new Error("namespaceCurationProposals.accept: empty response");
      return data;
    },
    reject: async (
      databaseName: string,
      namespaceName: string,
      tableName: string,
      proposalId: string,
      body: components["schemas"]["CurationProposalDecisionRequest"] = {},
      options?: { signal?: AbortSignal }
    ) => {
      const { data, error } = await this.client.POST(
        "/db/v1/databases/{databaseName}/namespaces/{namespaceName}/tables/{tableName}/curation/proposals/{proposalId}:reject",
        {
          signal: options?.signal,
          params: { path: { databaseName, namespaceName, tableName, proposalId } },
          body,
        }
      );
      if (error) throw new Error(`namespaceCurationProposals.reject: ${error.error}`);
      if (!data) throw new Error("namespaceCurationProposals.reject: empty response");
      return data;
    },
  };

  namespaceEntities = {
    distinct: async (
      databaseName: string,
      namespaceName: string,
      tableName: string,
      key: string,
      body: components["schemas"]["EntityDistinctRequest"],
      options?: { signal?: AbortSignal }
    ) => {
      const { data, error } = await this.client.POST(
        "/db/v1/databases/{databaseName}/namespaces/{namespaceName}/tables/{tableName}/entities/{key}:distinct",
        {
          signal: options?.signal,
          params: { path: { databaseName, namespaceName, tableName, key } },
          body,
        }
      );
      if (error) throw new Error(`pinEntitiesDistinct: ${error.error}`);
      if (!data) throw new Error("pinEntitiesDistinct: empty response");
      return data;
    },
    progress: async (
      databaseName: string,
      namespaceName: string,
      tableName: string,
      key: string,
      query?: { limit?: number; cursor?: string },
      options?: { signal?: AbortSignal }
    ) => {
      const { data, error } = await this.client.GET(
        "/db/v1/databases/{databaseName}/namespaces/{namespaceName}/tables/{tableName}/entities/{key}/progress",
        {
          signal: options?.signal,
          params: { path: { databaseName, namespaceName, tableName, key }, query },
        }
      );
      if (error) throw new Error(`listEntityResolverProgress: ${error.error}`);
      if (!data) throw new Error("listEntityResolverProgress: empty response");
      return data;
    },
    state: async (
      databaseName: string,
      namespaceName: string,
      tableName: string,
      key: string,
      options?: { signal?: AbortSignal }
    ) => {
      const { data, error } = await this.client.GET(
        "/db/v1/databases/{databaseName}/namespaces/{namespaceName}/tables/{tableName}/entities/{key}/redirects",
        {
          signal: options?.signal,
          params: { path: { databaseName, namespaceName, tableName, key } },
        }
      );
      if (error) throw new Error(`listEntityResolverState: ${error.error}`);
      if (!data) throw new Error("listEntityResolverState: empty response");
      return data;
    },
    merge: async (
      databaseName: string,
      namespaceName: string,
      tableName: string,
      key: string,
      body: components["schemas"]["EntityMergeRequest"],
      options?: { signal?: AbortSignal }
    ) => {
      const { data, error } = await this.client.POST(
        "/db/v1/databases/{databaseName}/namespaces/{namespaceName}/tables/{tableName}/entities/{key}:merge",
        {
          signal: options?.signal,
          params: { path: { databaseName, namespaceName, tableName, key } },
          body,
        }
      );
      if (error) throw new Error(`mergeEntity: ${error.error}`);
      if (!data) throw new Error("mergeEntity: empty response");
      return data;
    },
    unmerge: async (
      databaseName: string,
      namespaceName: string,
      tableName: string,
      key: string,
      body: components["schemas"]["ResolverUnmergeRequest"],
      options?: { signal?: AbortSignal }
    ) => {
      const { data, error } = await this.client.POST(
        "/db/v1/databases/{databaseName}/namespaces/{namespaceName}/tables/{tableName}/entities/{key}:unmerge",
        {
          signal: options?.signal,
          params: { path: { databaseName, namespaceName, tableName, key } },
          body,
        }
      );
      if (error) throw new Error(`unmergeEntity: ${error.error}`);
      if (!data) throw new Error("unmergeEntity: empty response");
      return data;
    },
    suppress: async (
      databaseName: string,
      namespaceName: string,
      tableName: string,
      key: string,
      body: components["schemas"]["EntitySuppressRequest"],
      options?: { signal?: AbortSignal }
    ) => {
      const { data, error } = await this.client.POST(
        "/db/v1/databases/{databaseName}/namespaces/{namespaceName}/tables/{tableName}/entities/{key}:suppress",
        {
          signal: options?.signal,
          params: { path: { databaseName, namespaceName, tableName, key } },
          body,
        }
      );
      if (error) throw new Error(`suppressEntity: ${error.error}`);
      if (!data) throw new Error("suppressEntity: empty response");
      return data;
    },
    unsuppress: async (
      databaseName: string,
      namespaceName: string,
      tableName: string,
      key: string,
      body: components["schemas"]["ResolverUnmergeRequest"],
      options?: { signal?: AbortSignal }
    ) => {
      const { data, error } = await this.client.POST(
        "/db/v1/databases/{databaseName}/namespaces/{namespaceName}/tables/{tableName}/entities/{key}:unsuppress",
        {
          signal: options?.signal,
          params: { path: { databaseName, namespaceName, tableName, key } },
          body,
        }
      );
      if (error) throw new Error(`unsuppressEntity: ${error.error}`);
      if (!data) throw new Error("unsuppressEntity: empty response");
      return data;
    },
  };

  indexes: IndexOperations = {
    publication: async (tableName, indexName, token, options) => {
      if (token.length !== 171 || !/^[A-Za-z0-9_-]{171}$/.test(token))
        throw new Error("Invalid index publication token");
      let prefix = "/db/v1";
      if (options?.scope) {
        prefix += `/databases/${encodeURIComponent(options.scope.database)}/namespaces/${encodeURIComponent(options.scope.namespace)}`;
      }
      const { data, status } = await this.requestBoundedJSON<IndexPublicationStatus>(
        `${prefix}/tables/${encodeURIComponent(tableName)}/indexes/${encodeURIComponent(indexName)}/publication`,
        undefined,
        { signal: options?.signal, maxResponseBytes: 16 * 1024 },
        "Failed to observe index publication",
        "Encoding index publication",
        false,
        undefined,
        undefined,
        "GET",
        undefined,
        { "X-Antfly-Index-Publication-Token": token }
      );
      if (
        status !== 200 ||
        !data ||
        data.publication_token !== token ||
        data.index_name !== indexName ||
        data.index_type !== "relational" ||
        typeof data.replication_pending !== "boolean" ||
        !["admission_unknown", "pending", "published", "failed", "canceled"].includes(data.state) ||
        (data.replication_pending && data.state !== "admission_unknown")
      )
        throw new Error("Index publication response identity or confirmation mismatch");
      return data;
    },
    retry: (tableName, indexName, request, options) =>
      this.maintainIndex("retry", tableName, indexName, request, options),
    repair: (tableName, indexName, request, options) =>
      this.maintainIndex("repair", tableName, indexName, request, options),
    /**
     * List all indexes for a table
     */
    list: async (tableName: string, scope?: { database: string; namespace: string }) => {
      const { data, error, response } = scope
        ? await this.client.GET(
            "/db/v1/databases/{databaseName}/namespaces/{namespaceName}/tables/{tableName}/indexes",
            {
              params: {
                path: { tableName, databaseName: scope.database, namespaceName: scope.namespace },
              },
            }
          )
        : await this.client.GET("/db/v1/tables/{tableName}/indexes", {
            params: { path: { tableName } },
          });
      const refused = refusal("Failed to list indexes", error, response);
      if (refused) throw refused;
      if (!data) throw new Error("Failed to list indexes: unexpected empty response");
      return data;
    },

    /**
     * Get index details
     */
    get: async (tableName: string, indexName: string) => {
      const { data, error, response } = await this.client.GET(
        "/db/v1/tables/{tableName}/indexes/{indexName}",
        {
          params: { path: { tableName, indexName } },
        }
      );
      if (!response.ok)
        throw new AntflyHTTPError(
          `Failed to get index: ${apiErrorMessage(error)}`,
          response?.status ?? 0,
          error
        );
      if (!data) throw new Error("Failed to get index: unexpected empty response");
      return data;
    },

    /**
     * Create a new index
     */
    create: async (tableName: string, indexName: string, config: CreateIndexRequest) => {
      validateCreateIndexRequestRelationships(config);
      const { data, error, response } = await this.client.POST(
        "/db/v1/tables/{tableName}/indexes/{indexName}",
        {
          params: { path: { tableName, indexName } },
          body: config,
        }
      );
      if (error) {
        const detail = error as {
          code?: unknown;
          error?: unknown;
          message?: unknown;
          retryable?: unknown;
          retry_after_ms?: unknown;
        };
        if (
          response?.status === 429 &&
          detail.code === "storage_resource_exhausted" &&
          detail.retryable === true
        ) {
          const retryAfterHeader = response.headers.get("Retry-After");
          const parsedRetryAfter =
            retryAfterHeader && /^[1-9]\d*$/.test(retryAfterHeader)
              ? Number(retryAfterHeader)
              : NaN;
          const retryAfterSeconds =
            Number.isFinite(parsedRetryAfter) && parsedRetryAfter > 0
              ? parsedRetryAfter
              : undefined;
          const retryAfterMs =
            typeof detail.retry_after_ms === "number" &&
            Number.isFinite(detail.retry_after_ms) &&
            detail.retry_after_ms > 0
              ? detail.retry_after_ms
              : (retryAfterSeconds ?? 0) * 1000;
          const message =
            typeof detail.message === "string" && detail.message
              ? detail.message
              : "storage capacity is temporarily exhausted";
          throw new StorageResourceExhaustedError(message, retryAfterMs, retryAfterSeconds);
        }
        throw indexMutationError("Failed to create index", error, response);
      }
      if (!data) throw new Error("Failed to create index: unexpected empty response");
      return data;
    },

    /**
     * Drop an index
     */
    drop: async (tableName: string, indexName: string) => {
      const { error, response } = await this.client.DELETE(
        "/db/v1/tables/{tableName}/indexes/{indexName}",
        {
          params: { path: { tableName, indexName } },
        }
      );
      const refused = refusal("Failed to drop index", error, response);
      if (refused) throw refused;
      return true;
    },
  };

  /**
   * User management operations
   */
  users: UserOperations = {
    /**
     * Get current authenticated user
     */
    getCurrentUser: async () => {
      const { data, error } = await this.client.GET("/auth/v1/me");
      if (error) throw new Error(`Failed to get current user: ${error.error}`);
      return data;
    },

    /**
     * List all users
     */
    list: async () => {
      const { data, error } = await this.client.GET("/auth/v1/users");
      if (error) throw new Error(`Failed to list users: ${error.error}`);
      return data;
    },

    /**
     * Get user details
     */
    get: async (userName: string) => {
      const { data, error } = await this.client.GET("/auth/v1/users/{userName}", {
        params: { path: { userName } },
      });
      if (error) throw new Error(`Failed to get user: ${error.error}`);
      return data;
    },

    /**
     * Create a new user
     */
    create: async (userName: string, request: CreateUserRequest) => {
      const { data, error } = await this.client.POST("/auth/v1/users/{userName}", {
        params: { path: { userName } },
        body: request,
      });
      if (error) throw new Error(`Failed to create user: ${error.error}`);
      return data;
    },

    /**
     * Delete a user
     */
    delete: async (userName: string) => {
      const { error } = await this.client.DELETE("/auth/v1/users/{userName}", {
        params: { path: { userName } },
      });
      if (error) throw new Error(`Failed to delete user: ${error.error}`);
      return true;
    },

    /**
     * Update user password
     */
    updatePassword: async (userName: string, newPassword: string) => {
      const { data, error } = await this.client.PUT("/auth/v1/users/{userName}/password", {
        params: { path: { userName } },
        body: { new_password: newPassword },
      });
      if (error) throw new Error(`Failed to update password: ${error.error}`);
      return data;
    },

    /**
     * Get user permissions
     */
    getPermissions: async (userName: string) => {
      const { data, error } = await this.client.GET("/auth/v1/users/{userName}/permissions", {
        params: { path: { userName } },
      });
      if (error) throw new Error(`Failed to get permissions: ${error.error}`);
      return data;
    },

    /**
     * Add permission to user
     */
    addPermission: async (userName: string, permission: Permission) => {
      const { data, error } = await this.client.POST("/auth/v1/users/{userName}/permissions", {
        params: { path: { userName } },
        body: permission,
      });
      if (error) throw new Error(`Failed to add permission: ${error.error}`);
      return data;
    },

    /**
     * Remove permission from user
     */
    removePermission: async (userName: string, resource: string, resourceType: ResourceType) => {
      const { error } = await this.client.DELETE("/auth/v1/users/{userName}/permissions", {
        params: {
          path: { userName },
          query: { resource, resourceType },
        },
      });
      if (error) throw new Error(`Failed to remove permission: ${error.error}`);
      return true;
    },
  };

  /**
   * Standalone evaluation for testing evaluators without running a query.
   * Evaluates a generated output against ground truth using LLM-as-judge metrics.
   * @param request - Eval request with evaluators, judge config, query, output, and ground truth
   * @returns Evaluation result with scores for each evaluator
   */
  async evaluate(
    request: import("./types.js").EvalRequest
  ): Promise<import("./types.js").EvalResult> {
    const { data, error } = await this.client.POST("/db/v1/eval", {
      body: request,
    });
    if (error) throw new Error(`Evaluation failed: ${error.error}`);
    return data;
  }

  /**
   * Get the underlying OpenAPI client for advanced use cases
   */
  getRawClient() {
    return this.client;
  }
}

export function normalizeBaseUrl(baseUrl: string): string {
  return baseUrl
    .trim()
    .replace(/\/$/, "")
    .replace(/\/db\/v1$/, "")
    .replace(/\/auth\/v1$/, "")
    .replace(/\/ai\/v1$/, "");
}

/** Machine-readable personal connection errors, without upstream token responses. */
export class ChatGPTConnectionError extends Error {
  constructor(
    public readonly status: number,
    public readonly code: string
  ) {
    super(code);
    this.name = "ChatGPTConnectionError";
  }
}

export type InferenceGatewayOperation =
  | "chat/completions"
  | "decisions"
  | "embeddings"
  | "embed"
  | "rerank"
  | "chunk"
  | "read"
  | "extract"
  | "rewrite"
  | "dictate"
  | "synthesize"
  | "predict"
  | "generate"
  | "generate/batch";
export interface InferenceGatewayModel {
  id: string;
  object: "model";
  task?: string;
  /** Known supported tasks; task is omitted when discovery is ambiguous. */
  tasks?: string[];
  connection?: string;
  backend_model?: string;
  availability?: string;
  freshness?: string;
  gateway_capabilities?: Record<string, "supported" | "unsupported" | "unknown">;
  /** False when public inference is disabled: the model is installed, but calls return 403. */
  invocable?: boolean;
}
export interface InferenceGatewayCatalog {
  /** Deployment policy; omitted by servers predating public inference controls. */
  public_inference_enabled?: boolean;
  object: "list";
  data: InferenceGatewayModel[];
  [group: string]: unknown;
}

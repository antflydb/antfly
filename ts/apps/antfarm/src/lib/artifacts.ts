/**
 * How an artifact reads on its pages: its addresses, its requests, its
 * status, and what to say when a request fails. An artifact is what the
 * server builds from one document (its extracted text, its chunks, its
 * embeddings). Artifacts, Artifact and Reprocess table all describe an
 * artifact with what is here.
 */

import { humanize, type StatusValue } from "@antfly/design-system/console";
import type {
  DocumentArtifactManifest,
  DocumentArtifactReprocessJob,
  DocumentArtifactTableReprocessRequest,
  DocumentArtifactTableReprocessResponse,
} from "@antfly/sdk";
import { sharedRequestError, statusOfError } from "@/lib/api-request";
import { tablePagePath, tablePath } from "@/lib/routes";
import { type HasPermission, type TablesApi, tableQueryKey } from "@/lib/tables";

export type Artifact = DocumentArtifactManifest;
export type ReprocessJob = DocumentArtifactReprocessJob;
export type ReprocessPass = DocumentArtifactTableReprocessResponse;

// Addresses.

/**
 * Artifacts, with the document whose artifacts are looked up when a key is
 * given, in the view given. The table is the first view and needs no word.
 */
export function artifactsPath(table: string, key?: string, view?: string): string {
  const path = tablePagePath(table, "artifacts");
  const params = new URLSearchParams();
  if (key) params.set("key", key);
  if (view && view !== "table") params.set("view", view);
  const query = params.toString();
  return query ? `${path}?${query}` : path;
}

/** One artifact of one document. */
export function artifactPath(table: string, key: string, artifact: string): string {
  return `${tablePath(table)}/documents/${encodeURIComponent(key)}/artifacts/${encodeURIComponent(artifact)}`;
}

/** Reprocess table, with the job it shows when one is given. */
export function reprocessTablePath(table: string, job?: { artifact: string; id: string }): string {
  const path = tablePagePath(table, "reprocess");
  return job ? `${path}?${new URLSearchParams({ artifact: job.artifact, job: job.id })}` : path;
}

// Requests.

/** The key the artifacts of one document are kept under in the query cache. */
export function artifactsQueryKey(apiUrl: string, table: string, key: string) {
  return [...tableQueryKey(apiUrl, table), "artifacts", key] as const;
}

export function artifactQueryKey(apiUrl: string, table: string, key: string, artifact: string) {
  return [...artifactsQueryKey(apiUrl, table, key), artifact] as const;
}

export function reprocessJobQueryKey(apiUrl: string, table: string, artifact: string, id: string) {
  return [...tableQueryKey(apiUrl, table), "reprocess-jobs", artifact, id] as const;
}

/** The artifacts of one document, and the answer they came in. */
export interface ArtifactList {
  /** By name. A document with none has an empty list. */
  artifacts: Artifact[];
  /** The whole answer, as JSON. */
  json: string;
}

/** The artifacts built from one document. */
export async function listArtifacts(
  api: TablesApi,
  table: string,
  key: string,
  signal?: AbortSignal
): Promise<ArtifactList> {
  const list = await api.client.tables.artifacts.list(table, key, "summary", { signal });
  return {
    artifacts: [...(list?.artifacts ?? [])].sort((a, b) =>
      a.artifact_name.localeCompare(b.artifact_name)
    ),
    json: JSON.stringify(list ?? null, null, 2),
  };
}

/** The request that looks up the artifacts of one document, as one line. */
export function artifactsRequestLine(table: string, key: string): string {
  return `GET /db/v1/tables/${encodeURIComponent(table)}/documents/${encodeURIComponent(key)}/artifacts?detail=summary`;
}

/**
 * One artifact of one document, or null when the document has no such
 * artifact. `raw` asks for the manifest as the server keeps it, which the
 * server gives to a person with the Admin permission on the table.
 */
export async function getArtifact(
  api: TablesApi,
  table: string,
  key: string,
  artifact: string,
  raw: boolean,
  signal?: AbortSignal
): Promise<Artifact | null> {
  try {
    return (
      (await api.client.tables.artifacts.get(table, key, artifact, raw ? "raw" : "summary", {
        signal,
      })) ?? null
    );
  } catch (cause) {
    if (statusOfError(cause) === 404) return null;
    throw cause;
  }
}

/** Asks the server to build one artifact of one document again. */
export function reprocessArtifact(
  api: TablesApi,
  table: string,
  key: string,
  artifact: string
): Promise<unknown> {
  return api.client.tables.artifacts.reprocessDocument(table, key, artifact);
}

/** What part of a table is reprocessed. */
export interface ReprocessRange {
  /** Documents after this key. Empty starts at the first document. */
  fromKey: string;
  /** Documents up to and including this key. Empty ends at the last document. */
  toKey: string;
  /** The most documents one pass reads from each shard. */
  limit: number | null;
}

function rangeBody(range: ReprocessRange): DocumentArtifactTableReprocessRequest {
  return {
    ...(range.fromKey.trim() ? { from_key: range.fromKey.trim() } : {}),
    ...(range.toKey.trim() ? { to_key: range.toKey.trim() } : {}),
    ...(range.limit ? { limit: range.limit } : {}),
  };
}

/** The answer a request about reprocessing must carry. */
function answered<T>(answer: T | undefined): T {
  if (answer === undefined) throw new Error("The server answered without a body.");
  return answer;
}

/** Runs one pass over the range, which stops at the pass limit. */
export async function runReprocessPass(
  api: TablesApi,
  table: string,
  artifact: string,
  range: ReprocessRange
): Promise<ReprocessPass> {
  return answered(
    await api.client.tables.artifacts.reprocessRange(table, artifact, rangeBody(range))
  );
}

/** Starts a job that reprocesses the range until it is done, and runs its first pass. */
export async function startReprocessJob(
  api: TablesApi,
  table: string,
  artifact: string,
  range: ReprocessRange
): Promise<ReprocessJob> {
  return answered(
    await api.client.tables.artifacts.startReprocessJob(table, artifact, {
      ...rangeBody(range),
      advance: true,
    })
  );
}

/** One reprocess job, or null when the server has no such job. */
export async function getReprocessJob(
  api: TablesApi,
  table: string,
  artifact: string,
  id: string,
  signal?: AbortSignal
): Promise<ReprocessJob | null> {
  try {
    return (
      (await api.client.tables.artifacts.getReprocessJob(table, artifact, id, { signal })) ?? null
    );
  } catch (cause) {
    if (statusOfError(cause) === 404) return null;
    throw cause;
  }
}

/** Runs the next pass of a job. */
export async function advanceReprocessJob(
  api: TablesApi,
  table: string,
  artifact: string,
  id: string
): Promise<ReprocessJob> {
  return answered(await api.client.tables.artifacts.advanceReprocessJob(table, artifact, id));
}

/** Stops a job. What it has reprocessed stays reprocessed. */
export async function cancelReprocessJob(
  api: TablesApi,
  table: string,
  artifact: string,
  id: string
): Promise<ReprocessJob> {
  return answered(await api.client.tables.artifacts.cancelReprocessJob(table, artifact, id));
}

// How an artifact reads.

/** Where an artifact is: Failed, Unsupported, Merging while its parts are joined, and Ready. */
export function artifactStatus(
  artifact: Pick<Artifact, "last_error_code" | "unsupported_reason" | "merge_status">
): StatusValue {
  if (artifact.last_error_code) return { kind: "error", label: "Failed" };
  if (artifact.unsupported_reason) return { kind: "neutral", label: "Unsupported" };
  if (artifact.merge_status && artifact.merge_status !== "complete") {
    return { kind: "info", label: "Merging" };
  }
  return { kind: "ok", label: "Ready" };
}

/** What the server reported when the artifact failed or could not be built, or null. */
export function artifactProblem(
  artifact: Pick<Artifact, "last_error_code" | "last_error_message" | "unsupported_reason">
): string | null {
  if (artifact.last_error_code) {
    return [artifact.last_error_code, artifact.last_error_message].filter(Boolean).join("\n");
  }
  return artifact.unsupported_reason || null;
}

/** The manifest as the server keeps it, as indented JSON. */
export function artifactManifestJson(artifact: Artifact): string {
  return JSON.stringify(artifact, null, 2);
}

/** A value of the API in words: "extraction_relation" reads "Extraction relation". */
export function artifactWord(value: string | null | undefined): string | null {
  return value ? humanize(value) : null;
}

// How a reprocess job reads.

/** True for a job that will run no further. */
export function isJobDone(job: Pick<ReprocessJob, "phase">): boolean {
  return job.phase === "succeeded" || job.phase === "failed" || job.phase === "cancelled";
}

export function reprocessJobStatus(job: Pick<ReprocessJob, "phase">): StatusValue {
  switch (job.phase) {
    case "succeeded":
      return { kind: "ok", label: "Complete" };
    case "failed":
      return { kind: "error", label: "Failed" };
    case "cancelled":
      return { kind: "neutral", label: "Canceled" };
    case "running":
      return { kind: "info", label: "Running" };
    default:
      return { kind: "neutral", label: "Queued" };
  }
}

export function reprocessPassStatus(pass: Pick<ReprocessPass, "reprocess_status">): StatusValue {
  return pass.reprocess_status === "complete"
    ? { kind: "ok", label: "Complete" }
    : { kind: "info", label: "Partial" };
}

function counted(count: number | null | undefined): string {
  return (count ?? 0).toLocaleString("en-US");
}

/** What a job or a pass has done so far, as one sentence. */
export function reprocessCounts(result: {
  scanned?: number | null;
  reprocessed?: number | null;
  skipped?: number | null;
  failed?: number | null;
  pending_shards?: number | null;
}): string {
  return `Scanned ${counted(result.scanned)}, reprocessed ${counted(result.reprocessed)}, skipped ${counted(result.skipped)}, failed ${counted(result.failed)}. Pending shards: ${counted(result.pending_shards)}.`;
}

/** The documents a job or a pass could not reprocess, as indented JSON, or null when there are none. */
export function reprocessFailuresJson(result: { failures?: unknown[] | null }): string | null {
  return result.failures && result.failures.length > 0
    ? JSON.stringify(result.failures, null, 2)
    : null;
}

/** The pass limit as typed, or why it cannot be used. An empty limit is the server's own. */
export function parsePassLimit(text: string): { limit: number | null; error?: string } {
  const typed = text.trim();
  if (!typed) return { limit: null };
  const limit = Number(typed);
  if (!Number.isInteger(limit) || limit < 1) {
    return { limit: null, error: "Enter the pass limit as a whole number above zero." };
  }
  return { limit };
}

/** The artifact name Reprocess table starts with: the documents' extracted units. */
export const DEFAULT_REPROCESS_ARTIFACT = "document_units_v1";

/** The pass limit Reprocess table starts with, which is the server's own. */
export const DEFAULT_PASS_LIMIT = "100";

// Permissions. The server asks for the Write permission on a table to reprocess its artifacts.

/** Why this person may not reprocess a table's artifacts, or undefined when they may. */
export function reprocessUnavailable(
  hasPermission: HasPermission,
  table: string
): string | undefined {
  return hasPermission(table, "table", "write")
    ? undefined
    : "Only a person with the Write permission on this table can reprocess its artifacts.";
}

/** True for a person the server gives the manifest to as it keeps it. */
export function readsRawManifest(hasPermission: HasPermission, table: string): boolean {
  return hasPermission(table, "table", "admin");
}

// Sentences.

/** What reprocessing one artifact does, stated before it is done. */
export const REPROCESS_ARTIFACT_CONSEQUENCE =
  "The artifact is rebuilt from the document. Searches use the artifact as it is until the new one is ready.";

/** What canceling a job does, stated before it is done. */
export const CANCEL_JOB_CONSEQUENCE =
  "The job stops. The documents it has reprocessed stay reprocessed, and the rest are left as they are.";

export type ArtifactAction =
  | "list"
  | "load"
  | "reprocess"
  | "pass"
  | "start-job"
  | "load-job"
  | "advance-job"
  | "cancel-job";

const FALLBACK: Record<ArtifactAction, string> = {
  list: "The artifacts could not be loaded. Retry in a moment.",
  load: "The artifact could not be loaded. Retry in a moment.",
  reprocess: "The artifact could not be reprocessed. Try again in a moment.",
  pass: "The pass could not be run. Try again in a moment.",
  "start-job": "The job could not be started. Try again in a moment.",
  "load-job": "The job could not be loaded. Retry in a moment.",
  "advance-job": "The job could not be advanced. Try again in a moment.",
  "cancel-job": "The job could not be canceled. Try again in a moment.",
};

/** What to say when a request about artifacts fails. Text from the server is never shown. */
export function artifactErrorMessage(action: ArtifactAction, error: unknown): string {
  const shared = sharedRequestError(error);
  if (shared) return shared;
  const status = statusOfError(error);
  if (status === 404) {
    if (action === "pass" || action === "start-job") {
      return "This table builds no artifact with this name. Check the artifact name.";
    }
    if (action === "reprocess") return "This document no longer has this artifact.";
    if (action === "advance-job" || action === "cancel-job") return "This job no longer exists.";
  }
  if (status === 400) {
    if (action === "list") return "The server did not accept this look-up. Check the document key.";
    if (action === "pass" || action === "start-job") {
      return "The server did not accept this range. Check the keys and the pass limit.";
    }
  }
  if (status === 409 && action === "advance-job") {
    return "The job is already being advanced. Wait a moment, then look again.";
  }
  if (status === 503) return "The server is busy. Try again in a moment.";
  return FALLBACK[action];
}

/**
 * What the server said when it refused a look-up, shown as data under the
 * alert, or null when it said nothing a person can act on.
 */
export function artifactFailureData(error: unknown): string | null {
  const status = statusOfError(error);
  if (status === null || status < 400 || status >= 500 || status === 401 || status === 403) {
    return null;
  }
  const body = (error as { body?: unknown }).body;
  if (body === undefined || body === null || body === "") return null;
  if (typeof body === "string") return body.trim() || null;
  const said = (body as { error?: unknown }).error;
  return typeof said === "string" && said.trim() ? said : JSON.stringify(body, null, 2);
}

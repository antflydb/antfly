// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

import type { Uint64Like } from "./marshal.js";

/** How a database is opened (antfly_open_mode_* in antfly.h). */
export enum OpenMode {
  Writer = 0,
  Readonly = 1,
  StatusOnly = 2,
}

/**
 * How a database is stored (antfly_storage_kind_* in antfly.h). The zero
 * value, Lite, is a single-file .aflite database.
 */
export enum Storage {
  /** A single-file .aflite database. */
  Lite = 0,
  /** A normal single-node Antfly directory. */
  Directory = 1,
}

/** The Lite runtime profile (antfly_profile_* in antfly.h). */
export enum Profile {
  Native = 0,
  Hosted = 1,
}

/** Graph edge traversal direction (antfly_graph_direction_* in antfly.h). */
export enum GraphDirection {
  Out = 0,
  In = 1,
  Both = 2,
}

/** Transaction intent lifecycle state (antfly_txn_status in antfly.h). */
export enum TxnStatus {
  Pending = 0,
  Committed = 1,
  Aborted = 2,
}

/**
 * Resolved outcome of a write that ended with ANTFLY_OUTCOME_UNKNOWN
 * (ANTFLY_OUTCOME_RECEIPT_APPLIED / ANTFLY_OUTCOME_RECEIPT_NOT_APPLIED).
 */
export type OutcomeReceiptStatus = "applied" | "not_applied";

/** Inference mode strings returned by Lite status and capabilities JSON. */
export const InferenceMode = {
  CallerSuppliedOrDisabled: "caller_supplied_or_disabled",
  CallerSuppliedArtifacts: "caller_supplied_artifacts",
  RemoteProvider: "remote_provider",
  LocalEmbedded: "local_embedded",
  ManualMaintenance: "manual_maintenance",
  DisabledDeferred: "disabled_deferred",
} as const;

/** The only libantfly threading contract (antfly_threading_mode() return value), like sqlite3_threadsafe(). */
export const THREADING_SERIALIZED = 1;

/** The Antfly C ABI version this binding was written against (antfly_abi_version()). */
export const SUPPORTED_ABI_VERSION = 3;

/** Configures TTL cleanup for a native-profile Lite handle. */
export interface TTLCleanupOptions {
  enabled: boolean;
  leaseOwned: boolean;
  ownerId?: string;
  leaseTtlMs?: Uint64Like;
  intervalMs?: Uint64Like;
  batchSize?: number;
  gracePeriodNs?: Uint64Like;
}

/**
 * Configures open/create. See antfly_open_options in antfly.h and
 * zig/LITE.md's "Local Embedded Inference" section for the inference budget
 * fields. All fields are optional; unset numeric budgets mean "automatic".
 */
export interface OpenOptions {
  /** File containing the wrapping keys for this encrypted Lite database. */
  fileKeyring?: string;
  /** Wrapping-key file for an encrypted directory primary. Requires storage Directory and directoryOwner. */
  directoryKeyring?: string;
  /** Stable identity authenticated when opening an encrypted directory and its named tables. */
  directoryOwner?: string;
  /** Selects a .aflite file (the default) or a directory. Directory storage is created by opening a missing path; createWithOptions only creates .aflite files. */
  storage?: Storage;
  mode?: OpenMode;
  profile?: Profile;
  noSync?: boolean;
  remoteProviderConfigured?: boolean;
  localRuntimeConfigured?: boolean;
  generatedEnrichmentReplay?: boolean;
  mapSize?: Uint64Like;
  ttlCleanup?: TTLCleanupOptions;
  /** Milliseconds to retry Lite admission while another process holds the writer lease or advances the allocator checkpoint (ANTFLY_BUSY), like sqlite3_busy_timeout. Mutation bodies are never replayed by this admission retry. 0 (default) fails immediately. */
  busyTimeoutMs?: Uint64Like;
  inferenceHostBudgetMb?: number;
  inferenceBackendBudgetMb?: number;
  inferenceCombinedBudgetMb?: number;
  inferenceKvBudgetMb?: number;
  inferenceScratchBudgetMb?: number;
  inferenceProcessMemoryBudgetMb?: number;
}

/** A single key/value write or delete in a batch. */
export interface WriteIntent {
  key: string;
  value?: Uint8Array | Record<string, unknown>;
  delete?: boolean;
}

/** Configures restore() and restoreFile(). */
export interface RestoreOptions {
  /** Import into an open encrypted handle to select its wrapping keys. */
  fileKeyring?: never;
  directoryKeyring?: never;
  directoryOwner?: never;
  /** Selects the kind of database created at the destination: a .aflite file (the default) or a directory. */
  storage?: Storage;
  /** Atomically replaces an existing destination. */
  replace?: boolean;
}

// --- Typed status/capabilities/report shapes (mirrors go/pkg/embedded/status.go and maintenance.go) ---

export interface StorageStatus {
  format: string;
  engine: string;
  primary_layout: string;
  replay_layout: string;
  index_layout: string;
  index_namespace?: string;
  format_version?: number;
  page_size?: number;
  active_checkpoint?: number;
  checkpoint_sequence?: number;
  page_count?: number;
}

/** Historical snapshot of the local runtime's last denied memory admission. */
export interface MemoryAdmissionStats {
  pressure: string;
  denied_count: number;
  last_denied_ns: number;
  request_count: number;
  requested_host_bytes: number;
  requested_backend_bytes: number;
  requested_kv_bytes: number;
  requested_scratch_bytes: number;
  admitted_host_bytes: number;
  admitted_backend_bytes: number;
  host_limit_bytes: number;
  backend_limit_bytes: number;
  combined_limit_bytes: number;
  available_memory_bytes: number;
}

export interface InferenceStatus {
  mode: string;
  available_modes: string[];
  configured: boolean;
  remote_provider_configured: boolean;
  local_runtime_configured: boolean;
  local_runtime_available: boolean;
  caller_supplied_artifacts: boolean;
  no_inference_configured_ok: boolean;
  host_budget_mb: number;
  backend_budget_mb: number;
  combined_budget_mb: number;
  kv_budget_mb: number;
  scratch_budget_mb: number;
  process_memory_budget_mb: number;
  process_memory_limit_bytes: number;
  process_memory_limit_source: string;
  memory_admission?: MemoryAdmissionStats;
}

export interface Capabilities {
  freestanding_build: boolean;
  /** Always "serialized" for the current libantfly (see THREADING_SERIALIZED). */
  threading: string;
  hosted_profile: boolean;
  manual_maintenance: boolean;
  background_enrichment_runtime: boolean;
  ttl_cleanup_runtime: boolean;
  transaction_recovery_runtime: boolean;
  local_template_rendering: boolean;
  remote_template_rendering: boolean;
  remote_template_host_callbacks: boolean;
  inference_mode: string;
  supported_inference_modes: string[];
  available_inference_modes: string[];
  inference_required: boolean;
  no_inference_configured_ok: boolean;
  caller_supplied_artifacts: boolean;
  caller_supplied_embeddings: boolean;
  remote_inference_providers: boolean;
  local_inference_runtime: boolean;
  generated_enrichment_planning: boolean;
  text_search: boolean;
  dense_vector_search: boolean;
  sparse_vector_search: boolean;
  hybrid_search: boolean;
  graph_search: boolean;
  distributed_shard_ownership: boolean;
  raft_replication: boolean;
  cluster_placement: boolean;
  cross_node_joins: boolean;
  remote_shard_fanout: boolean;
  distributed_transaction_coordination: boolean;
  cluster_heartbeat_status_aggregation: boolean;
  server_side_autoscaling: boolean;
  kubernetes_operator: boolean;
  object_storage_primary: boolean;
}

export interface PendingWorkStatus {
  background_publications?: unknown;
  derived_target_sequence: number;
  has_async_indexes: boolean;
  portable_import_publication_in_progress: boolean;
  portable_import_recovery_required: boolean;
  portable_runtime_activation_pending: boolean;
  enrichment: unknown;
  resolution: unknown;
  promotion: unknown;
  text_merge: unknown;
  replacements?: unknown[];
}

export interface Status {
  storage: StorageStatus;
  stats: unknown;
  pending_work: PendingWorkStatus;
  inference: InferenceStatus;
  capabilities: Capabilities;
}

export interface ReplayGeneratedEnrichmentsResult {
  replayed: number;
}

/** Logical key/value payload, excluding physical headers. */
export interface LiveByteCategory {
  records: number;
  key_bytes: number;
  value_bytes: number;
}

export interface LiveByteAccounting {
  metadata_catalog: LiveByteCategory;
  index_catalog: LiveByteCategory;
  control_documents: LiveByteCategory;
  documents: LiveByteCategory;
}

export interface CheckReport {
  live_accounting?: LiveByteAccounting | null;
  valid: boolean;
  file_size: number;
  valid_prefix_size: number;
  tail_bytes: number;
  record_count: number;
  live_file_count: number;
  live_bytes: number;
  compact_size: number;
  reclaimable_bytes: number;
  issue?: string;
}

export interface VacuumReport {
  before_size: number;
  after_size: number;
  reclaimed_bytes: number;
  live_file_count: number;
  live_bytes: number;
}

export interface CompactReport {
  compacted: boolean;
  vacuum: VacuumReport;
}

export interface StableSnapshotReport {
  source_size: number;
  snapshot_size: number;
  checkpoint_sequence: number;
  page_count: number;
  tail_bytes: number;
}

// --- Embedded inference (antfly_inference_*, see antfly.h's "Embedded
// inference without a database" and zig/CAPI.md's "Inference") ---

/**
 * Configures Inference.open(). See antfly_inference_options in antfly.h.
 * All fields are optional; unset numeric budgets mean "automatic".
 */
export interface InferenceOptions {
  /** Models directory. Empty (default) uses $ANTFLY_INFERENCE_MODELS_DIR, else ~/.antfly/inference/models. */
  modelsDir?: string;
  hostBudgetMb?: number;
  backendBudgetMb?: number;
  processMemoryBudgetMb?: number;
  combinedBudgetMb?: number;
  kvBudgetMb?: number;
  scratchBudgetMb?: number;
  /** Deadline for each call in milliseconds; 0 (default) means none. */
  callTimeoutMs?: Uint64Like;
}

/** One progress report from Inference.pull(), mirroring antfly_inference_pull_progress. */
export interface PullProgress {
  /** The model reference being pulled (one report series per requested variant). */
  model: string;
  file: string;
  bytesDownloaded: bigint;
  /** 0n when unknown. */
  totalBytes: bigint;
  filesDone: bigint;
  filesTotal: bigint;
  /** The file was already present and verified; nothing was downloaded. */
  cached: boolean;
}

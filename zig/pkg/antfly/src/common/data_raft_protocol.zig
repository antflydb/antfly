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

/// Version 1 adds the internal `_timestamp_ns` field to data-Raft batch log
/// entries. Version 2 adds the fail-closed, durable activation barrier used to
/// turn newer formats on without retaining capability probes in the write
/// path. Version 3 adds replicated merge source fences and receiver
/// checkpoints; those controls must never appear before a durable v3 barrier.
/// Version 4 adds predecessor-fenced split deltas so sparse source Raft-index
/// watermarks cannot be mistaken for omitted replication work.
/// Version 5 transfers authoritative merge artifacts through durable replay.
/// Version 6 fences merge copy attempts across donor leadership changes.
/// Version 7 commits source-bound merge page effects and cursor atomically.
/// Version 8 adds source retention admission and receiver tail-watermark fences.
/// Version 9 requires durable source pins before acknowledgement and supports
/// resumable row chunks whose completion atomically advances receiver progress.
/// Version 10 requires native-authoritative Raft snapshots for source groups,
/// preserving the retained journal and prepared transaction state on replicas.
/// Version 11 retains coordinated integrity effects with primary rows, fences
/// shadow-interval publication, and supports retained-source staged rewrites.
/// Version 12 binds retained source Scope v2 to an explicit Raft/native
/// authority. Older decoders must not reinterpret its clock or pin identity.
/// Version 13 batches coordinator acknowledgements. All applying replicas
/// must cross the durable activation barrier before this command is admitted.
pub const batch_acknowledge_many_protocol_version: u16 = 13;
/// Version 14 includes typed direct-vector snapshot/tail payloads and their
/// retained-transaction admission accounting. Ordered artifact merges require
/// the complete decoder before admission, even for an empty first page.
/// Version 18 preserves JSON literal-null provenance and unique absence
/// predicates. Activate once per membership, before admitting these payloads.
/// An all-member barrier for revision-bound scalar and window retirement.
pub const batch_scalar_window_retirement_protocol_version: u16 = 31;
// Independent of numeric batch versions, which differ across release lines.
// Enable only when this binary can install, replay and restore the format.
// This profile fences unwrapped Raft entries after installation. Establish
// the complete batch language for this profile before draining, including
// transaction prepare, document revisions, resolution and bulk retirement.
// Freeze the floor with the profile across future batch codec upgrades.
pub const statement_v1_batch_floor: u16 = batch_scalar_window_retirement_protocol_version;
pub const statement_v1_profile: u16 = 6;
pub const statement_v1_ready = (@import("builtin").is_test and @hasDecl(@import("root"), "qualify_statement_timeline")) or
    (@hasDecl(@import("root"), "statement_qualification_table") and @import("root").statement_qualification_table.len != 0);
pub const advertised_statement_v1: u16 = if (statement_v1_ready) statement_v1_profile else 0;

/// Every replica must decode recovery-bearing document units before
/// installing the corresponding ordered catalog.
pub const batch_ocr_recovery_protocol_version: u16 = 32;
pub const batch_protocol_version: u16 = batch_ocr_recovery_protocol_version;
/// Version 30 applies immutable direct producer effects atomically with their
/// source. Older members must reject the envelope before admitting the source.
pub const batch_prepared_enrichments_protocol_version: u16 = 30;
/// Version 29 understands dense text-origin and int8-stub flags. Activation
/// certifies every applying replica before these envelopes or fragments appear.
pub const batch_dense_artifact_flags_protocol_version: u16 = 29;
/// Version 28 preserves neutral document-version semantics when decoding
/// guarded graph cleanup. Earlier v27 peers reject these commands, so the
/// corrected leader must activate this version across every applying replica.
pub const batch_graph_cleanup_neutral_protocol_version: u16 = 28;
/// Explicit document revision semantics and source-preserving retained tails.
/// Missing command tags retain the pre-v27 timestamp semantics on replay.
pub const batch_document_revisions_protocol_version: u16 = 27;
/// Version 26 binds generated vector publications to resolved model revisions
/// and admits catalog-aware grouped-source activation.
pub const batch_execution_identity_protocol_version: u16 = 26;
/// Version 25 carries leader-planned LEANN records (`_leann_record`), which
/// replicas persist and apply verbatim in log order. Older peers cannot
/// treat them as empty batches.
pub const batch_leann_record_protocol_version: u16 = 25;
/// Version 24 commits curator review CAS, overrides and replay atomically.
pub const batch_resolver_review_protocol_version: u16 = 24;
/// Version 23 applies grouped-source private state and unit sources atomically.
pub const batch_group_source_protocol_version: u16 = 23;
pub const batch_row_semantics_protocol_version: u16 = 18;
pub const batch_artifact_catalog_protocol_version: u16 = 14;
/// Full producer publications require a separate all-member barrier; the
/// direct-vector decoder proof does not authorize asynchronous effect writes.
pub const batch_artifact_publication_protocol_version: u16 = 15;
/// Version 16 carries bounded authenticated publication uploads and the
/// ordered finalize control. Version 15 peers cannot ignore stage entries or
/// reinterpret a missing final payload as an ordinary empty batch.
pub const batch_artifact_publication_transport_protocol_version: u16 = 16;
/// Receiver-local imported-proof adoption is a distinct ordered decision.
/// It cannot be replayed as an empty legacy batch or admitted before every
/// applying member understands its evidence fence and standby envelope.
pub const batch_merge_proof_adoption_protocol_version: u16 = 17;
pub const batch_timestamp_protocol_version: u16 = 1;
pub const batch_activation_barrier_protocol_version: u16 = 2;
pub const batch_merge_transition_protocol_version: u16 = 3;
pub const batch_split_delta_predecessor_protocol_version: u16 = 4;
pub const batch_merge_artifacts_protocol_version: u16 = 5;
pub const batch_merge_copy_attempt_protocol_version: u16 = 6;
pub const batch_merge_page_protocol_version: u16 = 7;
pub const batch_online_source_protocol_version: u16 = 8;
pub const batch_source_pin_protocol_version: u16 = batch_source_scope_protocol_version;
pub const batch_merge_chunk_protocol_version: u16 = 9;
pub const batch_native_snapshot_protocol_version: u16 = 10;
pub const batch_relational_transfer_protocol_version: u16 = 11;
pub const batch_source_scope_protocol_version: u16 = 12;

/// Version 20 transfers durable relationship retirements during merges.
pub const batch_merge_retirements_protocol_version: u16 = 20;

/// Version 22 adds qualified endpoint cleanup, ordered retirement stamps, and
/// bounded owner revival pages. It subsumes version 21 endpoint incarnations.
pub const batch_graph_cleanup_generation_protocol_version: u16 = 22;

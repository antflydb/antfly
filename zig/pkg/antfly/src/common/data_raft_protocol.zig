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
/// Version 55 distinguishes physical participants that share a storage namespace.
pub const batch_physical_completion_protocol_version: u16 = 55;
/// Version 56 includes the native committed-history cut in merge finalization.
pub const batch_merge_history_cut_protocol_version: u16 = 56;
pub const batch_source_drained_bind_protocol_version: u16 = 57;
/// Version 58 enrolls history after proving retained completions terminal.
pub const batch_history_reenrollment_protocol_version: u16 = 58;
// Branch SQL owners add separate decoders above the published CDC prefix.
pub const batch_graph_transaction_protocol_version: u16 = 64;
pub const batch_coupled_schema_policy_protocol_version: u16 = 65;
pub const batch_publication_capture_protocol_version: u16 = 67;
pub const batch_publication_collection_protocol_version: u16 = 68;
pub const batch_replication_source_prepare_protocol_version: u16 = 69;
/// Version 70 orders CDC attempt retirement against the original native BEGIN.
pub const batch_source_attempt_fence_protocol_version: u16 = 70;
pub const batch_source_checkpoint_install_protocol_version: u16 = 71;
/// Carries a physical completion plan while preserving the independent
/// metadata decision owner of a scoped SQL transaction.
pub const batch_external_completion_protocol_version: u16 = 72;
/// Ordinary certificate release needs an ordered decoder on every replica.
pub const batch_ordinary_completion_release_protocol_version: u16 = 73;
pub const batch_merge_cutover_receipt_protocol_version: u16 = 74;
/// Version 75 carries leader-planned context-dependency effects, delivered
/// change notices, and content outbox acknowledgements
/// (`_context_dependency`). Older peers cannot apply them as empty batches.
pub const batch_context_dependency_protocol_version: u16 = 75;
/// An all-member barrier for revision-bound scalar and window retirement.
pub const batch_scalar_window_retirement_protocol_version: u16 = 76;
/// Version 77 carries a leader's artifact seed preparation: a write's
/// `prepared_enrichments_json` in `seeds` mode, which replicas apply instead
/// of accepting the seeds against their own embedder (#1791). Older peers
/// reject the packet as a direct requirement they were not asked to meet.
pub const batch_seed_preparation_protocol_version: u16 = 77;
pub const batch_dag_constraint_protocol_version: u16 = 78;
/// The catalog admits document units whose fingerprint requires a v10 decoder.
pub const batch_document_reader_provenance_protocol_version: u16 = 79;
/// Source finalization rejects an unacknowledged delta in log order.
pub const batch_split_finalize_ack_protocol_version: u16 = 80;
/// Version 81 can fence a canceled split attempt even before prepare has
/// reached the source. Older peers cannot interpret the cancel command.
pub const batch_split_cancel_protocol_version: u16 = 81;
/// Version 82 qualifies the private split destination's typed apply results.
pub const batch_split_destination_protocol_version: u16 = 82;
// Independent of numeric batch versions, which differ across release lines.
// Enable only when this binary can install, replay and restore the format.
// This profile fences unwrapped Raft entries after installation. Establish
// the complete batch language for this profile before draining, including
// transaction prepare, document revisions, resolution and bulk retirement.
// Freeze the floor with the profile across future batch codec upgrades.
pub const statement_v1_batch_floor: u16 = batch_split_destination_protocol_version;
// Drain and install bytes are durable and must survive a process upgrade.
// The negotiated profile additionally covers ordered freeze, release,
// retained seal snapshots and decoding the split predecessor term.
/// Only classify here. Strict decoding and authorization belong to the
/// data owner. A route change cannot be projected ahead of prior rows.
pub fn isStatementInstall(bytes: []const u8) bool {
    return @import("std").mem.startsWith(u8, bytes, "{\"statement_v1\":\"install\",");
}

pub fn changesStatementRoute(bytes: []const u8) bool {
    return isStatementInstall(bytes) or @import("std").mem.startsWith(u8, bytes, "{\"statement_v1\":\"successor\",");
}

// The same discriminator fences drain, install, successor and the
// persisted owner record. A restarted voter must understand typed controls.
pub const statement_install_format: u16 = 6;
// Profile 11 applies source prepare, start and ACK with an ordered close.
// Profile 10 orders source cancellation before raw prepare delivery.
// Profile 9 restores the raw source range in the retirement barrier.
// Profile 8 supports atomic narrowing but cannot replay a source abort.
// Profile 12 carries authenticated original bounds for unseeded voters.
// Profile 13 decodes ordered backup controls on activated groups.
// Profile 14 understands the new mounted successor floor beyond the
// optional protected checkpoint and generation decoder versions.
// Profile 15 carries the admitted index catalog with each statement.
// Profile 16 persists producer-bound votes and their ordered rejections.
// The packet's own batch floor is negotiated separately.
// Profile 17 orders typed history and source controls on activated roots.
pub const statement_v1_profile: u16 = 17;
pub const statement_v1_ready = (@import("builtin").is_test and @hasDecl(@import("root"), "qualify_statement_timeline")) or
    (@hasDecl(@import("root"), "statement_decoder") and @import("root").statement_decoder);
pub const advertised_statement_v1: u16 = if (statement_v1_ready) statement_v1_profile else 0;

/// Every replica must decode recovery-bearing document units before
/// installing the corresponding ordered catalog.
pub const batch_ocr_recovery_protocol_version: u16 = 83;
pub const batch_visual_description_protocol_version: u16 = 84;
pub const batch_caption_selection_protocol_version: u16 = batch_visual_description_protocol_version + 1;
pub const batch_content_aware_ocr_protocol_version: u16 = batch_caption_selection_protocol_version + 1;
/// QuePaxa peers can serve immutable artifacts from a five-voter donor.
pub const quepaxa_five_voter_merge_decoder_version: u16 = 87;
/// Version 88 requires native verification of the receiver's adopted witness
/// set before applying an online merge's certified final page.
pub const batch_merge_proof_completion_protocol_version: u16 = 88;
/// Version 89 rebinds graph artifact generations when adopting source proofs.
pub const batch_merge_graph_proof_protocol_version: u16 = 89;
/// Version 90 admits active ordinary graph catalogs and retains their afterimages.
pub const batch_active_graph_merge_protocol_version: u16 = 90;
pub const batch_dag_merge_enrollment_protocol_version: u16 = 91;
pub const batch_dag_merge_external_authority_protocol_version: u16 = 92;
pub const batch_dag_authority_publication_protocol_version: u16 = 93;
pub const batch_dag_authority_seal_protocol_version: u16 = 94;
pub const batch_dag_authority_import_protocol_version: u16 = 95;
pub const batch_dag_producer_fence_protocol_version: u16 = 96;
pub const batch_dag_manifest_scan_protocol_version: u16 = 97;
pub const batch_dag_donor_merge_protocol_version: u16 = 98;
pub const batch_subscription_ordered_image_protocol_version: u16 = 99;
/// DAG votes and source resolutions can carry a retained-history owner.
pub const batch_dag_history_completion_protocol_version: u16 = 100;
pub const batch_online_merge_history_protocol_version: u16 = 101;
/// Older Raft replicas only understand exact sender-local grouped source cuts.
pub const batch_group_receiver_cut_protocol_version: u16 = 102;
/// Ordered seed effects can include a bound origin, a mapped vote that
/// outlives its mapping, a unit chunk seed or direct seed metadata.
pub const batch_seed_effects_protocol_version: u16 = batch_group_receiver_cut_protocol_version + 1;
pub const batch_retained_literal_protocol_version: u16 = batch_seed_effects_protocol_version + 1;
pub const batch_multi_literal_protocol_version: u16 = batch_retained_literal_protocol_version + 1;
/// Version 106 binds an ordered context artifact's exact bytes to its
/// lineage in the same write transaction.
pub const batch_context_artifact_output_binding_protocol_version: u16 = 106;
/// Version 107 retains the historical source audience alongside the output.
pub const batch_context_artifact_audience_protocol_version: u16 = 107;
/// Version 108 carries certified source audience memberships to merge receivers.
pub const batch_merge_context_audience_protocol_version: u16 = 108;
/// Version 109 negotiates retained audience capture and replays those effects.
pub const batch_merge_context_audience_tail_protocol_version: u16 = 109;
/// Version 110 imports unresolved context audiences with staged restore artifacts.
pub const batch_restore_context_audience_protocol_version: u16 = 110;
/// Version 111 admits verified table bindings while restoring audiences.
pub const batch_restore_owner_audience_protocol_version: u16 = 111;
/// Version 112 fences restored producers whose historical records are absent.
pub const batch_restore_missing_audience_protocol_version: u16 = 112;
/// Version 113 carries publication intents that recorded inherited audiences.
pub const batch_inherited_context_audience_protocol_version: u16 = 113;
/// Version 114 carries versioned artifact upload journal controls.
pub const batch_artifact_standby_journal_protocol_version: u16 = 114;
/// Version 115 carries an ordered abort of a specific marked graph upload.
pub const batch_graph_publication_abort_protocol_version: u16 = 115;
/// Version 116 carries journaled authority votes for generated graph transactions.
pub const batch_graph_authority_journal_protocol_version: u16 = 116;
/// Version 117 carries ordered terminal decisions for marked graph authorities.
pub const batch_graph_authority_terminal_protocol_version: u16 = 117;
/// Version 118 carries ordered receipt release for marked graph transactions.
pub const batch_graph_receipt_release_protocol_version: u16 = 118;
/// Version 119 binds the graph journal to a staged upload on its first write.
pub const batch_graph_upload_journal_protocol_version: u16 = 119;
/// Version 120 commits source-row evidence in a publication intent.
pub const batch_context_row_evidence_protocol_version: u16 = 120;
/// Version 121 retains exact inherited rows in a publication intent.
pub const batch_context_inherited_rows_protocol_version: u16 = 121;
/// Version 122 restores bound lineage through an authenticated owner mapping.
pub const batch_restore_artifact_lineage_protocol_version: u16 = 122;
/// Version 123 rebinds and validates complete filter-query membership on restore.
pub const batch_restore_query_lineage_protocol_version: u16 = 123;
pub const batch_protocol_version: u16 = batch_restore_query_lineage_protocol_version;

// Catalog-only decoder capability. The adjacent batch numbers independently
// opt into snapshot formats, so a higher batch number cannot signal support.
pub const model_rotation_protocol: u16 = 29;
pub const ordered_repair_protocol: u16 = 30;
pub const artifact_effect_protocol = ordered_repair_protocol;

pub fn contextArtifactProtocolVersion(req: anytype) ?u16 {
    if (req.context_dependency) |command| if (command.carries_inherited_rows) return batch_context_inherited_rows_protocol_version;
    if (req.context_dependency) |command| if (command.carries_row_digests) return batch_context_row_evidence_protocol_version;
    if (req.artifact_publication_transport) |upload| {
        if (upload.graph_journal) return batch_graph_upload_journal_protocol_version;
        if (upload.standby_journal) return batch_artifact_standby_journal_protocol_version;
    }
    if (req.context_dependency) |command| if (command.carries_inherited_audience) return batch_inherited_context_audience_protocol_version;
    if (req.restore_staging) |command| {
        if (command.restoresQueryLineage()) return batch_restore_query_lineage_protocol_version;
        if (command.carriesArtifactLineage()) return batch_restore_artifact_lineage_protocol_version;
        if (command.qualifiesMissingArtifactAudiences()) return batch_restore_missing_audience_protocol_version;
        if (command.bindsArtifactAudiences()) return batch_restore_owner_audience_protocol_version;
        if (command.carriesArtifactAudiences()) return batch_restore_context_audience_protocol_version;
    }
    if (req.online_source) |command| if (command.capturesContextAudiences()) return batch_merge_context_audience_tail_protocol_version;
    if (req.merge_page) |page| if (page.context_audience_keys.len != 0) {
        return if (page.phase == .tail) batch_merge_context_audience_tail_protocol_version else batch_merge_context_audience_protocol_version;
    };
    if (req.record_context_artifact_audience) return batch_context_artifact_audience_protocol_version;
    if (req.bind_context_artifact_output) return batch_context_artifact_output_binding_protocol_version;
    return null;
}
/// QuePaxa protected checkpoints can re-encrypt native runs under transfer keys.
pub const quepaxa_portable_native_snapshot_protocol_version: u16 = 124;
/// Raft native checkpoints rewrap the primary and frozen base under
/// recipient-independent transfer keys. Only configured peers advertise it.
pub const raft_portable_native_snapshot_protocol_version: u16 = 125;
// Probe-only generation capability. Keep these assignments independent
// of ordinary batch and protected snapshot negotiation.
pub const quepaxa_generation_successor_decoder_version: u16 = 126;
// Mounted baseline preparation must survive process downgrade. The ordered
// barrier precedes the drain, so a predecessor cannot mount the projection
// or replay the drain after losing the transient voter probe.
// 127..129 were the pre-release profile-18 barriers. Leave them
// unassigned so a downgraded process cannot reopen an activated owner.
pub const mounted_baseline_batch_floor: u16 = 130;
// A work transfer after installation also advances the native statement
// position. Fence older decoders before drain, while all voters are present.
pub const mounted_timeline_batch_floor: u16 = mounted_baseline_batch_floor + 1;
// Mounted peers must interpret the same prepared-vote envelopes as Raft.
// Profile 19 requires the same owner controls on mounted cuts.
pub const mounted_timeline_profile: u16 = 19;
pub const advertised_mounted_timeline: u16 = if (statement_v1_ready) mounted_timeline_profile else 0;
// Mixed split decisions carry authenticated mounted parent prefixes.
// Probe every voter before admission and retain the floor on replay.
pub const mounted_successor_batch_floor: u16 = mounted_timeline_batch_floor + 1;
pub const maximum_decodable_batch_protocol_version: u16 = mounted_successor_batch_floor;

pub fn isMountedStatementFloor(version: u16) bool {
    return version >= mounted_baseline_batch_floor and version <= mounted_successor_batch_floor;
}

pub fn validBatchBarrier(version: u16) bool {
    return (version != 0 and version <= raft_portable_native_snapshot_protocol_version) or isMountedStatementFloor(version);
}

pub fn supportsPortableSnapshotFloor(version: u16) bool {
    return version == quepaxa_portable_native_snapshot_protocol_version or supportsRaftPortableSnapshotFloor(version);
}

pub fn supportsRaftPortableSnapshotFloor(version: u16) bool {
    return version == raft_portable_native_snapshot_protocol_version;
}

// Only the named statement probe can advertise these higher floors.
// A protected checkpoint or generation probe never grants that authority.
pub fn mountedStatementDecoder(decoder: u16, profile: u16, format: u16) u16 {
    if (profile != mounted_timeline_profile or format != statement_install_format) return 0;
    return switch (decoder) {
        batch_protocol_version, quepaxa_generation_successor_decoder_version => mounted_successor_batch_floor,
        else => if (isMountedStatementFloor(decoder)) decoder else 0,
    };
}

pub fn dagHistoryCompletion(req: @import("antfly_local_sources").storage_db_types.BatchRequest) bool {
    return switch (req.transaction orelse return false) {
        .prepare => |prepare| prepare.completion_owner != null and
            (prepare.dag_source_provisional or prepare.dag_domains.len != 0),
        .resolve => |resolve| resolve.completion_owner != null and resolve.dag_source_acceptances.len != 0,
        else => false,
    };
}

pub fn replicationSourceProtocol(req: @import("antfly_local_sources").storage_db_types.BatchRequest) ?u16 {
    const permit = req.replicationSourcePermit() orelse return null;
    return if (permit.ordered_image) batch_subscription_ordered_image_protocol_version else batch_replication_source_prepare_protocol_version;
}
pub const batch_split_origin_enrollment_protocol_version: u16 = 54;
pub const batch_split_history_seed_protocol_version: u16 = 53;

pub const batch_history_retained_enrollment_protocol_version: u16 = 52;
/// Version 51 preserves frozen PREPARE bytes in the Raft envelope.
pub const batch_exact_prepare_protocol_version: u16 = 51;
/// Version 50 atomically captures and releases bootstrap images in data Raft.
pub const batch_history_bootstrap_protocol_version: u16 = 50;
/// The v0.3.x line used barriers 31 through 34 for scalar-window retirement,
/// OCR recovery, visual descriptions and caption selection. A persisted
/// barrier from those releases proves no completion or history support.
pub const released_scalar_window_decoder: u16 = 31;
pub const released_caption_selection_decoder: u16 = 34;

/// Only these released builds can receive an unlabelled ordinary row.
/// A missing probe or an intermediate value cannot authorize a downgrade.
pub fn releasedRowDecoder(version: u16) bool {
    return switch (version) {
        released_scalar_window_decoder, released_caption_selection_decoder => true,
        else => false,
    };
}

/// Completion admission, publication, participant recovery and root policy
/// ship together. Require a fresh all-member barrier before using any of them.
pub const batch_completion_admission_protocol_version = batch_history_control_protocol_version;
pub const batch_completion_publication_protocol_version = batch_history_control_protocol_version;
pub const batch_completion_recovery_protocol_version = batch_history_control_protocol_version;
pub const batch_history_policy_protocol_version = batch_history_control_protocol_version;
/// Version 35 retains whole-source purpose without copying root-local heads.
pub const batch_source_completion_protocol_version: u16 = 35;
/// Version 36 activates separately dispatched, frozen-owner source-plan staging.
pub const batch_source_plan_protocol_version: u16 = 36;
/// Version 37 admits atomic source-global checkpoint head intents.
pub const batch_source_checkpoint_protocol_version: u16 = 37;
/// Version 38 admits immutable bounded receipt windows before source BEGIN.
pub const batch_source_checkpoint_receipts_protocol_version: u16 = 38;
/// Version 39 retains and fences original source scope/attempt identity.
pub const batch_source_attempt_protocol_version: u16 = 39;
/// Version 40 dispatches source-scope bind/close/drop through the ordered owner.
pub const batch_source_scope_control_protocol_version: u16 = 40;
/// Version 41 applies original-coordinator-authorized source attempt retirement.
pub const batch_source_retirement_protocol_version: u16 = 41;
/// Version 46 orders cumulative physical producer intake closure separately from rows.
pub const batch_source_producer_closure_protocol_version: u16 = 46;
/// Version 47 applies original terminal legacy recovery with retained outcomes.
/// Version 48 persists the native Raft commit timestamp in ordinary row frames.
pub const batch_history_clock_protocol_version: u16 = 48;
/// Version 49 activates a clock-qualified retained-history enrollment.
pub const batch_history_clock_enrollment_protocol_version: u16 = 49;
pub const batch_legacy_terminal_resolution_protocol_version: u16 = 47;
/// Version 42 retains explicit ordinary transaction producer identity.
pub const batch_ordinary_producer_protocol_version: u16 = 42;
/// Version 44 retains explicit legacy completion producer identity.
pub const batch_legacy_producer_protocol_version: u16 = 44;
fn isLegacyProducer(value: anytype) bool {
    if (comptime !@hasField(@TypeOf(value), "legacy_producer")) return false;
    return value.legacy_producer;
}
fn isOrdinaryProducer(value: anytype) bool {
    if (comptime !@hasField(@TypeOf(value), "ordinary_producer")) return false;
    return value.ordinary_producer;
}
fn hasSourceScope(value: anytype) bool {
    if (comptime !@hasField(@TypeOf(value), "source_scope")) return false;
    return value.source_scope != null;
}
fn checkpointProtocol(value: anytype) u16 {
    // Generic callers may deliberately model older request layouts. This
    // branch is never selected by hasCheckpoint for those shapes.
    if (comptime !@hasField(@TypeOf(value), "source_checkpoint")) return batch_source_checkpoint_protocol_version;
    if (comptime @TypeOf(value.source_checkpoint) == bool) return if (value.source_checkpoint_receipts) batch_source_checkpoint_receipts_protocol_version else batch_source_checkpoint_protocol_version;
    return if (value.source_checkpoint.?.receipt_window != 0) batch_source_checkpoint_receipts_protocol_version else batch_source_checkpoint_protocol_version;
}
fn hasCheckpoint(value: anytype) bool {
    if (comptime !@hasField(@TypeOf(value), "source_checkpoint")) return false;
    return if (@TypeOf(value.source_checkpoint) == bool) value.source_checkpoint else value.source_checkpoint != null;
}
fn completionEnvelopeVersion(a: @import("std").mem.Allocator, bytes: []const u8, comptime certificate: bool) !u16 {
    const std = @import("std");
    if (bytes.len == 0 or bytes.len > 16 * 1024 * 1024) return error.InvalidTxnRecord;
    const Header = if (certificate) struct { certificate: struct { manifest: struct { version: u16 = 1 } } } else struct { admission: struct { version: u16 = 1 } };
    var parsed = std.json.parseFromSlice(Header, a, bytes, .{ .ignore_unknown_fields = true, .duplicate_field_behavior = .@"error" }) catch |err| return if (err == error.OutOfMemory) err else error.InvalidTxnRecord;
    defer parsed.deinit();
    return if (certificate) parsed.value.certificate.manifest.version else parsed.value.admission.version;
}
/// Version 43 preserves ordinary/legacy origin on the private row envelope.
pub const batch_row_producer_protocol_version: u16 = 43;
/// Version 45 preserves labelled BEGIN/PREPARE without history completion.
pub const batch_nonhistory_producer_protocol_version: u16 = 45;
fn isNonhistoryProducer(value: anytype) bool {
    if (!isLegacyProducer(value) and !isOrdinaryProducer(value)) return false;
    if (comptime !@hasField(@TypeOf(value), "completion_owner")) return false;
    return value.completion_owner == null;
}
/// The wire envelope and the decoded mutation each establish a floor.
pub fn withExactEnvelopeFloor(mutation_floor: ?u16, exact_envelope: bool) ?u16 {
    return if (exact_envelope)
        @max(mutation_floor orelse 0, batch_exact_prepare_protocol_version)
    else
        mutation_floor;
}

pub fn completionProtocolVersion(a: @import("std").mem.Allocator, request: anytype) !?u16 {
    if (comptime @hasField(@TypeOf(request), "source_producer")) {
        if (request.source_producer != .unlabelled) return batch_row_producer_protocol_version;
    }
    const mutation = request.transaction orelse return null;
    // Check the envelope before producer-specific floors. Version 4 writes a
    // different local admission record even when the source producer is ordinary.
    switch (mutation) {
        .begin => |value| {
            if (comptime @hasField(@TypeOf(value), "completion_admission")) {
                if (value.completion_admission) |bytes| {
                    if (try completionEnvelopeVersion(a, bytes, false) >= 4)
                        return batch_physical_completion_protocol_version;
                }
            }
        },
        .publish_completion => |value| {
            if (comptime @hasField(@TypeOf(value), "ordinary_release")) {
                if (value.ordinary_release != null) return batch_ordinary_completion_release_protocol_version;
            }
            if (comptime @hasField(@TypeOf(value), "release")) {
                if (value.release != null) return batch_external_completion_protocol_version;
            }
            if (try completionEnvelopeVersion(a, value.certificate, true) >= 4)
                return batch_physical_completion_protocol_version;
        },
        else => {},
    }
    return switch (mutation) {
        .publish_completion => |value| if (try completionEnvelopeVersion(a, value.certificate, true) >= 3) batch_completion_recovery_protocol_version else batch_completion_publication_protocol_version,
        .begin => |value| if (isNonhistoryProducer(value)) batch_nonhistory_producer_protocol_version else if (isLegacyProducer(value)) batch_legacy_producer_protocol_version else if (isOrdinaryProducer(value)) batch_ordinary_producer_protocol_version else if (hasSourceScope(value)) batch_source_attempt_protocol_version else if (hasCheckpoint(value)) checkpointProtocol(value) else if (value.source_purpose != null) batch_source_completion_protocol_version else if (value.completion_admission) |bytes| (if (try completionEnvelopeVersion(a, bytes, false) >= 3) batch_completion_recovery_protocol_version else batch_completion_admission_protocol_version) else if (value.completion_owner != null) batch_completion_admission_protocol_version else null,
        .prepare => |value| if (isNonhistoryProducer(value)) batch_nonhistory_producer_protocol_version else if (isLegacyProducer(value)) batch_legacy_producer_protocol_version else if (isOrdinaryProducer(value)) batch_ordinary_producer_protocol_version else if (hasSourceScope(value)) batch_source_attempt_protocol_version else if (hasCheckpoint(value)) checkpointProtocol(value) else if (value.source_purpose != null) batch_source_completion_protocol_version else if (value.completion_owner != null) batch_completion_admission_protocol_version else null,
        .resolve => |value| if (hasSourceScope(value)) batch_source_attempt_protocol_version else if (value.source_purpose != null) batch_source_completion_protocol_version else if (value.completion_owner != null) batch_completion_admission_protocol_version else null,
        else => null,
    };
}

/// Dedicated retained-history control entries require native ordered dispatch
/// and a durable all-applying-member activation barrier.
pub const batch_history_control_protocol_version: u16 = batch_source_completion_protocol_version;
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
/// Document retirement binds the exact source definition under the apply
/// writer and persists a source-only proof without a relational catalog.
pub const batch_document_retirement_protocol_version: u16 = 66;
/// Native row/table grants and their frozen 2PC references must be decoded by
/// every applying replica before the first private lock command is admitted.
pub const batch_sql_lock_protocol_version: u16 = 63;
/// Version 62 carries externally decided votes, admission deadlines and
/// irreversible read activation. Old members must never ignore these fields.
pub const batch_external_transaction_protocol_version: u16 = 62;
/// Version 61 admits metadata-authenticated whole-table deletion fencing and
/// retire-only FK controls under stable row policies. Older replicas must not
/// ignore that marker or reinterpret it as an ordinary topology operation.
pub const batch_sql_drop_control_protocol_version: u16 = 61;
/// Version 59 carries one tagged private-index effect per entry, including
/// fixed build/verification pages and terminal controls. It does not advertise
/// complete public index-publication support. Cancellation GC carries fixed
/// cursor/count or claim-prefix commitments, never borrowed selection pointers.
pub const batch_index_owner_control_protocol_version: u16 = 59;
/// Version 60 carries validation-only schema controls. Owner preparation runs
/// off the progress lane and committed dispatch shares the ordinary apply
/// boundary. Every applying member still needs the durable activation barrier.
pub const batch_schema_owner_control_protocol_version: u16 = 60;
/// Origin-bearing replica snapshots belong to that same all-member barrier.
/// Do not send a new envelope merely because the local binary can decode it.
pub const native_snapshot_origin_protocol_version = batch_schema_owner_control_protocol_version;
pub fn nativeSnapshotOriginEnabled(activated_protocol: u16) bool {
    return activated_protocol >= native_snapshot_origin_protocol_version;
}

/// Reserved decoder barrier for NRSP4. Advance the advertised batch protocol
/// only once followers can install and reopen independently keyed generations.
pub const native_managed_snapshot_protocol_version: u16 = 79;

pub fn graphCapabilityCoupled(data_version: u16, batch_version: u16) bool {
    return (data_version < 7 or batch_version >= batch_graph_transaction_protocol_version) and
        (data_version < 8 or batch_version >= batch_coupled_schema_policy_protocol_version);
}

test "graph capability never treats the decoder ceiling as serving support" {
    const testing = @import("std").testing;
    try testing.expect(graphCapabilityCoupled(6, batch_graph_transaction_protocol_version - 1));
    try testing.expect(!graphCapabilityCoupled(7, batch_graph_transaction_protocol_version - 1));
    try testing.expect(graphCapabilityCoupled(7, batch_graph_transaction_protocol_version));
    try testing.expect(!graphCapabilityCoupled(8, batch_coupled_schema_policy_protocol_version - 1));
    try testing.expect(graphCapabilityCoupled(8, batch_coupled_schema_policy_protocol_version));
    try testing.expect(maximum_decodable_batch_protocol_version >= batch_protocol_version);
}

test "upstream split finalization and draft artifact gates use distinct protocol versions" {
    const testing = @import("std").testing;
    try testing.expectEqual(@as(u16, 80), batch_split_finalize_ack_protocol_version);
    try testing.expectEqual(@as(u16, 104), batch_retained_literal_protocol_version);
    try testing.expect(batch_context_artifact_output_binding_protocol_version > batch_retained_literal_protocol_version);
    try testing.expectEqual(batch_restore_query_lineage_protocol_version, batch_protocol_version);
    try testing.expect(raft_portable_native_snapshot_protocol_version < quepaxa_generation_successor_decoder_version);
    try testing.expect(quepaxa_generation_successor_decoder_version < mounted_baseline_batch_floor);
    try testing.expect(!validBatchBarrier(0));
    try testing.expect(validBatchBarrier(raft_portable_native_snapshot_protocol_version));
    try testing.expect(!validBatchBarrier(quepaxa_generation_successor_decoder_version));
    try testing.expect(!validBatchBarrier(maximum_decodable_batch_protocol_version + 1));
    for ([_]u16{ mounted_baseline_batch_floor, mounted_timeline_batch_floor, mounted_successor_batch_floor }) |floor| {
        try testing.expect(isMountedStatementFloor(floor));
        try testing.expect(validBatchBarrier(floor));
        try testing.expect(!supportsPortableSnapshotFloor(floor));
    }
    for ([_]u16{ 127, 128, 129 }) |obsolete| {
        try testing.expect(!validBatchBarrier(obsolete));
        try testing.expectEqual(@as(u16, 0), mountedStatementDecoder(obsolete, mounted_timeline_profile, statement_install_format));
    }
    try testing.expectEqual(@as(u16, 0), mountedStatementDecoder(batch_protocol_version, 18, statement_install_format));
    try testing.expectEqual(@as(u16, 0), mountedStatementDecoder(batch_protocol_version, mounted_timeline_profile, 5));
    try testing.expectEqual(@as(u16, 0), mountedStatementDecoder(batch_protocol_version, 15, statement_install_format));
    try testing.expectEqual(mounted_successor_batch_floor, mountedStatementDecoder(batch_protocol_version, mounted_timeline_profile, statement_install_format));
    try testing.expectEqual(mounted_baseline_batch_floor, mountedStatementDecoder(mounted_baseline_batch_floor, mounted_timeline_profile, statement_install_format));
}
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

/// A decoder ceiling must not claim the retention apply protocol when this
/// serving compiler unit has no compiled native owner dispatch.
pub fn maximumForHistoryApply(native_history_apply: bool) u16 {
    return if (native_history_apply) batch_protocol_version else @min(batch_protocol_version, batch_prepared_enrichments_protocol_version);
}

test "source checkpoint receipt windows require activation before every BEGIN" {
    const std = @import("std");
    const Mutation = union(enum) {
        begin: struct { completion_admission: ?[]const u8 = null, completion_owner: ?u8 = null, source_purpose: ?[32]u8 = @splat(1), source_checkpoint: bool = true, source_checkpoint_receipts: bool = false },
        prepare: struct { completion_owner: ?u8 = null, source_purpose: ?[32]u8 = @splat(1), source_checkpoint: ?struct { receipt_window: u32 = 0 } = .{} },
        resolve: struct { completion_owner: ?u8 = null, source_purpose: ?[32]u8 = null },
        publish_completion: struct { certificate: []const u8 },
        other,
    };
    const Request = struct { transaction: ?Mutation };
    const a = std.testing.allocator;
    try std.testing.expectEqual(@as(?u16, 37), try completionProtocolVersion(a, Request{ .transaction = .{ .begin = .{} } }));
    try std.testing.expectEqual(@as(?u16, 38), try completionProtocolVersion(a, Request{ .transaction = .{ .begin = .{ .source_checkpoint_receipts = true } } }));
    try std.testing.expectEqual(@as(?u16, 37), try completionProtocolVersion(a, Request{ .transaction = .{ .prepare = .{} } }));
    try std.testing.expectEqual(@as(?u16, 38), try completionProtocolVersion(a, Request{ .transaction = .{ .prepare = .{ .source_checkpoint = .{ .receipt_window = 3 } } } }));
    try std.testing.expectEqual(@as(?u16, 35), try completionProtocolVersion(a, Request{ .transaction = .{ .begin = .{ .source_checkpoint = false } } }));
    try std.testing.expectEqual(@as(?u16, 35), try completionProtocolVersion(a, Request{ .transaction = .{ .prepare = .{ .source_checkpoint = null } } }));
}

test "raft batch scoped source attempts require protocol 39 before every phase" {
    const Request = struct {
        transaction: ?union(enum) {
            begin: struct { completion_admission: ?[]const u8 = null, completion_owner: ?u8 = 1, source_purpose: ?[32]u8 = @splat(1), source_scope: ?u8 = 1 },
            prepare: struct { completion_owner: ?u8 = 1, source_purpose: ?[32]u8 = @splat(1), source_scope: ?u8 = 1 },
            resolve: struct { completion_owner: ?u8 = 1, source_purpose: ?[32]u8 = @splat(1), source_scope: ?u8 = 1 },
            publish_completion: struct { certificate: []const u8 },
            ordinary: void,
        },
    };
    const a = @import("std").testing.allocator;
    for ([_]Request{ .{ .transaction = .{ .begin = .{} } }, .{ .transaction = .{ .prepare = .{} } }, .{ .transaction = .{ .resolve = .{} } } }) |request|
        try @import("std").testing.expectEqual(@as(?u16, 39), try completionProtocolVersion(a, request));
}

// These shared modules are also reachable from the physical implementation
// root. Keep the protocol and coordinator tests with the consumer.
const consumer_tests = if (@hasDecl(@import("antfly_source_root"), "implementation_tests_only") and
    @import("antfly_source_root").implementation_tests_only) struct {} else struct {
    test "data raft protocol distinguishes released row decoders from history activation" {
        const expect = @import("std").testing.expect;
        for ([_]u16{ 0, 30, 32, 33, 35, batch_row_producer_protocol_version, batch_protocol_version }) |version| try expect(!releasedRowDecoder(version));
        for ([_]u16{ 31, 34 }) |version| {
            try expect(releasedRowDecoder(version));
            try expect(version < batch_history_control_protocol_version);
            try expect(version < batch_history_policy_protocol_version);
            try expect(version < batch_completion_admission_protocol_version);
            try expect(version < batch_completion_publication_protocol_version);
            try expect(version < batch_completion_recovery_protocol_version);
        }
    }

    test "data raft protocol advertisement requires native history apply support" {
        const std = @import("std");
        try std.testing.expectEqual(batch_protocol_version, maximumForHistoryApply(true));
        try std.testing.expect(maximumForHistoryApply(false) < batch_history_control_protocol_version);
        try std.testing.expectEqual(batch_prepared_enrichments_protocol_version, maximumForHistoryApply(false));
    }

    test "completion recovery protocol classifies decoded envelope versions without downgrading legacy" {
        const std = @import("std");
        const a = std.testing.allocator;
        const Mutation = union(enum) {
            begin: struct { completion_admission: ?[]const u8 = null, completion_owner: ?u8 = null, source_purpose: ?[32]u8 = null },
            prepare: struct { completion_owner: ?u8 = null, source_purpose: ?[32]u8 = null },
            resolve: struct { completion_owner: ?u8 = null, source_purpose: ?[32]u8 = null },
            publish_completion: struct { certificate: []const u8 },
            other,
        };
        const Request = struct { transaction: ?Mutation };
        try std.testing.expectEqual(@as(?u16, null), try completionProtocolVersion(a, Request{ .transaction = null }));
        try std.testing.expectEqual(@as(?u16, batch_completion_admission_protocol_version), try completionProtocolVersion(a, Request{ .transaction = .{ .begin = .{ .completion_admission = "{\"admission\":{\"version\":2}}" } } }));
        try std.testing.expectEqual(@as(?u16, batch_completion_admission_protocol_version), try completionProtocolVersion(a, Request{ .transaction = .{ .begin = .{ .completion_admission = "{\"admission\":{}}" } } }));
        try std.testing.expectEqual(@as(?u16, batch_completion_recovery_protocol_version), try completionProtocolVersion(a, Request{ .transaction = .{ .begin = .{ .completion_admission = "{\"admission\":{\"ver\\u0073ion\":3}}" } } }));
        try std.testing.expectEqual(@as(?u16, batch_completion_publication_protocol_version), try completionProtocolVersion(a, Request{ .transaction = .{ .publish_completion = .{ .certificate = "{\"certificate\":{\"manifest\":{\"version\":2}}}" } } }));
        try std.testing.expectEqual(@as(?u16, batch_completion_recovery_protocol_version), try completionProtocolVersion(a, Request{ .transaction = .{ .publish_completion = .{ .certificate = "{\"certificate\":{\"manifest\":{\"version\":3}}}" } } }));
        try std.testing.expectError(error.InvalidTxnRecord, completionProtocolVersion(a, Request{ .transaction = .{ .begin = .{ .completion_admission = "{\"admission\":{\"version\":2,\"version\":3}}" } } }));
        try std.testing.expectEqual(@as(?u16, 35), try completionProtocolVersion(a, Request{ .transaction = .{ .begin = .{ .completion_owner = 1, .source_purpose = @splat(1) } } }));
        try std.testing.expectEqual(@as(?u16, 35), try completionProtocolVersion(a, Request{ .transaction = .{ .prepare = .{ .completion_owner = 1, .source_purpose = @splat(1) } } }));
        try std.testing.expectEqual(@as(?u16, 35), try completionProtocolVersion(a, Request{ .transaction = .{ .resolve = .{ .completion_owner = 1, .source_purpose = @splat(1) } } }));
        try std.testing.expectError(error.InvalidTxnRecord, completionEnvelopeVersion(a, "invalid", false));
        const Failure = struct {
            fn run(allocator: std.mem.Allocator) !void {
                try std.testing.expectEqual(@as(u16, 3), try completionEnvelopeVersion(allocator, "{\"admission\":{\"version\":3}}", false));
            }
        };
        try std.testing.checkAllAllocationFailures(a, Failure.run, .{});
    }

    test "data raft ordered history ordinary producer requires its own activation floor" {
        const std = @import("std");
        const Mutation = union(enum) {
            begin: struct { ordinary_producer: bool = false, completion_admission: ?[]const u8 = null, completion_owner: ?u8 = null, source_purpose: ?[32]u8 = null },
            prepare: struct { ordinary_producer: bool = false, completion_owner: ?u8 = null, source_purpose: ?[32]u8 = null },
            resolve: struct { completion_owner: ?u8 = null, source_purpose: ?[32]u8 = null },
            publish_completion: struct { certificate: []const u8 },
            other,
        };
        const Request = struct { transaction: ?Mutation };
        try std.testing.expectEqual(@as(?u16, 42), try completionProtocolVersion(std.testing.allocator, Request{ .transaction = .{ .begin = .{ .ordinary_producer = true, .completion_owner = 1 } } }));
        const begin: Request = .{ .transaction = .{ .begin = .{
            .ordinary_producer = true,
            .completion_owner = 1,
            .completion_admission = "{\"admission\":{\"version\":4}}",
        } } };
        try std.testing.expectEqual(@as(?u16, batch_physical_completion_protocol_version), try completionProtocolVersion(std.testing.allocator, begin));
        try std.testing.expectEqual(@as(?u16, batch_physical_completion_protocol_version), withExactEnvelopeFloor(try completionProtocolVersion(std.testing.allocator, begin), true));
        try std.testing.expectEqual(@as(?u16, batch_exact_prepare_protocol_version), withExactEnvelopeFloor(42, true));
        const publish: Request = .{ .transaction = .{ .publish_completion = .{
            .certificate = "{\"certificate\":{\"manifest\":{\"version\":4}}}",
        } } };
        try std.testing.expectEqual(@as(?u16, batch_physical_completion_protocol_version), try completionProtocolVersion(std.testing.allocator, publish));
        try std.testing.expectEqual(@as(?u16, 42), try completionProtocolVersion(std.testing.allocator, Request{ .transaction = .{ .prepare = .{ .ordinary_producer = true, .completion_owner = 1 } } }));
        try std.testing.expectEqual(@as(?u16, batch_completion_admission_protocol_version), try completionProtocolVersion(std.testing.allocator, Request{ .transaction = .{ .prepare = .{ .completion_owner = 1 } } }));
    }

    test "data raft ordered history row producer envelope requires separate activation" {
        const Request = @import("antfly_local_sources").storage_db_selected_root.db.types.BatchRequest;
        const a = @import("std").testing.allocator;
        const expect = @import("std").testing.expectEqual;
        try expect(@as(?u16, 43), try completionProtocolVersion(a, Request{ .source_producer = .ordinary }));
        try expect(@as(?u16, 43), try completionProtocolVersion(a, Request{ .source_producer = .legacy_cdc }));
        try expect(@as(?u16, null), try completionProtocolVersion(a, Request{}));
    }

    test "data raft ordered history nonhistory producer requires version 45 without completion admission" {
        const Mutation = union(enum) {
            begin: struct { ordinary_producer: bool = false, legacy_producer: bool = false, completion_admission: ?[]const u8 = null, completion_owner: ?u8 = null, source_purpose: ?[32]u8 = null },
            prepare: struct { ordinary_producer: bool = false, legacy_producer: bool = false, completion_owner: ?u8 = null, source_purpose: ?[32]u8 = null },
            resolve: struct { completion_owner: ?u8 = null, source_purpose: ?[32]u8 = null },
            publish_completion: struct { certificate: []const u8 },
            other,
        };
        const Request = struct { transaction: ?Mutation };
        const std = @import("std");
        for ([_]bool{ false, true }) |legacy| {
            const begin: Request = .{ .transaction = .{ .begin = .{ .ordinary_producer = !legacy, .legacy_producer = legacy } } };
            const prepare: Request = .{ .transaction = .{ .prepare = .{ .ordinary_producer = !legacy, .legacy_producer = legacy } } };
            try std.testing.expectEqual(@as(?u16, 45), try completionProtocolVersion(std.testing.allocator, begin));
            try std.testing.expectEqual(@as(?u16, 45), try completionProtocolVersion(std.testing.allocator, prepare));
        }
    }
};

comptime {
    if (@import("builtin").is_test) _ = consumer_tests;
}

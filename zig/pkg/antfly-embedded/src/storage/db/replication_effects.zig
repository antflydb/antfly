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

//! Portable committed-mutation codecs used by storage and replication adapters.
//! This owner encodes and decodes payloads; it never appends to a runtime log.
//!
//! The HA wire format is a stable replication envelope. Existing DB-specific
//! effect encodings, such as the derived/change journal payload, are nested as
//! payloads instead of becoming the HA record header itself.

const std = @import("std");
const record_writer = @import("antfly-json").recordWriter;
const record_reader = @import("antfly-json").records;
const Allocator = std.mem.Allocator;
const change_journal = @import("derived/change_journal.zig");
pub const primary_effect = @import("primary_effect.zig");
pub const schema_owner_control = @import("relational/schema_change/schema_owner_control.zig");
pub const publication_control = @import("logical_replication_control_frame.zig");
const db_types = @import("types.zig");
const replicated_mutation = @import("replicated_mutation.zig");

const replication_record = @import("replication_record.zig");
const schema_mod = @import("../schema.zig");

pub const AppendDerivedEffectOptions = struct {
    shard_id: ?u64 = null,
    table_id: ?u64 = null,
    commit_timestamp_ns: i64 = 0,
};

pub const AppendBatchMutationOptions = struct {
    shard_id: ?u64 = null,
    table_id: ?u64 = null,
    commit_timestamp_ns: i64 = 0,
};

pub const AppendMetadataMutationOptions = struct {
    shard_id: ?u64 = null,
    table_id: ?u64 = null,
    commit_timestamp_ns: i64 = 0,
};

pub const BatchMutationPayload = struct {
    /// The primary expands transforms before publishing. Preserve the original
    /// request identity separately from those materialized rows.
    client_receipt: ?db_types.ClientReceipt = null,
    dag_publication_seal: ?replicated_mutation.DagPublicationSeal = null,
    dag_publication_activation: ?replicated_mutation.DagPublicationActivation = null,
    dag_publication_resolution: ?replicated_mutation.DagPublicationResolution = null,
    dag_publication_preseal_abort: ?replicated_mutation.DagPublicationPresealAbort = null,
    dag_authority_vote: ?replicated_mutation.DagAuthorityVote = null,
    dag_authority_activation: ?replicated_mutation.DagAuthorityActivation = null,
    dag_authority_terminal: ?replicated_mutation.DagAuthorityTerminal = null,
    dag_receipt_release: ?replicated_mutation.DagReceiptRelease = null,
    journaled_finalize_outcome: ?replicated_mutation.JournaledFinalizeOutcome = null,
    accepted_inherited_publication: ?struct {} = null,
    context_dependency_effects: ?replicated_mutation.ContextDependencyEffects = null,
    index_owner_control: ?@import("relational/indexes/owner_control.zig").Frame = null,
    /// Original authority for ordinary rows and coordinated resolutions. Input
    /// provenance cannot substitute a standby-local replay sequence.
    ordinary_raft_entry: ?db_types.OrderedApplyReceipt = null,
    artifact_publication_raft_entry: ?db_types.OrderedApplyReceipt = null,
    artifact_publication_transport_raft_entry: ?db_types.OrderedApplyReceipt = null,
    merge_proof_adoption_raft_entry: ?db_types.OrderedApplyReceipt = null,
    native_topology_position: ?@import("receipt_position.zig").Native = null,
    artifact_catalog_raft_entry: ?db_types.OrderedApplyReceipt = null,
    /// Initial hidden FK owner controls are Raft decisions. Standby replay
    /// must preserve that exact entry identity for owner receipts and reject
    /// an ordinary batch carrying the same private command.
    initial_child_raft_entry: ?db_types.OrderedApplyReceipt = null,
    /// Graph owner seals bind a durable receipt to the primary's exact Raft
    /// apply entry; a standby must replay the same term/index.
    graph_retirement_raft_entry: ?db_types.OrderedApplyReceipt = null,
    dag_source_fence_raft_entry: ?db_types.OrderedApplyReceipt = null,
    /// Ordered FK installs replay their exact primary entry. Native installs
    /// use native_topology_position and a distinct reader version.
    restore_generation_admission_raft_entry: ?db_types.OrderedApplyReceipt = null,
    /// Original source cut identity, assigned by native apply, never by a caller.
    online_source_applied_index: ?u64 = null,
    restore_staging_bootstrap: ?@import("restore_staging_contract.zig").OwnerBootstrap = null,
    schema_version: u32 = 1,
    /// V21 protects the complete relationship apply contract while retaining
    /// the independently versioned control/receipt schema inside the envelope.
    apply_schema_version: ?u32 = null,
    request: db_types.BatchRequest,

    pub fn jsonStringify(self: BatchMutationPayload, writer: *std.json.Stringify) std.json.Stringify.Error!void {
        try writer.beginObject();
        inline for (comptime std.meta.fieldNames(BatchMutationPayload)) |name| {
            const value = @field(self, name);
            if (comptime std.mem.eql(u8, name, "client_receipt")) {
                // Keep unkeyed payload bytes stable and encode arbitrary digest
                // bytes as integer arrays even when they happen to be UTF-8.
                if (value) |receipt| {
                    try writer.objectField(name);
                    try @import("relational/integrity/json.zig").write(receipt, writer);
                }
                continue;
            }
            const emit = if (comptime std.mem.eql(u8, name, "context_dependency_effects") or std.mem.eql(u8, name, "accepted_inherited_publication") or std.mem.eql(u8, name, "journaled_finalize_outcome") or std.mem.eql(u8, name, "dag_source_fence_raft_entry") or std.mem.eql(u8, name, "dag_publication_seal") or std.mem.eql(u8, name, "dag_publication_activation") or std.mem.eql(u8, name, "dag_publication_resolution") or std.mem.eql(u8, name, "dag_publication_preseal_abort") or std.mem.eql(u8, name, "dag_authority_vote") or std.mem.eql(u8, name, "dag_authority_activation") or std.mem.eql(u8, name, "dag_authority_terminal") or std.mem.eql(u8, name, "dag_receipt_release"))
                value != null
            else if (comptime @typeInfo(@TypeOf(value)) == .optional)
                value != null or writer.options.emit_null_optional_fields
            else
                true;
            if (emit) {
                try writer.objectField(name);
                try writer.write(value);
            }
        }
        try writer.endObject();
    }
};

pub const committed_context_dependency_version: u32 = 37;
const accepted_inherited_publication_version = 38;
const accepted_inherited_finalize_version = 39;
pub const artifact_upload_journal_version = 40;
pub const artifact_upload_finalize_outcome_version = 41;
pub const first_artifact_journal_format = committed_context_dependency_version;
pub const dag_source_fence_journal_version: u32 = 42;
pub const dag_publication_seal_journal_version: u32 = 43;
pub const dag_publication_activation_journal_version: u32 = 44;
pub const dag_publication_resolution_journal_version: u32 = 45;
pub const dag_publication_preseal_abort_journal_version: u32 = 46;
pub const dag_authority_vote_journal_version: u32 = 47;
pub const dag_authority_activation_journal_version: u32 = 48;
pub const dag_authority_terminal_journal_version: u32 = 49;
pub const dag_receipt_release_journal_version: u32 = 50;
pub const graph_upload_begin_journal_version: u32 = 51;
pub const committed_context_row_evidence_version: u32 = 52;
pub const context_row_evidence_intent_version: u32 = 53;
pub const committed_context_inherited_rows_version: u32 = 54;
pub const context_inherited_rows_intent_version: u32 = 55;
pub const restore_artifact_lineage_version: u32 = 56;
pub const ordered_restore_artifact_page_version: u32 = 57;
pub const restore_query_lineage_version: u32 = 58;
pub const ordered_restore_query_lineage_version: u32 = 59;
// Reader capability for catalog execution overrides, independent of the
// bound publication envelope. Older standbys must upgrade before rotation.
pub const model_rotation_reader: u32 = bound_artifact_publication_version + 1;
pub const ordered_repair_reader: u32 = model_rotation_reader + 1;
pub const committed_context_statement_audience_version: u32 = ordered_repair_reader + 1;
pub const context_statement_audience_intent_version: u32 = committed_context_statement_audience_version + 1;
pub const statement_audience_page_reader: u32 = context_statement_audience_intent_version + 1;
pub const client_receipt_reader: u32 = statement_audience_page_reader + 1;
/// Older readers ignore unknown topology fields. Require explicit support
/// before a standby can replay an activated, private FK generation retirement.
pub const replicated_parent_loss_reader: u32 = client_receipt_reader + 1;
// Native FK admission consumes imported proof and advances the destination
// clock in one transaction. Older standbys must stop before this record.
pub const native_restore_generation_version: u32 = replicated_parent_loss_reader + 1;
pub const artifact_journal_format = native_restore_generation_version;

fn artifactReader(request: db_types.BatchRequest) ?u32 {
    if (request.relational_topology) |command| if (command.replicated_parent_loss) return replicated_parent_loss_reader;
    if (db_types.carriesStatementAudiencePage(request)) return statement_audience_page_reader;
    if (db_types.requiresOrderedRepairReader(request)) return ordered_repair_reader;
    if (db_types.requiresModelRotationReader(request)) return model_rotation_reader;
    return null;
}

/// Inspect the outer batch version without allocating row or artifact data.
pub fn batchMutationEnvelopeVersion(alloc: Allocator, payload: []const u8) !u32 {
    const Header = struct { schema_version: u32 = 1 };
    var parsed = try record_reader.parseFromSlice(Header, alloc, payload, .{ .ignore_unknown_fields = true });
    defer parsed.deinit();
    return parsed.value.schema_version;
}

const ContextDependencyEnvelope = struct {
    schema_version: u32,
    request: struct {},
    context_dependency_effects: replicated_mutation.ContextDependencyEffects,
};

fn isContextEffectsVersion(version: u32) bool {
    return version == committed_context_dependency_version or
        version == committed_context_row_evidence_version or version == committed_context_inherited_rows_version or
        version == committed_context_statement_audience_version;
}

pub fn validateContextDependencyEffectsRequest(request: db_types.BatchRequest) !void {
    if (!std.mem.eql(u8, &try canonicalRequestHash(request), &try canonicalRequestHash(.{})))
        return error.InvalidBatchRequest;
}

fn contextEffectsVersion(frame: replicated_mutation.ContextDependencyEffects) u32 {
    return if (frame.statement_audience == true)
        committed_context_statement_audience_version
    else if (frame.inherited_rows == true)
        committed_context_inherited_rows_version
    else if (frame.row_digests == true)
        committed_context_row_evidence_version
    else
        committed_context_dependency_version;
}

pub fn encodeContextDependencyEffectsAlloc(alloc: Allocator, frame: replicated_mutation.ContextDependencyEffects) ![]u8 {
    try frame.validate();
    return record_writer.valueAlloc(alloc, ContextDependencyEnvelope{ .schema_version = contextEffectsVersion(frame), .request = .{}, .context_dependency_effects = frame }, .{});
}

const DagPublicationSealEnvelope = struct {
    schema_version: u32,
    request: struct {},
    dag_publication_seal: replicated_mutation.DagPublicationSeal,
};

pub fn encodeDagPublicationSealAlloc(alloc: Allocator, seal: replicated_mutation.DagPublicationSeal) ![]u8 {
    try seal.validate();
    return record_writer.valueAlloc(alloc, DagPublicationSealEnvelope{
        .schema_version = dag_publication_seal_journal_version,
        .request = .{},
        .dag_publication_seal = seal,
    }, .{});
}

const DagPublicationActivationEnvelope = struct {
    schema_version: u32,
    request: struct {},
    dag_publication_activation: replicated_mutation.DagPublicationActivation,
};

pub fn encodeDagPublicationActivationAlloc(alloc: Allocator, frame: replicated_mutation.DagPublicationActivation) ![]u8 {
    try frame.validate();
    return record_writer.valueAlloc(alloc, DagPublicationActivationEnvelope{
        .schema_version = dag_publication_activation_journal_version,
        .request = .{},
        .dag_publication_activation = frame,
    }, .{});
}

const DagPublicationResolutionEnvelope = struct {
    schema_version: u32,
    request: struct {},
    dag_publication_resolution: replicated_mutation.DagPublicationResolution,
};

pub fn encodeDagPublicationResolutionAlloc(alloc: Allocator, frame: replicated_mutation.DagPublicationResolution) ![]u8 {
    try frame.validate();
    return record_writer.valueAlloc(alloc, DagPublicationResolutionEnvelope{
        .schema_version = dag_publication_resolution_journal_version,
        .request = .{},
        .dag_publication_resolution = frame,
    }, .{});
}

const DagPublicationPresealAbortEnvelope = struct {
    schema_version: u32,
    request: struct {},
    dag_publication_preseal_abort: replicated_mutation.DagPublicationPresealAbort,
};

pub fn encodeDagPublicationPresealAbortAlloc(alloc: Allocator, frame: replicated_mutation.DagPublicationPresealAbort) ![]u8 {
    try frame.validate();
    return record_writer.valueAlloc(alloc, DagPublicationPresealAbortEnvelope{
        .schema_version = dag_publication_preseal_abort_journal_version,
        .request = .{},
        .dag_publication_preseal_abort = frame,
    }, .{});
}

const DagAuthorityVoteEnvelope = struct {
    schema_version: u32,
    request: struct {},
    dag_authority_vote: replicated_mutation.DagAuthorityVote,
};

pub fn encodeDagAuthorityVoteAlloc(alloc: Allocator, frame: replicated_mutation.DagAuthorityVote) ![]u8 {
    try frame.validate();
    return record_writer.valueAlloc(alloc, DagAuthorityVoteEnvelope{
        .schema_version = dag_authority_vote_journal_version,
        .request = .{},
        .dag_authority_vote = frame,
    }, .{ .emit_strings_as_arrays = true });
}

const DagAuthorityActivationEnvelope = struct {
    schema_version: u32,
    request: struct {},
    dag_authority_activation: replicated_mutation.DagAuthorityActivation,
};

pub fn encodeDagAuthorityActivationAlloc(alloc: Allocator, frame: replicated_mutation.DagAuthorityActivation) ![]u8 {
    try frame.validate();
    return record_writer.valueAlloc(alloc, DagAuthorityActivationEnvelope{
        .schema_version = dag_authority_activation_journal_version,
        .request = .{},
        .dag_authority_activation = frame,
    }, .{});
}

const DagReceiptReleaseEnvelope = struct {
    schema_version: u32,
    request: struct {},
    dag_receipt_release: replicated_mutation.DagReceiptRelease,
};

pub fn encodeDagReceiptReleaseAlloc(alloc: Allocator, frame: replicated_mutation.DagReceiptRelease) ![]u8 {
    try frame.validate();
    return record_writer.valueAlloc(alloc, DagReceiptReleaseEnvelope{
        .schema_version = dag_receipt_release_journal_version,
        .request = .{},
        .dag_receipt_release = frame,
    }, .{});
}

const DagAuthorityTerminalEnvelope = struct {
    schema_version: u32,
    request: struct {},
    dag_authority_terminal: replicated_mutation.DagAuthorityTerminal,
};

pub fn encodeDagAuthorityTerminalAlloc(alloc: Allocator, frame: replicated_mutation.DagAuthorityTerminal) ![]u8 {
    try frame.validate();
    return record_writer.valueAlloc(alloc, DagAuthorityTerminalEnvelope{
        .schema_version = dag_authority_terminal_journal_version,
        .request = .{},
        .dag_authority_terminal = frame,
    }, .{});
}

const DagSourceFenceCommand = @import("../../graph/dag_authority.zig").SourceFenceCommand;

const DagSourceFenceEnvelope = struct {
    schema_version: u32,
    request: struct { dag_source_fence: DagSourceFenceCommand },
    dag_source_fence_raft_entry: db_types.OrderedApplyReceipt,
};

pub fn encodeDagSourceFenceAlloc(
    alloc: Allocator,
    request: db_types.BatchRequest,
    entry: db_types.OrderedApplyReceipt,
) ![]u8 {
    try DagSourceFenceCommand.validateRequest(request);
    if (entry.term == 0 or entry.index == 0) return error.InvalidBatchRequest;
    const command = request.dag_source_fence orelse return error.InvalidBatchRequest;
    // A scan cursor contains a physical key and may include arbitrary bytes.
    return record_writer.valueAlloc(alloc, DagSourceFenceEnvelope{
        .schema_version = dag_source_fence_journal_version,
        .request = .{ .dag_source_fence = command },
        .dag_source_fence_raft_entry = entry,
    }, .{ .emit_strings_as_arrays = true });
}

const graph_apply_envelope_version: u32 = 21;
const graph_adoption_version: u32 = 26;

fn encodeBatchPayloadAlloc(alloc: Allocator, input: BatchMutationPayload) ![]u8 {
    var payload = input;
    // Legacy readers ignore unknown JSON fields. A receipt-bearing batch must
    // require a capable reader even when replaying a retained log after failover.
    if (payload.client_receipt != null) {
        try validateClientReceiptPayload(&payload);
        payload.apply_schema_version = input.schema_version;
        payload.schema_version = client_receipt_reader;
        return record_writer.valueAlloc(alloc, payload, .{});
    }
    // Capability checks at proposal time cannot protect a new standby
    // streaming retained records. Mark the enclosing record as well. The
    // independent apply version still owns all receipt/graph semantics.
    if (artifactReader(input.request)) |reader| {
        payload.apply_schema_version = input.schema_version;
        payload.schema_version = reader;
        return record_writer.valueAlloc(alloc, payload, .{});
    }
    // The audience formats independently require a decoder that understands
    // the whole page. The graph wrapper accepts only legacy inner versions.
    if (payload.schema_version != merge_context_audience_version and payload.schema_version != merge_context_audience_tail_version and
        payload.schema_version != restore_context_audience_version and payload.schema_version != restore_owner_audience_version and
        payload.schema_version != restore_missing_audience_version and
        payload.schema_version != restore_artifact_lineage_version and
        payload.schema_version != ordered_restore_artifact_page_version and
        payload.schema_version != restore_query_lineage_version and
        payload.schema_version != ordered_restore_query_lineage_version and
        payload.schema_version != inherited_context_audience_intent_version and
        payload.schema_version != context_row_evidence_intent_version and
        payload.schema_version != context_inherited_rows_intent_version and
        payload.schema_version != context_statement_audience_intent_version and
        payload.accepted_inherited_publication == null and
        payload.schema_version != graph_upload_begin_journal_version and
        payload.schema_version != artifact_upload_journal_version and
        payload.schema_version != artifact_upload_finalize_outcome_version and
        db_types.requiresGraphRelationshipProtocol(payload.request))
    {
        payload.apply_schema_version = payload.schema_version;
        payload.schema_version = graph_apply_envelope_version;
    }
    return record_writer.valueAlloc(alloc, payload, .{});
}

/// Only ordinary row batches can carry client receipts. An owner control has
/// a separate apply path that would otherwise discard the client identity.
/// The duplicate replay projection uses the same checks on its retained fields.
pub fn validateClientReceiptPayload(payload: anytype) !void {
    @setEvalBranchQuota(10000);
    const expected: u32 = if (payload.ordinary_raft_entry != null) 15 else 1;
    if (payload.client_receipt == null or payload.schema_version != expected or payload.apply_schema_version != null)
        return error.UnsupportedBatchMutationPayloadVersion;
    if (payload.ordinary_raft_entry) |entry| if (entry.term == 0 or entry.index == 0) return error.InvalidBatchRequest;
    inline for (comptime std.meta.fieldNames(@TypeOf(payload.*))) |name| {
        if (comptime std.mem.eql(u8, name, "client_receipt") or std.mem.eql(u8, name, "ordinary_raft_entry") or
            std.mem.eql(u8, name, "schema_version") or std.mem.eql(u8, name, "apply_schema_version") or
            std.mem.eql(u8, name, "request")) continue;
        if (@field(payload.*, name) != null) return error.InvalidBatchRequest;
    }
    const request = &payload.request;
    if (request.graph_endpoint_cleanup) return error.InvalidBatchRequest;
    inline for (comptime std.meta.fieldNames(@TypeOf(request.*))) |name| {
        if (comptime @typeInfo(@FieldType(@TypeOf(request.*), name)) != .optional) continue;
        if (comptime std.mem.eql(u8, name, "schema_version") or std.mem.eql(u8, name, "relational_schema_version") or
            std.mem.eql(u8, name, "relational_integrity_generation_set") or std.mem.eql(u8, name, "trigger_preparation_command_digest") or
            std.mem.eql(u8, name, "commit_requires") or std.mem.eql(u8, name, "prepared_enrichments_json")) continue;
        if (@field(request.*, name) != null) return error.InvalidBatchRequest;
    }
}

fn unwrapClientReceipt(payload: anytype) !void {
    if (payload.schema_version != client_receipt_reader) {
        if (payload.client_receipt != null) return error.UnsupportedBatchMutationPayloadVersion;
        return;
    }
    payload.schema_version = payload.apply_schema_version orelse return error.UnsupportedBatchMutationPayloadVersion;
    payload.apply_schema_version = null;
    try validateClientReceiptPayload(payload);
}

/// Unwrap only after checking both the outer capability and inner schema.
/// Existing receipt validators continue to own each control's apply contract.
fn unwrapSchemaVersion(version: *u32, inner: *?u32) !void {
    if (version.* == graph_apply_envelope_version or version.* == 20) {
        const apply = inner.* orelse return error.UnsupportedBatchMutationPayloadVersion;
        if (apply == 0 or apply >= 20) return error.UnsupportedBatchMutationPayloadVersion;
        version.* = apply;
        inner.* = null;
    } else if (inner.* != null) return error.UnsupportedBatchMutationPayloadVersion;
}

fn unwrapArtifactReader(version: *u32, inner: *?u32) !void {
    if (version.* != model_rotation_reader and version.* != ordered_repair_reader and version.* != statement_audience_page_reader and
        version.* != replicated_parent_loss_reader) return;
    const apply = inner.* orelse return error.UnsupportedBatchMutationPayloadVersion;
    if (apply == 0 or apply >= model_rotation_reader or apply == 20 or apply == graph_apply_envelope_version)
        return error.UnsupportedBatchMutationPayloadVersion;
    version.* = apply;
    inner.* = null;
}

fn unwrapGraphApplyEnvelope(payload: *BatchMutationPayload) !void {
    if ((payload.schema_version == graph_apply_envelope_version or payload.schema_version == 20) and !db_types.requiresGraphRelationshipProtocol(payload.request))
        return error.UnsupportedBatchMutationPayloadVersion;
    try unwrapSchemaVersion(&payload.schema_version, &payload.apply_schema_version);
}

/// Page semantics cannot be silently ignored by older standbys. Their V1
/// decoder rejects V2 before applying rows, independently of Raft negotiation.
fn hasSqlLocks(request: db_types.BatchRequest) bool {
    if (request.sql_lock != null) return true;
    return if (request.transaction) |transaction| transaction == .begin and transaction.begin.sql_locks != null else false;
}
// Older standby decoders must reject these entries rather than ignoring
// the additional publication semantics.
const bound_artifact_publication_version: u32 = 60;
const bound_artifact_finalize_version = 27;
const audience_artifact_publication_version = 28;
const audience_artifact_finalize_version = 29;
const merge_context_audience_version = 30;
const merge_context_audience_tail_version = 31;
pub const restore_context_audience_version = 33;
pub const restore_owner_audience_version = 34;
pub const restore_missing_audience_version = 35;
pub const inherited_context_audience_intent_version = 36;

fn contextIntentVersion(command: anytype) ?u32 {
    if (command.carries_statement_audience) return context_statement_audience_intent_version;
    if (command.carries_inherited_rows) return context_inherited_rows_intent_version;
    if (command.carries_row_digests) return context_row_evidence_intent_version;
    if (command.carries_inherited_audience) return inherited_context_audience_intent_version;
    return null;
}

fn batchMutationVersion(request: db_types.BatchRequest) u32 {
    if (request.context_dependency) |command| {
        if (contextIntentVersion(command)) |version| return version;
    }
    if (hasSqlLocks(request)) return 24;
    if (request.resolver_review != null) return 22;
    if (request.graph_endpoint_cleanup) return 18;
    if (request.merge_proof_adoption) |command| return if (command.graph_rebinding) graph_adoption_version else 17;
    if (request.artifact_publication_transport) |upload| {
        if (upload.graph_journal) return graph_upload_begin_journal_version;
        if (upload.standby_journal) return artifact_upload_journal_version;
        if (request.record_context_artifact_audience) return audience_artifact_finalize_version;
        return if (request.bind_context_artifact_output) bound_artifact_finalize_version else 16;
    }
    if (request.artifact_publication != null) {
        if (request.record_context_artifact_audience) return audience_artifact_publication_version;
        return if (request.bind_context_artifact_output) bound_artifact_publication_version else 14;
    }
    if (request.online_source) |command| if (command.capturesContextAudiences()) return merge_context_audience_tail_version;
    if (request.artifact_catalog != null) return 12;
    if (request.merge_page) |page| if (page.context_audience_keys.len != 0) {
        return if (page.phase == .tail) merge_context_audience_tail_version else merge_context_audience_version;
    };
    if (request.restore_staging) |command| {
        if (command.restoresQueryLineage()) return restore_query_lineage_version;
        if (command.carriesArtifactLineage()) return restore_artifact_lineage_version;
        if (command.qualifiesMissingArtifactAudiences()) return restore_missing_audience_version;
        if (command.bindsArtifactAudiences()) return restore_owner_audience_version;
        if (command.carriesArtifactAudiences()) return restore_context_audience_version;
        if (command == .import_page and command.import_page.source_generation_proof_page) return 11;
    }
    if (request.restore_staging) |command| if (command == .install_generation_admissions) return 10;
    if (request.relational_topology) |command| switch (command.action) {
        .provision_initial_child, .release_initial_child, .cancel_initial_child => return 8,
        .seal_graph_retirement => return 9,
        else => {},
    };
    if (request.relational_topology) |command| if (command.action == .begin and command.graph_retirement != null) return 9;
    if (request.restore_staging != null or request.online_source != null or
        (if (request.merge_page) |page| page.source.retention != null else false) or
        (if (request.merge_checkpoint) |checkpoint| if (checkpoint.page_source) |source| source.retention != null else false else false)) return 7;
    if (request.restore_staging != null or request.online_source != null or
        (if (request.merge_page) |page| page.source.integrity != null else false) or
        (if (request.merge_checkpoint) |checkpoint| if (checkpoint.page_source) |source| source.integrity != null else false else false)) return 6;
    if (if (request.merge_page) |page| page.next_snapshot_position != null else false) return 5;
    if (request.online_source != null or (if (request.merge_page) |page| page.chunk != null else false)) return 4;
    if ((if (request.merge_page) |page| page.source.retention != null else false) or
        (if (request.merge_checkpoint) |checkpoint| if (checkpoint.page_source) |source| source.retention != null else false else false)) return 3;
    if (request.merge_page != null) return 2;
    if (request.merge_checkpoint) |checkpoint|
        if (checkpoint.page_source != null or checkpoint.page_receiver_namespace != null) return 2;
    return 1;
}

test "storage.hot_standby graph retirement begin and seal require versioned standby decoder" {
    const alloc = std.testing.allocator;
    const scope: @import("graph_retirement_seal.zig").Scope = .{
        .fence = .{ .role = .rewrite_source, .transition_id = 7, .attempt = 1, .admission_epoch = 1, .peer_group_id = 401, .owner_group_id = 301, .namespace = .{ .table_id = 9, .shard_id = 301, .range_id = 301 }, .catalog_digest = @splat(4) },
        .plan_id = @splat(1),
        .plan_digest = @splat(2),
        .target_table_id = 10,
        .graph_config_digest = @splat(3),
    };
    inline for (.{ .begin, .seal_graph_retirement }) |action| {
        const request: db_types.BatchRequest = .{ .relational_topology = .{ .action = action, .fence = scope.fence, .graph_retirement = scope } };
        const encoded = if (action == .seal_graph_retirement)
            try encodeGraphRetirementSealMutationRequestAlloc(alloc, request, .{ .term = 2, .index = 3 })
        else
            try encodeBatchMutationRequestAlloc(alloc, request);
        defer alloc.free(encoded);
        var record: replication_record.RecordView = .{ .kind = .batch_mutation, .payload_codec = .json, .cluster_id = 1, .timeline_id = 1, .epoch = 1, .lsn = 1, .previous_lsn = 0, .payload = encoded };
        var decoded = try decodeBatchMutationRequest(alloc, record);
        defer decoded.deinit();
        try std.testing.expectEqual(@as(u32, 9), decoded.value.schema_version);
        try std.testing.expect(decoded.value.request.relational_topology.?.graph_retirement.?.eql(scope));
        if (action == .seal_graph_retirement) {
            try std.testing.expectEqual(@as(u64, 3), decoded.value.graph_retirement_raft_entry.?.index);
            try std.testing.expectError(error.InvalidGraphRetirementSeal, encodeBatchMutationRequestAlloc(alloc, request));
        } else try std.testing.expect(decoded.value.graph_retirement_raft_entry == null);
        const downgraded = try std.json.Stringify.valueAlloc(alloc, BatchMutationPayload{ .request = request }, .{});
        defer alloc.free(downgraded);
        record.payload = downgraded;
        try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeBatchMutationRequest(alloc, record));
    }
}

test "storage.hot_standby replicated initial parent loss retains the ordered decision and reader floor" {
    const t = std.testing;
    const a = t.allocator;
    const transition: @import("relational/integrity/generation_admission.zig").Transition = .{
        .child_table_id = 7,
        .child_table_name = "private",
        .constraint_name = "fk",
        .expected_generation = null,
        .next_generation = @splat(2),
        .plan_id = @splat(1),
        .decision_digest = @splat(3),
    };
    const request: db_types.BatchRequest = .{ .relational_topology = .{
        .action = .cancel,
        .fence = .{
            .role = .child_generation_parent,
            .transition_id = std.mem.readInt(u64, transition.plan_id[0..8], .little),
            .attempt = std.mem.readInt(u64, transition.plan_id[8..16], .little),
            .owner_group_id = 11,
            .peer_group_id = 11,
            .namespace = .{ .table_id = 13, .shard_id = 14, .range_id = 15 },
            .catalog_digest = @splat(4),
        },
        .child_generations = &.{transition},
        .replicated_parent_loss = true,
    } };
    const entry: db_types.OrderedApplyReceipt = .{ .term = 2, .index = 31 };
    try t.expectError(error.InvalidBatchRequest, encodeBatchMutationRequestAlloc(a, request));
    const encoded = try encodeRaftBatchMutationRequestAlloc(a, request, entry);
    defer a.free(encoded);
    try t.expectEqual(@as(u32, 66), client_receipt_reader);
    try t.expectEqual(@as(u32, 67), replicated_parent_loss_reader);
    try t.expectEqual(replicated_parent_loss_reader, try batchMutationEnvelopeVersion(a, encoded));
    var record: replication_record.RecordView = .{ .kind = .batch_mutation, .payload_codec = .json, .cluster_id = 1, .timeline_id = 1, .epoch = 1, .lsn = 1, .previous_lsn = 0, .payload = encoded };
    var decoded = try decodeBatchMutationRequest(a, record);
    defer decoded.deinit();
    try t.expectEqual(@as(u32, 15), decoded.value.schema_version);
    try t.expectEqual(entry, decoded.value.ordinary_raft_entry.?);
    try t.expect(decoded.value.request.relational_topology.?.replicated_parent_loss);
    try t.expect((try decodeRestoreFinishForReplay(a, record)) == null);
    const downgraded = try std.json.Stringify.valueAlloc(a, decoded.value, .{});
    defer a.free(downgraded);
    record.payload = downgraded;
    try t.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeBatchMutationRequest(a, record));
    try t.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeRestoreFinishForReplay(a, record));
    // A standby that only enrolled the receipt reader cannot replay a
    // private generation retirement under that older envelope.
    const receipt_only = try std.json.Stringify.valueAlloc(a, BatchMutationPayload{ .schema_version = client_receipt_reader, .apply_schema_version = 15, .ordinary_raft_entry = entry, .request = request }, .{});
    defer a.free(receipt_only);
    record.payload = receipt_only;
    try t.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeBatchMutationRequest(a, record));
    try t.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeRestoreFinishForReplay(a, record));
    const missing = try std.json.Stringify.valueAlloc(a, BatchMutationPayload{ .schema_version = replicated_parent_loss_reader, .apply_schema_version = 15, .request = request }, .{});
    defer a.free(missing);
    record.payload = missing;
    try t.expectError(error.InvalidBatchRequest, decodeBatchMutationRequest(a, record));
    try t.expectError(error.InvalidBatchRequest, decodeRestoreFinishForReplay(a, record));
}

test "storage.hot_standby mapped restore admissions require original Raft receipt identity" {
    const alloc = std.testing.allocator;
    const contract = @import("restore_staging_contract.zig");
    const mappings = [_]contract.GenerationAdmissionMapping{.{
        .source_child_table_id = 11,
        .source_child_table_name = "children",
        .target_child_table_id = 21,
        .target_child_table_name = "children",
        .constraint_name = "parent_fk",
        .source_generation = @splat(1),
        .target_generation = @splat(2),
        .source_scope_digest = @splat(3),
    }};
    const request: db_types.BatchRequest = .{ .restore_staging = .{ .install_generation_admissions = .{
        .scope = @splat(4),
        .source_summary_digest = @splat(5),
        .mappings = &mappings,
    } } };
    try std.testing.expectError(error.InvalidRestoreStagingCommand, encodeBatchMutationRequestAlloc(alloc, request));
    const encoded = try encodeRestoreGenerationAdmissionMutationRequestAlloc(alloc, request, .{ .term = 6, .index = 7 });
    defer alloc.free(encoded);
    var record: replication_record.RecordView = .{ .kind = .batch_mutation, .payload_codec = .json, .cluster_id = 1, .timeline_id = 1, .epoch = 1, .lsn = 1, .previous_lsn = 0, .payload = encoded };
    var decoded = try decodeBatchMutationRequest(alloc, record);
    defer decoded.deinit();
    try std.testing.expectEqual(@as(u32, 10), decoded.value.schema_version);
    try std.testing.expectEqual(@as(u64, 6), decoded.value.restore_generation_admission_raft_entry.?.term);
    const stamp: @import("receipt_position.zig").Native = .{ .namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 3 }, .sequence = 4 };
    const native_bytes = try encodeNativeRestoreAdmissionAlloc(alloc, request, stamp);
    defer alloc.free(native_bytes);
    record.payload = native_bytes;
    var local = try decodeBatchMutationRequest(alloc, record);
    defer local.deinit();
    try std.testing.expectEqual(native_restore_generation_version, try batchMutationEnvelopeVersion(alloc, native_bytes));
    try std.testing.expect(native_restore_generation_version > client_receipt_reader);
    try std.testing.expectEqualDeep(stamp, local.value.native_topology_position.?);
    try std.testing.expect(try decodeRestoreFinishForReplay(alloc, record) == null);
    try std.testing.expect(local.value.restore_generation_admission_raft_entry == null);
    var mixed = local.value;
    mixed.restore_generation_admission_raft_entry = decoded.value.restore_generation_admission_raft_entry;
    const invalid = try std.json.Stringify.valueAlloc(alloc, mixed, .{});
    defer alloc.free(invalid);
    record.payload = invalid;
    try std.testing.expectError(error.InvalidRestoreStagingCommand, decodeBatchMutationRequest(alloc, record));
    try std.testing.expectError(error.InvalidRestoreStagingCommand, decodeRestoreFinishForReplay(alloc, record));
    var unrelated = request;
    unrelated.deletes = &.{"other"};
    try std.testing.expectError(error.InvalidRestoreStagingCommand, encodeNativeRestoreAdmissionAlloc(alloc, unrelated, stamp));
    const missing = try std.json.Stringify.valueAlloc(alloc, BatchMutationPayload{ .schema_version = 10, .request = request }, .{});
    defer alloc.free(missing);
    record.payload = missing;
    try std.testing.expectError(error.InvalidRestoreStagingCommand, decodeBatchMutationRequest(alloc, record));
    const downgraded = try std.json.Stringify.valueAlloc(alloc, BatchMutationPayload{ .schema_version = 7, .request = request }, .{});
    defer alloc.free(downgraded);
    record.payload = downgraded;
    try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeBatchMutationRequest(alloc, record));
}

test "storage.hot_standby source generation proof page requires versioned standby decoder" {
    const alloc = std.testing.allocator;
    const request: db_types.BatchRequest = .{ .restore_staging = .{ .import_page = .{
        .expected = @splat(1),
        .next = "proof progress",
        .scope = @splat(2),
        .timestamps = &.{},
        .source_generation_proof_page = true,
        .artifacts = &.{},
    } } };
    const encoded = try encodeBatchMutationRequestAlloc(alloc, request);
    defer alloc.free(encoded);
    var record: replication_record.RecordView = .{ .kind = .batch_mutation, .payload_codec = .json, .cluster_id = 1, .timeline_id = 1, .epoch = 1, .lsn = 1, .previous_lsn = 0, .payload = encoded };
    var decoded = try decodeBatchMutationRequest(alloc, record);
    defer decoded.deinit();
    try std.testing.expectEqual(@as(u32, 11), decoded.value.schema_version);
    try std.testing.expect(decoded.value.request.restore_staging.?.import_page.source_generation_proof_page);
    const downgraded = try std.json.Stringify.valueAlloc(alloc, BatchMutationPayload{ .schema_version = 7, .request = request }, .{});
    defer alloc.free(downgraded);
    record.payload = downgraded;
    try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeBatchMutationRequest(alloc, record));
}

test "storage.hot_standby inherited context audience intents require their decoder version" {
    const alloc = std.testing.allocator;
    const request: db_types.BatchRequest = .{ .context_dependency = .{
        .carries_inherited_audience = true,
        .puts = &.{.{ .key = "01", .value = "02" }},
    } };
    const encoded = try encodeBatchMutationRequestAlloc(alloc, request);
    defer alloc.free(encoded);
    var record: replication_record.RecordView = .{ .kind = .batch_mutation, .payload_codec = .json, .cluster_id = 1, .timeline_id = 1, .epoch = 1, .lsn = 1, .previous_lsn = 0, .payload = encoded };
    var decoded = try decodeBatchMutationRequest(alloc, record);
    defer decoded.deinit();
    try std.testing.expectEqual(@as(u32, inherited_context_audience_intent_version), decoded.value.schema_version);
    try std.testing.expect(decoded.value.request.context_dependency.?.carries_inherited_audience);
    try std.testing.expect((try decodeRestoreFinishForReplay(alloc, record)) == null);

    const downgraded = try std.json.Stringify.valueAlloc(alloc, BatchMutationPayload{ .request = request }, .{});
    defer alloc.free(downgraded);
    record.payload = downgraded;
    try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeBatchMutationRequest(alloc, record));
    try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeRestoreFinishForReplay(alloc, record));
}

pub fn encodeInitialChildMutationRequestAlloc(alloc: Allocator, request: db_types.BatchRequest, entry: db_types.OrderedApplyReceipt) ![]u8 {
    if (batchMutationVersion(request) != 8 or entry.term == 0 or entry.index == 0) return error.InvalidInitialChildPublication;
    try validatePageFields(request);
    return encodeBatchPayloadAlloc(alloc, BatchMutationPayload{
        .schema_version = 8,
        .request = request,
        .initial_child_raft_entry = entry,
    });
}

test "storage.hot_standby initial hidden FK HA payload preserves exact Raft receipt identity" {
    const alloc = std.testing.allocator;
    const fence: @import("relational/integrity/topology_contract.zig").Fence = .{
        .role = .child_generation_source,
        .transition_id = 7,
        .attempt = 1,
        .admission_epoch = 1,
        .peer_group_id = 9,
        .owner_group_id = 9,
        .namespace = .{ .table_id = 7, .shard_id = 9, .range_id = 9 },
        .catalog_digest = @splat(3),
    };
    const req: db_types.BatchRequest = .{ .relational_topology = .{ .action = .cancel_initial_child, .fence = fence, .initial_child_control = .{
        .plan_id = @splat(1),
        .plan_digest = @splat(2),
        .schema_version = 0,
        .schema_digest = @splat(4),
        .public_schema_json_digest = @splat(5),
        .catalog_digest = @splat(3),
    } } };
    try std.testing.expectError(error.InvalidInitialChildPublication, encodeBatchMutationRequestAlloc(alloc, req));
    const encoded = try encodeInitialChildMutationRequestAlloc(alloc, req, .{ .term = 2, .index = 5 });
    defer alloc.free(encoded);
    var parsed = try std.json.parseFromSlice(BatchMutationPayload, alloc, encoded, .{});
    defer parsed.deinit();
    try std.testing.expectEqual(@as(u32, 8), parsed.value.schema_version);
    try std.testing.expectEqual(@as(u64, 5), parsed.value.initial_child_raft_entry.?.index);
}

fn validatePageFields(request: db_types.BatchRequest) !void {
    if (request.restore_staging) |control| switch (control) {
        .import_page, .rewrite_page => |page| if (page.restore_query_lineage and !control.restoresQueryLineage()) return error.InvalidBatchRequest,
        else => {},
    };
    try @import("resolver_review.zig").validateRequest(request);
    try @import("merge_proof_adoption.zig").validateRequest(request);
    try @import("artifact_inventory.zig").validateRequest(request);
    try @import("online_source_contract.zig").validateRequest(request);
    try @import("merge_page_contract.zig").validateRequest(request);
    if (request.merge_checkpoint) |checkpoint| {
        if ((checkpoint.page_source != null) != (checkpoint.page_receiver_namespace != null)) return error.InvalidMergePage;
        if (checkpoint.page_source) |source| {
            if (checkpoint.kind != .begin_copy and !(checkpoint.kind == .accept and (source.integrity != null or source.artifact_catalog != null))) return error.InvalidMergePage;
            try source.validate();
            const receiver = checkpoint.page_receiver_namespace.?;
            if (receiver.table_id == 0 or receiver.shard_id == 0 or receiver.range_id == 0) return error.InvalidMergePage;
        }
    }
}

test "storage.hot_standby HA integrity mutations preserve binary keys and absent versus empty guards" {
    const alloc = std.testing.allocator;
    const binary = &[_]u8{ 0, 255, 192, 128, 34 };
    const encoded = try encodeBatchMutationRequestAlloc(alloc, .{
        .relational_schema_version = 7,
        .relational_integrity_generation_set = @splat(255),
        .integrity = &.{
            .{ .routing_key = binary, .key = binary, .kind = .guard },
            .{ .routing_key = binary, .key = binary, .kind = .put, .value = binary, .expected_value = "" },
        },
    });
    defer alloc.free(encoded);
    var parsed = try std.json.parseFromSlice(BatchMutationPayload, alloc, encoded, .{ .allocate = .alloc_always });
    defer parsed.deinit();
    try std.testing.expectEqual(@as(?u32, 7), parsed.value.request.relational_schema_version);
    try std.testing.expectEqual(@as([32]u8, @splat(255)), parsed.value.request.relational_integrity_generation_set.?);
    const operations = parsed.value.request.integrity;
    try std.testing.expectEqualSlices(u8, binary, operations[0].key);
    try std.testing.expect(operations[0].expected_value == null);
    try std.testing.expectEqualSlices(u8, "", operations[1].expected_value.?);
    try std.testing.expectEqualSlices(u8, binary, operations[1].value.?);
}

test "storage.hot_standby merge pages require version two and reject silent downgrade" {
    const alloc = std.testing.allocator;
    const pages = @import("merge_page_contract.zig");
    const namespace = @import("doc_identity_namespace.zig").Namespace{ .table_id = 1, .shard_id = 2, .range_id = 3 };
    var request: db_types.BatchRequest = .{
        .merge_replication = .{
            .transition_id = 4,
            .donor_group_id = 5,
            .receiver_group_id = 6,
            .identity_namespace = namespace,
            .copy_attempt = .{ .donor_term = 1, .sequence = 1 },
        },
        .merge_page = .{
            .source = .{ .namespace = namespace, .pin_digest = @splat(255), .applied_index = 7 },
            .sequence = 1,
            .phase = .cleanup,
            .exhausted = true,
            .digest = @splat(0),
        },
    };
    request.merge_page.?.digest = pages.commandDigest(request);
    const bytes = try encodeBatchMutationRequestAlloc(alloc, request);
    defer alloc.free(bytes);
    var record: replication_record.RecordView = .{
        .kind = .batch_mutation,
        .payload_codec = .json,
        .cluster_id = 1,
        .timeline_id = 1,
        .epoch = 1,
        .lsn = 1,
        .previous_lsn = 0,
        .payload = bytes,
    };
    var decoded = try decodeBatchMutationRequest(alloc, record);
    defer decoded.deinit();
    try std.testing.expectEqual(@as(u32, 2), decoded.value.schema_version);
    try std.testing.expectEqualDeep(request.merge_page.?, decoded.value.request.merge_page.?);
    try std.testing.expect(try decodeRestoreFinishForReplay(alloc, record) == null);
    // This is the same version check made by the previous standby decoder.
    const Legacy = struct { schema_version: u32 = 1 };
    var legacy = try std.json.parseFromSlice(Legacy, alloc, bytes, .{ .ignore_unknown_fields = true });
    defer legacy.deinit();
    try std.testing.expect(legacy.value.schema_version != 1);
    const downgraded = try std.json.Stringify.valueAlloc(alloc, BatchMutationPayload{ .request = request }, .{});
    defer alloc.free(downgraded);
    record.payload = downgraded;
    try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeBatchMutationRequest(alloc, record));
    try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeRestoreFinishForReplay(alloc, record));
    const checkpoint = db_types.BatchRequest{ .merge_checkpoint = .{
        .kind = .begin_copy,
        .transition_id = 4,
        .donor_group_id = 5,
        .receiver_group_id = 6,
        .receiver_base_start = "a",
        .receiver_base_end = "m",
        .merged_start = "a",
        .merged_end = "z",
        .copy_attempt = .{ .donor_term = 1, .sequence = 1 },
        .page_source = request.merge_page.?.source,
        .page_receiver_namespace = namespace,
    } };
    const begin = try encodeBatchMutationRequestAlloc(alloc, checkpoint);
    defer alloc.free(begin);
    record.payload = begin;
    var decoded_begin = try decodeBatchMutationRequest(alloc, record);
    defer decoded_begin.deinit();
    try std.testing.expectEqual(@as(u32, 2), decoded_begin.value.schema_version);
    try std.testing.expectEqualDeep(checkpoint.merge_checkpoint.?, decoded_begin.value.request.merge_checkpoint.?);
    request.merge_page.?.source.retention = .{ .epoch = 1, .after_sequence = 0 };
    request.merge_page.?.digest = pages.commandDigest(request);
    const tail_bound = try encodeBatchMutationRequestAlloc(alloc, request);
    defer alloc.free(tail_bound);
    record.payload = tail_bound;
    var decoded_tail = try decodeBatchMutationRequest(alloc, record);
    defer decoded_tail.deinit();
    try std.testing.expectEqual(@as(u32, 7), decoded_tail.value.schema_version);
    try std.testing.expect(try decodeRestoreFinishForReplay(alloc, record) == null);
    const downgraded_tail = try std.json.Stringify.valueAlloc(alloc, BatchMutationPayload{ .schema_version = 2, .request = request }, .{});
    defer alloc.free(downgraded_tail);
    record.payload = downgraded_tail;
    try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeBatchMutationRequest(alloc, record));
    try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeRestoreFinishForReplay(alloc, record));
    var bound_checkpoint = checkpoint;
    bound_checkpoint.merge_checkpoint.?.page_source = request.merge_page.?.source;
    const bound = try encodeBatchMutationRequestAlloc(alloc, bound_checkpoint);
    defer alloc.free(bound);
    record.payload = bound;
    var decoded_bound = try decodeBatchMutationRequest(alloc, record);
    defer decoded_bound.deinit();
    try std.testing.expectEqual(@as(u32, 7), decoded_bound.value.schema_version);
    try std.testing.expect(try decodeRestoreFinishForReplay(alloc, record) == null);

    const key = @import("enrichment/context_dependency_store.zig").publication_audience_prefix ++ "summary\x00\x00srv:7";
    request.merge_page.?.phase = .artifacts;
    request.merge_page.?.exhausted = false;
    request.merge_page.?.next = key;
    request.merge_page.?.next_snapshot_position = .{ .object = 3, .offset = 64, .remaining = 0 };
    request.merge_page.?.context_audience_keys = &.{key};
    request.merge_page.?.digest = pages.commandDigest(request);
    const audience = try encodeBatchMutationRequestAlloc(alloc, request);
    defer alloc.free(audience);
    record.payload = audience;
    var decoded_audience = try decodeBatchMutationRequest(alloc, record);
    defer decoded_audience.deinit();
    try std.testing.expectEqual(@as(u32, merge_context_audience_version), decoded_audience.value.schema_version);
    try std.testing.expectEqualDeep(request.merge_page.?, decoded_audience.value.request.merge_page.?);
    try std.testing.expect(try decodeRestoreFinishForReplay(alloc, record) == null);
    const downgraded_audience = try std.json.Stringify.valueAlloc(alloc, BatchMutationPayload{ .schema_version = 7, .request = request }, .{});
    defer alloc.free(downgraded_audience);
    record.payload = downgraded_audience;
    try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeBatchMutationRequest(alloc, record));
    request.merge_page.?.phase = .tail;
    request.merge_page.?.next = "";
    request.merge_page.?.next_snapshot_position = null;
    request.merge_page.?.tail = .{ .fragment = .{ .sequence = 1, .offset = 0, .total_effects = 1, .frame_digest = @splat(5) } };
    request.merge_page.?.digest = pages.commandDigest(request);
    const audience_tail = try encodeBatchMutationRequestAlloc(alloc, request);
    defer alloc.free(audience_tail);
    record.payload = audience_tail;
    var decoded_audience_tail = try decodeBatchMutationRequest(alloc, record);
    defer decoded_audience_tail.deinit();
    try std.testing.expectEqual(@as(u32, merge_context_audience_tail_version), decoded_audience_tail.value.schema_version);
    try std.testing.expectEqualDeep(request.merge_page.?, decoded_audience_tail.value.request.merge_page.?);
    try std.testing.expect(try decodeRestoreFinishForReplay(alloc, record) == null);

    const covered_key = @import("enrichment/context_dependency_store.zig").publication_audience_prefix ++ "summary\x00\x00covered:v1:srv:7";
    request.merge_page.?.context_audience_keys = &.{covered_key};
    request.merge_page.?.digest = pages.commandDigest(request);
    const marked = try encodeBatchMutationRequestAlloc(alloc, request);
    defer alloc.free(marked);
    try std.testing.expectEqual(statement_audience_page_reader, try batchMutationEnvelopeVersion(alloc, marked));
    record.payload = marked;
    var decoded_marked = try decodeBatchMutationRequest(alloc, record);
    defer decoded_marked.deinit();
    try std.testing.expectEqual(@as(u32, merge_context_audience_tail_version), decoded_marked.value.schema_version);
    try std.testing.expect(try decodeRestoreFinishForReplay(alloc, record) == null);
    const stripped = try std.json.Stringify.valueAlloc(alloc, BatchMutationPayload{ .schema_version = merge_context_audience_tail_version, .request = request }, .{});
    defer alloc.free(stripped);
    record.payload = stripped;
    try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeBatchMutationRequest(alloc, record));
    try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeRestoreFinishForReplay(alloc, record));
}

test "storage.hot_standby merge pages chunk receipts require version four" {
    const alloc = std.testing.allocator;
    const pages = @import("merge_page_contract.zig");
    var request: db_types.BatchRequest = .{
        .writes = &.{.{ .key = "row", .value = "{\"x\":1}" }},
        .merge_replication = .{
            .transition_id = 1,
            .donor_group_id = 2,
            .receiver_group_id = 3,
            .identity_namespace = .{ .table_id = 4, .shard_id = 3, .range_id = 5 },
            .copy_attempt = .{ .donor_term = 1, .sequence = 1 },
        },
        .merge_page = .{
            .source = .{ .namespace = .{ .table_id = 4, .shard_id = 2, .range_id = 6 }, .pin_digest = @splat(1), .applied_index = 9 },
            .sequence = 2,
            .phase = .rows,
            .next = "row",
            .exhausted = true,
            .timestamps = &.{123},
            .digest = @splat(0),
        },
    };
    request.merge_page.?.digest = pages.commandDigest(request);
    const chunker = try pages.RowChunks(db_types.BatchRequest).init(request);
    const chunk = try chunker.requestAt(0);
    const bytes = try encodeBatchMutationRequestAlloc(alloc, chunk);
    defer alloc.free(bytes);
    var record: replication_record.RecordView = .{ .kind = .batch_mutation, .payload_codec = .json, .cluster_id = 1, .timeline_id = 1, .epoch = 1, .lsn = 1, .previous_lsn = 0, .payload = bytes };
    var decoded = try decodeBatchMutationRequest(alloc, record);
    defer decoded.deinit();
    try std.testing.expectEqual(@as(u32, 4), decoded.value.schema_version);
    try std.testing.expectEqualDeep(chunk.merge_page.?, decoded.value.request.merge_page.?);
    try std.testing.expect(try decodeRestoreFinishForReplay(alloc, record) == null);
    const downgraded = try std.json.Stringify.valueAlloc(alloc, BatchMutationPayload{ .schema_version = 3, .request = chunk }, .{});
    defer alloc.free(downgraded);
    record.payload = downgraded;
    try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeBatchMutationRequest(alloc, record));
    try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeRestoreFinishForReplay(alloc, record));

    // Archive locations are durable progress too: an older standby must not
    // acknowledge a page while silently discarding its physical resume point.
    request.merge_page.?.source.retention = .{ .epoch = 1, .after_sequence = 5 };
    request.merge_page.?.next_snapshot_position = .{ .object = 3, .offset = 9007199254740993, .remaining = 1 };
    request.merge_page.?.digest = pages.commandDigest(request);
    const located = try encodeBatchMutationRequestAlloc(alloc, request);
    defer alloc.free(located);
    record.payload = located;
    var parsed_location = try decodeBatchMutationRequest(alloc, record);
    defer parsed_location.deinit();
    try std.testing.expectEqual(@as(u32, 7), parsed_location.value.schema_version);
    try std.testing.expectEqualDeep(request.merge_page, parsed_location.value.request.merge_page);
    try std.testing.expect(try decodeRestoreFinishForReplay(alloc, record) == null);
    for (1..7) |version| {
        const downgrade = try std.json.Stringify.valueAlloc(alloc, BatchMutationPayload{ .schema_version = @intCast(version), .request = request }, .{});
        defer alloc.free(downgrade);
        record.payload = downgrade;
        try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeBatchMutationRequest(alloc, record));
        try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeRestoreFinishForReplay(alloc, record));
    }
}

test "storage.hot_standby source controls preserve original cut and require version seven" {
    const alloc = std.testing.allocator;
    const request: db_types.BatchRequest = .{ .online_source = .{ .admit = .{ .scope = .{
        .fence = .{ .transition_id = 1, .attempt = 1, .owner_group_id = 2, .peer_group_id = 3, .role = .merge_source, .namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 4 }, .catalog_digest = @splat(255) },
        .receiver_namespace = .{ .table_id = 1, .shard_id = 3, .range_id = 5 },
        .consumer_epoch = 1,
        .copy_attempt = .{ .donor_term = 1, .sequence = 1 },
    } } } };
    try std.testing.expectError(error.MissingOnlineSourceAppliedIndex, encodeBatchMutationRequestAlloc(alloc, request));
    const bytes = try encodeOnlineSourceMutationRequestAlloc(alloc, request, 9007199254740993);
    defer alloc.free(bytes);
    var record: replication_record.RecordView = .{ .kind = .batch_mutation, .payload_codec = .json, .cluster_id = 1, .timeline_id = 1, .epoch = 1, .lsn = 1, .previous_lsn = 0, .payload = bytes };
    var decoded = try decodeBatchMutationRequest(alloc, record);
    defer decoded.deinit();
    try std.testing.expectEqual(@as(u32, 7), decoded.value.schema_version);
    try std.testing.expectEqual(@as(?u64, 9007199254740993), decoded.value.online_source_applied_index);
    try std.testing.expectEqualDeep(request.online_source, decoded.value.request.online_source);
    try std.testing.expect(try decodeRestoreFinishForReplay(alloc, record) == null);
    try std.testing.expect(std.mem.indexOf(u8, bytes, "context_audiences") == null);
    var audience_request = request;
    audience_request.online_source.?.admit.context_audiences = true;
    const audience = try encodeOnlineSourceMutationRequestAlloc(alloc, audience_request, 9007199254740993);
    defer alloc.free(audience);
    record.payload = audience;
    var decoded_audience = try decodeBatchMutationRequest(alloc, record);
    defer decoded_audience.deinit();
    try std.testing.expectEqual(@as(u32, merge_context_audience_tail_version), decoded_audience.value.schema_version);
    try std.testing.expectEqualDeep(audience_request.online_source, decoded_audience.value.request.online_source);
    try std.testing.expect(try decodeRestoreFinishForReplay(alloc, record) == null);
    const missing = try std.json.Stringify.valueAlloc(alloc, BatchMutationPayload{ .schema_version = 7, .request = request }, .{});
    defer alloc.free(missing);
    record.payload = missing;
    try std.testing.expectError(error.MissingOnlineSourceAppliedIndex, decodeBatchMutationRequest(alloc, record));
    try std.testing.expectError(error.MissingOnlineSourceAppliedIndex, decodeRestoreFinishForReplay(alloc, record));
    const downgraded = try std.json.Stringify.valueAlloc(alloc, BatchMutationPayload{ .schema_version = 6, .request = request, .online_source_applied_index = 1 }, .{});
    defer alloc.free(downgraded);
    record.payload = downgraded;
    try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeBatchMutationRequest(alloc, record));
    try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeRestoreFinishForReplay(alloc, record));
    const finish: db_types.BatchRequest = .{ .restore_staging = .{ .finish = .{ .scope = @splat(3), .phase = .validated } } };
    const restore = try encodeBatchMutationRequestAlloc(alloc, finish);
    defer alloc.free(restore);
    record.payload = restore;
    var restore_decoded = try decodeBatchMutationRequest(alloc, record);
    defer restore_decoded.deinit();
    try std.testing.expectEqual(@as(u32, 7), restore_decoded.value.schema_version);
    try std.testing.expectEqualDeep(finish.restore_staging.?.finish, (try decodeRestoreFinishForReplay(alloc, record)).?);
    const restore_v6 = try std.json.Stringify.valueAlloc(alloc, BatchMutationPayload{ .schema_version = 6, .request = finish }, .{});
    defer alloc.free(restore_v6);
    record.payload = restore_v6;
    try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeBatchMutationRequest(alloc, record));
    try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeRestoreFinishForReplay(alloc, record));
}

pub const MetadataMutationKind = enum {
    schema,
    row_policy,
};

pub const MetadataMutationPayload = struct {
    schema_version: u32 = 2,
    kind: MetadataMutationKind,
    schema_bytes: []const u8 = "",
    public_schema_json: ?[]const u8 = null,
    published_child: ?PublishedChildSchema = null,
    row_policy_bundle: ?[]const u8 = null,
    row_policy_request: ?@import("../../system_catalog/policies.zig").InstallRequest = null,
    row_policy_raft_entry: ?db_types.OrderedApplyReceipt = null,
};

/// Policy installation is an owner Raft decision, not a schema update. The
/// exact signed snapshot and Raft identity travel in one ordered HA record.
pub fn encodeRowPolicyMetadataMutationAlloc(
    alloc: Allocator,
    bundle: []const u8,
    request: @import("../../system_catalog/policies.zig").InstallRequest,
    entry: db_types.OrderedApplyReceipt,
) ![]u8 {
    if (bundle.len == 0 or entry.term == 0 or entry.index == 0) return error.InvalidMetadataMutationPayload;
    return std.json.Stringify.valueAlloc(alloc, MetadataMutationPayload{
        .schema_version = 4,
        .kind = .row_policy,
        .row_policy_bundle = bundle,
        .row_policy_request = request,
        .row_policy_raft_entry = entry,
    }, .{});
}

/// An HA standby must replay the same source-fence cut as the primary, not a
/// generic schema update that would bypass (or fail) FK generation admission.
pub const PublishedChildSchema = struct {
    fence: @import("relational/integrity/topology_contract.zig").Fence,
    before_schema_json_digest: [32]u8,
    schema_json_digest: [32]u8,
    before_catalog_digest: [32]u8,
    after_catalog_digest: [32]u8,
    applied_term: u64,
    applied_index: u64,
};

pub fn encodeBatchMutationRequestAlloc(
    alloc: Allocator,
    request: db_types.BatchRequest,
) ![]u8 {
    return encodeBatchMutationRequestWithClientReceiptAlloc(alloc, request, null);
}

pub fn encodeBatchMutationRequestWithClientReceiptAlloc(
    alloc: Allocator,
    request: db_types.BatchRequest,
    receipt: ?db_types.ClientReceipt,
) ![]u8 {
    if (request.artifact_catalog != null) return error.InvalidArtifactCatalogCommand;
    if (request.artifact_publication != null or request.artifact_publication_transport != null or request.merge_proof_adoption != null) return error.InvalidBatchRequest;
    if (batchMutationVersion(request) == 8) return error.InvalidInitialChildPublication;
    if (batchMutationVersion(request) == 10) return error.InvalidRestoreStagingCommand;
    if (request.relational_topology) |command| {
        if (command.action == .seal_graph_retirement) return error.InvalidGraphRetirementSeal;
        if (command.replicated_parent_loss) return error.InvalidBatchRequest;
    }
    if (request.online_source != null) return error.MissingOnlineSourceAppliedIndex;
    try validatePageFields(request);
    return try encodeBatchPayloadAlloc(alloc, BatchMutationPayload{
        .schema_version = batchMutationVersion(request),
        .request = request,
        .client_receipt = receipt,
    });
}

pub fn encodeGraphRetirementSealMutationRequestAlloc(
    alloc: Allocator,
    request: db_types.BatchRequest,
    entry: db_types.OrderedApplyReceipt,
) ![]u8 {
    const command = request.relational_topology orelse return error.InvalidGraphRetirementSeal;
    if (command.action != .seal_graph_retirement or command.graph_retirement == null or
        entry.term == 0 or entry.index == 0) return error.InvalidGraphRetirementSeal;
    try validatePageFields(request);
    return encodeBatchPayloadAlloc(alloc, BatchMutationPayload{
        .schema_version = 9,
        .request = request,
        .graph_retirement_raft_entry = entry,
    });
}

pub fn encodeNativeRestoreAdmissionAlloc(
    alloc: Allocator,
    request: db_types.BatchRequest,
    position: @import("receipt_position.zig").Native,
) ![]u8 {
    const payload: BatchMutationPayload = .{
        .schema_version = native_restore_generation_version,
        .request = request,
        .native_topology_position = position,
    };
    try validateNativeRestoreAdmission(&payload);
    return encodeBatchPayloadAlloc(alloc, payload);
}

fn validateNativeRestoreAdmission(payload: *const BatchMutationPayload) !void {
    const position = payload.native_topology_position orelse return error.InvalidControlReceiptPosition;
    try position.validate();
    inline for (comptime std.meta.fieldNames(BatchMutationPayload)) |name| {
        if (comptime std.mem.eql(u8, name, "schema_version") or std.mem.eql(u8, name, "request") or std.mem.eql(u8, name, "native_topology_position")) continue;
        if (@field(payload, name) != null) return error.InvalidRestoreStagingCommand;
    }
    const request = payload.request;
    const command = request.restore_staging orelse return error.InvalidRestoreStagingCommand;
    if (command != .install_generation_admissions) return error.InvalidRestoreStagingCommand;
    const install = command.install_generation_admissions;
    try install.validate();
    if (request.restore_staging_scope) |scope| if (!std.mem.eql(u8, &scope, &install.scope)) return error.RestoreStagingScopeChanged;
    const expected: db_types.BatchRequest = .{
        .restore_staging = command,
        .restore_staging_scope = request.restore_staging_scope,
        .restore_staging_plan_id = request.restore_staging_plan_id,
        .sync_level = request.sync_level,
    };
    if (!std.mem.eql(u8, &try canonicalRequestHash(request), &try canonicalRequestHash(expected))) return error.InvalidRestoreStagingCommand;
}

pub fn encodeRestoreGenerationAdmissionMutationRequestAlloc(
    alloc: Allocator,
    request: db_types.BatchRequest,
    entry: db_types.OrderedApplyReceipt,
) ![]u8 {
    const command = request.restore_staging orelse return error.InvalidRestoreStagingCommand;
    if (command != .install_generation_admissions or entry.term == 0 or entry.index == 0)
        return error.InvalidRestoreStagingCommand;
    try command.install_generation_admissions.validate();
    try validatePageFields(request);
    return encodeBatchPayloadAlloc(alloc, BatchMutationPayload{
        .schema_version = 10,
        .request = request,
        .restore_generation_admission_raft_entry = entry,
    });
}

pub fn encodeOnlineSourceMutationRequestAlloc(alloc: Allocator, request: db_types.BatchRequest, applied_index: u64) ![]u8 {
    if (request.online_source == null) return error.InvalidOnlineSourceCommand;
    try validatePageFields(request);
    return encodeBatchPayloadAlloc(alloc, BatchMutationPayload{
        .schema_version = batchMutationVersion(request),
        .request = request,
        .online_source_applied_index = applied_index,
    });
}

pub fn encodeArtifactCatalogMutationRequestAlloc(alloc: Allocator, request: db_types.BatchRequest, entry: db_types.OrderedApplyReceipt) ![]u8 {
    if (request.artifact_catalog == null or entry.term == 0 or entry.index == 0) return error.InvalidArtifactCatalogCommand;
    try validatePageFields(request);
    return encodeBatchPayloadAlloc(alloc, BatchMutationPayload{ .schema_version = batchMutationVersion(request), .request = request, .artifact_catalog_raft_entry = entry, .online_source_applied_index = if (request.online_source != null) entry.index else null });
}

pub fn encodeArtifactPublicationMutationRequestAlloc(alloc: Allocator, request: db_types.BatchRequest, entry: db_types.OrderedApplyReceipt) ![]u8 {
    if (request.artifact_publication == null or entry.term == 0 or entry.index == 0) return error.InvalidBatchRequest;
    try db_types.validateContextArtifactOutputBinding(request);
    try @import("artifact_publication.zig").validateRequest(alloc, request);
    return encodeBatchPayloadAlloc(alloc, BatchMutationPayload{ .schema_version = batchMutationVersion(request), .request = request, .artifact_publication_raft_entry = entry });
}

pub fn encodeArtifactPublicationTransportMutationRequestAlloc(alloc: Allocator, request: db_types.BatchRequest, entry: db_types.OrderedApplyReceipt) ![]u8 {
    const upload = request.artifact_publication_transport orelse return error.InvalidBatchRequest;
    if ((upload.standby_journal and upload.action == .finalize) or entry.term == 0 or entry.index == 0) return error.InvalidBatchRequest;
    try db_types.validateContextArtifactOutputBinding(request);
    try @import("artifact_publication_transport.zig").validateBatchRequest(request);
    return encodeBatchPayloadAlloc(alloc, BatchMutationPayload{ .schema_version = batchMutationVersion(request), .request = request, .artifact_publication_transport_raft_entry = entry });
}

fn isJournaledFinalize(request: db_types.BatchRequest) bool {
    const upload = request.artifact_publication_transport orelse return false;
    return upload.standby_journal and upload.action == .finalize;
}

pub fn encodeJournaledFinalizeOutcomeAlloc(alloc: Allocator, request: db_types.BatchRequest, entry: db_types.OrderedApplyReceipt, outcome: replicated_mutation.JournaledFinalizeOutcome) ![]u8 {
    if (!isJournaledFinalize(request) or request.artifact_publication_transport.?.created_index == 0 or entry.term == 0 or entry.index == 0) return error.InvalidBatchRequest;
    try db_types.validateContextArtifactOutputBinding(request);
    try @import("artifact_publication_transport.zig").validateBatchRequest(request);
    return encodeBatchPayloadAlloc(alloc, .{
        .schema_version = artifact_upload_finalize_outcome_version,
        .request = request,
        .artifact_publication_transport_raft_entry = entry,
        .journaled_finalize_outcome = outcome,
    });
}

pub fn encodeAcceptedInheritedPublicationAlloc(alloc: Allocator, request: db_types.BatchRequest, entry: db_types.OrderedApplyReceipt) ![]u8 {
    if (entry.term == 0 or entry.index == 0 or !request.record_context_artifact_audience) return error.InvalidBatchRequest;
    try db_types.validateContextArtifactOutputBinding(request);
    if (request.artifact_publication_transport != null) {
        try @import("artifact_publication_transport.zig").validateBatchRequest(request);
        return encodeBatchPayloadAlloc(alloc, .{
            .schema_version = accepted_inherited_finalize_version,
            .request = request,
            .artifact_publication_transport_raft_entry = entry,
            .accepted_inherited_publication = .{},
        });
    }
    try @import("artifact_publication.zig").validateRequest(alloc, request);
    return encodeBatchPayloadAlloc(alloc, .{
        .schema_version = accepted_inherited_publication_version,
        .request = request,
        .artifact_publication_raft_entry = entry,
        .accepted_inherited_publication = .{},
    });
}

pub fn encodeMergeProofAdoptionMutationRequestAlloc(alloc: Allocator, request: db_types.BatchRequest, entry: db_types.OrderedApplyReceipt) ![]u8 {
    if (request.merge_proof_adoption == null or entry.term == 0 or entry.index == 0) return error.InvalidBatchRequest;
    try @import("merge_proof_adoption.zig").validateRequest(request);
    return encodeBatchPayloadAlloc(alloc, BatchMutationPayload{ .schema_version = batchMutationVersion(request), .request = request, .merge_proof_adoption_raft_entry = entry });
}

test "storage.hot_standby DAG fence journal validates its ordered binary-safe command" {
    const a = std.testing.allocator;
    const entry: db_types.OrderedApplyReceipt = .{ .term = 2, .index = 6 };
    const request: db_types.BatchRequest = .{ .dag_source_fence = .{
        .action = .scan,
        .namespace = @splat(1),
        .fence = .{ .activation = @splat(2), .snapshot = @splat(3) },
        .scan = .{
            .domain = @splat(4),
            .owner_epoch = 1,
            .page = .{ .next = "\x00\x00\x00\x00\x00key\xff", .replacements = &.{} },
        },
    } };
    const payload = try encodeDagSourceFenceAlloc(a, request, entry);
    defer a.free(payload);
    var record: replication_record.RecordView = .{
        .kind = .batch_mutation,
        .payload_codec = .json,
        .cluster_id = 1,
        .timeline_id = 1,
        .epoch = 1,
        .lsn = 1,
        .previous_lsn = 0,
        .payload = payload,
    };
    var decoded = try decodeBatchMutationRequest(a, record);
    defer decoded.deinit();
    try std.testing.expectEqual(dag_source_fence_journal_version, decoded.value.schema_version);
    try std.testing.expectEqual(entry, decoded.value.dag_source_fence_raft_entry.?);
    try std.testing.expectEqualDeep(request.dag_source_fence.?, decoded.value.request.dag_source_fence.?);
    try std.testing.expectEqual(null, try decodeRestoreFinishForReplay(a, record));

    const downgraded = try std.mem.replaceOwned(u8, a, payload, "\"schema_version\":42", "\"schema_version\":41");
    defer a.free(downgraded);
    record.payload = downgraded;
    try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeBatchMutationRequest(a, record));
    try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeRestoreFinishForReplay(a, record));

    const mixed = try std.mem.replaceOwned(u8, a, payload, "\"request\":{", "\"request\":{\"deletes\":[\"doc\"],");
    defer a.free(mixed);
    record.payload = mixed;
    try std.testing.expectError(error.InvalidBatchRequest, decodeBatchMutationRequest(a, record));
    try std.testing.expectError(error.InvalidBatchRequest, decodeRestoreFinishForReplay(a, record));
}

test "storage.hot_standby ordered artifact inventory merge adoption requires a versioned standby entry" {
    const alloc = std.testing.allocator;
    const request: db_types.BatchRequest = .{ .merge_proof_adoption = .{
        .transition_id = 7,
        .attempt = .{ .donor_term = 3, .sequence = 4 },
        .source_pin = @splat(1),
        .proof_digest = @splat(2),
        .record_digest = @splat(3),
    } };
    try std.testing.expectError(error.InvalidBatchRequest, encodeBatchMutationRequestAlloc(alloc, request));
    try std.testing.expectError(error.InvalidBatchRequest, encodeRaftBatchMutationRequestAlloc(alloc, request, .{ .term = 2, .index = 5 }));
    const encoded = try encodeMergeProofAdoptionMutationRequestAlloc(alloc, request, .{ .term = 2, .index = 5 });
    defer alloc.free(encoded);
    const record: replication_record.RecordView = .{ .kind = .batch_mutation, .payload_codec = .json, .cluster_id = 1, .timeline_id = 1, .epoch = 1, .lsn = 1, .previous_lsn = 0, .payload = encoded };
    var decoded = try decodeBatchMutationRequest(alloc, record);
    defer decoded.deinit();
    try std.testing.expectEqual(@as(u32, 17), decoded.value.schema_version);
    try std.testing.expectEqualDeep(request.merge_proof_adoption.?, decoded.value.request.merge_proof_adoption.?);
    try std.testing.expectEqual(@as(u64, 5), decoded.value.merge_proof_adoption_raft_entry.?.index);
    try std.testing.expect((try decodeRestoreFinishForReplay(alloc, record)) == null);
    const downgraded = try std.json.Stringify.valueAlloc(alloc, BatchMutationPayload{ .schema_version = 16, .request = request }, .{});
    defer alloc.free(downgraded);
    const bad: replication_record.RecordView = .{ .kind = .batch_mutation, .payload_codec = .json, .cluster_id = 1, .timeline_id = 1, .epoch = 1, .lsn = 1, .previous_lsn = 0, .payload = downgraded };
    try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeBatchMutationRequest(alloc, bad));
    var graph = request;
    graph.merge_proof_adoption.?.graph_rebinding = true;
    const graph_encoded = try encodeMergeProofAdoptionMutationRequestAlloc(alloc, graph, .{ .term = 2, .index = 6 });
    defer alloc.free(graph_encoded);
    var graph_record = record;
    graph_record.payload = graph_encoded;
    var graph_decoded = try decodeBatchMutationRequest(alloc, graph_record);
    defer graph_decoded.deinit();
    try std.testing.expectEqual(graph_adoption_version, graph_decoded.value.schema_version);
    try std.testing.expectEqualDeep(graph.merge_proof_adoption.?, graph_decoded.value.request.merge_proof_adoption.?);
    try std.testing.expect((try decodeRestoreFinishForReplay(alloc, graph_record)) == null);
    graph_decoded.value.schema_version = 17;
    const graph_downgraded = try std.json.Stringify.valueAlloc(alloc, graph_decoded.value, .{});
    defer alloc.free(graph_downgraded);
    graph_record.payload = graph_downgraded;
    try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeBatchMutationRequest(alloc, graph_record));
}

pub fn encodeRaftBatchMutationRequestAlloc(alloc: Allocator, request: db_types.BatchRequest, entry: db_types.OrderedApplyReceipt) ![]u8 {
    return encodeRaftBatchMutationRequestWithClientReceiptAlloc(alloc, request, entry, null);
}

pub fn encodeRaftBatchMutationRequestWithClientReceiptAlloc(
    alloc: Allocator,
    request: db_types.BatchRequest,
    entry: db_types.OrderedApplyReceipt,
    receipt: ?db_types.ClientReceipt,
) ![]u8 {
    const restore_artifact_page = if (request.restore_staging) |control| control.carriesArtifactJournalPage() else false;
    const restore_query_lineage = if (request.restore_staging) |control| control.restoresQueryLineage() else false;
    const version: u32 = if (restore_query_lineage)
        ordered_restore_query_lineage_version
    else if (restore_artifact_page)
        ordered_restore_artifact_page_version
    else if (hasSqlLocks(request))
        25
    else if (request.resolver_review != null)
        23
    else if (request.graph_endpoint_cleanup)
        19
    else
        15;
    const payload: BatchMutationPayload = .{ .schema_version = version, .request = request, .ordinary_raft_entry = entry, .client_receipt = receipt };
    try validateOrdinaryRaftPayload(payload);
    return encodeBatchPayloadAlloc(alloc, payload);
}

test "storage.hot_standby statement audience archived lineage gates both standby restore envelopes" {
    const t = std.testing;
    const a = t.allocator;
    const store = @import("enrichment/context_dependency_store.zig");
    const staging = @import("restore_staging_contract.zig");
    const key = try store.archivedLineageKeyAlloc(a, "report", "digest");
    defer a.free(key);
    const marker = try (store.StatementAudience{ .source_id = 7, .sql_table_id = 13 }).encode(a);
    defer a.free(marker);
    // A document source reading an upstream generated field carries a
    // direct row image and inherits the upstream statement's selector.
    var lineage: store.Manifest = .{
        .version = 1,
        .generation = 1,
        .input_fingerprint = @splat(1),
        .config_digest = @splat(2),
        .producer_recipe = "statement:v1:unrelated",
        .output_digest = store.sourceRowDigest("report"),
        .frontier = "{\"srv:20\":\"1\"}",
        .inputs = &.{.{
            .source = "note",
            .table_id = "srv:20",
            .key = "note",
            .revision = @splat(3),
            .row_digest = store.sourceRowDigest("{}"),
        }},
        .inherited_source_table_ids = &.{ "srv:7", marker },
    };
    const manifest = try store.encodeManifestAlloc(a, lineage);
    defer a.free(manifest);
    try store.validateArchivedLineageEntry(a, key, manifest);
    var page: staging.ImportPage = .{
        .expected = @splat(3),
        .next = "progress",
        .scope = @splat(5),
        .timestamps = &.{},
        .artifact_lineage_page = true,
        .artifacts = &.{.{ .key = key, .value = manifest, .source_context_declaration = "{}" }},
    };
    var record: replication_record.RecordView = .{
        .kind = .batch_mutation,
        .payload_codec = .json,
        .cluster_id = 1,
        .timeline_id = 1,
        .epoch = 1,
        .lsn = 1,
        .previous_lsn = 0,
        .payload = "",
    };
    for ([_]bool{ false, true }) |query_lineage| {
        page.restore_query_lineage = query_lineage;
        const request: db_types.BatchRequest = .{ .restore_staging = .{ .import_page = page } };
        try t.expect(db_types.carriesStatementAudiencePage(request));
        for ([_]bool{ false, true }) |ordered| {
            const encoded = if (ordered)
                try encodeRaftBatchMutationRequestAlloc(a, request, .{ .term = 3, .index = 9 })
            else
                try encodeBatchMutationRequestAlloc(a, request);
            defer a.free(encoded);
            try t.expectEqual(statement_audience_page_reader, try batchMutationEnvelopeVersion(a, encoded));
            record.payload = encoded;
            var decoded = try decodeBatchMutationRequest(a, record);
            defer decoded.deinit();
            try t.expectEqualDeep(page, decoded.value.request.restore_staging.?.import_page);
            try t.expectEqual(ordered, decoded.value.ordinary_raft_entry != null);
            try t.expect(try decodeRestoreFinishForReplay(a, record) == null);
            // Re-encoding just the inner apply record loses the reader gate.
            const downgraded = try std.json.Stringify.valueAlloc(a, decoded.value, .{});
            defer a.free(downgraded);
            record.payload = downgraded;
            try t.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeBatchMutationRequest(a, record));
            try t.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeRestoreFinishForReplay(a, record));
        }
    }
    lineage.inherited_source_table_ids = &.{"srv:7"};
    const ordinary = try store.encodeManifestAlloc(a, lineage);
    defer a.free(ordinary);
    try store.validateArchivedLineageEntry(a, key, ordinary);
    page.artifacts = &.{.{ .key = key, .value = ordinary, .source_context_declaration = "{}" }};
    try t.expect(!db_types.carriesStatementAudiencePage(.{ .restore_staging = .{ .import_page = page } }));
    for ([_][]const u8{
        "{\"inherited_source_table_ids\":[\"\\u0073tatement:v1:unclassified\"]}",
        "{\"inherited_source_table_ids\":[],\"inherited_source_table_ids\":[]}",
        "{\"inherited_source_table_ids\":[",
    }) |ambiguous| {
        page.artifacts = &.{.{ .key = key, .value = ambiguous, .source_context_declaration = "{}" }};
        try t.expect(db_types.carriesStatementAudiencePage(.{ .restore_staging = .{ .import_page = page } }));
        try t.expect(db_types.carriesStatementAudiencePage(.{ .restore_staging = .{ .rewrite_page = page } }));
    }
}

test "storage.hot_standby ordered restore artifact pages preserve the Raft receipt and reject downgrade" {
    const alloc = std.testing.allocator;
    const Page = @import("restore_staging_contract.zig").ImportPage;
    const baseline: Page = .{ .expected = @splat(3), .next = "progress", .scope = @splat(5), .timestamps = &.{} };
    var audience = baseline;
    audience.artifact_page = true;
    audience.artifact_audience_page = true;
    var mapped_audience = audience;
    mapped_audience.artifact_owner_audience_page = true;
    var missing_audience = mapped_audience;
    missing_audience.artifact_missing_audience_page = true;
    var lineage = baseline;
    lineage.artifact_lineage_page = true;
    lineage.artifacts = &.{.{
        .key = &.{ 0x00, 0xff, 0x5e, 0x0c },
        .value = "{\"producer_recipe\":\"statement:v1:unrelated\",\"inherited_source_table_ids\":[\"srv:20\"]}",
        .source_context_declaration = "{}",
    }};
    const raft_entry: db_types.OrderedApplyReceipt = .{ .term = 7, .index = 15 };
    var query_lineage = lineage;
    query_lineage.restore_query_lineage = true;
    for ([_]Page{ audience, mapped_audience, missing_audience, lineage, query_lineage }, [_]u32{
        restore_context_audience_version,
        restore_owner_audience_version,
        restore_missing_audience_version,
        restore_artifact_lineage_version,
        restore_query_lineage_version,
    }) |page, old_version| {
        const request: db_types.BatchRequest = .{ .restore_staging = .{ .import_page = page } };
        const unordered = try encodeBatchMutationRequestAlloc(alloc, request);
        defer alloc.free(unordered);
        try std.testing.expectEqual(old_version, try batchMutationEnvelopeVersion(alloc, unordered));
        var record: replication_record.RecordView = .{
            .kind = .batch_mutation,
            .payload_codec = .json,
            .cluster_id = 1,
            .timeline_id = 1,
            .epoch = 1,
            .lsn = 1,
            .previous_lsn = 0,
            .payload = unordered,
        };
        var historical = try decodeBatchMutationRequest(alloc, record);
        defer historical.deinit();
        try std.testing.expectEqual(old_version, historical.value.schema_version);
        try std.testing.expectEqual(null, historical.value.ordinary_raft_entry);

        const ordered = try encodeRaftBatchMutationRequestAlloc(alloc, request, raft_entry);
        defer alloc.free(ordered);
        record.payload = ordered;
        var decoded = try decodeBatchMutationRequest(alloc, record);
        defer decoded.deinit();
        const expected_ordered = if (page.restore_query_lineage) ordered_restore_query_lineage_version else ordered_restore_artifact_page_version;
        try std.testing.expectEqual(expected_ordered, try batchMutationEnvelopeVersion(alloc, ordered));
        try std.testing.expectEqual(expected_ordered, decoded.value.schema_version);
        try std.testing.expectEqual(raft_entry, decoded.value.ordinary_raft_entry.?);
        try std.testing.expectEqualDeep(page, decoded.value.request.restore_staging.?.import_page);
        try std.testing.expectEqual(null, try decodeRestoreFinishForReplay(alloc, record));

        if (page.restore_query_lineage) {
            const old_ordered = try std.json.Stringify.valueAlloc(alloc, BatchMutationPayload{
                .schema_version = ordered_restore_artifact_page_version,
                .request = request,
                .ordinary_raft_entry = raft_entry,
            }, .{});
            defer alloc.free(old_ordered);
            record.payload = old_ordered;
            try std.testing.expectError(error.InvalidBatchRequest, decodeBatchMutationRequest(alloc, record));
            try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeRestoreFinishForReplay(alloc, record));
        }

        const downgrade = try std.json.Stringify.valueAlloc(alloc, BatchMutationPayload{
            .schema_version = 15,
            .request = request,
            .ordinary_raft_entry = raft_entry,
        }, .{});
        defer alloc.free(downgrade);
        record.payload = downgrade;
        try std.testing.expectError(error.InvalidBatchRequest, decodeBatchMutationRequest(alloc, record));
        try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeRestoreFinishForReplay(alloc, record));

        const no_receipt = try std.json.Stringify.valueAlloc(alloc, BatchMutationPayload{
            .schema_version = expected_ordered,
            .request = request,
        }, .{});
        defer alloc.free(no_receipt);
        record.payload = no_receipt;
        try std.testing.expectError(error.InvalidBatchRequest, decodeBatchMutationRequest(alloc, record));
        try std.testing.expectError(error.InvalidBatchRequest, decodeRestoreFinishForReplay(alloc, record));
    }
}

test "storage.hot_standby ordered artifact inventory model rotation fences retained records and keeps the original apply contract" {
    const t = std.testing;
    const a = t.allocator;
    const inventory = @import("artifact_inventory.zig");
    const cut: inventory.Catalogs = .{};
    const entry: db_types.OrderedApplyReceipt = .{ .term = 1, .index = 7 };
    var request: db_types.BatchRequest = .{ .artifact_catalog = .{
        .namespace = @splat(1),
        .catalogs = cut,
        .binding = .{ .epoch = 1, .digest = cut.digest(), .semantic_digest = try cut.semanticDigest(a), .effect_protocol = 15 },
    } };
    for ([_]u16{ 15, inventory.model_rotation_protocol, inventory.ordered_repair_protocol }, [_]u32{ 12, model_rotation_reader, ordered_repair_reader }) |floor, outer| {
        request.artifact_catalog.?.binding.effect_protocol = floor;
        const encoded = try encodeArtifactCatalogMutationRequestAlloc(a, request, entry);
        defer a.free(encoded);
        try t.expectEqual(outer, try batchMutationEnvelopeVersion(a, encoded));
        var record: replication_record.RecordView = .{ .kind = .batch_mutation, .payload_codec = .json, .cluster_id = 1, .timeline_id = 1, .epoch = 1, .lsn = 1, .previous_lsn = 0, .payload = encoded };
        var decoded = try decodeBatchMutationRequest(a, record);
        defer decoded.deinit();
        try t.expectEqual(@as(u32, 12), decoded.value.schema_version);
        try t.expectEqualDeep(entry, decoded.value.artifact_catalog_raft_entry.?);
        try t.expectEqualDeep(request, decoded.value.request);
        try t.expect((try decodeRestoreFinishForReplay(a, record)) == null);
        if (floor == 15) continue;
        const downgraded = try std.json.Stringify.valueAlloc(a, decoded.value, .{});
        defer a.free(downgraded);
        record.payload = downgraded;
        try t.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeBatchMutationRequest(a, record));
    }
    const fragmented: db_types.BatchRequest = .{ .artifact_publication_transport = .{
        .action = .begin,
        .model_reader = true,
        .standby_journal = true,
        .namespace = @splat(1),
        .publication_digest = @splat(2),
        .command_digest = @splat(2),
        .encoded_len = 64,
        .chunk_hashes = &.{@splat(3)},
    } };
    const bytes = try encodeArtifactPublicationTransportMutationRequestAlloc(a, fragmented, entry);
    defer a.free(bytes);
    try t.expectEqual(model_rotation_reader, try batchMutationEnvelopeVersion(a, bytes));
    const record: replication_record.RecordView = .{ .kind = .batch_mutation, .payload_codec = .json, .cluster_id = 1, .timeline_id = 1, .epoch = 1, .lsn = 1, .previous_lsn = 0, .payload = bytes };
    var decoded = try decodeBatchMutationRequest(a, record);
    defer decoded.deinit();
    try t.expectEqual(artifact_upload_journal_version, decoded.value.schema_version);
    try t.expectEqualDeep(fragmented, decoded.value.request);
    try t.expect((try decodeRestoreFinishForReplay(a, record)) == null);
    var repair = fragmented;
    repair.artifact_publication_transport.?.model_reader = false;
    repair.artifact_publication_transport.?.repair_reader = true;
    const repair_bytes = try encodeArtifactPublicationTransportMutationRequestAlloc(a, repair, entry);
    defer a.free(repair_bytes);
    try t.expectEqual(ordered_repair_reader, try batchMutationEnvelopeVersion(a, repair_bytes));
    var repair_record = record;
    repair_record.payload = repair_bytes;
    var replay = try decodeBatchMutationRequest(a, repair_record);
    defer replay.deinit();
    try t.expectEqual(artifact_upload_journal_version, replay.value.schema_version);
    try t.expectEqualDeep(repair, replay.value.request);
}

test "storage.hot_standby ordered artifact inventory standby finalization carries only the upload control and exact Raft identity" {
    const alloc = std.testing.allocator;
    const request: db_types.BatchRequest = .{ .artifact_publication_transport = .{ .action = .finalize, .namespace = @splat(1), .publication_digest = @splat(2), .manifest_root = @splat(3) } };
    try std.testing.expectError(error.InvalidBatchRequest, encodeBatchMutationRequestAlloc(alloc, request));
    try std.testing.expectError(error.InvalidBatchRequest, encodeRaftBatchMutationRequestAlloc(alloc, request, .{ .term = 4, .index = 5 }));
    const bytes = try encodeArtifactPublicationTransportMutationRequestAlloc(alloc, request, .{ .term = 4, .index = 5 });
    defer alloc.free(bytes);
    try std.testing.expect(bytes.len < 4096);
    const record: replication_record.RecordView = .{ .kind = .batch_mutation, .payload_codec = .json, .cluster_id = 1, .timeline_id = 1, .epoch = 1, .lsn = 1, .previous_lsn = 0, .payload = bytes };
    var decoded = try decodeBatchMutationRequest(alloc, record);
    defer decoded.deinit();
    try std.testing.expectEqual(@as(u32, 16), decoded.value.schema_version);
    try std.testing.expectEqualDeep(request, decoded.value.request);
    try std.testing.expectEqual(@as(u64, 5), decoded.value.artifact_publication_transport_raft_entry.?.index);
    try std.testing.expect((try decodeRestoreFinishForReplay(alloc, record)) == null);
}

test "storage.hot_standby marked artifact uploads reject a downgraded envelope" {
    const alloc = std.testing.allocator;
    const request: db_types.BatchRequest = .{ .artifact_publication_transport = .{
        .action = .chunk,
        .namespace = @splat(1),
        .publication_digest = @splat(2),
        .manifest_root = @splat(3),
        .chunk_base64 = "YQ==",
        .standby_journal = true,
    } };
    const entry: db_types.OrderedApplyReceipt = .{ .term = 4, .index = 5 };
    const wire = try encodeArtifactPublicationTransportMutationRequestAlloc(alloc, request, entry);
    defer alloc.free(wire);
    var record: replication_record.RecordView = .{ .kind = .batch_mutation, .payload_codec = .json, .cluster_id = 1, .timeline_id = 1, .epoch = 1, .lsn = 1, .previous_lsn = 0, .payload = wire };
    var decoded = try decodeBatchMutationRequest(alloc, record);
    defer decoded.deinit();
    try std.testing.expectEqual(artifact_upload_journal_version, decoded.value.schema_version);
    try std.testing.expectEqualDeep(request, decoded.value.request);
    try std.testing.expect((try decodeRestoreFinishForReplay(alloc, record)) == null);
    const legacy = try encodeBatchPayloadAlloc(alloc, .{ .schema_version = 16, .request = request, .artifact_publication_transport_raft_entry = entry });
    defer alloc.free(legacy);
    record.payload = legacy;
    try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeBatchMutationRequest(alloc, record));
    try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeRestoreFinishForReplay(alloc, record));

    const graph_begin: db_types.BatchRequest = .{ .artifact_publication_transport = .{
        .action = .begin,
        .namespace = @splat(1),
        .publication_digest = @splat(4),
        .command_digest = @splat(4),
        .encoded_len = 12,
        .chunk_hashes = &.{@splat(8)},
        .standby_journal = true,
        .graph_journal = true,
    } };
    const graph_wire = try encodeArtifactPublicationTransportMutationRequestAlloc(alloc, graph_begin, entry);
    defer alloc.free(graph_wire);
    record.payload = graph_wire;
    var marked = try decodeBatchMutationRequest(alloc, record);
    defer marked.deinit();
    try std.testing.expectEqual(graph_upload_begin_journal_version, marked.value.schema_version);
    try std.testing.expectEqualDeep(graph_begin, marked.value.request);
    const downgraded = try encodeBatchPayloadAlloc(alloc, .{ .schema_version = artifact_upload_journal_version, .request = graph_begin, .artifact_publication_transport_raft_entry = entry });
    defer alloc.free(downgraded);
    record.payload = downgraded;
    try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeBatchMutationRequest(alloc, record));
    try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeRestoreFinishForReplay(alloc, record));
}

test "storage.hot_standby journaled upload finalization carries an exact outcome" {
    const alloc = std.testing.allocator;
    const request: db_types.BatchRequest = .{ .artifact_publication_transport = .{
        .action = .finalize,
        .namespace = @splat(1),
        .publication_digest = @splat(2),
        .manifest_root = @splat(3),
        .created_index = 4,
        .standby_journal = true,
    } };
    const entry: db_types.OrderedApplyReceipt = .{ .term = 1, .index = 5 };
    try std.testing.expectError(error.InvalidBatchRequest, encodeArtifactPublicationTransportMutationRequestAlloc(alloc, request, entry));
    for ([_]replicated_mutation.JournaledFinalizeOutcome{ .accepted, .{ .rejected = .baseline_pending }, .{ .rejected = .stale_source } }) |outcome| {
        const wire = try encodeJournaledFinalizeOutcomeAlloc(alloc, request, entry, outcome);
        defer alloc.free(wire);
        const record: replication_record.RecordView = .{ .kind = .batch_mutation, .payload_codec = .json, .cluster_id = 1, .timeline_id = 1, .epoch = 1, .lsn = 1, .previous_lsn = 0, .payload = wire };
        var decoded = try decodeBatchMutationRequest(alloc, record);
        defer decoded.deinit();
        try std.testing.expectEqualDeep(outcome, decoded.value.journaled_finalize_outcome.?);
        try std.testing.expectEqualDeep(request, decoded.value.request);
        try std.testing.expect((try decodeRestoreFinishForReplay(alloc, record)) == null);
    }
    const old = try encodeBatchPayloadAlloc(alloc, .{ .schema_version = artifact_upload_journal_version, .request = request, .artifact_publication_transport_raft_entry = entry });
    defer alloc.free(old);
    const record: replication_record.RecordView = .{ .kind = .batch_mutation, .payload_codec = .json, .cluster_id = 1, .timeline_id = 1, .epoch = 1, .lsn = 1, .previous_lsn = 0, .payload = old };
    try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeBatchMutationRequest(alloc, record));
    try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeRestoreFinishForReplay(alloc, record));
}

test "storage.hot_standby context artifact finalization preserves the binding across replay" {
    const alloc = std.testing.allocator;
    const request: db_types.BatchRequest = .{
        .artifact_publication_transport = .{ .action = .finalize, .namespace = @splat(1), .publication_digest = @splat(2), .manifest_root = @splat(3) },
        .bind_context_artifact_output = true,
    };
    const entry: db_types.OrderedApplyReceipt = .{ .term = 2, .index = 5 };
    const bytes = try encodeArtifactPublicationTransportMutationRequestAlloc(alloc, request, entry);
    defer alloc.free(bytes);
    var record: replication_record.RecordView = .{ .kind = .batch_mutation, .payload_codec = .json, .cluster_id = 1, .timeline_id = 1, .epoch = 1, .lsn = 1, .previous_lsn = 0, .payload = bytes };
    var decoded = try decodeBatchMutationRequest(alloc, record);
    defer decoded.deinit();
    try std.testing.expectEqualDeep(request, decoded.value.request);
    try std.testing.expectEqual(@as(u32, bound_artifact_finalize_version), decoded.value.schema_version);
    try std.testing.expect((try decodeRestoreFinishForReplay(alloc, record)) == null);
    const downgraded = try encodeBatchPayloadAlloc(alloc, .{ .schema_version = 16, .request = request, .artifact_publication_transport_raft_entry = entry });
    defer alloc.free(downgraded);
    record.payload = downgraded;
    try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeBatchMutationRequest(alloc, record));

    var recorded = request;
    recorded.record_context_artifact_audience = true;
    const audience = try encodeArtifactPublicationTransportMutationRequestAlloc(alloc, recorded, entry);
    defer alloc.free(audience);
    record.payload = audience;
    var with_audience = try decodeBatchMutationRequest(alloc, record);
    defer with_audience.deinit();
    try std.testing.expectEqual(@as(u32, audience_artifact_finalize_version), with_audience.value.schema_version);
    try std.testing.expectEqualDeep(recorded, with_audience.value.request);
    try std.testing.expect((try decodeRestoreFinishForReplay(alloc, record)) == null);
    const accepted = try encodeAcceptedInheritedPublicationAlloc(alloc, recorded, entry);
    defer alloc.free(accepted);
    record.payload = accepted;
    var accepted_frame = try decodeBatchMutationRequest(alloc, record);
    defer accepted_frame.deinit();
    try std.testing.expectEqual(@as(u32, accepted_inherited_finalize_version), accepted_frame.value.schema_version);
    try std.testing.expect(accepted_frame.value.accepted_inherited_publication != null);
    try std.testing.expectEqualDeep(recorded, accepted_frame.value.request);
    try std.testing.expect((try decodeRestoreFinishForReplay(alloc, record)) == null);
    for ([_]BatchMutationPayload{
        .{ .schema_version = accepted_inherited_finalize_version, .request = recorded, .artifact_publication_transport_raft_entry = entry },
        .{ .schema_version = audience_artifact_finalize_version, .request = recorded, .artifact_publication_transport_raft_entry = entry, .accepted_inherited_publication = .{} },
    }) |malformed| {
        const wire = try encodeBatchPayloadAlloc(alloc, malformed);
        defer alloc.free(wire);
        record.payload = wire;
        try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeBatchMutationRequest(alloc, record));
        try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeRestoreFinishForReplay(alloc, record));
    }
    const v80 = try encodeBatchPayloadAlloc(alloc, .{ .schema_version = bound_artifact_finalize_version, .request = recorded, .artifact_publication_transport_raft_entry = entry });
    defer alloc.free(v80);
    record.payload = v80;
    try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeBatchMutationRequest(alloc, record));
}

test "storage.hot_standby ordered artifact inventory standby baseline keeps discovery and apply cuts distinct" {
    const alloc = std.testing.allocator;
    const publication = @import("artifact_publication.zig");
    const row = try @import("../internal_keys.zig").relationalRowKeyAlloc(alloc, "row\x00\xff");
    defer alloc.free(row);
    var command: publication.Command = .{
        .mode = .baseline,
        .namespace = @splat(1),
        .authority_epoch = 2,
        .catalog_digest = @splat(3),
        .producer_name = "",
        .producer_generation = 0,
        .sources = &.{},
        .mutations = &.{},
        .publication_digest = @splat(0),
        .baseline = .{ .observed_term = 4, .observed_index = 5, .expected_cursor = "", .next_cursor = row, .upper_bound = row, .row_keys = &.{row}, .at_end = true },
    };
    command.publication_digest = command.digest();
    const request: db_types.BatchRequest = .{ .artifact_publication = command };
    const applied: db_types.OrderedApplyReceipt = .{ .term = 6, .index = 9 };
    try std.testing.expectError(error.InvalidBatchRequest, encodeBatchMutationRequestAlloc(alloc, request));
    try std.testing.expectError(error.InvalidBatchRequest, encodeRaftBatchMutationRequestAlloc(alloc, request, applied));
    const bytes = try encodeArtifactPublicationMutationRequestAlloc(alloc, request, applied);
    defer alloc.free(bytes);
    const record: replication_record.RecordView = .{ .kind = .batch_mutation, .payload_codec = .json, .cluster_id = 1, .timeline_id = 1, .epoch = 1, .lsn = 1, .previous_lsn = 0, .payload = bytes };
    var decoded = try decodeBatchMutationRequest(alloc, record);
    defer decoded.deinit();
    try std.testing.expectEqualDeep(request, decoded.value.request);
    try std.testing.expectEqualDeep(applied, decoded.value.artifact_publication_raft_entry.?);
    try std.testing.expectEqual(@as(u64, 5), decoded.value.request.artifact_publication.?.baseline.?.observed_index);
}

test "storage.hot_standby ordered artifact inventory standby validation retains epoch repairs and exact apply identity" {
    const alloc = std.testing.allocator;
    const publication = @import("artifact_publication.zig");
    var command: publication.Command = .{
        .mode = .validate_inputs,
        .namespace = @splat(1),
        .authority_epoch = 2,
        .catalog_digest = @splat(3),
        .producer_name = "",
        .producer_generation = 0,
        .sources = &.{},
        .mutations = &.{},
        .publication_digest = @splat(0),
        .validation = .{ .mutation_epoch = 11, .expected_cursor = "", .next_cursor = "\xff\x00proof", .at_end = true, .repair_documents = &.{"doc\xff"} },
    };
    command.publication_digest = command.digest();
    const request: db_types.BatchRequest = .{ .artifact_publication = command };
    const applied: db_types.OrderedApplyReceipt = .{ .term = 6, .index = 9 };
    try std.testing.expectError(error.InvalidBatchRequest, encodeBatchMutationRequestAlloc(alloc, request));
    try std.testing.expectError(error.InvalidBatchRequest, encodeRaftBatchMutationRequestAlloc(alloc, request, applied));
    const bytes = try encodeArtifactPublicationMutationRequestAlloc(alloc, request, applied);
    defer alloc.free(bytes);
    const record: replication_record.RecordView = .{ .kind = .batch_mutation, .payload_codec = .json, .cluster_id = 1, .timeline_id = 1, .epoch = 1, .lsn = 1, .previous_lsn = 0, .payload = bytes };
    var decoded = try decodeBatchMutationRequest(alloc, record);
    defer decoded.deinit();
    try std.testing.expectEqualDeep(request, decoded.value.request);
    try std.testing.expectEqualDeep(applied, decoded.value.artifact_publication_raft_entry.?);
}

test "storage.hot_standby ordered artifact inventory standby census preserves page claims and exact apply identity" {
    const alloc = std.testing.allocator;
    const publication = @import("artifact_publication.zig");
    var command: publication.Command = .{
        .mode = .census,
        .namespace = @splat(1),
        .authority_epoch = 2,
        .catalog_digest = @splat(3),
        .producer_name = "index\xff",
        .producer_generation = 4,
        .producer_artifact_name = "model\x00",
        .sources = &.{},
        .mutations = &.{},
        .publication_digest = @splat(0),
        .census = .{ .document_key = "doc\x80", .chunk_name = "chunk\x00", .before = @splat(5), .after = @splat(6) },
    };
    command.publication_digest = command.digest();
    const request: db_types.BatchRequest = .{ .artifact_publication = command };
    const applied: db_types.OrderedApplyReceipt = .{ .term = 6, .index = 9 };
    try std.testing.expectError(error.InvalidBatchRequest, encodeBatchMutationRequestAlloc(alloc, request));
    try std.testing.expectError(error.InvalidBatchRequest, encodeRaftBatchMutationRequestAlloc(alloc, request, applied));
    const bytes = try encodeArtifactPublicationMutationRequestAlloc(alloc, request, applied);
    defer alloc.free(bytes);
    const record: replication_record.RecordView = .{ .kind = .batch_mutation, .payload_codec = .json, .cluster_id = 1, .timeline_id = 1, .epoch = 1, .lsn = 1, .previous_lsn = 0, .payload = bytes };
    var decoded = try decodeBatchMutationRequest(alloc, record);
    defer decoded.deinit();
    try std.testing.expectEqualDeep(request, decoded.value.request);
    try std.testing.expectEqualDeep(applied, decoded.value.artifact_publication_raft_entry.?);
}

test "storage.hot_standby ordered artifact inventory standby transport marker cannot masquerade as ordinary replay" {
    const alloc = std.testing.allocator;
    const raw = try std.json.Stringify.valueAlloc(alloc, BatchMutationPayload{
        .schema_version = 15,
        .request = .{},
        .ordinary_raft_entry = .{ .term = 1, .index = 2 },
        .artifact_publication_transport_raft_entry = .{ .term = 1, .index = 2 },
    }, .{});
    defer alloc.free(raw);
    const record: replication_record.RecordView = .{ .kind = .batch_mutation, .payload_codec = .json, .cluster_id = 1, .timeline_id = 1, .epoch = 1, .lsn = 1, .previous_lsn = 0, .payload = raw };
    try std.testing.expectError(error.InvalidBatchRequest, decodeBatchMutationRequest(alloc, record));
    try std.testing.expectError(error.InvalidBatchRequest, decodeRestoreFinishForReplay(alloc, record));
}

fn validateOrdinaryRaftPayload(payload: BatchMutationPayload) !void {
    const entry = payload.ordinary_raft_entry orelse return error.InvalidBatchRequest;
    if (payload.request.relational_topology) |command| if (command.replicated_parent_loss)
        try @import("relational/integrity/topology_contract.zig").validateReplicatedParentLossBatch(payload.request);
    if ((payload.schema_version != 15 and payload.schema_version != 19 and payload.schema_version != 23 and payload.schema_version != 25 and
        payload.schema_version != ordered_restore_artifact_page_version and payload.schema_version != ordered_restore_query_lineage_version) or entry.term == 0 or entry.index == 0 or
        payload.native_topology_position != null or payload.artifact_publication_raft_entry != null or payload.artifact_publication_transport_raft_entry != null or payload.merge_proof_adoption_raft_entry != null or payload.artifact_catalog_raft_entry != null or
        payload.initial_child_raft_entry != null or payload.graph_retirement_raft_entry != null or payload.restore_generation_admission_raft_entry != null or
        payload.online_source_applied_index != null or payload.restore_staging_bootstrap != null or payload.request.online_source != null)
        return error.InvalidBatchRequest;
    const base = batchMutationVersion(payload.request);
    if (payload.schema_version == ordered_restore_query_lineage_version) {
        if (base != restore_query_lineage_version) return error.InvalidBatchRequest;
    } else if (payload.schema_version == ordered_restore_artifact_page_version) {
        const command = payload.request.restore_staging orelse return error.InvalidBatchRequest;
        if (!command.carriesArtifactJournalPage()) return error.InvalidBatchRequest;
        switch (base) {
            restore_context_audience_version, restore_owner_audience_version, restore_missing_audience_version, restore_artifact_lineage_version => {},
            else => return error.InvalidBatchRequest,
        }
    } else if (payload.schema_version == 25) {
        if (base != 24) return error.InvalidBatchRequest;
        if (payload.request.sql_lock != null) try @import("../pessimistic_lock/control.zig").validateBatch(payload.request);
    } else if (payload.schema_version == 23) {
        if (base != 22) return error.InvalidBatchRequest;
    } else if (payload.schema_version == 19) {
        if (base != 18 or !payload.request.graph_endpoint_cleanup_planned) return error.InvalidBatchRequest;
    } else if (base > 7 and base != 11) return error.InvalidBatchRequest;
    try db_types.validateGraphEndpointCleanupCommand(payload.request);
    try validatePageFields(payload.request);
}

pub fn encodeBatchMutationWithRestoreBootstrapAlloc(alloc: Allocator, request: db_types.BatchRequest, bootstrap: @import("restore_staging_contract.zig").OwnerBootstrap) ![]u8 {
    try validatePageFields(request);
    if (request.restore_staging == null or request.restore_staging.? != .begin or !std.mem.eql(u8, &request.restore_staging.?.begin.digest(), &bootstrap.scope.digest())) return error.InvalidRestoreStagingCommand;
    try bootstrap.validate();
    return encodeBatchPayloadAlloc(alloc, BatchMutationPayload{ .schema_version = batchMutationVersion(request), .request = request, .restore_staging_bootstrap = bootstrap });
}

pub fn decodeBatchMutationRequest(
    alloc: Allocator,
    record: replication_record.RecordView,
) !std.json.Parsed(BatchMutationPayload) {
    if (record.kind != .batch_mutation) return error.NotBatchMutationRecord;
    if (record.payload_codec != .json) return error.UnsupportedBatchMutationCodec;
    var parsed = try record_reader.parseFromSlice(BatchMutationPayload, alloc, record.payload, .{
        .ignore_unknown_fields = true,
        .allocate = .alloc_always,
    });
    errdefer parsed.deinit();
    try validateDecodedBatch(alloc, record, &parsed);
    return parsed;
}

// Validate in place. The batch envelope includes all control variants. Keeping
// a separate result for each validation branch can exhaust the standby stack
// before the JSON parser has finished decoding even a small merge page.
fn validateDecodedBatch(alloc: Allocator, record: replication_record.RecordView, parsed: *std.json.Parsed(BatchMutationPayload)) !void {
    if (parsed.value.schema_version == native_restore_generation_version)
        return validateNativeRestoreAdmission(&parsed.value);
    try unwrapClientReceipt(&parsed.value);
    const outer_version = parsed.value.schema_version;
    const reader: ?u32 = switch (outer_version) {
        model_rotation_reader, ordered_repair_reader, statement_audience_page_reader, replicated_parent_loss_reader => outer_version,
        else => null,
    };
    if (reader != artifactReader(parsed.value.request))
        return error.UnsupportedBatchMutationPayloadVersion;
    try unwrapArtifactReader(&parsed.value.schema_version, &parsed.value.apply_schema_version);
    if (reader == replicated_parent_loss_reader and parsed.value.schema_version != 15)
        return error.UnsupportedBatchMutationPayloadVersion;
    if (parsed.value.schema_version == dag_receipt_release_journal_version or parsed.value.dag_receipt_release != null) {
        if (parsed.value.schema_version != dag_receipt_release_journal_version) return error.UnsupportedBatchMutationPayloadVersion;
        const strict = record_reader.parseFromSlice(DagReceiptReleaseEnvelope, alloc, record.payload, .{}) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidBatchRequest,
        };
        defer strict.deinit();
        try (parsed.value.dag_receipt_release orelse return error.InvalidBatchRequest).validate();
        return;
    }
    if (parsed.value.schema_version == dag_authority_terminal_journal_version or parsed.value.dag_authority_terminal != null) {
        if (parsed.value.schema_version != dag_authority_terminal_journal_version) return error.UnsupportedBatchMutationPayloadVersion;
        const strict = record_reader.parseFromSlice(DagAuthorityTerminalEnvelope, alloc, record.payload, .{}) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidBatchRequest,
        };
        defer strict.deinit();
        try (parsed.value.dag_authority_terminal orelse return error.InvalidBatchRequest).validate();
        return;
    }
    if (parsed.value.schema_version == dag_authority_activation_journal_version or parsed.value.dag_authority_activation != null) {
        if (parsed.value.schema_version != dag_authority_activation_journal_version) return error.UnsupportedBatchMutationPayloadVersion;
        const strict = record_reader.parseFromSlice(DagAuthorityActivationEnvelope, alloc, record.payload, .{}) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidBatchRequest,
        };
        defer strict.deinit();
        try (parsed.value.dag_authority_activation orelse return error.InvalidBatchRequest).validate();
        return;
    }
    if (parsed.value.schema_version == dag_authority_vote_journal_version or parsed.value.dag_authority_vote != null) {
        if (parsed.value.schema_version != dag_authority_vote_journal_version) return error.UnsupportedBatchMutationPayloadVersion;
        const strict = record_reader.parseFromSlice(DagAuthorityVoteEnvelope, alloc, record.payload, .{}) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidBatchRequest,
        };
        defer strict.deinit();
        try (parsed.value.dag_authority_vote orelse return error.InvalidBatchRequest).validate();
        return;
    }
    if (parsed.value.schema_version == dag_publication_preseal_abort_journal_version or parsed.value.dag_publication_preseal_abort != null) {
        if (parsed.value.schema_version != dag_publication_preseal_abort_journal_version) return error.UnsupportedBatchMutationPayloadVersion;
        const strict = record_reader.parseFromSlice(DagPublicationPresealAbortEnvelope, alloc, record.payload, .{}) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidBatchRequest,
        };
        defer strict.deinit();
        try (parsed.value.dag_publication_preseal_abort orelse return error.InvalidBatchRequest).validate();
        return;
    }
    if (parsed.value.schema_version == dag_publication_resolution_journal_version or parsed.value.dag_publication_resolution != null) {
        if (parsed.value.schema_version != dag_publication_resolution_journal_version) return error.UnsupportedBatchMutationPayloadVersion;
        const strict = record_reader.parseFromSlice(DagPublicationResolutionEnvelope, alloc, record.payload, .{}) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidBatchRequest,
        };
        defer strict.deinit();
        try (parsed.value.dag_publication_resolution orelse return error.InvalidBatchRequest).validate();
        return;
    }
    if (parsed.value.schema_version == dag_publication_activation_journal_version or parsed.value.dag_publication_activation != null) {
        if (parsed.value.schema_version != dag_publication_activation_journal_version) return error.UnsupportedBatchMutationPayloadVersion;
        const strict = record_reader.parseFromSlice(DagPublicationActivationEnvelope, alloc, record.payload, .{}) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidBatchRequest,
        };
        defer strict.deinit();
        try (parsed.value.dag_publication_activation orelse return error.InvalidBatchRequest).validate();
        return;
    }
    if (parsed.value.schema_version == dag_publication_seal_journal_version or parsed.value.dag_publication_seal != null) {
        if (parsed.value.schema_version != dag_publication_seal_journal_version) return error.UnsupportedBatchMutationPayloadVersion;
        const strict = record_reader.parseFromSlice(DagPublicationSealEnvelope, alloc, record.payload, .{}) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidBatchRequest,
        };
        defer strict.deinit();
        try (parsed.value.dag_publication_seal orelse return error.InvalidBatchRequest).validate();
        return;
    }
    if (parsed.value.schema_version == dag_source_fence_journal_version or
        parsed.value.dag_source_fence_raft_entry != null or parsed.value.request.dag_source_fence != null)
    {
        if (parsed.value.schema_version != dag_source_fence_journal_version) return error.UnsupportedBatchMutationPayloadVersion;
        var strict = record_reader.parseFromSlice(DagSourceFenceEnvelope, alloc, record.payload, .{}) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidBatchRequest,
        };
        defer strict.deinit();
        if (strict.value.dag_source_fence_raft_entry.term == 0 or strict.value.dag_source_fence_raft_entry.index == 0)
            return error.InvalidBatchRequest;
        try DagSourceFenceCommand.validateRequest(parsed.value.request);
        return;
    }
    const accepted = parsed.value.accepted_inherited_publication != null;
    const accepted_version = parsed.value.schema_version == accepted_inherited_publication_version or
        parsed.value.schema_version == accepted_inherited_finalize_version;
    if (accepted != accepted_version) return error.UnsupportedBatchMutationPayloadVersion;
    const carries_outcome = parsed.value.journaled_finalize_outcome != null;
    if (carries_outcome != (parsed.value.schema_version == artifact_upload_finalize_outcome_version)) return error.UnsupportedBatchMutationPayloadVersion;
    if (carries_outcome and (!isJournaledFinalize(parsed.value.request) or parsed.value.request.artifact_publication_transport.?.created_index == 0))
        return error.InvalidBatchRequest;
    if (isJournaledFinalize(parsed.value.request) and !carries_outcome and !accepted) return error.UnsupportedBatchMutationPayloadVersion;
    if (parsed.value.context_dependency_effects != null or isContextEffectsVersion(parsed.value.schema_version)) {
        if (!isContextEffectsVersion(parsed.value.schema_version)) return error.UnsupportedBatchMutationPayloadVersion;
        var strict = record_reader.parseFromSlice(ContextDependencyEnvelope, alloc, record.payload, .{}) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidContextDependencyCommand,
        };
        defer strict.deinit();
        const frame = parsed.value.context_dependency_effects orelse return error.InvalidContextDependencyCommand;
        if (parsed.value.schema_version != contextEffectsVersion(frame)) return error.UnsupportedBatchMutationPayloadVersion;
        try frame.validate();
        return;
    }
    if (parsed.value.index_owner_control != null or parsed.value.schema_version == @import("relational/indexes/owner_control.zig").envelope_version) {
        if (record.payload.len > @import("relational/indexes/owner_control.zig").max_wire_bytes) return error.InvalidBatchRequest;
        // Private control envelopes have exactly these fields. An ignored
        // unknown field or ordinary batch effect must never enter this path.
        const Strict = struct {
            schema_version: u32,
            request: struct {},
            index_owner_control: @import("relational/indexes/owner_control.zig").Frame,
        };
        var strict = record_reader.parseFromSlice(Strict, alloc, record.payload, .{}) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidBatchRequest,
        };
        defer strict.deinit();
        try validateIndexOwnerPayload(parsed.value);
        if (record.payload.len > parsed.value.index_owner_control.?.effect.wireLimit()) return error.InvalidBatchRequest;
        return;
    }
    try unwrapGraphApplyEnvelope(&parsed.value);
    try db_types.validateContextArtifactOutputBinding(parsed.value.request);
    if (parsed.value.schema_version == 15 or parsed.value.schema_version == 19 or parsed.value.schema_version == 23 or parsed.value.schema_version == 25 or
        parsed.value.schema_version == ordered_restore_artifact_page_version or
        parsed.value.schema_version == ordered_restore_query_lineage_version)
    {
        try validateOrdinaryRaftPayload(parsed.value);
        return;
    }
    if (parsed.value.ordinary_raft_entry != null) return error.InvalidBatchRequest;
    if (parsed.value.schema_version == 13) {
        try validateNativeTopologyPayload(alloc, parsed.value);
        return;
    }
    if (parsed.value.native_topology_position != null) return error.InvalidControlReceiptPosition;
    try db_types.validateGraphEndpointCleanupCommand(parsed.value.request);
    const version: u32 = if (carries_outcome) artifact_upload_finalize_outcome_version else if (accepted) switch (batchMutationVersion(parsed.value.request)) {
        audience_artifact_publication_version => accepted_inherited_publication_version,
        audience_artifact_finalize_version, artifact_upload_journal_version => blk: {
            if (!parsed.value.request.record_context_artifact_audience) return error.InvalidBatchRequest;
            break :blk accepted_inherited_finalize_version;
        },
        else => return error.InvalidBatchRequest,
    } else batchMutationVersion(parsed.value.request);
    if (parsed.value.schema_version != version) return error.UnsupportedBatchMutationPayloadVersion;
    if ((parsed.value.schema_version == 17 or parsed.value.schema_version == graph_adoption_version) != (parsed.value.merge_proof_adoption_raft_entry != null)) return error.InvalidBatchRequest;
    if (parsed.value.merge_proof_adoption_raft_entry) |entry| {
        if (entry.term == 0 or entry.index == 0 or parsed.value.restore_staging_bootstrap != null) return error.InvalidBatchRequest;
        try @import("merge_proof_adoption.zig").validateRequest(parsed.value.request);
    }
    const finalize_envelope = parsed.value.schema_version == 16 or parsed.value.schema_version == bound_artifact_finalize_version or parsed.value.schema_version == audience_artifact_finalize_version or parsed.value.schema_version == accepted_inherited_finalize_version or parsed.value.schema_version == artifact_upload_journal_version or parsed.value.schema_version == artifact_upload_finalize_outcome_version or parsed.value.schema_version == graph_upload_begin_journal_version;
    if (finalize_envelope != (parsed.value.artifact_publication_transport_raft_entry != null)) return error.InvalidBatchRequest;
    if (parsed.value.artifact_publication_transport_raft_entry) |entry| {
        if (entry.term == 0 or entry.index == 0 or parsed.value.restore_staging_bootstrap != null) return error.InvalidBatchRequest;
        try @import("artifact_publication_transport.zig").validateBatchRequest(parsed.value.request);
    }
    const publication_envelope = parsed.value.schema_version == 14 or parsed.value.schema_version == bound_artifact_publication_version or parsed.value.schema_version == audience_artifact_publication_version or parsed.value.schema_version == accepted_inherited_publication_version;
    if (publication_envelope != (parsed.value.artifact_publication_raft_entry != null)) return error.InvalidBatchRequest;
    if (parsed.value.artifact_publication_raft_entry) |entry| {
        if (entry.term == 0 or entry.index == 0 or parsed.value.restore_staging_bootstrap != null) return error.InvalidBatchRequest;
        try @import("artifact_publication.zig").validateRequest(alloc, parsed.value.request);
    }
    const catalog_envelope = parsed.value.schema_version == 12 or
        (parsed.value.schema_version == merge_context_audience_tail_version and parsed.value.request.artifact_catalog != null);
    if (catalog_envelope != (parsed.value.artifact_catalog_raft_entry != null)) return error.InvalidArtifactCatalogCommand;
    if (parsed.value.artifact_catalog_raft_entry) |entry| if (entry.term == 0 or entry.index == 0) return error.InvalidArtifactCatalogCommand;
    if ((parsed.value.schema_version == 8) != (parsed.value.initial_child_raft_entry != null)) return error.InvalidInitialChildPublication;
    if (parsed.value.initial_child_raft_entry) |entry| if (entry.term == 0 or entry.index == 0) return error.InvalidInitialChildPublication;
    const graph_seal = if (parsed.value.request.relational_topology) |command| command.action == .seal_graph_retirement else false;
    if (graph_seal != (parsed.value.graph_retirement_raft_entry != null)) return error.InvalidGraphRetirementSeal;
    if (parsed.value.graph_retirement_raft_entry) |entry| if (entry.term == 0 or entry.index == 0) return error.InvalidGraphRetirementSeal;
    if ((parsed.value.schema_version == 10) != (parsed.value.restore_generation_admission_raft_entry != null))
        return error.InvalidRestoreStagingCommand;
    if (parsed.value.restore_generation_admission_raft_entry) |entry| if (entry.term == 0 or entry.index == 0)
        return error.InvalidRestoreStagingCommand;
    if ((parsed.value.request.online_source != null) != (parsed.value.online_source_applied_index != null)) return error.MissingOnlineSourceAppliedIndex;
    try validatePageFields(parsed.value.request);
}

fn canonicalRequestHash(request: db_types.BatchRequest) ![32]u8 {
    var writer = std.Io.Writer.Hashing(std.crypto.hash.Blake3).initHasher(std.crypto.hash.Blake3.init(.{}), &.{});
    try std.json.Stringify.value(request, .{}, &writer.writer);
    var result: [32]u8 = undefined;
    writer.hasher.final(&result);
    return result;
}

pub fn validateIndexOwnerPayload(payload: BatchMutationPayload) !void {
    const control = @import("relational/indexes/owner_control.zig");
    if (payload.schema_version != control.envelope_version) return error.InvalidBatchRequest;
    const frame = payload.index_owner_control orelse return error.InvalidBatchRequest;
    try frame.validate();
    inline for (comptime std.meta.fieldNames(BatchMutationPayload)) |name| {
        if (comptime std.mem.eql(u8, name, "schema_version") or std.mem.eql(u8, name, "request") or std.mem.eql(u8, name, "index_owner_control")) continue;
        if (@field(payload, name) != null) return error.InvalidBatchRequest;
    }
    if (!std.mem.eql(u8, &try canonicalRequestHash(payload.request), &try canonicalRequestHash(.{}))) return error.InvalidBatchRequest;
}

fn validateNativeTopologyPayload(alloc: Allocator, payload: BatchMutationPayload) !void {
    const stamp = payload.native_topology_position orelse return error.InvalidControlReceiptPosition;
    try stamp.validate();
    if (payload.schema_version != 13 or payload.ordinary_raft_entry != null or payload.artifact_catalog_raft_entry != null or payload.artifact_publication_raft_entry != null or
        payload.initial_child_raft_entry != null or payload.graph_retirement_raft_entry != null or
        payload.restore_generation_admission_raft_entry != null or payload.online_source_applied_index != null or
        payload.restore_staging_bootstrap != null) return error.InvalidControlReceiptPosition;
    try @import("native_topology_receipt.zig").validateRequest(alloc, payload.request);
    if (!stamp.namespace.eql(payload.request.relational_topology.?.fence.namespace)) return error.IdentityNamespaceMismatch;
}

pub fn encodeNativeTopologyMutationRequestAlloc(alloc: Allocator, request: db_types.BatchRequest, stamp: @import("receipt_position.zig").Native) ![]u8 {
    const payload: BatchMutationPayload = .{ .schema_version = 13, .request = request, .native_topology_position = stamp };
    try validateNativeTopologyPayload(alloc, payload);
    return encodeBatchPayloadAlloc(alloc, payload);
}

// Replay keeps the small, non-owning projection live during validation.
// Share one full decode frame across the mutually exclusive control forms.
fn validateReplayControl(alloc: Allocator, record: replication_record.RecordView) !?@FieldType(@import("restore_staging_contract.zig").Control, "finish") {
    var control = try decodeBatchMutationRequest(alloc, record);
    defer control.deinit();
    return null;
}

/// Inspect only the fixed-size restore completion proof on duplicate replay.
/// Unknown JSON values (notably ordinary row payloads) are scanned without
/// materializing them, so published restore tombstones do not make later
/// large-batch replays allocate a second copy of every row.
pub fn decodeRestoreFinishForReplay(
    alloc: Allocator,
    record: replication_record.RecordView,
) !?@FieldType(@import("restore_staging_contract.zig").Control, "finish") {
    if (record.kind != .batch_mutation) return error.NotBatchMutationRecord;
    if (record.payload_codec != .json) return error.UnsupportedBatchMutationCodec;
    const Finish = @FieldType(@import("restore_staging_contract.zig").Control, "finish");
    const Projection = struct {
        client_receipt: ?db_types.ClientReceipt = null,
        native_topology_position: ?struct {} = null,
        artifact_catalog_raft_entry: ?struct {} = null,
        initial_child_raft_entry: ?struct {} = null,
        graph_retirement_raft_entry: ?struct {} = null,
        restore_generation_admission_raft_entry: ?struct {} = null,
        restore_staging_bootstrap: ?struct {} = null,
        journaled_finalize_outcome: ?replicated_mutation.JournaledFinalizeOutcome = null,
        accepted_inherited_publication: ?struct {} = null,
        context_dependency_effects: ?struct {} = null,
        index_owner_control: ?struct {} = null,
        dag_source_fence_raft_entry: ?struct {} = null,
        dag_publication_seal: ?struct {} = null,
        dag_publication_activation: ?struct {} = null,
        dag_publication_resolution: ?struct {} = null,
        dag_publication_preseal_abort: ?struct {} = null,
        dag_authority_vote: ?struct {} = null,
        dag_authority_activation: ?struct {} = null,
        dag_authority_terminal: ?struct {} = null,
        dag_receipt_release: ?struct {} = null,
        schema_version: u32 = 1,
        apply_schema_version: ?u32 = null,
        ordinary_raft_entry: ?db_types.OrderedApplyReceipt = null,
        artifact_publication_raft_entry: ?db_types.OrderedApplyReceipt = null,
        artifact_publication_transport_raft_entry: ?db_types.OrderedApplyReceipt = null,
        merge_proof_adoption_raft_entry: ?db_types.OrderedApplyReceipt = null,
        online_source_applied_index: ?u64 = null,
        request: struct {
            graph_endpoint_cleanup: bool = false,
            transaction: ?struct {} = null,
            relational_topology: ?struct { replicated_parent_loss: bool = false } = null,
            dag_source_fence: ?struct {} = null,
            artifact_publication: ?struct {} = null,
            artifact_publication_transport: ?struct { standby_journal: bool = false, graph_journal: bool = false } = null,
            context_dependency: ?struct {
                carries_inherited_audience: bool = false,
                carries_row_digests: bool = false,
                carries_inherited_rows: bool = false,
                carries_statement_audience: bool = false,
            } = null,
            merge_proof_adoption: ?struct {} = null,
            restore_staging: ?struct {
                finish: ?Finish = null,
                begin: ?struct { audience_bindings: []const struct {} = &.{} } = null,
                import_page: ?struct { artifact_audience_page: bool = false, artifact_owner_audience_page: bool = false, artifact_missing_audience_page: bool = false, artifact_lineage_page: bool = false, restore_query_lineage: bool = false } = null,
            } = null,
            online_source: ?struct {} = null,
            merge_page: ?struct { source: struct { retention: ?struct {} = null, integrity: ?struct {} = null }, chunk: ?struct {} = null, next_snapshot_position: ?struct {} = null } = null,
            merge_checkpoint: ?struct { page_source: ?struct { retention: ?struct {} = null, integrity: ?struct {} = null } = null, page_receiver_namespace: ?struct {} = null } = null,
        },
    };
    var parsed = try record_reader.parseFromSlice(Projection, alloc, record.payload, .{ .ignore_unknown_fields = true });
    defer parsed.deinit();
    if (parsed.value.schema_version == replicated_parent_loss_reader or
        (if (parsed.value.request.relational_topology) |command| command.replicated_parent_loss else false))
        return validateReplayControl(alloc, record);
    // The full decoder has already authorized the original apply. Preserve
    // the projection for duplicate publications, including large assets.
    try unwrapClientReceipt(&parsed.value);
    try unwrapArtifactReader(&parsed.value.schema_version, &parsed.value.apply_schema_version);
    if (parsed.value.schema_version == native_restore_generation_version) return validateReplayControl(alloc, record);
    if (parsed.value.schema_version == dag_receipt_release_journal_version or parsed.value.dag_receipt_release != null or
        parsed.value.schema_version == dag_authority_terminal_journal_version or parsed.value.dag_authority_terminal != null or
        parsed.value.schema_version == dag_authority_activation_journal_version or parsed.value.dag_authority_activation != null or
        parsed.value.schema_version == dag_authority_vote_journal_version or parsed.value.dag_authority_vote != null or
        parsed.value.schema_version == dag_publication_preseal_abort_journal_version or parsed.value.dag_publication_preseal_abort != null or
        parsed.value.schema_version == dag_publication_resolution_journal_version or parsed.value.dag_publication_resolution != null or
        parsed.value.schema_version == dag_publication_activation_journal_version or parsed.value.dag_publication_activation != null or
        parsed.value.schema_version == dag_publication_seal_journal_version or parsed.value.dag_publication_seal != null or
        parsed.value.schema_version == dag_source_fence_journal_version or
        parsed.value.dag_source_fence_raft_entry != null or parsed.value.request.dag_source_fence != null)
    {
        return validateReplayControl(alloc, record);
    }
    if (parsed.value.accepted_inherited_publication != null or parsed.value.schema_version == accepted_inherited_publication_version or
        parsed.value.schema_version == accepted_inherited_finalize_version)
    {
        return validateReplayControl(alloc, record);
    }
    if (parsed.value.context_dependency_effects != null or isContextEffectsVersion(parsed.value.schema_version)) {
        return validateReplayControl(alloc, record);
    }
    const journal_upload = if (parsed.value.request.artifact_publication_transport) |upload| upload.standby_journal or upload.graph_journal else false;
    if (journal_upload or parsed.value.schema_version == artifact_upload_journal_version or parsed.value.schema_version == graph_upload_begin_journal_version or
        parsed.value.journaled_finalize_outcome != null or parsed.value.schema_version == artifact_upload_finalize_outcome_version)
    {
        return validateReplayControl(alloc, record);
    }
    const context_version = if (parsed.value.request.context_dependency) |command| contextIntentVersion(command) else null;
    if (context_version != null or parsed.value.schema_version == inherited_context_audience_intent_version or
        parsed.value.schema_version == context_row_evidence_intent_version or parsed.value.schema_version == context_inherited_rows_intent_version or
        parsed.value.schema_version == context_statement_audience_intent_version)
    {
        if (context_version != parsed.value.schema_version) return error.UnsupportedBatchMutationPayloadVersion;
        return validateReplayControl(alloc, record);
    }
    const restores_queries = if (parsed.value.request.restore_staging) |staging|
        if (staging.import_page) |page| page.restore_query_lineage else false
    else
        false;
    if (restores_queries != (parsed.value.schema_version == restore_query_lineage_version or parsed.value.schema_version == ordered_restore_query_lineage_version))
        return error.UnsupportedBatchMutationPayloadVersion;
    if (parsed.value.schema_version == ordered_restore_artifact_page_version or parsed.value.schema_version == restore_query_lineage_version or
        parsed.value.schema_version == ordered_restore_query_lineage_version)
    {
        return validateReplayControl(alloc, record);
    }
    const restore_lineage = if (parsed.value.request.restore_staging) |staging|
        if (staging.import_page) |page| page.artifact_lineage_page else false
    else
        false;
    if (restore_lineage or parsed.value.schema_version == restore_artifact_lineage_version) {
        if (!restore_lineage or parsed.value.schema_version != restore_artifact_lineage_version) return error.UnsupportedBatchMutationPayloadVersion;
        return validateReplayControl(alloc, record);
    }
    if (parsed.value.request.restore_staging) |staging| {
        const restore_audience = if (staging.import_page) |page| page.artifact_audience_page else false;
        const binds_audience = if (staging.begin) |begin| begin.audience_bindings.len != 0 else if (staging.import_page) |page| page.artifact_owner_audience_page else false;
        const missing_audience = if (staging.import_page) |page| page.artifact_missing_audience_page else false;
        if (missing_audience != (parsed.value.schema_version == restore_missing_audience_version) or
            (!missing_audience and binds_audience != (parsed.value.schema_version == restore_owner_audience_version)) or
            (!missing_audience and !binds_audience and restore_audience != (parsed.value.schema_version == restore_context_audience_version)))
            return error.UnsupportedBatchMutationPayloadVersion;
    }
    if (parsed.value.index_owner_control != null or parsed.value.schema_version == @import("relational/indexes/owner_control.zig").envelope_version) {
        return validateReplayControl(alloc, record);
    }
    // A duplicate ordinary batch needs only this small projection. Preserve
    // the no-row-copy replay path even for the graph capability envelope.
    try unwrapSchemaVersion(&parsed.value.schema_version, &parsed.value.apply_schema_version);
    if (parsed.value.schema_version == 19 or parsed.value.schema_version == 18 or parsed.value.schema_version == 22 or parsed.value.schema_version == 23 or parsed.value.schema_version == 24 or parsed.value.schema_version == 25) {
        return validateReplayControl(alloc, record);
    }
    if (parsed.value.schema_version == 15) {
        const entry = parsed.value.ordinary_raft_entry orelse return error.InvalidBatchRequest;
        if (entry.term == 0 or entry.index == 0 or parsed.value.artifact_publication_raft_entry != null or
            parsed.value.artifact_publication_transport_raft_entry != null or parsed.value.merge_proof_adoption_raft_entry != null or parsed.value.request.merge_proof_adoption != null or parsed.value.request.artifact_publication_transport != null or
            parsed.value.request.artifact_publication != null or parsed.value.request.online_source != null or parsed.value.online_source_applied_index != null)
            return error.InvalidBatchRequest;
        return if (parsed.value.request.restore_staging) |staging| staging.finish else null;
    }
    if (parsed.value.ordinary_raft_entry != null) return error.InvalidBatchRequest;
    if (parsed.value.schema_version == 17 or parsed.value.schema_version == graph_adoption_version) {
        return validateReplayControl(alloc, record);
    }
    if (parsed.value.schema_version == bound_artifact_publication_version or parsed.value.schema_version == bound_artifact_finalize_version or
        parsed.value.schema_version == audience_artifact_publication_version or parsed.value.schema_version == audience_artifact_finalize_version)
    {
        return validateReplayControl(alloc, record);
    }
    if (parsed.value.schema_version == 16) {
        const entry = parsed.value.artifact_publication_transport_raft_entry orelse return error.InvalidBatchRequest;
        if (entry.term == 0 or entry.index == 0 or parsed.value.request.artifact_publication_transport == null or
            parsed.value.artifact_publication_raft_entry != null or parsed.value.request.artifact_publication != null or
            parsed.value.request.restore_staging != null) return error.InvalidBatchRequest;
        return validateReplayControl(alloc, record);
    }
    if (parsed.value.schema_version == 14) {
        const entry = parsed.value.artifact_publication_raft_entry orelse return error.InvalidBatchRequest;
        if (entry.term == 0 or entry.index == 0 or parsed.value.request.artifact_publication == null or
            parsed.value.request.restore_staging != null or parsed.value.request.online_source != null or
            parsed.value.request.merge_page != null or parsed.value.request.merge_checkpoint != null or
            parsed.value.online_source_applied_index != null) return error.InvalidBatchRequest;
        // This projection is only used after the full envelope was applied.
        // Scan immutable payload bytes without cloning large artifact values.
        return null;
    }
    if (parsed.value.merge_proof_adoption_raft_entry != null or parsed.value.request.merge_proof_adoption != null or
        parsed.value.artifact_publication_raft_entry != null or parsed.value.request.artifact_publication != null) return error.UnsupportedBatchMutationPayloadVersion;
    if (parsed.value.schema_version == 12 or parsed.value.schema_version == 13 or parsed.value.schema_version == merge_context_audience_version or parsed.value.schema_version == merge_context_audience_tail_version or parsed.value.schema_version == restore_context_audience_version or parsed.value.schema_version == restore_owner_audience_version or parsed.value.schema_version == restore_missing_audience_version) {
        // Validate these bounded control records before accepting a duplicate.
        return validateReplayControl(alloc, record);
    }
    const has_page = parsed.value.request.merge_page != null or if (parsed.value.request.merge_checkpoint) |checkpoint|
        checkpoint.page_source != null or checkpoint.page_receiver_namespace != null
    else
        false;
    const has_source = parsed.value.request.online_source != null;
    if (has_source != (parsed.value.online_source_applied_index != null)) return error.MissingOnlineSourceAppliedIndex;
    const has_tail = (if (parsed.value.request.merge_page) |page| page.source.retention != null else false) or
        (if (parsed.value.request.merge_checkpoint) |checkpoint| if (checkpoint.page_source) |source| source.retention != null else false else false);
    const has_chunk = if (parsed.value.request.merge_page) |page| page.chunk != null else false;
    const has_locator = if (parsed.value.request.merge_page) |page| page.next_snapshot_position != null else false;
    const has_integrity = (if (parsed.value.request.merge_page) |page| page.source.integrity != null else false) or
        (if (parsed.value.request.merge_checkpoint) |checkpoint| if (checkpoint.page_source) |source| source.integrity != null else false else false);
    const has_staging = parsed.value.request.restore_staging != null;
    if (parsed.value.schema_version != @as(u32, if (has_staging or has_source or has_tail) 7 else if (has_integrity) 6 else if (has_locator) 5 else if (has_chunk) 4 else if (has_page) 2 else 1)) return error.UnsupportedBatchMutationPayloadVersion;
    if (has_page or has_source) {
        if (parsed.value.request.restore_staging != null) return error.InvalidMergePage;
        return null;
    }
    return if (parsed.value.request.restore_staging) |command| command.finish else null;
}

pub fn encodeSchemaMetadataMutationAlloc(
    alloc: Allocator,
    schema: schema_mod.TableSchema,
    public_schema_json: ?[]const u8,
) ![]u8 {
    const schema_bytes = try schema_mod.serializeSchema(alloc, schema);
    defer alloc.free(schema_bytes);
    return try std.json.Stringify.valueAlloc(alloc, MetadataMutationPayload{
        .kind = .schema,
        .schema_bytes = schema_bytes,
        .public_schema_json = public_schema_json,
    }, .{});
}

pub fn encodePublishedChildSchemaMetadataMutationAlloc(alloc: Allocator, schema: schema_mod.TableSchema, public_schema_json: []const u8, published: PublishedChildSchema) ![]u8 {
    if ((published.fence.role != .child_generation_source and published.fence.role != .child_generation_dual) or
        published.applied_term == 0 or published.applied_index == 0) return error.InvalidGenerationPublication;
    const schema_bytes = try schema_mod.serializeSchema(alloc, schema);
    defer alloc.free(schema_bytes);
    return try std.json.Stringify.valueAlloc(alloc, MetadataMutationPayload{
        .schema_version = 3,
        .kind = .schema,
        .schema_bytes = schema_bytes,
        .public_schema_json = public_schema_json,
        .published_child = published,
    }, .{});
}

pub fn decodeMetadataMutation(
    alloc: Allocator,
    record: replication_record.RecordView,
) !std.json.Parsed(MetadataMutationPayload) {
    if (record.kind != .metadata_mutation) return error.NotMetadataMutationRecord;
    if (record.payload_codec != .json) return error.UnsupportedMetadataMutationCodec;
    var parsed = try record_reader.parseFromSlice(MetadataMutationPayload, alloc, record.payload, .{
        .ignore_unknown_fields = true,
        .allocate = .alloc_always,
    });
    errdefer parsed.deinit();
    if (parsed.value.schema_version < 1 or parsed.value.schema_version > 4) return error.UnsupportedMetadataMutationPayloadVersion;
    switch (parsed.value.kind) {
        .schema => {
            if (parsed.value.schema_version == 4 or parsed.value.schema_bytes.len == 0 or
                (parsed.value.schema_version == 3) != (parsed.value.published_child != null) or
                parsed.value.row_policy_bundle != null or parsed.value.row_policy_request != null or
                parsed.value.row_policy_raft_entry != null) return error.InvalidMetadataMutationPayload;
        },
        .row_policy => {
            if (parsed.value.schema_version != 4 or parsed.value.schema_bytes.len != 0 or
                parsed.value.public_schema_json != null or parsed.value.published_child != null or
                parsed.value.row_policy_bundle == null or parsed.value.row_policy_bundle.?.len == 0 or
                parsed.value.row_policy_request == null or parsed.value.row_policy_raft_entry == null or
                parsed.value.row_policy_raft_entry.?.term == 0 or parsed.value.row_policy_raft_entry.?.index == 0)
                return error.InvalidMetadataMutationPayload;
        },
    }
    return parsed;
}

/// Borrowed schema mutation executed by DB; decoding owns its backing storage.
pub const SchemaMutation = struct {
    schema: schema_mod.TableSchema,
    public_schema_json: ?[]const u8,
    published_child: ?PublishedChildSchema,
};

pub const RowPolicyMutation = struct {
    bundle: []const u8,
    request: @import("../../system_catalog/policies.zig").InstallRequest,
    entry: db_types.OrderedApplyReceipt,
};

pub const DecodedSchemaMetadataMutation = struct {
    alloc: Allocator,
    schema: schema_mod.TableSchema,
    public_schema_json: ?[]u8,
    published_child: ?PublishedChildSchema,

    pub fn view(self: *const DecodedSchemaMetadataMutation) SchemaMutation {
        return .{ .schema = self.schema, .public_schema_json = self.public_schema_json, .published_child = self.published_child };
    }

    pub fn deinit(self: *DecodedSchemaMetadataMutation) void {
        schema_mod.freeSchema(self.alloc, self.schema);
        if (self.public_schema_json) |value| self.alloc.free(value);
        self.* = undefined;
    }
};

pub fn decodeSchemaMetadataMutation(
    alloc: Allocator,
    record: replication_record.RecordView,
) !DecodedSchemaMetadataMutation {
    var parsed = try decodeMetadataMutation(alloc, record);
    defer parsed.deinit();
    if (parsed.value.kind != .schema) return error.UnsupportedMetadataMutationKind;
    const schema = try schema_mod.deserializeSchema(alloc, parsed.value.schema_bytes);
    errdefer schema_mod.freeSchema(alloc, schema);
    const public_schema_json = if (parsed.value.schema_version >= 2)
        if (parsed.value.public_schema_json) |value| try alloc.dupe(u8, value) else null
    else
        null;
    return .{
        .alloc = alloc,
        .schema = schema,
        .public_schema_json = public_schema_json,
        .published_child = parsed.value.published_child,
    };
}

pub fn decodeDerivedChangeRecord(
    alloc: Allocator,
    record: replication_record.RecordView,
) !change_journal.DecodedRecord {
    if (record.kind != .derived_effect) return error.NotDerivedEffectRecord;
    if (record.payload_codec != .binary) return error.UnsupportedDerivedEffectCodec;
    if (primary_effect.isPrimaryEffect(record.payload)) {
        var decoded = try primary_effect.decode(alloc, record.payload);
        defer decoded.deinit();
        return try change_journal.decodeRecord(alloc, decoded.replay);
    }
    return try change_journal.decodeRecord(alloc, record.payload);
}

test "storage.hot_standby effects rejects non-derived HA records when decoding derived payloads" {
    const record = replication_record.Record{
        .kind = .batch_mutation,
        .payload_codec = .binary,
        .cluster_id = 1,
        .timeline_id = 1,
        .epoch = 1,
        .lsn = 1,
        .previous_lsn = 0,
        .payload = "",
    };
    try std.testing.expectError(
        error.NotDerivedEffectRecord,
        decodeDerivedChangeRecord(std.testing.allocator, record),
    );
}

test "storage.hot_standby effects rejects unsupported batch mutation payloads" {
    const derived = replication_record.Record{
        .kind = .derived_effect,
        .payload_codec = .json,
        .cluster_id = 1,
        .timeline_id = 1,
        .epoch = 1,
        .lsn = 1,
        .previous_lsn = 0,
        .payload = "{}",
    };
    try std.testing.expectError(
        error.NotBatchMutationRecord,
        decodeBatchMutationRequest(std.testing.allocator, derived),
    );

    const binary = replication_record.Record{
        .kind = .batch_mutation,
        .payload_codec = .binary,
        .cluster_id = 1,
        .timeline_id = 1,
        .epoch = 1,
        .lsn = 1,
        .previous_lsn = 0,
        .payload = "",
    };
    try std.testing.expectError(
        error.UnsupportedBatchMutationCodec,
        decodeBatchMutationRequest(std.testing.allocator, binary),
    );

    const bad_version = replication_record.Record{
        .kind = .batch_mutation,
        .payload_codec = .json,
        .cluster_id = 1,
        .timeline_id = 1,
        .epoch = 1,
        .lsn = 1,
        .previous_lsn = 0,
        .payload = "{\"schema_version\":2,\"request\":{}}",
    };
    try std.testing.expectError(
        error.UnsupportedBatchMutationPayloadVersion,
        decodeBatchMutationRequest(std.testing.allocator, bad_version),
    );
}

test "storage.hot_standby effects rejects unsupported metadata mutation payloads" {
    const batch = replication_record.Record{
        .kind = .batch_mutation,
        .payload_codec = .json,
        .cluster_id = 1,
        .timeline_id = 1,
        .epoch = 1,
        .lsn = 1,
        .previous_lsn = 0,
        .payload = "{}",
    };
    try std.testing.expectError(
        error.NotMetadataMutationRecord,
        decodeMetadataMutation(std.testing.allocator, batch),
    );

    const binary = replication_record.Record{
        .kind = .metadata_mutation,
        .payload_codec = .binary,
        .cluster_id = 1,
        .timeline_id = 1,
        .epoch = 1,
        .lsn = 1,
        .previous_lsn = 0,
        .payload = "",
    };
    try std.testing.expectError(
        error.UnsupportedMetadataMutationCodec,
        decodeMetadataMutation(std.testing.allocator, binary),
    );

    const bad_version = replication_record.Record{
        .kind = .metadata_mutation,
        .payload_codec = .json,
        .cluster_id = 1,
        .timeline_id = 1,
        .epoch = 1,
        .lsn = 1,
        .previous_lsn = 0,
        .payload = "{\"schema_version\":5,\"kind\":\"schema\",\"schema_bytes\":\"\"}",
    };
    try std.testing.expectError(
        error.UnsupportedMetadataMutationPayloadVersion,
        decodeMetadataMutation(std.testing.allocator, bad_version),
    );

    var malformed_v3 = bad_version;
    malformed_v3.payload = "{\"schema_version\":3,\"kind\":\"schema\",\"schema_bytes\":\"\"}";
    try std.testing.expectError(
        error.InvalidMetadataMutationPayload,
        decodeMetadataMutation(std.testing.allocator, malformed_v3),
    );
}

test "storage.hot_standby row policy publication carries exact owner Raft identity" {
    const alloc = std.testing.allocator;
    const request: @import("../../system_catalog/policies.zig").InstallRequest = .{
        .table_id = 7,
        .expected_generation = 3,
        .expected_catalog_epoch = 9,
        .expected_phase = .pending_install,
        .owner_group_id = 11,
        .expected_descriptor_digest = @splat(4),
    };
    const encoded = try encodeRowPolicyMetadataMutationAlloc(alloc, "signed-publication", request, .{ .term = 5, .index = 13 });
    defer alloc.free(encoded);
    var record = replication_record.Record{
        .kind = .metadata_mutation,
        .payload_codec = .json,
        .cluster_id = 1,
        .timeline_id = 1,
        .epoch = 1,
        .lsn = 1,
        .previous_lsn = 0,
        .payload = encoded,
    };
    var decoded = try decodeMetadataMutation(alloc, record);
    defer decoded.deinit();
    try std.testing.expectEqual(MetadataMutationKind.row_policy, decoded.value.kind);
    try std.testing.expectEqualDeep(request, decoded.value.row_policy_request.?);
    try std.testing.expectEqual(@as(u64, 13), decoded.value.row_policy_raft_entry.?.index);
    try std.testing.expectEqualSlices(u8, "signed-publication", decoded.value.row_policy_bundle.?);
    try std.testing.expectError(error.UnsupportedMetadataMutationKind, decodeSchemaMetadataMutation(alloc, record));

    const missing_identity = try std.json.Stringify.valueAlloc(alloc, MetadataMutationPayload{
        .schema_version = 4,
        .kind = .row_policy,
        .row_policy_bundle = "signed-publication",
        .row_policy_request = request,
    }, .{});
    defer alloc.free(missing_identity);
    record.payload = missing_identity;
    try std.testing.expectError(error.InvalidMetadataMutationPayload, decodeMetadataMutation(alloc, record));
    record.payload = "{\"schema_version\":3,\"kind\":\"row_policy\",\"schema_bytes\":\"\"}";
    try std.testing.expectError(error.InvalidMetadataMutationPayload, decodeMetadataMutation(alloc, record));
}

test "storage.hot_standby effects rejects unsupported derived effect payload codecs" {
    const record = replication_record.Record{
        .kind = .derived_effect,
        .payload_codec = .json,
        .cluster_id = 1,
        .timeline_id = 1,
        .epoch = 1,
        .lsn = 1,
        .previous_lsn = 0,
        .payload = "{}",
    };
    try std.testing.expectError(
        error.UnsupportedDerivedEffectCodec,
        decodeDerivedChangeRecord(std.testing.allocator, record),
    );
}

test "db graph endpoint cleanup pages HA guarded commands version exact ordered receipts" {
    const alloc = std.testing.allocator;
    const request: db_types.BatchRequest = .{ .graph_endpoint_cleanup = true, .graph_endpoint_cleanup_planned = true, .graph_endpoint_cleanup_guards = &.{.{ .endpoint = "hub", .generation = 7 }}, .graph_deletes = &.{.{ .index_name = "g", .source = "a", .target = "hub", .edge_type = "R" }} };
    for ([_]bool{ false, true }) |ordered| {
        const encoded = if (ordered) try encodeRaftBatchMutationRequestAlloc(alloc, request, .{ .term = 2, .index = 8 }) else try encodeBatchMutationRequestAlloc(alloc, request);
        defer alloc.free(encoded);
        var record: replication_record.RecordView = .{ .kind = .batch_mutation, .payload_codec = .json, .cluster_id = 1, .timeline_id = 1, .epoch = 1, .lsn = 1, .previous_lsn = 0, .payload = encoded };
        var parsed = try decodeBatchMutationRequest(alloc, record);
        defer parsed.deinit();
        try std.testing.expectEqual(@as(u32, if (ordered) 19 else 18), parsed.value.schema_version);
        try std.testing.expectEqual(@as(u64, 7), parsed.value.request.graph_endpoint_cleanup_guards[0].generation);
        try std.testing.expect((try decodeRestoreFinishForReplay(alloc, record)) == null);
        if (ordered) try std.testing.expectEqual(@as(u64, 8), parsed.value.ordinary_raft_entry.?.index);
        var downgraded = parsed.value;
        downgraded.schema_version = if (ordered) 15 else 1;
        const invalid = try std.json.Stringify.valueAlloc(alloc, downgraded, .{});
        defer alloc.free(invalid);
        record.payload = invalid;
        if (ordered) try std.testing.expectError(error.InvalidBatchRequest, decodeBatchMutationRequest(alloc, record)) else try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeBatchMutationRequest(alloc, record));
    }
}

test "storage.hot_standby graph apply envelope protects identities and document derived effects" {
    const alloc = std.testing.allocator;
    const requests = [_]db_types.BatchRequest{
        .{ .graph_writes = &.{
            .{ .index_name = "g", .source = "a", .target = "b", .edge_type = "R", .edge_id = "one", .owner_document = "fact:one" },
            .{ .index_name = "g", .source = "a", .target = "b", .edge_type = "R", .edge_id = "two", .owner_document = "fact:two" },
        } },
        .{ .writes = &.{.{ .key = "fact", .value = "{\"_edges\":{\"R\":[{\"target\":\"b\",\"id\":\"one\"}]}}" }} },
        .{ .writes = &.{.{ .key = "fact", .value = "{}" }} },
        .{ .deletes = &.{"fact"} },
        .{ .graph_deletes = &.{.{ .index_name = "g", .source = "a", .target = "b", .edge_type = "R", .edge_id = "one", .owner_document = "fact:one" }} },
    };
    for (requests) |request| {
        for ([_]bool{ false, true }) |ordered| {
            const raw = if (ordered) try encodeRaftBatchMutationRequestAlloc(alloc, request, .{ .term = 2, .index = 3 }) else try encodeBatchMutationRequestAlloc(alloc, request);
            defer alloc.free(raw);
            // A legacy decoder may ignore new edge fields, but cannot accept
            // this schema as an ordinary V1/V15 mutation.
            const Legacy = struct { schema_version: u32 = 1 };
            var legacy = try std.json.parseFromSlice(Legacy, alloc, raw, .{ .ignore_unknown_fields = true });
            defer legacy.deinit();
            try std.testing.expectEqual(graph_apply_envelope_version, legacy.value.schema_version);
            const record: replication_record.RecordView = .{ .kind = .batch_mutation, .payload_codec = .json, .cluster_id = 1, .timeline_id = 1, .epoch = 1, .lsn = 1, .previous_lsn = 0, .payload = raw };
            var decoded = try decodeBatchMutationRequest(alloc, record);
            defer decoded.deinit();
            try std.testing.expectEqualDeep(request, decoded.value.request);
            try std.testing.expectEqual(@as(u32, if (ordered) 15 else 1), decoded.value.schema_version);
            if (ordered) try std.testing.expectEqual(@as(u64, 3), decoded.value.ordinary_raft_entry.?.index);
            try std.testing.expect((try decodeRestoreFinishForReplay(alloc, record)) == null);
        }
    }
}

test "storage.hot_standby client receipt survives ordinary and ordered row replication" {
    const t = std.testing;
    const alloc = t.allocator;
    const receipt: db_types.ClientReceipt = .{ .key = @splat(0xff), .digest = @splat(0x41) };
    const entry: db_types.OrderedApplyReceipt = .{ .term = 2, .index = 7 };
    const request: db_types.BatchRequest = .{ .writes = &.{.{ .key = "counter", .value = "{\"count\":2}" }} };
    try t.expect(client_receipt_reader > statement_audience_page_reader);
    try t.expect(artifact_journal_format >= client_receipt_reader);
    for ([_]bool{ false, true }) |ordered| {
        const legacy = if (ordered) try encodeRaftBatchMutationRequestAlloc(alloc, request, entry) else try encodeBatchMutationRequestAlloc(alloc, request);
        defer alloc.free(legacy);
        try t.expect(std.mem.indexOf(u8, legacy, "client_receipt") == null);
        try t.expectEqual(graph_apply_envelope_version, try batchMutationEnvelopeVersion(alloc, legacy));
        const bytes = if (ordered)
            try encodeRaftBatchMutationRequestWithClientReceiptAlloc(alloc, request, entry, receipt)
        else
            try encodeBatchMutationRequestWithClientReceiptAlloc(alloc, request, receipt);
        defer alloc.free(bytes);
        try t.expectEqual(client_receipt_reader, try batchMutationEnvelopeVersion(alloc, bytes));
        const record: replication_record.RecordView = .{ .kind = .batch_mutation, .payload_codec = .json, .cluster_id = 1, .timeline_id = 1, .epoch = 1, .lsn = 12, .previous_lsn = 11, .payload = bytes };
        var decoded = try decodeBatchMutationRequest(alloc, record);
        defer decoded.deinit();
        try t.expectEqualDeep(request, decoded.value.request);
        try t.expectEqualDeep(receipt, decoded.value.client_receipt.?);
        try t.expectEqual(@as(u32, if (ordered) 15 else 1), decoded.value.schema_version);
        try t.expectEqual(@as(?db_types.OrderedApplyReceipt, if (ordered) entry else null), decoded.value.ordinary_raft_entry);
        try t.expect((try decodeRestoreFinishForReplay(alloc, record)) == null);
    }
}

test "storage.hot_standby client receipt rejects downgrades and mixed authority on first and duplicate replay" {
    const receipt: db_types.ClientReceipt = .{ .key = @splat(3), .digest = @splat(4) };
    const entry: db_types.OrderedApplyReceipt = .{ .term = 2, .index = 7 };
    const Check = struct {
        fn reject(payload: BatchMutationPayload, expected: anyerror) !void {
            const alloc = std.testing.allocator;
            const bytes = try std.json.Stringify.valueAlloc(alloc, payload, .{});
            defer alloc.free(bytes);
            const record: replication_record.RecordView = .{ .kind = .batch_mutation, .payload_codec = .json, .cluster_id = 1, .timeline_id = 1, .epoch = 1, .lsn = 1, .previous_lsn = 0, .payload = bytes };
            try std.testing.expectError(expected, decodeBatchMutationRequest(alloc, record));
            try std.testing.expectError(expected, decodeRestoreFinishForReplay(alloc, record));
        }
    };
    const version = error.UnsupportedBatchMutationPayloadVersion;
    try Check.reject(.{ .request = .{}, .client_receipt = receipt }, version);
    try Check.reject(.{ .request = .{}, .client_receipt = receipt, .schema_version = graph_apply_envelope_version, .apply_schema_version = 1 }, version);
    try Check.reject(.{ .request = .{}, .schema_version = client_receipt_reader, .apply_schema_version = 1 }, version);
    var payload: BatchMutationPayload = .{ .request = .{}, .client_receipt = receipt, .schema_version = client_receipt_reader };
    try Check.reject(payload, version);
    payload.apply_schema_version = 15;
    try Check.reject(payload, version);
    payload.apply_schema_version = 1;
    payload.ordinary_raft_entry = entry;
    try Check.reject(payload, version);
    payload.ordinary_raft_entry = null;
    payload.online_source_applied_index = 7;
    try Check.reject(payload, error.InvalidBatchRequest);
    payload.online_source_applied_index = null;
    payload.request.graph_endpoint_cleanup = true;
    try Check.reject(payload, error.InvalidBatchRequest);
    try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, encodeBatchMutationRequestWithClientReceiptAlloc(std.testing.allocator, payload.request, receipt));
}

test "storage.hot_standby graph apply envelope rejects malformed capability and inner receipts" {
    const alloc = std.testing.allocator;
    const request: db_types.BatchRequest = .{ .writes = &.{.{ .key = "fact", .value = "{}" }} };
    for ([_]BatchMutationPayload{
        .{ .schema_version = 20, .request = request },
        .{ .schema_version = 20, .apply_schema_version = 0, .request = request },
        .{ .schema_version = 20, .apply_schema_version = 20, .request = request },
        .{ .schema_version = 1, .apply_schema_version = 1, .request = request },
    }) |payload| {
        const raw = try std.json.Stringify.valueAlloc(alloc, payload, .{});
        defer alloc.free(raw);
        const record: replication_record.RecordView = .{ .kind = .batch_mutation, .payload_codec = .json, .cluster_id = 1, .timeline_id = 1, .epoch = 1, .lsn = 1, .previous_lsn = 0, .payload = raw };
        try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeBatchMutationRequest(alloc, record));
        try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeRestoreFinishForReplay(alloc, record));
    }
    const raw = try std.json.Stringify.valueAlloc(alloc, BatchMutationPayload{ .schema_version = 20, .apply_schema_version = 15, .request = request }, .{});
    defer alloc.free(raw);
    const record: replication_record.RecordView = .{ .kind = .batch_mutation, .payload_codec = .json, .cluster_id = 1, .timeline_id = 1, .epoch = 1, .lsn = 1, .previous_lsn = 0, .payload = raw };
    try std.testing.expectError(error.InvalidBatchRequest, decodeBatchMutationRequest(alloc, record));
    try std.testing.expectError(error.InvalidBatchRequest, decodeRestoreFinishForReplay(alloc, record));
}

test "storage.hot_standby graph apply duplicate replay skips large row payloads" {
    const alloc = std.testing.allocator;
    const value = try alloc.alloc(u8, 512 * 1024);
    defer alloc.free(value);
    @memset(value, 'x');
    const request: db_types.BatchRequest = .{ .writes = &.{.{ .key = "fact", .value = value }} };
    for ([_]bool{ false, true }) |ordered| {
        const raw = if (ordered) try encodeRaftBatchMutationRequestAlloc(alloc, request, .{ .term = 2, .index = 3 }) else try encodeBatchMutationRequestAlloc(alloc, request);
        defer alloc.free(raw);
        const record: replication_record.RecordView = .{ .kind = .batch_mutation, .payload_codec = .json, .cluster_id = 1, .timeline_id = 1, .epoch = 1, .lsn = 1, .previous_lsn = 0, .payload = raw };
        var buffer: [16 * 1024]u8 = undefined;
        var fixed = std.heap.FixedBufferAllocator.init(&buffer);
        try std.testing.expect((try decodeRestoreFinishForReplay(fixed.allocator(), record)) == null);
    }
}

test "db graph owner revival HA transports checkpoint guards and exact replay inputs" {
    const alloc = std.testing.allocator;
    const contract = @import("../graph_cleanup_contract.zig");
    const job_key = try contract.ownerJobKeyAlloc(alloc, "owner");
    defer alloc.free(job_key);
    const old = try contract.encodeOwnerJobAlloc(alloc, .{ .owner = "owner", .generation = 7 });
    defer alloc.free(old);
    const next = try contract.encodeOwnerJobAlloc(alloc, .{ .owner = "owner", .generation = 7, .phase = .inputs });
    defer alloc.free(next);
    const input = try @import("../internal_keys.zig").artifactNamedPrefixAlloc(alloc, "owner", "asset", "relations");
    defer alloc.free(input);
    const guard: contract.Guard = .{ .endpoint = "owner", .generation = 7, .kind = .owner_replay, .checkpoint_digest = contract.checkpointDigest(old) };
    const request: db_types.BatchRequest = .{ .graph_endpoint_cleanup = true, .graph_endpoint_cleanup_planned = true, .graph_endpoint_cleanup_guards = &.{guard}, .merge_artifacts = &.{ .{ .key = input, .value = "retained-input" }, .{ .key = job_key, .value = next } } };
    try db_types.validateGraphEndpointCleanupCommand(request);
    for ([_]bool{ false, true }) |ordered| {
        const encoded = if (ordered) try encodeRaftBatchMutationRequestAlloc(alloc, request, .{ .term = 2, .index = 8 }) else try encodeBatchMutationRequestAlloc(alloc, request);
        defer alloc.free(encoded);
        var parsed = try decodeBatchMutationRequest(alloc, .{ .kind = .batch_mutation, .payload_codec = .json, .cluster_id = 1, .timeline_id = 1, .epoch = 1, .lsn = 1, .previous_lsn = 0, .payload = encoded });
        defer parsed.deinit();
        const restored = parsed.value.request;
        try std.testing.expectEqual(guard.kind, restored.graph_endpoint_cleanup_guards[0].kind);
        try std.testing.expectEqualSlices(u8, &guard.checkpoint_digest, &restored.graph_endpoint_cleanup_guards[0].checkpoint_digest);
        try std.testing.expectEqualSlices(u8, next, restored.merge_artifacts[1].value);
        try std.testing.expect(try contract.guardMatches(restored.graph_endpoint_cleanup_guards[0], job_key, old));
        try std.testing.expect(!try contract.guardMatches(restored.graph_endpoint_cleanup_guards[0], job_key, next));
        if (ordered) try std.testing.expectEqual(@as(u64, 8), parsed.value.ordinary_raft_entry.?.index);
    }
}

test "statement audience standby versions preserve effects, command intents and transferred coverage" {
    const a = std.testing.allocator;
    const covered = @import("enrichment/context_dependency_store.zig").publication_audience_prefix ++ "summary\x00\x00covered:v1:srv:10";
    const requests = [_]db_types.BatchRequest{
        .{ .context_dependency = .{
            .puts = &.{.{ .key = "61", .value = "62" }},
            .carries_statement_audience = true,
        } },
        .{ .restore_staging = .{ .import_page = .{
            .expected = @splat(3),
            .next = "progress",
            .scope = @splat(5),
            .timestamps = &.{},
            .artifact_page = true,
            .artifact_audience_page = true,
            .artifact_owner_audience_page = true,
            .artifacts = &.{.{ .key = covered, .value = "" }},
        } } },
    };
    var record: replication_record.RecordView = .{
        .kind = .batch_mutation,
        .payload_codec = .json,
        .cluster_id = 1,
        .timeline_id = 1,
        .epoch = 1,
        .lsn = 1,
        .previous_lsn = 0,
        .payload = "",
    };
    for (requests, [_]u32{ context_statement_audience_intent_version, statement_audience_page_reader }, [_]u32{ 1, restore_owner_audience_version }) |request, selected, old| {
        const payload = try encodeBatchMutationRequestAlloc(a, request);
        defer a.free(payload);
        record.payload = payload;
        try std.testing.expectEqual(selected, try batchMutationEnvelopeVersion(a, payload));
        var decoded = try decodeBatchMutationRequest(a, record);
        defer decoded.deinit();
        try std.testing.expect(try decodeRestoreFinishForReplay(a, record) == null);
        const stripped = try std.json.Stringify.valueAlloc(a, BatchMutationPayload{ .schema_version = old, .request = request }, .{});
        defer a.free(stripped);
        record.payload = stripped;
        try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeBatchMutationRequest(a, record));
        try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeRestoreFinishForReplay(a, record));
    }
    var frame: replicated_mutation.ContextDependencyEffects = .{
        .namespace = .{ .table_id = 3, .shard_id = 5, .range_id = 2 },
        .entry = .{ .term = 7, .index = 11 },
        .effects = &.{},
        .statement_audience = true,
        .row_digests = true,
    };
    const effects = try encodeContextDependencyEffectsAlloc(a, frame);
    defer a.free(effects);
    record.payload = effects;
    var decoded = try decodeBatchMutationRequest(a, record);
    defer decoded.deinit();
    try std.testing.expectEqual(committed_context_statement_audience_version, decoded.value.schema_version);
    try std.testing.expectEqualDeep(frame, decoded.value.context_dependency_effects.?);
    try std.testing.expect(try decodeRestoreFinishForReplay(a, record) == null);
    const legacy = try std.json.Stringify.valueAlloc(a, ContextDependencyEnvelope{ .schema_version = committed_context_row_evidence_version, .request = .{}, .context_dependency_effects = frame }, .{});
    defer a.free(legacy);
    record.payload = legacy;
    try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeBatchMutationRequest(a, record));
    try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeRestoreFinishForReplay(a, record));
    frame.statement_audience = false;
    try std.testing.expectError(error.InvalidContextDependencyCommand, encodeContextDependencyEffectsAlloc(a, frame));
}

test "inherited row intents require their own standby batch version" {
    const alloc = std.testing.allocator;
    const payload = try encodeBatchMutationRequestAlloc(alloc, .{
        .context_dependency = .{
            .puts = &.{.{ .key = "61", .value = "62" }},
            .carries_inherited_audience = true,
            .carries_inherited_rows = true,
        },
    });
    defer alloc.free(payload);
    var record: replication_record.RecordView = .{
        .kind = .batch_mutation,
        .payload_codec = .json,
        .cluster_id = 1,
        .timeline_id = 1,
        .epoch = 1,
        .lsn = 1,
        .previous_lsn = 0,
        .payload = payload,
    };
    var decoded = try decodeBatchMutationRequest(alloc, record);
    defer decoded.deinit();
    try std.testing.expectEqual(context_inherited_rows_intent_version, decoded.value.schema_version);
    try std.testing.expect(decoded.value.request.context_dependency.?.carries_inherited_rows);
    try std.testing.expect((try decodeRestoreFinishForReplay(alloc, record)) == null);
    record.payload =
        \\{"schema_version":53,"request":{"context_dependency":{"puts":[{"key":"61","value":"62"}],"carries_inherited_audience":true,"carries_inherited_rows":true}}}
    ;
    try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeBatchMutationRequest(alloc, record));
    try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeRestoreFinishForReplay(alloc, record));
}

test "committed context dependency effects require the dedicated standby envelope" {
    const alloc = std.testing.allocator;
    const frame: replicated_mutation.ContextDependencyEffects = .{
        .namespace = .{ .table_id = 3, .shard_id = 5, .range_id = 2 },
        .entry = .{ .term = 7, .index = 11 },
        .effects = &.{ .{ .key = "YQ==", .value = "dg==" }, .{ .key = "Yg==" } },
    };
    const wire = try encodeContextDependencyEffectsAlloc(alloc, frame);
    defer alloc.free(wire);
    var record: replication_record.RecordView = .{
        .kind = .batch_mutation,
        .payload_codec = .json,
        .cluster_id = 1,
        .timeline_id = 1,
        .epoch = 1,
        .lsn = 1,
        .previous_lsn = 0,
        .payload = wire,
    };
    var decoded = try decodeBatchMutationRequest(alloc, record);
    defer decoded.deinit();
    try std.testing.expectEqualDeep(frame, decoded.value.context_dependency_effects.?);
    try std.testing.expect((try decodeRestoreFinishForReplay(alloc, record)) == null);

    var row_frame = frame;
    row_frame.row_digests = true;
    const row_wire = try encodeContextDependencyEffectsAlloc(alloc, row_frame);
    defer alloc.free(row_wire);
    record.payload = row_wire;
    var decoded_row = try decodeBatchMutationRequest(alloc, record);
    defer decoded_row.deinit();
    try std.testing.expectEqual(committed_context_row_evidence_version, decoded_row.value.schema_version);
    try std.testing.expectEqualDeep(row_frame, decoded_row.value.context_dependency_effects.?);
    try std.testing.expect((try decodeRestoreFinishForReplay(alloc, record)) == null);

    var inherited_frame = row_frame;
    inherited_frame.inherited_rows = true;
    const inherited_wire = try encodeContextDependencyEffectsAlloc(alloc, inherited_frame);
    defer alloc.free(inherited_wire);
    record.payload = inherited_wire;
    var decoded_inherited = try decodeBatchMutationRequest(alloc, record);
    defer decoded_inherited.deinit();
    try std.testing.expectEqual(committed_context_inherited_rows_version, decoded_inherited.value.schema_version);
    try std.testing.expectEqualDeep(inherited_frame, decoded_inherited.value.context_dependency_effects.?);
    try std.testing.expect((try decodeRestoreFinishForReplay(alloc, record)) == null);
    record.payload =
        \\{"schema_version":52,"request":{},"context_dependency_effects":{"namespace":{},"entry":{"term":7,"index":11},"effects":[],"row_digests":true,"inherited_rows":true}}
    ;
    try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeBatchMutationRequest(alloc, record));
    record.payload =
        \\{"schema_version":54,"request":{},"context_dependency_effects":{"namespace":{},"entry":{"term":7,"index":11},"effects":[]}}
    ;
    try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeBatchMutationRequest(alloc, record));
    record.payload =
        \\{"schema_version":37,"request":{},"context_dependency_effects":{"namespace":{},"entry":{"term":7,"index":11},"effects":[],"row_digests":true}}
    ;
    try std.testing.expectError(error.UnsupportedBatchMutationPayloadVersion, decodeBatchMutationRequest(alloc, record));

    for ([_][]const u8{
        \\{"schema_version":1,"request":{},"context_dependency_effects":{"namespace":{},"entry":{"term":7,"index":11},"effects":[]}}
        ,
        \\{"schema_version":37,"request":{},"context_dependency_effects":{"namespace":{},"entry":{"term":0,"index":11},"effects":[]}}
        ,
        \\{"schema_version":37,"request":{"writes":[]},"context_dependency_effects":{"namespace":{},"entry":{"term":7,"index":11},"effects":[]}}
        ,
        \\{"schema_version":37,"request":{},"ordinary_raft_entry":null,"context_dependency_effects":{"namespace":{},"entry":{"term":7,"index":11},"effects":[]}}
        ,
    }, 0..) |bad, index| {
        record.payload = bad;
        const expected = if (index == 0) error.UnsupportedBatchMutationPayloadVersion else error.InvalidContextDependencyCommand;
        try std.testing.expectError(expected, decodeBatchMutationRequest(alloc, record));
        try std.testing.expectError(expected, decodeRestoreFinishForReplay(alloc, record));
    }
}

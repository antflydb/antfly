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

//! Data-only relational lifecycle contract. Physical execution stays in its owner.
const std = @import("std");
const Allocator = std.mem.Allocator;
const integrity = @import("contract.zig");
const identity = @import("../../doc_identity_namespace.zig");

pub const GenerationHandoffReceiptAuthority = enum { unsupported, raft, native };

pub const Identity = struct {
    namespace: identity.Namespace,
    catalog_digest: [32]u8,
    next_epoch: u64,
    backup_seal_supported: bool = false,
    catalog_checks_identity_supported: bool = false,
    // Explicit durable authority domain; native receipts never contain a
    // fabricated Raft position. Missing capability fails closed at admission.
    generation_handoff_receipt_authority: GenerationHandoffReceiptAuthority = .unsupported,

    pub fn requireGenerationHandoffReceipts(self: Identity) !void {
        if (self.generation_handoff_receipt_authority == .unsupported) return error.UnsupportedEmptyGenerationAuthority;
    }
};

pub const Status = struct { fence: ?Fence, drained: bool };

pub const fence_key = "\x00\x00__metadata__:relational_integrity_topology_fence";

pub const receipt_key = "\x00\x00__metadata__:relational_integrity_topology_receipt";

pub const abort_prefix = "\x00\x00__metadata__:relational_integrity_topology_aborted:";

pub const Role = enum(u8) { split_source = 1, split_destination = 2, merge_source = 3, merge_destination = 4, backup_snapshot = 5, rewrite_source = 6, truncate_parent = 7, child_generation_parent = 8, child_generation_source = 9, child_generation_dual = 10, rewrite_destination = 11, index_build = 12, schema_validation = 13, document_retirement_source = 14 };

pub const ParentRetirementEntry = struct {
    child_table_id: u64,
    child_table_name: []const u8,
    constraint_name: []const u8,
    generation: integrity.Generation,
    next_generation: integrity.Generation,
};

pub const ParentRetirementStage = struct {
    plan_digest: integrity.Digest,
    entries: []const ParentRetirementEntry,
};

pub const ParentActivation = struct {
    plan_id: [16]u8,
    plan_digest: integrity.Digest,
    publication_digest: integrity.Digest,
};

pub const ChildSchemaInstall = struct {
    schema_json: []const u8,
    before_schema_json_digest: integrity.Digest,
    schema_json_digest: integrity.Digest,
    before_catalog_digest: integrity.Digest,
    after_catalog_digest: integrity.Digest,

    pub fn nativeJsonProjection(self: ChildSchemaInstall) struct {
        schema_json: std.json.Value,
        before_schema_json_digest: integrity.Digest,
        schema_json_digest: integrity.Digest,
        before_catalog_digest: integrity.Digest,
        after_catalog_digest: integrity.Digest,
    } {
        return .{
            .schema_json = .{ .string = self.schema_json },
            .before_schema_json_digest = self.before_schema_json_digest,
            .schema_json_digest = self.schema_json_digest,
            .before_catalog_digest = self.before_catalog_digest,
            .after_catalog_digest = self.after_catalog_digest,
        };
    }
};

pub const InitialChildProvision = struct {
    schema_json: []const u8,
    child_table_name: []const u8,
    plan_id: [16]u8,
    plan_digest: integrity.Digest,
    schema_digest: integrity.Digest,
    public_schema_json_digest: integrity.Digest,
    catalog_digest: integrity.Digest,

    pub fn nativeJsonProjection(self: InitialChildProvision) struct {
        schema_json: std.json.Value,
        child_table_name: []const u8,
        plan_id: [16]u8,
        plan_digest: integrity.Digest,
        schema_digest: integrity.Digest,
        public_schema_json_digest: integrity.Digest,
        catalog_digest: integrity.Digest,
    } {
        return .{
            .schema_json = .{ .string = self.schema_json },
            .child_table_name = self.child_table_name,
            .plan_id = self.plan_id,
            .plan_digest = self.plan_digest,
            .schema_digest = self.schema_digest,
            .public_schema_json_digest = self.public_schema_json_digest,
            .catalog_digest = self.catalog_digest,
        };
    }
};

pub const InitialChildControl = struct {
    plan_id: [16]u8,
    plan_digest: integrity.Digest,
    schema_version: u32,
    schema_digest: integrity.Digest,
    public_schema_json_digest: integrity.Digest,
    catalog_digest: integrity.Digest,
};

/// An empty-generation rewrite may retire a parent only after the source has
/// durably fenced the exact metadata plan. This is not a transfer of generic
/// split/merge authority.
pub const GenerationHandoffIntent = struct {
    plan_id: [16]u8,
    plan_digest: integrity.Digest,
};

pub const GenerationHandoffSeal = struct {
    plan_digest: integrity.Digest,
    admissions_digest: integrity.Digest,
    retired_digest: integrity.Digest,
    retired_count: u64,
};

pub const GenerationHandoffInstall = struct {
    scope: integrity.Digest,
    source_summary_digest: integrity.Digest,
    retired_digest: integrity.Digest,
    retired_count: u64,
    mappings: []const @import("../../restore_staging_contract.zig").GenerationAdmissionMapping,

    pub fn validate(self: @This()) !void {
        if (std.mem.allEqual(u8, &self.scope, 0) or std.mem.allEqual(u8, &self.source_summary_digest, 0) or
            std.mem.allEqual(u8, &self.retired_digest, 0) or self.mappings.len > 1024)
            return error.InvalidGenerationHandoff;
        for (self.mappings, 0..) |mapping, index| {
            try mapping.validate();
            if (mapping.source_generation == null or mapping.target_generation == null) return error.InvalidGenerationHandoff;
            if (index != 0) {
                const previous = self.mappings[index - 1];
                const order = std.mem.order(u8, previous.source_child_table_name, mapping.source_child_table_name);
                if (order == .gt or (order == .eq and std.mem.order(u8, previous.constraint_name, mapping.constraint_name) != .lt))
                    return error.InvalidGenerationHandoff;
            }
        }
    }
};

pub const Fence = struct {
    admission_epoch: u64 = 1,
    transition_id: u64,
    attempt: u64,
    peer_group_id: u64,
    owner_group_id: u64,
    role: Role,
    namespace: identity.Namespace,
    catalog_digest: integrity.Digest,

    pub fn eql(a: Fence, b: Fence) bool {
        return a.admission_epoch == b.admission_epoch and a.transition_id == b.transition_id and a.attempt == b.attempt and
            a.peer_group_id == b.peer_group_id and a.owner_group_id == b.owner_group_id and a.role == b.role and
            a.namespace.eql(b.namespace) and std.mem.eql(u8, &a.catalog_digest, &b.catalog_digest);
    }

    pub fn encode(self: Fence) ![136]u8 {
        if (self.admission_epoch == 0 or self.transition_id == 0 or self.attempt == 0 or self.peer_group_id == 0 or self.owner_group_id == 0 or self.namespace.table_id == 0)
            return error.InvalidIntegrityTopologyFence;
        var bytes: [136]u8 = @splat(0);
        @memcpy(bytes[0..4], "AIT1");
        bytes[4] = @backingInt(self.role);
        std.mem.writeInt(u64, bytes[8..16], self.transition_id, .little);
        std.mem.writeInt(u64, bytes[16..24], self.attempt, .little);
        std.mem.writeInt(u64, bytes[24..32], self.peer_group_id, .little);
        std.mem.writeInt(u64, bytes[32..40], self.namespace.table_id, .little);
        std.mem.writeInt(u64, bytes[40..48], self.namespace.shard_id, .little);
        std.mem.writeInt(u64, bytes[48..56], self.namespace.range_id, .little);
        @memcpy(bytes[56..88], &self.catalog_digest);
        std.mem.writeInt(u64, bytes[88..96], self.owner_group_id, .little);
        std.mem.writeInt(u64, bytes[96..104], self.admission_epoch, .little);
        std.crypto.hash.Blake3.hash(bytes[0..104], bytes[104..136], .{});
        return bytes;
    }

    pub fn decode(bytes: []const u8) !Fence {
        if (bytes.len != 136 or !std.mem.eql(u8, bytes[0..4], "AIT1") or
            !std.mem.allEqual(u8, bytes[5..8], 0)) return error.InvalidIntegrityTopologyFence;
        var checksum: integrity.Digest = undefined;
        std.crypto.hash.Blake3.hash(bytes[0..104], &checksum, .{});
        if (!std.mem.eql(u8, &checksum, bytes[104..136])) return error.InvalidIntegrityTopologyFence;
        const result: Fence = .{
            .admission_epoch = std.mem.readInt(u64, bytes[96..104], .little),
            .transition_id = std.mem.readInt(u64, bytes[8..16], .little),
            .attempt = std.mem.readInt(u64, bytes[16..24], .little),
            .peer_group_id = std.mem.readInt(u64, bytes[24..32], .little),
            .owner_group_id = std.mem.readInt(u64, bytes[88..96], .little),
            .role = std.enums.fromInt(Role, bytes[4]) orelse return error.InvalidIntegrityTopologyFence,
            .namespace = .{
                .table_id = std.mem.readInt(u64, bytes[32..40], .little),
                .shard_id = std.mem.readInt(u64, bytes[40..48], .little),
                .range_id = std.mem.readInt(u64, bytes[48..56], .little),
            },
            .catalog_digest = bytes[56..88].*,
        };
        _ = try result.encode();
        return result;
    }
};

pub const Command = struct {
    fence: Fence,
    action: enum { begin, seal_graph_retirement, seal_generation_handoff, install_generation_handoff, release, cancel, abort_transition, transfer, prune, stage_parent_retirement, activate_parent_retirement, acknowledge_parent_retirement, stage_child_generation, activate_child_generation, acknowledge_child_generation, cancel_child_generation_source, install_child_schema, provision_initial_child, release_initial_child, cancel_initial_child },
    transfer: ?@import("handoff_contract.zig").Command = null,
    parent_retirement: ?ParentRetirementStage = null,
    parent_activation: ?ParentActivation = null,
    child_generations: ?[]const @import("generation_admission.zig").Transition = null,
    child_schema_install: ?ChildSchemaInstall = null,
    initial_child_provision: ?InitialChildProvision = null,
    initial_child_control: ?InitialChildControl = null,
    /// Present on graph TRUNCATE begin and seal only. Other rewrite-source
    /// operations retain their existing graph-independent topology contract.
    graph_retirement: ?@import("../../graph_retirement_seal.zig").Scope = null,
    generation_handoff: ?GenerationHandoffIntent = null,
    generation_handoff_seal: ?GenerationHandoffSeal = null,
    generation_handoff_install: ?GenerationHandoffInstall = null,
    child_generation_reference_coverage_required: bool = false,
    remote_parent_loss: bool = false,
    /// Only an ordered, metadata-approved retirement of a hidden initial
    /// child may undo activation on a replicated parent.
    replicated_parent_loss: bool = false,
    child_reference_coverage_ready: bool = false,
    /// Set only by the metadata-authenticated whole-table deletion adapter.
    /// This permits fencing and retire-only control under a stable row policy;
    /// it never grants row, successor-schema or transfer authority.
    sql_drop_control: bool = false,
    /// Exact document definition rechecked under the owner apply writer.
    document_schema_digest: ?[32]u8 = null,

    pub fn isSqlDropControl(self: Command) bool {
        if (self.replicated_parent_loss) return false;
        if (self.fence.role == .document_retirement_source) return self.sql_drop_control and self.document_schema_digest != null and !self.child_generation_reference_coverage_required and !self.child_reference_coverage_ready and self.action == .begin and self.child_generations == null and self.transfer == null and self.parent_retirement == null and self.parent_activation == null and self.child_schema_install == null and self.initial_child_provision == null and self.initial_child_control == null and self.graph_retirement == null and self.generation_handoff == null and self.generation_handoff_seal == null and self.generation_handoff_install == null;
        if (self.document_schema_digest != null) return false;
        if (!self.sql_drop_control or (self.fence.role != .child_generation_source and self.fence.role != .child_generation_parent and self.fence.role != .child_generation_dual)) return false;
        if (self.transfer != null or self.parent_retirement != null or self.parent_activation != null or
            self.child_schema_install != null or self.initial_child_provision != null or self.initial_child_control != null or
            self.graph_retirement != null or self.generation_handoff != null or self.generation_handoff_seal != null or self.generation_handoff_install != null) return false;
        switch (self.action) {
            .begin => return self.child_generations == null,
            .cancel_child_generation_source => return self.fence.role != .child_generation_parent and self.child_generations == null,
            .stage_child_generation, .activate_child_generation, .acknowledge_child_generation, .cancel => {
                if (self.fence.role == .child_generation_source) return false;
                const transitions = self.child_generations orelse return false;
                if (transitions.len == 0) return false;
                for (transitions) |transition| if (transition.expected_generation == null or transition.next_generation != null) return false;
                return true;
            },
            else => return false,
        }
    }
    pub fn nativeJsonSkipField(self: Command, comptime name: []const u8) bool {
        if (comptime std.mem.eql(u8, name, "document_schema_digest")) return self.document_schema_digest == null;
        if (comptime std.mem.eql(u8, name, "sql_drop_control")) return !self.sql_drop_control;
        if (comptime std.mem.eql(u8, name, "child_generation_reference_coverage_required")) return !self.child_generation_reference_coverage_required;
        if (comptime std.mem.eql(u8, name, "remote_parent_loss")) return !self.remote_parent_loss;
        if (comptime std.mem.eql(u8, name, "replicated_parent_loss")) return !self.replicated_parent_loss;
        if (comptime std.mem.eql(u8, name, "child_reference_coverage_ready")) return !self.child_reference_coverage_ready;
        return false;
    }
    pub fn jsonStringify(self: Command, jw: anytype) @TypeOf(jw.*).Error!void {
        try @import("json.zig").write(self, jw);
    }
};

/// The process-local decision is the expected cancellation receipt from the
/// metadata read. It is never supplied by a caller or forwarded with a batch.
pub fn requireReplicatedParentLossDecision(request: anytype, group: u64, decision: ?integrity.Digest) !void {
    const requested = if (request.relational_topology) |control| control.replicated_parent_loss else false;
    if (!requested and decision == null) return;
    const expected = decision orelse return error.InvalidBatchRequest;
    const control = request.relational_topology orelse return error.InvalidBatchRequest;
    if (group != control.fence.owner_group_id) return error.InvalidBatchRequest;
    try validateReplicatedParentLossBatch(request);
    const actual = try @import("generation_admission.zig").cancelReceipt(control.fence, control.child_generations);
    if (!std.mem.eql(u8, &expected, &actual)) return error.InvalidBatchRequest;
}

/// Recheck the complete shape on replay, where no catalog read is allowed.
/// Only initial CREATE introduces a previously absent child generation.
pub fn validateReplicatedParentLossBatch(request: anytype) !void {
    const control = request.relational_topology orelse return error.InvalidBatchRequest;
    const fence = control.fence;
    const transitions = control.child_generations orelse return error.InvalidBatchRequest;
    if (request.sync_level != .write or fence.role != .child_generation_parent or
        fence.owner_group_id != fence.peer_group_id or !std.meta.eql(control, Command{
        .action = .cancel,
        .fence = fence,
        .child_generations = transitions,
        .replicated_parent_loss = true,
    })) return error.InvalidBatchRequest;
    _ = fence.encode() catch return error.InvalidBatchRequest;
    try @import("generation_admission.zig").validateTransitions(transitions);
    const first = transitions[0];
    if (first.child_table_id == fence.namespace.table_id or
        std.mem.readInt(u64, first.plan_id[0..8], .little) != fence.transition_id or
        std.mem.readInt(u64, first.plan_id[8..16], .little) != fence.attempt) return error.InvalidBatchRequest;
    for (transitions) |transition| if (transition.expected_generation != null or transition.next_generation == null)
        return error.InvalidBatchRequest;
    try validateIsolatedControlBatch(request);
}

pub fn validateSqlDropBatch(request: anytype) !void {
    const command = request.relational_topology orelse return error.InvalidBatchRequest;
    if (!command.isSqlDropControl()) return error.InvalidBatchRequest;
    try validateIsolatedControlBatch(request);
}

/// Only the predecessor side of an empty-generation SQL publication may
/// enter this lane. The owner checks the routed namespace and matches the
/// seal or cancellation against its durable fence under the apply writer.
pub fn validateSqlPredecessorBatch(request: anytype) !void {
    try validatePredecessor(request, false);
}

// The restore worker also binds graph retirement to this generation's
// existing handoff. A prepared SQL session may never attach graph work.
fn validatePredecessor(request: anytype, restore_worker: bool) !void {
    const groups = @import("../../../../common/group_ids.zig");
    const command = request.relational_topology orelse return error.InvalidBatchRequest;
    const fence = command.fence;
    if (request.sync_level != .write or fence.role != .rewrite_source or
        !groups.isDataGroupId(fence.owner_group_id) or !groups.isDataGroupId(fence.peer_group_id) or
        fence.owner_group_id == fence.peer_group_id or fence.namespace.shard_id == 0 or
        fence.namespace.range_id == 0 or std.mem.allEqual(u8, &fence.catalog_digest, 0))
        return error.InvalidBatchRequest;
    _ = fence.encode() catch return error.InvalidBatchRequest;
    var expected: Command = .{ .fence = fence, .action = command.action };
    if (command.graph_retirement) |scope| {
        if (!restore_worker or (command.action != .begin and command.action != .seal_graph_retirement) or
            !scope.fence.eql(fence) or std.mem.readInt(u64, scope.plan_id[0..8], .little) != fence.transition_id or
            std.mem.readInt(u64, scope.plan_id[8..16], .little) != fence.attempt) return error.InvalidBatchRequest;
        scope.validate() catch return error.InvalidBatchRequest;
        expected.graph_retirement = scope;
    }
    switch (command.action) {
        .begin => {
            const intent = command.generation_handoff orelse return error.InvalidBatchRequest;
            if (std.mem.readInt(u64, intent.plan_id[0..8], .little) != fence.transition_id or
                std.mem.readInt(u64, intent.plan_id[8..16], .little) != fence.attempt or
                std.mem.allEqual(u8, &intent.plan_digest, 0)) return error.InvalidBatchRequest;
            if (command.graph_retirement) |scope| if (!std.meta.eql(scope.plan_digest, intent.plan_digest))
                return error.InvalidBatchRequest;
            expected.generation_handoff = intent;
        },
        .seal_graph_retirement => if (command.graph_retirement == null) return error.InvalidBatchRequest,
        .seal_generation_handoff => {
            const seal = command.generation_handoff_seal orelse return error.InvalidBatchRequest;
            if (std.mem.allEqual(u8, &seal.plan_digest, 0) or std.mem.allEqual(u8, &seal.admissions_digest, 0) or
                std.mem.allEqual(u8, &seal.retired_digest, 0)) return error.InvalidBatchRequest;
            expected.generation_handoff_seal = seal;
        },
        .cancel => {},
        // A lost begin may require a durable abort tombstone before
        // reopening graph admission. Only the restore worker owns that
        // transition. SQL participants may cancel their exact fence.
        .abort_transition => if (!restore_worker) return error.InvalidBatchRequest,
        else => return error.InvalidBatchRequest,
    }
    if (!std.meta.eql(command, expected)) return error.InvalidBatchRequest;
    try validateIsolatedControlBatch(request);
}

pub fn validateBackupControlBatch(request: anytype) !void {
    const command = request.relational_topology orelse return error.InvalidBatchRequest;
    const fence = command.fence;
    if (fence.role != .backup_snapshot or fence.owner_group_id != fence.peer_group_id)
        return error.InvalidBatchRequest;
    switch (command.action) {
        .begin, .release, .cancel => {},
        else => return error.InvalidBatchRequest,
    }
    if (!std.meta.eql(command, Command{ .fence = fence, .action = command.action }))
        return error.InvalidBatchRequest;
    _ = try fence.encode();
    try validateIsolatedControlBatch(request);
}

/// A statement may carry only isolated owner fences. A document
/// retirement is a single source begin. Its metadata reservation cannot be
/// canceled once physical fencing has started.
pub fn validateTimelineTopologyBatch(request: anytype) !void {
    const command = request.relational_topology orelse return error.InvalidBatchRequest;
    if (request.sync_level != .write) return error.InvalidBatchRequest;
    if (command.fence.role == .backup_snapshot) return validateBackupControlBatch(request);
    if (command.fence.role == .rewrite_source) return validatePredecessor(request, true);
    const digest = command.document_schema_digest orelse return error.InvalidBatchRequest;
    if (command.fence.role != .document_retirement_source or
        command.fence.peer_group_id != command.fence.owner_group_id or
        !std.meta.eql(command, Command{
            .fence = command.fence,
            .action = .begin,
            .sql_drop_control = true,
            .document_schema_digest = digest,
        })) return error.InvalidBatchRequest;
    _ = try command.fence.encode();
    try validateSqlDropBatch(request);
}

/// Reject every other batch effect, including fields added in the future.
/// Empty slices are compared semantically because decoders own their storage.
fn validateIsolatedControlBatch(request: anytype) !void {
    const defaults: @TypeOf(request) = .{};
    inline for (@typeInfo(@TypeOf(request)).@"struct".field_names) |name| {
        if (comptime std.mem.eql(u8, name, "relational_topology") or std.mem.eql(u8, name, "sync_level") or std.mem.eql(u8, name, "timestamp_ns")) continue;
        const value = @field(request, name);
        const expected = @field(defaults, name);
        const same = if (comptime @typeInfo(@TypeOf(value)) == .pointer and @typeInfo(@TypeOf(value)).pointer.size == .slice)
            value.len == 0 and expected.len == 0
        else
            @import("../../../control_field_defaults.zig").isolatedFieldMatchesDefault(name, value, expected);
        if (!same) return error.InvalidBatchRequest;
    }
}

test "replicated initial parent loss pins the entire isolated retirement command" {
    const Batch = @import("../../types.zig").BatchRequest;
    const admission = @import("generation_admission.zig");
    const fence: Fence = .{
        .transition_id = 7,
        .attempt = 9,
        .owner_group_id = 11,
        .peer_group_id = 11,
        .role = .child_generation_parent,
        .namespace = .{ .table_id = 13, .shard_id = 14, .range_id = 15 },
        .catalog_digest = @splat(1),
    };
    var transition: admission.Transition = .{
        .child_table_id = 17,
        .child_table_name = "private",
        .constraint_name = "fk",
        .expected_generation = null,
        .next_generation = @splat(2),
        .plan_id = undefined,
        .decision_digest = @splat(3),
    };
    std.mem.writeInt(u64, transition.plan_id[0..8], fence.transition_id, .little);
    std.mem.writeInt(u64, transition.plan_id[8..16], fence.attempt, .little);
    const owner = fence.owner_group_id;
    const control: Command = .{ .action = .cancel, .fence = fence, .child_generations = &.{transition}, .replicated_parent_loss = true };
    const expected = try admission.cancelReceipt(fence, control.child_generations);
    const request: Batch = .{ .relational_topology = control };
    try requireReplicatedParentLossDecision(request, owner, expected);
    try std.testing.expectError(error.InvalidBatchRequest, requireReplicatedParentLossDecision(request, owner, null));
    try std.testing.expectError(error.InvalidBatchRequest, requireReplicatedParentLossDecision(request, owner + 1, expected));
    try std.testing.expectError(error.InvalidBatchRequest, requireReplicatedParentLossDecision(request, owner, @as([32]u8, @splat(7))));
    try std.testing.expectError(error.InvalidBatchRequest, requireReplicatedParentLossDecision(Batch{}, owner, expected));

    const a = std.testing.allocator;
    const encoded = try std.json.Stringify.valueAlloc(a, control, .{});
    defer a.free(encoded);
    const decoded = try std.json.parseFromSlice(Command, a, encoded, .{});
    defer decoded.deinit();
    try requireReplicatedParentLossDecision(Batch{ .relational_topology = decoded.value }, owner, expected);
    var ordinary = control;
    ordinary.replicated_parent_loss = false;
    const existing = try std.json.Stringify.valueAlloc(a, ordinary, .{});
    defer a.free(existing);
    try std.testing.expect(std.mem.indexOf(u8, existing, "replicated_parent_loss") == null);
    try requireReplicatedParentLossDecision(Batch{ .relational_topology = ordinary }, owner, null);
    try std.testing.expectError(error.InvalidBatchRequest, requireReplicatedParentLossDecision(Batch{ .relational_topology = ordinary }, owner, expected));

    var changed = request;
    changed.activate_range_tracking = true;
    try std.testing.expectError(error.InvalidBatchRequest, validateReplicatedParentLossBatch(changed));
    changed = request;
    changed.sync_level = .propose;
    try std.testing.expectError(error.InvalidBatchRequest, validateReplicatedParentLossBatch(changed));
    changed = request;
    changed.relational_topology.?.remote_parent_loss = true;
    try std.testing.expectError(error.InvalidBatchRequest, validateReplicatedParentLossBatch(changed));
    changed = request;
    changed.relational_topology.?.fence.role = .child_generation_dual;
    try std.testing.expectError(error.InvalidBatchRequest, validateReplicatedParentLossBatch(changed));
    changed = request;
    changed.relational_topology.?.fence.attempt += 1;
    try std.testing.expectError(error.InvalidBatchRequest, validateReplicatedParentLossBatch(changed));
    changed = request;
    changed.relational_topology.?.action = .activate_child_generation;
    try std.testing.expectError(error.InvalidBatchRequest, validateReplicatedParentLossBatch(changed));
    changed = request;
    transition.child_table_id += 1;
    changed.relational_topology.?.child_generations = &.{transition};
    try std.testing.expectError(error.InvalidBatchRequest, requireReplicatedParentLossDecision(changed, owner, expected));
    transition.expected_generation = @splat(9);
    changed.relational_topology.?.child_generations = &.{transition};
    try std.testing.expectError(error.InvalidBatchRequest, validateReplicatedParentLossBatch(changed));
}

test "SQL predecessor controls isolate the exact source fence, intent and seal" {
    const Batch = @import("../../types.zig").BatchRequest;
    const fence: Fence = .{
        .transition_id = 7,
        .attempt = 9,
        .owner_group_id = 11,
        .peer_group_id = 12,
        .role = .rewrite_source,
        .namespace = .{ .table_id = 13, .shard_id = 14, .range_id = 15 },
        .catalog_digest = @splat(1),
    };
    var intent: GenerationHandoffIntent = .{ .plan_id = undefined, .plan_digest = @splat(2) };
    std.mem.writeInt(u64, intent.plan_id[0..8], fence.transition_id, .little);
    std.mem.writeInt(u64, intent.plan_id[8..16], fence.attempt, .little);
    const begin: Command = .{ .fence = fence, .action = .begin, .generation_handoff = intent };
    try validateSqlPredecessorBatch(Batch{ .relational_topology = begin });
    try std.testing.expectError(error.InvalidBatchRequest, validateSqlPredecessorBatch(Batch{ .relational_topology = begin, .sync_level = .propose }));
    try std.testing.expectError(error.InvalidBatchRequest, validateSqlPredecessorBatch(Batch{ .relational_topology = begin, .restore_staging_scope = intent.plan_digest }));
    try std.testing.expectError(error.InvalidBatchRequest, validateSqlPredecessorBatch(Batch{ .relational_topology = begin, .activate_range_tracking = true }));

    var invalid = begin;
    invalid.fence.attempt += 1;
    try std.testing.expectError(error.InvalidBatchRequest, validateSqlPredecessorBatch(Batch{ .relational_topology = invalid }));
    invalid = begin;
    invalid.fence.peer_group_id = fence.owner_group_id;
    try std.testing.expectError(error.InvalidBatchRequest, validateSqlPredecessorBatch(Batch{ .relational_topology = invalid }));
    invalid = begin;
    invalid.action = .cancel;
    try std.testing.expectError(error.InvalidBatchRequest, validateSqlPredecessorBatch(Batch{ .relational_topology = invalid }));
    invalid.generation_handoff = null;
    try validateSqlPredecessorBatch(Batch{ .relational_topology = invalid });
    invalid.action = .abort_transition;
    try validateTimelineTopologyBatch(Batch{ .relational_topology = invalid });
    try std.testing.expectError(error.InvalidBatchRequest, validateSqlPredecessorBatch(Batch{ .relational_topology = invalid }));
    var mixed = invalid;
    mixed.generation_handoff = begin.generation_handoff;
    try std.testing.expectError(error.InvalidBatchRequest, validateTimelineTopologyBatch(Batch{ .relational_topology = mixed }));
    invalid.action = .release;
    try std.testing.expectError(error.InvalidBatchRequest, validateSqlPredecessorBatch(Batch{ .relational_topology = invalid }));

    var seal: Command = .{ .fence = fence, .action = .seal_generation_handoff, .generation_handoff_seal = .{
        .plan_digest = intent.plan_digest,
        .admissions_digest = @splat(3),
        .retired_digest = @splat(4),
        .retired_count = 0,
    } };
    try validateSqlPredecessorBatch(Batch{ .relational_topology = seal });
    seal.generation_handoff_seal.?.retired_digest = @splat(0);
    try std.testing.expectError(error.InvalidBatchRequest, validateSqlPredecessorBatch(Batch{ .relational_topology = seal }));
}

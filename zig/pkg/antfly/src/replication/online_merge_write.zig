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

//! Private data-shard ingress for ordered online topology effects.
const std = @import("std");
const local = @import("antfly_local_sources");
const online = @import("../metadata/online_merge.zig");
const routing = @import("shard_work_routing.zig");
const types = local.storage_db_types;

pub const suffix = "/quepaxa/online-merge-write";
pub const max_body_bytes = 16 * 1024 * 1024;
pub const budget = local.storage_db_online_merge_io_contract;

pub const Request = struct {
    owner: routing.Assignment,
    expected: ?online.State = null,
    cancel: bool = false,
    rewrite: ?Rewrite = null,
    batch_json: []const u8,

    pub fn jsonStringify(self: Request, stream: anytype) @TypeOf(stream.*).Error!void {
        if (self.rewrite) |rewrite| {
            try stream.write(.{ .owner = self.owner, .expected = self.expected, .cancel = self.cancel, .rewrite = rewrite, .batch_json = self.batch_json });
        } else {
            try stream.write(.{ .owner = self.owner, .expected = self.expected, .cancel = self.cancel, .batch_json = self.batch_json });
        }
    }
};

const staging = @import("../metadata/restore_staging.zig");
const topology = local.storage_db_relational_integrity_topology_contract;

pub const Rewrite = struct {
    scope: ?local.storage_db_online_source_contract.Scope = null,
    replacement_fence: ?topology.Fence = null,
    generation: bool = false,
    worker: local.api_operation.GroupWorkToken,

    pub fn authority(self: Rewrite, a: std.mem.Allocator, req: types.BatchRequest, placement: routing.Request, group: u64) !staging.AuthorityRequest {
        var donor: staging.RewriteDonorAuthority = .{
            .scope = self.scope,
            .replacement_fence = self.replacement_fence,
            .worker = self.worker,
            .placement_version = placement.placement_version,
            .action = undefined,
        };
        const fence = try donor.fence();
        if (req.sync_level != .write or fence.owner_group_id != group or fence.namespace.table_id != placement.table_id or
            placement.retained_merge != null or self.worker.group != placement.metadata_group or
            !std.mem.eql(u8, &self.worker.incarnation, &placement.metadata_incarnation)) return error.InvalidOnlineMergeCommand;
        const plan_id = try staging.idForAttempt(fence.transition_id, fence.attempt);
        if (self.generation) {
            if (self.scope != null) return error.InvalidOnlineMergeCommand;
            try validateFields(req, &.{"relational_topology"});
            const command = req.relational_topology orelse return error.InvalidOnlineMergeCommand;
            if (!command.fence.eql(fence)) return error.InvalidOnlineMergeCommand;
            donor.action = switch (command.action) {
                .begin => if (fence.role == .truncate_parent) .begin_fence else .begin_generation,
                .cancel => .cancel_fence,
                .seal_generation_handoff => .seal_handoff,
                .seal_graph_retirement => .seal_graph,
                .stage_parent_retirement => .stage_parent,
                else => return error.InvalidOnlineMergeCommand,
            };
            donor.replacement_command = try staging.RewriteDonorAuthority.controlDigest(a, command);
        } else if (req.online_source) |command| {
            const scope = self.scope orelse return error.InvalidOnlineMergeCommand;
            try validateFields(req, &.{"online_source"});
            try local.storage_db_online_source_contract.validateRequest(req);
            if (!std.meta.eql(command.scope(), scope)) return error.InvalidOnlineMergeCommand;
            donor.action = switch (command) {
                .admit => |admit| blk: {
                    if (admit.artifact_catalog != null or admit.ttl_sources) return error.InvalidOnlineMergeCommand;
                    break :blk .admit;
                },
                .publish_certificate => .publish_certificate,
                .acknowledge => .acknowledge,
                .reclaim => .reclaim,
                .final_fence => .final_fence,
                .seal_dag_handoff, .scan_dag_handoff_manifest, .seal_merge_history => return error.InvalidOnlineMergeCommand,
                .release => .release,
            };
        } else if (req.relational_topology) |command| {
            try validateFields(req, &.{"relational_topology"});
            var expected: topology.Command = .{ .action = command.action, .fence = fence };
            donor.action = switch (command.action) {
                .begin => blk: {
                    if (command.generation_handoff) |intent| {
                        if (!std.mem.eql(u8, &intent.plan_id, &plan_id)) return error.InvalidOnlineMergeCommand;
                        donor.handoff_plan_digest = intent.plan_digest;
                        expected.generation_handoff = intent;
                    }
                    break :blk .begin_fence;
                },
                .cancel => .cancel_fence,
                .seal_generation_handoff => blk: {
                    const seal = command.generation_handoff_seal orelse return error.InvalidOnlineMergeCommand;
                    expected.generation_handoff_seal = seal;
                    donor.handoff_seal = seal;
                    break :blk .seal_handoff;
                },
                else => return error.InvalidOnlineMergeCommand,
            };
            if (!std.meta.eql(command, expected)) return error.InvalidOnlineMergeCommand;
        } else return error.InvalidOnlineMergeCommand;

        const input: staging.AuthorityRequest = .{ .node_id = placement.node, .plan_id = plan_id, .owner_group = group, .rewrite_donor = donor };
        try input.validate();
        return input;
    }
};

pub const OrderedAdmission = union(enum) {
    merge: Admission,
    rewrite: struct {
        input: staging.AuthorityRequest,
        source: @import("../api/status_source.zig").StatusSource,
    },
};

pub const Admission = struct {
    state: online.State,
    cancel: bool,
    placement: routing.Request,
};

pub const Port = struct {
    ptr: *anyopaque,
    apply: *const fn (*anyopaque, std.mem.Allocator, u64, []const u8, Request, local.api_operation.RequestContext) Outcome,
};

/// The runtime and HTTP listener are compiled separately. Classify failures
/// in the runtime before returning them through the callback.
pub const Outcome = enum(u8) {
    applied,
    invalid,
    authority_changed,
    canceled,
    timed_out,
    upgrade_required,
    pending,

    pub fn fromError(err: anyerror) Outcome {
        return switch (err) {
            error.InvalidOnlineMergeCommand, error.InvalidBatchRequest, error.InvalidOnlineMergeState => .invalid,
            error.ShardWorkChanged, error.TopologyChanged, error.RestoreStagingScopeChanged, error.OnlineMergeRevisionChanged, error.OnlineMergeReceiptMismatch, error.IdentityNamespaceMismatch => .authority_changed,
            error.Canceled, error.Cancelled => .canceled,
            error.Timeout, error.DeadlineExceeded => .timed_out,
            error.UnsupportedRaftBatchProtocolVersion => .upgrade_required,
            else => .pending,
        };
    }
};

const AdminSnapshot = @import("../metadata/api.zig").AdminSnapshot;
const MergeTransition = @import("../metadata/transition_state.zig").MergeTransitionRecord;
const DagHandoff = local.storage_db_dag_activation_contract.authority.AuthorityHandoff;

fn requireCatalogPlacement(snapshot: *const AdminSnapshot, assigned: routing.Request, group: u64) !void {
    if (snapshot.peer_view or snapshot.planning_view or snapshot.status.metadata_group_id != assigned.metadata_group or
        !std.meta.eql(snapshot.status.metadata_incarnation, @as(?[32]u8, assigned.metadata_incarnation))) return error.TopologyChanged;
    for (snapshot.placement_intents) |intent| {
        if (intent.record.group_id != group or intent.record.local_node_id != assigned.node) continue;
        if (intent.record.bootstrap_mode != .quepaxa_genesis or intent.serving_state != .serving or
            intent.record.metadata_version != assigned.placement_version) return error.TopologyChanged;
        break;
    } else return error.TopologyChanged;
}

pub fn catalogRecord(snapshot: *const AdminSnapshot, assigned: routing.Request, group: u64, transition: u64) !MergeTransition {
    try requireCatalogPlacement(snapshot, assigned, group);
    for (snapshot.merge_transitions) |record| {
        if (record.transition_id == transition and record.table_contract.table_id == assigned.table_id and
            (record.donor_group_id == group or record.receiver_group_id == group)) return record;
    }
    return error.OnlineMergeRevisionChanged;
}

/// A history seal is irreversible. A leader receiving a forwarded batch must
/// derive permission from its own linearizable catalog read. Once the exact
/// final cut reaches cutover the transition can no longer roll back. The donor
/// also checks the fenced scope and digest against its durable state on apply.
pub fn validateHistorySeal(snapshot: *const AdminSnapshot, table: []const u8, group: u64, req: types.BatchRequest) !void {
    const command = req.online_source orelse return error.InvalidOnlineMergeCommand;
    if (command != .seal_merge_history) return error.InvalidOnlineMergeCommand;
    if (snapshot.peer_view or snapshot.planning_view or snapshot.status.metadata_group_id == 0 or
        snapshot.status.metadata_incarnation == null) return error.TopologyChanged;
    for (snapshot.merge_transitions) |record| {
        if (record.transition_id != command.seal_merge_history.scope.fence.transition_id) continue;
        if (record.donor_group_id != group or !std.mem.eql(u8, record.table_contract.table_name, table))
            return error.OnlineMergeRevisionChanged;
        const state = record.online orelse return error.OnlineMergeRevisionChanged;
        try state.validateRecord(record);
        return validate(req, state, group);
    }
    return error.OnlineMergeRevisionChanged;
}

pub fn catalogProducerRecord(snapshot: *const AdminSnapshot, assigned: routing.Request, group: u64, transition: u64, namespace: [24]u8) !MergeTransition {
    try requireCatalogPlacement(snapshot, assigned, group);
    const manager = @import("../metadata/table_manager.zig");
    for (snapshot.ranges) |range| {
        if (range.group_id != group or range.table_id != assigned.table_id) continue;
        const current = local.storage_db_online_source_contract.namespaceBytes(.{
            .table_id = range.table_id,
            .shard_id = manager.rangeDocIdentityShardId(range),
            .range_id = manager.rangeDocIdentityRangeId(range),
        });
        if (!std.meta.eql(namespace, current)) return error.TopologyChanged;
        break;
    } else return error.TopologyChanged;
    for (snapshot.merge_transitions) |record| {
        if (record.transition_id == transition and record.table_contract.table_id == assigned.table_id and
            record.donor_group_id != group and record.rollback_reason == null) return record;
    }
    return error.OnlineMergeRevisionChanged;
}

pub fn validateProducerHandoff(state: online.State, group: u64, namespace: [24]u8, publication: DagHandoff.Publication) !void {
    const scope = state.scope;
    const enrollment = state.dag_enrollment orelse return error.InvalidOnlineMergeCommand;
    const catalog = state.artifact_catalog orelse return error.InvalidOnlineMergeCommand;
    const fence = try publication.fence();
    try publication.validateSource(namespace, fence);
    const cut = publication.manifests[0].cut;
    if (!state.movesDagAuthority() or state.phase != .cutover or !std.meta.eql(state.dag_publication, @as(?@TypeOf(fence), fence)) or
        group == scope.fence.owner_group_id or cut.transition != scope.fence.transition_id or
        !std.meta.eql(cut.donor, scope.namespace()) or !std.meta.eql(cut.receiver, local.storage_db_online_source_contract.namespaceBytes(scope.receiver_namespace)) or
        (group == scope.fence.peer_group_id) != std.meta.eql(namespace, cut.receiver) or
        !std.meta.eql(publication.catalog_semantics, catalog.semantic_digest) or
        publication.manifests.len != enrollment.domain_count) return error.InvalidOnlineMergeCommand;
}

pub fn validate(req: types.BatchRequest, state: online.State, group: u64) !void {
    try state.validate();
    const scope = state.scope;
    if (req.sync_level != .write or state.terminal()) return error.InvalidOnlineMergeCommand;
    if (req.dag_source_fence) |command| if (command.authority_handoff) |publication| {
        try @TypeOf(command).validateRequest(req);
        try validateProducerHandoff(state, group, command.namespace, publication);
        return;
    };
    if (group == scope.fence.owner_group_id) {
        if (req.online_source) |command| {
            try local.storage_db_online_source_contract.validateRequest(req);
            if (!std.meta.eql(command.scope(), scope)) return error.InvalidOnlineMergeCommand;
            switch (command) {
                .admit => |admit| if (state.phase != .admit or admit.guarded_vectors != state.guardsVectors() or !std.meta.eql(admit.artifact_catalog, state.artifact_catalog) or !std.meta.eql(admit.dag_enrollment, state.dag_enrollment)) return error.InvalidOnlineMergeCommand,
                .publish_certificate => if (state.phase != .publish) return error.InvalidOnlineMergeCommand,
                .final_fence => if (state.phase != .freeze) return error.InvalidOnlineMergeCommand,
                .seal_merge_history => |seal| {
                    if (state.phase != .cutover or !std.mem.eql(u8, &seal.final_cut_digest, &state.final_cut_digest))
                        return error.InvalidOnlineMergeCommand;
                },
                .seal_dag_handoff => |seal| {
                    const enrollment = state.dag_enrollment orelse return error.InvalidOnlineMergeCommand;
                    if (state.phase != .cutover or !enrollment.authority().eql(scope.fence.namespace) or
                        seal.cuts.len != enrollment.domain_count or !std.meta.eql(seal.final_cut_digest, state.final_cut_digest))
                        return error.InvalidOnlineMergeCommand;
                },
                .scan_dag_handoff_manifest => |scan| {
                    const enrollment = state.dag_enrollment orelse return error.InvalidOnlineMergeCommand;
                    if (state.phase != .cutover or !state.movesDagAuthority() or
                        scan.domain_index >= enrollment.domain_count or state.dag_publication != null)
                        return error.InvalidOnlineMergeCommand;
                },
                .acknowledge => if (state.phase != .tail and state.phase != .final_tail) return error.InvalidOnlineMergeCommand,
                .reclaim => if (state.phase != .tail and state.phase != .final_tail and state.phase != .release and state.phase != .cancel_release) return error.InvalidOnlineMergeCommand,
                .release => if (state.phase != .release and state.phase != .cancel_release) return error.InvalidOnlineMergeCommand,
            }
            const install = req.artifact_catalog;
            if (install) |catalog| {
                if (command != .admit or !std.meta.eql(@as(@TypeOf(state.artifact_catalog), catalog.binding), state.artifact_catalog))
                    return error.InvalidOnlineMergeCommand;
            }
            return validateFields(req, &.{ "online_source", "artifact_catalog" });
        }
        if (req.relational_topology) |control| {
            if (!control.fence.eql(scope.fence) or control.transfer != null or
                !((state.phase == .freeze and control.action == .begin) or
                    (state.phase == .cancel_release and control.action == .abort_transition)))
                return error.InvalidOnlineMergeCommand;
            return validateFields(req, &.{"relational_topology"});
        }
        if (req.merge_source_transition) |control| {
            if (state.phase != .cancel_release or control.kind != .rollback or control.transition_id != scope.fence.transition_id or
                control.receiver_group_id != scope.fence.peer_group_id) return error.InvalidOnlineMergeCommand;
            return validateFields(req, &.{"merge_source_transition"});
        }
        return error.InvalidOnlineMergeCommand;
    }

    const qualifies_release = state.phase == .release and req.merge_checkpoint != null and req.merge_checkpoint.?.kind == .qualify_cutover;
    if (group != scope.fence.peer_group_id or (!state.needsReceiver() and !qualifies_release)) return error.InvalidOnlineMergeCommand;
    if (req.dag_source_fence) |command| {
        const import = command.handoff_import orelse return error.InvalidOnlineMergeCommand;
        try @TypeOf(command).validateRequest(req);
        const enrollment = state.dag_enrollment orelse return error.InvalidOnlineMergeCommand;
        const namespaces = local.storage_db_online_source_contract;
        const cut = import.publication.manifests[0].cut;
        const publication_fence = try import.publication.fence();
        if (!std.meta.eql(state.dag_publication, @as(?@TypeOf(publication_fence), publication_fence)) or
            state.phase != .cutover or !enrollment.authority().eql(scope.fence.namespace) or
            cut.transition != scope.fence.transition_id or !std.meta.eql(cut.donor, scope.namespace()) or
            !std.meta.eql(cut.receiver, namespaces.namespaceBytes(scope.receiver_namespace)) or
            import.publication.manifests.len != enrollment.domain_count or
            !std.meta.eql(import.final_cut_digest, state.final_cut_digest)) return error.InvalidOnlineMergeCommand;
        return;
    }
    if (req.merge_proof_adoption != null) return validateProofAdoption(req, state);
    const transfer = req.merge_replication orelse return error.InvalidOnlineMergeCommand;
    if (transfer.transition_id != scope.fence.transition_id or transfer.donor_group_id != scope.fence.owner_group_id or
        transfer.receiver_group_id != group or !transfer.identity_namespace.eql(scope.receiver_namespace))
        return error.InvalidOnlineMergeCommand;
    if (req.merge_checkpoint) |checkpoint| {
        if (checkpoint.transition_id != transfer.transition_id or checkpoint.donor_group_id != transfer.donor_group_id or checkpoint.receiver_group_id != group or
            !std.meta.eql(checkpoint.copy_attempt, transfer.copy_attempt)) return error.InvalidOnlineMergeCommand;
        if (checkpoint.allow_doc_identity_reassignment or checkpoint.receiver_identity_reassignment_namespace != null or
            (checkpoint.page_receiver_namespace != null and !checkpoint.page_receiver_namespace.?.eql(scope.receiver_namespace)))
            return error.InvalidOnlineMergeCommand;
        const unbound_rollback = checkpoint.kind == .rollback and std.meta.eql(checkpoint.copy_attempt, types.MergeCopyAttempt{});
        if (checkpoint.kind == .rollback and state.phase != .cancel_receiver) return error.InvalidOnlineMergeCommand;
        if (checkpoint.kind != .accept and !unbound_rollback and !std.meta.eql(checkpoint.copy_attempt, scope.copy_attempt))
            return error.InvalidOnlineMergeCommand;
        switch (checkpoint.kind) {
            .accept => if (!std.meta.eql(checkpoint.copy_attempt, types.MergeCopyAttempt{})) return error.InvalidOnlineMergeCommand,
            .begin_copy => if (state.phase == .cancel_receiver) return error.InvalidOnlineMergeCommand,
            .rollback => {},
            .bootstrap_complete, .finalize => if (state.phase != .cutover or checkpoint.bootstrap_applied_index != state.final_applied_index) return error.InvalidOnlineMergeCommand,
            .qualify_cutover => if (!qualifies_release) return error.InvalidOnlineMergeCommand,
        }
        if (checkpoint.page_source) |source| {
            if (!source.eql(try state.sourceIdentity())) return error.InvalidOnlineMergeCommand;
        }
        if (req.artifact_catalog) |catalog| {
            if (checkpoint.kind != .accept or !std.meta.eql(@as(@TypeOf(state.receiver_artifact_catalog), catalog.binding), state.receiver_artifact_catalog))
                return error.InvalidOnlineMergeCommand;
        }
        return validateFields(req, &.{ "merge_checkpoint", "merge_replication", "artifact_catalog" });
    }
    const page = req.merge_page orelse return error.InvalidOnlineMergeCommand;
    if (state.phase != .snapshot and state.phase != .tail and state.phase != .final_tail) return error.InvalidOnlineMergeCommand;
    if (!std.meta.eql(transfer.copy_attempt, scope.copy_attempt) or !page.source.eql(try state.sourceIdentity()))
        return error.InvalidOnlineMergeCommand;
    if (page.tail) |tail| if (tail == .finish) {
        if (state.phase != .final_tail or state.final_sequence != tail.finish.through_sequence or
            state.final_applied_index != tail.finish.applied_index or !std.mem.eql(u8, &state.final_cut_digest, &tail.finish.cut_digest) or
            page.source.provenance_required != (tail.finish.adoption_end != null)) return error.InvalidOnlineMergeCommand;
    };
    try local.storage_db_merge_page_contract.validateRequest(req);
    return validateFields(req, &.{ "merge_replication", "merge_page", "writes", "deletes" });
}

pub fn validateProofAdoption(req: types.BatchRequest, state: online.State) !void {
    const command = req.merge_proof_adoption orelse return error.InvalidOnlineMergeCommand;
    if (state.phase != .final_tail or req.sync_level != .write) return error.InvalidOnlineMergeCommand;
    try local.storage_db_merge_proof_adoption.validateRequest(req);
    const source = try state.sourceIdentity();
    if (!source.provenance_required or command.transition_id != state.scope.fence.transition_id or
        command.attempt.order(state.scope.copy_attempt) != .eq or
        !std.mem.eql(u8, &command.source_pin, &source.pin_digest)) return error.InvalidOnlineMergeCommand;
}

pub fn validateFields(req: types.BatchRequest, comptime allowed: []const []const u8) !void {
    @setEvalBranchQuota(4000);
    const empty: types.BatchRequest = .{};
    inline for (@typeInfo(types.BatchRequest).@"struct".field_names, @typeInfo(types.BatchRequest).@"struct".field_types) |name, field_type| {
        const permitted = comptime blk: {
            for (allowed) |field| if (std.mem.eql(u8, field, name)) break :blk true;
            break :blk false;
        };
        if (!permitted) {
            const value = @field(req, name);
            if (comptime @typeInfo(field_type) == .pointer and @typeInfo(field_type).pointer.size == .slice) {
                if (value.len != 0) return error.InvalidOnlineMergeCommand;
            } else if (comptime std.mem.eql(u8, name, "document_version_scheme")) {
                if (value != .admit_current and value != .legacy) return error.InvalidOnlineMergeCommand;
            } else if (!std.meta.eql(value, @field(empty, name))) return error.InvalidOnlineMergeCommand;
        }
    }
}

pub fn validateReceiverRange(req: types.BatchRequest, donor: anytype, receiver: @TypeOf(donor)) !void {
    const donor_first = std.mem.order(u8, donor.start_key, receiver.start_key) == .lt;
    const left = if (donor_first) donor else receiver;
    const right = if (donor_first) receiver else donor;
    const boundary = left.end_key orelse return error.TopologyChanged;
    if (!std.mem.eql(u8, boundary, right.start_key)) return error.TopologyChanged;
    if (req.merge_checkpoint) |checkpoint| {
        if (!std.mem.eql(u8, checkpoint.receiver_base_start, receiver.start_key) or
            !std.mem.eql(u8, checkpoint.receiver_base_end, receiver.end_key orelse "") or
            !std.mem.eql(u8, checkpoint.merged_start, left.start_key) or
            !std.mem.eql(u8, checkpoint.merged_end, right.end_key orelse "")) return error.TopologyChanged;
    }
    const transfer: types.ByteRange = .{ .start = donor.start_key, .end = donor.end_key orelse "" };
    for (req.writes) |row| if (!transfer.contains(row.key)) return error.TopologyChanged;
    for (req.deletes) |key| if (!transfer.contains(key)) return error.TopologyChanged;
}

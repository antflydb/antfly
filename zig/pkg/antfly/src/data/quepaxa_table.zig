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

// SPDX-License-Identifier: Apache-2.0

//! Receiver for routed shard mutations produced by ProvisionedTableWriteSource.
//! The durable group application ID pins the baseline row codec.
const std = @import("std");
const request_identity = @import("../replication/request_identity.zig");
const writes = @import("antfly_source_root").antfly_sources.table_writes;
const catalog = @import("../api/table_catalog.zig");
const group_ops = @import("../api/internal_group_operations.zig");
const operation = @import("antfly_local_sources").api_operation;
const forwarding = @import("../api/internal_batch_forwarding.zig");
const metadata = @import("../metadata/api.zig");
const table_manager = @import("../metadata/table_manager.zig");
const StatusSource = @import("../api/http_server.zig").StatusSource;
const split_source = @import("../replication/split_source.zig");
const transition_state = @import("../metadata/transition_state.zig");
const split_cutover = @import("../metadata/quepaxa_split_cutover.zig");
const signing = @import("antfly_local_sources").storage_db_root_signing_identity;
const TableStorageSettings = @import("antfly_local_sources").common_table_storage.Settings;
const placement = @import("../metadata/initial_placement.zig");
const projection_wire = @import("../storage/data_raft_projection_wire.zig");
const ReadSafetyBarrier = @import("../raft/read_gate.zig").ReadSafetyBarrier;
const types = @import("antfly_local_sources").storage_db_types;
const runtime = @import("runtime.zig");
const KernelOwner = @import("../api/kernel_owner_source.zig").ProvisionedKernelOwnerSource;
const OwnerDescriptor = @import("../storage/kernel_owner_descriptor.zig").Descriptor;
const protocol = @import("../common/data_raft_protocol.zig");
const shard_work = @import("quepaxa_work.zig");
const local = @import("antfly_local_sources");
const sql_locks = local.storage_pessimistic_lock_control;
const TopologyCommand = local.storage_db_relational_integrity_topology_contract.Command;
const InitialChildBootstrap = local.storage_db_relational_initial_child_publication.Bootstrap;
const InitialChildMutation = struct {
    predecessor: u64,
    command: TopologyCommand,
};
pub const WorkToken = shard_work.Token;

pub const SplitSourceCursor = struct {
    index: u64,
    after_key: []const u8,
};

pub const SplitSourcePage = struct {
    index: u64,
    handoff: projection_wire.SplitHandoffMetadata,
    rows: projection_wire.GroupStatePage,

    pub fn deinit(self: *SplitSourcePage, alloc: std.mem.Allocator) void {
        self.handoff.deinit(alloc);
        self.rows.deinit(alloc);
        self.* = undefined;
    }
};

pub const SplitDeltaPage = struct {
    after: u64,
    through: u64,
    deltas: projection_wire.SplitDeltas,
};

pub const MergeReadCut = struct {
    configuration: u64,
    ordinary_source: ?projection_wire.AppliedMergeSourceState = null,
    split_active: bool = false,
    receiver_active: bool = false,
};

pub const SqlLockAuthorizer = struct {
    ptr: *anyopaque,
    check: *const fn (*anyopaque, std.mem.Allocator, u64, []const u8, sql_locks.Command, operation.RequestContext) anyerror!sql_locks.Command,
};

const merge_write = @import("../replication/online_merge_write.zig");
const merge_rows = @import("storage/merge_row_admission.zig");
const return_source = @import("../replication/return_source_control.zig");

pub const Genesis = @import("../quepaxa/mod.zig").Genesis;

const linked_storage = @import("storage_source_options").control_only;
// This profile supports revisioned rows on both physical and linked owners.
pub const row_protocol = protocol.batch_row_producer_protocol_version;
pub const transaction_protocol = protocol.batch_nonhistory_producer_protocol_version;
pub const retirement_protocol = protocol.batch_sql_drop_control_protocol_version;
pub const decoder_version = protocol.mounted_timeline_batch_floor;
// A newer ordered control barrier does not extend the mounted row language.
const row_decoder_version = protocol.batch_ocr_recovery_protocol_version;
const restore_protocol = protocol.batch_document_retirement_protocol_version;
const restore = local.storage_db_restore_staging_contract;

pub const RestoreBinding = struct {
    reservation: @import("../metadata/initial_placement.zig").RestoreReservation,
    scope_digest: [32]u8,
    target: local.storage_db_doc_identity_namespace.Namespace,

    pub fn fromScope(scope: restore.Scope) !RestoreBinding {
        try scope.validate();
        return .{
            .reservation = .{ .plan_id = scope.plan_id, .plan_digest = scope.plan_digest },
            .scope_digest = scope.digest(),
            .target = scope.target_namespace,
        };
    }

    fn requireBatch(self: RestoreBinding, req: types.BatchRequest) !types.BatchRequest {
        const control = req.restore_staging orelse return error.InvalidRestoreStagingCommand;
        if (req.sync_level != .write or !std.meta.eql(req.restore_staging_scope, @as(?[32]u8, self.scope_digest)) or
            !std.meta.eql(req.restore_staging_plan_id, @as(?[16]u8, self.reservation.plan_id))) return error.RestoreStagingScopeChanged;
        const scope = switch (control) {
            .begin => |value| scope: {
                if (!std.meta.eql(self, try fromScope(value))) return error.RestoreStagingScopeChanged;
                break :scope value.digest();
            },
            .import_page, .rewrite_page => |page| page.scope,
            .install_generation_admissions => |install| install.scope,
            .finish => |finish| finish.scope,
            .install_native_empty => return error.InvalidRestoreStagingCommand,
        };
        if (!std.mem.eql(u8, &self.scope_digest, &scope)) return error.RestoreStagingScopeChanged;
        if ((req.writes.len != 0 and control != .import_page and control != .rewrite_page) or
            (req.deletes.len != 0 and control != .rewrite_page)) return error.InvalidRestoreStagingCommand;
        // The private batch decoder supplies .legacy for an omitted scheme.
        // Restore controls carry any document versions in their scoped payload.
        if (req.document_version_scheme != .admit_current and req.document_version_scheme != .legacy)
            return error.InvalidRestoreStagingCommand;
        // A private import can carry only its staged rows and cursor. Fields
        // interpreted by other apply branches cannot share this authority.
        const admitted: types.BatchRequest = .{
            .sync_level = .write,
            .restore_staging = control,
            .restore_staging_scope = req.restore_staging_scope,
            .restore_staging_plan_id = req.restore_staging_plan_id,
            .writes = req.writes,
            .deletes = req.deletes,
        };
        inline for (comptime std.meta.fieldNames(types.BatchRequest)) |field| {
            if (comptime std.mem.eql(u8, field, "writes") or std.mem.eql(u8, field, "deletes") or
                std.mem.eql(u8, field, "sync_level") or std.mem.eql(u8, field, "restore_staging") or
                std.mem.eql(u8, field, "restore_staging_scope") or std.mem.eql(u8, field, "restore_staging_plan_id") or
                std.mem.eql(u8, field, "document_version_scheme")) continue;
            const value = @field(req, field);
            if (comptime @typeInfo(@TypeOf(value)) == .pointer and @typeInfo(@TypeOf(value)).pointer.size == .slice) {
                if (value.len != 0) return error.InvalidRestoreStagingCommand;
            } else if (!std.meta.eql(value, @field(admitted, field))) return error.InvalidRestoreStagingCommand;
        }
        return admitted;
    }
};

pub const RestoreMutation = struct {
    batch: types.BatchRequest,
    predecessor: u64,
};

pub const SplitBinding = struct {
    reservation: placement.SplitReservation,
    destination_group: u64,

    pub fn validate(self: SplitBinding) !void {
        try @import("antfly_local_sources").common_group_ids.requireDataGroupId(self.destination_group);
        try self.reservation.validate(self.destination_group);
    }
};

/// Provision this binding independently on each voter, including on restart.
/// The manifest and authenticated peer frames use its application ID. Slot one
/// also binds the complete activation payload in the ordered history.
const Activation = @import("../metadata/storage/statement_activation.zig");
const StatementDrain = @import("statement_route.zig").Drain;

pub const Binding = struct {
    table: []const u8,
    table_id: u64,
    metadata_group: u64,
    metadata_incarnation: metadata.MetadataClusterIncarnation,
    native_first: bool = false,
    fk_reservation: ?@import("../metadata/fk_generation_publication.zig").InitialPlacementProof = null,
    restore_binding: ?RestoreBinding = null,
    split_binding: ?SplitBinding = null,

    pub fn applicationId(self: Binding) !u64 {
        const identity = @import("../replication/quepaxa_table_identity.zig");
        if (linked_storage and self.native_first) return error.StorageKernelOwnerUnavailable;
        const domain = if (self.split_binding != null) "antfly-quepaxa-split-destination-v1" else if (self.restore_binding != null) "antfly-quepaxa-restore-table-v1" else if (self.fk_reservation != null) "antfly-quepaxa-initial-fk-table-v1" else if (self.native_first) "antfly-quepaxa-native-first-table-v1" else identity.routed_domain;
        var hash = try identity.start(domain, self.metadata_group, self.metadata_incarnation, self.table_id);
        if (self.split_binding) |binding| {
            if (self.native_first or self.fk_reservation != null or self.restore_binding != null) return error.InvalidTableBinding;
            try binding.validate();
            const numbers = [_]u64{ binding.reservation.transition_id, binding.reservation.attempt_epoch, binding.reservation.source_group_id, binding.destination_group };
            for (numbers) |value| {
                var encoded: [8]u8 = undefined;
                std.mem.writeInt(u64, &encoded, value, .big);
                hash.update(&encoded);
            }
        }
        if (self.restore_binding) |binding| {
            if (self.native_first or self.fk_reservation != null or self.table_id != binding.target.table_id or
                binding.target.shard_id == 0 or binding.target.range_id == 0 or std.mem.allEqual(u8, &binding.scope_digest, 0) or
                std.mem.allEqual(u8, &binding.reservation.plan_id, 0) or
                std.mem.allEqual(u8, &binding.reservation.plan_digest, 0)) return error.InvalidTableBinding;
            hash.update(&binding.scope_digest);
            hash.update(&binding.reservation.plan_id);
            hash.update(&binding.reservation.plan_digest);
        }
        if (self.fk_reservation) |proof| {
            if (self.native_first or proof.child_table_id != self.table_id or proof.range_id == 0 or
                std.mem.allEqual(u8, &proof.plan_id, 0) or std.mem.allEqual(u8, &proof.plan_digest, 0))
                return error.InvalidTableBinding;
            hash.update(&proof.plan_id);
            hash.update(&proof.plan_digest);
            var range: [8]u8 = undefined;
            std.mem.writeInt(u64, &range, proof.range_id, .big);
            hash.update(&range);
        }
        return identity.finish(&hash, self.table);
    }

    fn activation(self: Binding, a: std.mem.Allocator) ![]u8 {
        if (self.split_binding) |binding| return std.json.Stringify.valueAlloc(a, .{
            .table = self.table,
            .protocol_barrier = row_protocol,
            .batch = null,
            .quepaxa_split_destination_v1 = .{
                .metadata_group = self.metadata_group,
                .incarnation = @as([]const u8, &self.metadata_incarnation),
                .table_id = self.table_id,
                .binding = binding,
            },
        }, .{});
        if (self.native_first) return std.json.Stringify.valueAlloc(a, .{ .table = self.table, .protocol_barrier = row_protocol, .batch = null, .quepaxa_native_first_v1 = .{
            .metadata_group = self.metadata_group,
            .incarnation = @as([]const u8, &self.metadata_incarnation),
            .table_id = self.table_id,
        } }, .{});
        return std.json.Stringify.valueAlloc(a, .{ .table = self.table, .protocol_barrier = if (self.restore_binding != null) restore_protocol else row_protocol, .batch = null, .quepaxa_table_v1 = .{
            .metadata_group = self.metadata_group,
            .incarnation = @as([]const u8, &self.metadata_incarnation),
            .table_id = self.table_id,
        } }, .{});
    }
};

fn missingFence(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: types.BatchRequest) anyerror!void {
    return error.CatalogRouteFenceRequired;
}

/// Local application dispatch for one storage node in one metadata incarnation.
/// Keep the application mount, its peer and its sink alive until unmount returns.
/// mountReplica also drains inbound peer RPCs. Join background workers separately.
pub const TableHost = struct {
    alloc: std.mem.Allocator,
    io: std.Io,
    node: u64,
    metadata_group: u64,
    metadata_incarnation: metadata.MetadataClusterIncarnation,
    mutex: std.Io.Mutex = .init,
    groups: std.AutoHashMapUnmanaged(u64, Slot) = .empty,

    // ReadSafetyBarrier carries a group number. Keep a compact identity for
    // every admitted group so a delayed read cannot borrow another table's
    // quorum proof if a numeric group ID is recycled during this host's life.
    const Slot = struct { table_id: u64, application: u64, generation: u64 = 0, entry: ?*Entry = null };
    const Entry = struct {
        generation: u64,
        reads: ReadSafetyBarrier,
        writes: writes.RaftBatcher,
        identified_batch: *const fn (*anyopaque, std.mem.Allocator, metadata.CatalogRouteFence, []const u8, types.BatchRequest, types.CancellationToken, u128) anyerror!void,
        work: Work,
        parent_generation: *const fn (*anyopaque, std.mem.Allocator, metadata.CatalogRouteFence, []const u8, TopologyCommand, types.CancellationToken) anyerror!void,
        private_child: *const fn (*anyopaque, std.mem.Allocator, []const u8, metadata.MetadataClusterIncarnation, InitialChildBootstrap, operation.RequestContext, ?InitialChildMutation) anyerror!u64,
        split_destination: *const fn (*anyopaque, std.mem.Allocator, types.BatchRequest, operation.RequestContext, WorkToken) anyerror!u64,
        split_median_key: *const fn (*anyopaque, std.mem.Allocator, u64) anyerror!?[]u8,
        attest_split_cutover: *const fn (*anyopaque, std.mem.Allocator, split_cutover.Request, transition_state.SplitTransitionRecord, TableStorageSettings, placement.Genesis.Member, signing.State, operation.RequestContext) anyerror!split_cutover.Observation,
        restore_control: *const fn (*anyopaque, std.mem.Allocator, []const u8, ?RestoreMutation, OwnerDescriptor, operation.RequestContext) anyerror!u64,
        return_source_control: ?*const fn (*anyopaque, std.mem.Allocator, []const u8, return_source.Command, operation.RequestContext) anyerror![]u8 = null,
        active: usize = 0,
        retiring: bool = false,
        drained: std.Io.Condition = .init,
    };
    const WorkMode = enum { current, recover };
    pub const StatementRead = struct {
        owner: *KernelOwner,
        table: []const u8,
        descriptor: KernelOwner.LoadedDescriptor,
        fence: metadata.CatalogRouteFence,
        participant: ?[16]u8,
        deadline_ns: u64,
        cancellation: types.CancellationToken = .none,
    };

    /// Read-only evidence, never a Raft term or install acknowledgement.
    /// A proposal must recheck this cut against its mounted prefix.
    pub const BaselineCut = struct {
        placement: ReadSafetyBarrier.Placement,
        // After a durable drain there is no live legacy writer. Recovery
        // verifies the logical migration instead of borrowing a dead claim.
        authority: union(enum) { work: WorkToken, drain: [32]u8 },
        config: Activation.QuePaxaConfig,
        enrollment: [32]u8,
        index: u64,
        hash: [32]u8,
        primary_root: u128,
        predecessor: u64,
        batch_protocol: u16,
        mount_generation: u64 = 0,
    };

    pub const BaselinePhase = enum { legacy, drained, installed };

    // This is only a routing hint. Each operation verifies the durable
    // cut again against a live quorum on its own mount.
    pub fn baselinePhase(self: *TableHost, group: u64) !BaselinePhase {
        const entry = (try self.acquire(group)) orelse return error.ReadUnavailable;
        defer self.release(entry);
        const phase = entry.work.baseline_phase orelse return error.ReadUnavailable;
        return phase(entry.work.ptr, self.alloc, group);
    }

    pub fn inspectLegacyOwner(self: *TableHost, read: StatementRead, challenge: [32]u8, signer: signing.State) !Activation.OwnerProof {
        const cut = try self.observeBaselineAt(read, .discover);
        if (cut.authority != .work) return error.InvalidTimelineOwner;
        return Activation.OwnerProof.signPrefix(challenge, read.fence.table_id, read.fence.route.group_id, cut.placement, cut.primary_root, .{
            .config = cut.config,
            .index = cut.index,
            .hash = cut.hash,
        }, signer, false);
    }

    // Raising the decoder floor can advance the position. The next
    // proposal must use the returned cut and the original preparation.
    pub fn prepareDrain(self: *TableHost, read: StatementRead, plan: Activation.Intent, accepted: [32]u8, signer: signing.State) !Activation.OwnerProof {
        const route = try self.preparedBaselineRange(read, plan, accepted);
        const initial = try self.observeBaseline(read);
        if (initial.authority != .work or signer.root_incarnation != initial.placement.root or
            !std.meta.eql(route.quepaxa.?, initial.config)) return error.InvalidTimelineOwner;
        if (initial.placement.node != route.placement.node) {
            // A non-selected voter cannot raise the floor or drain. Allow
            // metadata to reselect it, then require a new drain request.
            var candidate = route;
            candidate.placement = initial.placement;
            candidate.primary_root = initial.primary_root;
            _ = try plan.validateMountedRange(candidate);
            const candidate_verifier = read.owner.statementVerifier(route.group, read.table, read.descriptor, read.deadline_ns);
            try candidate_verifier.verifyUninstalledRange((try plan.timeline()).lineage, route.bounds, initial.primary_root);
            return Activation.OwnerProof.signReplacement(accepted, plan.table, route.group, initial.placement, initial.primary_root, .{
                .config = initial.config,
                .index = initial.index,
                .hash = initial.hash,
            }, signer);
        }
        try self.requireBaselinePlan(read, initial, plan, accepted);
        const verifier = read.owner.statementVerifier(route.group, read.table, read.descriptor, read.deadline_ns);
        try verifier.verifyUninstalledRange((try plan.timeline()).lineage, route.bounds, initial.primary_root);
        const ready = if (initial.batch_protocol >= protocol.mounted_timeline_batch_floor) initial else try self.ensureBaselineProtocol(read, initial);
        _ = try self.drainBaseline(read, ready, plan, accepted);
        return self.proveDrainedOwner(read, plan, accepted, signer);
    }

    pub fn observeBaseline(self: *TableHost, read: StatementRead) !BaselineCut {
        return self.observeBaselineAt(read, .current);
    }

    /// A read-only recovery observation. Only a separately verified
    /// metadata preparation may authorize the subsequent installation.
    pub fn observeDrainedBaseline(self: *TableHost, read: StatementRead, logical: [32]u8) !BaselineCut {
        if (std.mem.allEqual(u8, &logical, 0)) return error.InvalidTimelineOwner;
        return self.observeBaselineAt(read, .{ .drained = logical });
    }

    /// Recover the signer of a prepared, drained range after owner loss.
    /// Re-read the quorum and local primary under this mount. Never sign
    /// a supplied cut or use the old owner's physical binding as our own.
    pub fn proveDrainedOwner(self: *TableHost, read: StatementRead, plan: Activation.Intent, accepted: [32]u8, signer: signing.State) !Activation.OwnerProof {
        const fence = read.fence;
        const group = fence.route.group_id;
        var mounted_range = try self.preparedBaselineRange(read, plan, accepted);
        if (fence.statement_timeline != null or read.participant != null) return error.InvalidTimelineOwner;
        const entry = (try self.acquire(group)) orelse return error.ReadUnavailable;
        defer self.release(entry);
        const observe = entry.work.observe_baseline orelse return error.ReadUnavailable;
        const logical = plan.logicalDigest();
        const cut = try observe(entry.work.ptr, &read, .{ .drained = logical });
        if (cut.authority != .drain or !std.meta.eql(cut.authority.drain, logical) or
            cut.batch_protocol < protocol.mounted_timeline_batch_floor) return error.InvalidTimelineOwner;
        mounted_range.placement = cut.placement;
        mounted_range.primary_root = cut.primary_root;
        mounted_range.quepaxa = cut.config;
        _ = try plan.validateMountedRange(mounted_range);
        const verifier = read.owner.statementVerifier(group, read.table, read.descriptor, read.deadline_ns);
        try verifier.verifyUninstalledRange((try plan.timeline()).lineage, mounted_range.bounds, cut.primary_root);
        return Activation.OwnerProof.signPrefix(accepted, plan.table, group, cut.placement, cut.primary_root, .{
            .config = cut.config,
            .index = cut.index,
            .hash = cut.hash,
        }, signer, true);
    }

    const BaselineRequest = union(enum) { current, discover, drained: [32]u8 };

    fn observeBaselineAt(self: *TableHost, read: StatementRead, request: BaselineRequest) !BaselineCut {
        if (read.fence.statement_timeline != null or read.participant != null) return error.InvalidTimelineOwner;
        const entry = (try self.acquire(read.fence.route.group_id)) orelse return error.ReadUnavailable;
        defer self.release(entry);
        const observe = entry.work.observe_baseline orelse return error.ReadUnavailable;
        var cut = try observe(entry.work.ptr, &read, request);
        cut.mount_generation = entry.generation;
        return cut;
    }

    /// Advance only the decoder floor. This does not drain writes or install
    /// a timeline. A caller recovering a lost reply must observe a fresh cut.
    pub fn ensureBaselineProtocol(self: *TableHost, read: StatementRead, expected: BaselineCut) !BaselineCut {
        return self.advanceBaseline(read, expected, null);
    }

    /// The control owner must reload the accepted preparation under the
    /// metadata leadership fence. Never submit caller-supplied drain bytes.
    pub fn drainBaseline(self: *TableHost, read: StatementRead, expected: BaselineCut, plan: Activation.Intent, accepted: [32]u8) !BaselineCut {
        try self.requireBaselinePlan(read, expected, plan, accepted);
        return self.advanceBaseline(read, expected, .{
            .group = read.fence.route.group_id,
            .table_id = plan.table,
            .logical = plan.logicalDigest(),
            .preparation = accepted,
        });
    }

    fn preparedBaselineRange(self: *TableHost, read: StatementRead, plan: Activation.Intent, accepted: [32]u8) !Activation.Range {
        const fence = read.fence;
        if (plan.metadata_group != fence.metadata_group_id or plan.table != fence.table_id or
            !std.meta.eql(plan.incarnation, fence.metadata_incarnation orelse return error.InvalidTimelineOwner) or
            !std.meta.eql(accepted, try plan.digest(self.alloc))) return error.InvalidTableTransitionFence;
        const group = fence.route.group_id;
        const ns = fence.route.identity_namespace;
        const route = for (plan.ranges) |r| {
            if (r.group == group) break r;
        } else return error.InvalidTimelineOwner;
        if (route.shard != ns.shard_id or route.range != ns.range_id or route.quepaxa == null)
            return error.InvalidTimelineOwner;
        return route;
    }

    fn requireBaselinePlan(self: *TableHost, read: StatementRead, expected: BaselineCut, plan: Activation.Intent, accepted: [32]u8) !void {
        const route = try self.preparedBaselineRange(read, plan, accepted);
        if (route.primary_root != expected.primary_root or !std.meta.eql(route.placement, expected.placement) or
            !std.meta.eql(route.quepaxa orelse return error.InvalidTimelineOwner, expected.config))
            return error.InvalidTimelineOwner;
    }

    /// Installation is conditional on both the new preparation (after
    /// any rebind) and the exact previously drained logical prefix.
    pub fn installBaseline(self: *TableHost, read: StatementRead, expected: BaselineCut, plan: Activation.Intent, accepted: [32]u8) !StatementCut {
        try self.requireBaselinePlan(read, expected, plan, accepted);
        if (read.participant != null or !std.meta.eql(read.fence.statement_timeline orelse return error.InvalidTimelineOwner, try plan.timeline()))
            return error.InvalidTimelineOwner;
        if (expected.authority != .drain or !std.meta.eql(expected.authority.drain, plan.logicalDigest()))
            return error.InvalidTableTransitionFence;
        const entry = (try self.acquire(read.fence.route.group_id)) orelse return error.ReadUnavailable;
        defer self.release(entry);
        if (entry.generation != expected.mount_generation) return error.PrefixChanged;
        const install = entry.work.install_baseline orelse return error.ReadUnavailable;
        var cut = try install(entry.work.ptr, self.alloc, &read, expected, plan, accepted);
        cut.proof.quepaxa.?.mount_generation = entry.generation;
        return cut;
    }

    fn advanceBaseline(self: *TableHost, read: StatementRead, expected: BaselineCut, drain: ?StatementDrain) !BaselineCut {
        if (read.fence.statement_timeline != null or read.participant != null) return error.InvalidTimelineOwner;
        const entry = (try self.acquire(read.fence.route.group_id)) orelse return error.ReadUnavailable;
        defer self.release(entry);
        if (expected.authority != .work or entry.generation != expected.mount_generation) return error.PrefixChanged;
        const ensure = entry.work.ensure_baseline_protocol orelse return error.ReadUnavailable;
        var cut = try ensure(entry.work.ptr, self.alloc, &read, expected, drain);
        cut.mount_generation = entry.generation;
        return cut;
    }

    pub const StatementCut = struct {
        proof: ReadSafetyBarrier.FrozenProof,
        observed: KernelOwner.StatementObservation,
    };

    pub const StatementAction = union(enum) {
        mutation: struct {
            rows: types.BatchRequest,
            clock: local.storage_db_apply_receipts.visibility.RowClock,
            decision: ?*const @import("statement_entry.zig").DecisionPlan = null,
            request_id: ?u128 = null,
        },
        close: u64,
    };

    // The caller has sampled peer votes against expected. No command can
    // inherit votes from another mount or be re-encoded on a later slot.
    pub fn submitStatement(self: *TableHost, read: StatementRead, expected: StatementCut, action: StatementAction) !u64 {
        const entry = (try self.acquire(read.fence.route.group_id)) orelse return error.ReadUnavailable;
        defer self.release(entry);
        const proof = expected.proof.quepaxa orelse return error.InvalidTimelineOwner;
        if (entry.generation != proof.mount_generation) return error.SqlRelationOwnerChanged;
        const submit = entry.work.submit_statement orelse return error.ReadUnavailable;
        return submit(entry.work.ptr, self.alloc, &read, &expected, action);
    }

    pub fn observeStatement(self: *TableHost, read: StatementRead) !StatementCut {
        const group = read.fence.route.group_id;
        const entry = (try self.acquire(group)) orelse return error.ReadUnavailable;
        defer self.release(entry);
        const observe = entry.work.observe_statement orelse return error.ReadUnavailable;
        var cut = try observe(entry.work.ptr, &read);
        cut.proof.quepaxa.?.mount_generation = entry.generation;
        return cut;
    }

    pub fn proveInstalledOwner(self: *TableHost, read: StatementRead, plan: Activation.Intent, accepted: [32]u8, signer: signing.State) !Activation.OwnerProof {
        if (read.participant != null) return error.InvalidTimelineOwner;
        const entry = (try self.acquire(read.fence.route.group_id)) orelse return error.ReadUnavailable;
        defer self.release(entry);
        const prove = entry.work.installed_owner orelse return error.ReadUnavailable;
        return prove(entry.work.ptr, self.alloc, &read, plan, accepted, signer);
    }

    /// Delivery is authorized by a freshly loaded metadata preparation.
    /// A lost response is recovered on the same mount without another
    /// proposal. Failure to read the projection never implies absence.
    pub fn deliverBaseline(self: *TableHost, read: StatementRead, plan: Activation.Intent, accepted: [32]u8, signer: signing.State) !Activation.Ack {
        const route = try self.preparedBaselineRange(read, plan, accepted);
        if (read.participant != null or !std.meta.eql(read.fence.statement_timeline orelse return error.InvalidTimelineOwner, try plan.timeline()) or
            signer.root_incarnation != route.placement.root) return error.InvalidTimelineOwner;
        const entry = (try self.acquire(route.group)) orelse return error.ReadUnavailable;
        defer self.release(entry);
        const recover = entry.work.recover_baseline orelse return error.ReadUnavailable;
        const phase = entry.work.baseline_phase orelse return error.ReadUnavailable;
        if (try phase(entry.work.ptr, self.alloc, route.group) != .installed) {
            const observe = entry.work.observe_baseline orelse return error.ReadUnavailable;
            const install = entry.work.install_baseline orelse return error.ReadUnavailable;
            const logical = plan.logicalDigest();
            var expected = try observe(entry.work.ptr, &read, .{ .drained = logical });
            expected.mount_generation = entry.generation;
            try self.requireBaselinePlan(read, expected, plan, accepted);
            if (expected.authority != .drain or !std.meta.eql(expected.authority.drain, logical))
                return error.InvalidTableTransitionFence;
            _ = try install(entry.work.ptr, self.alloc, &read, expected, plan, accepted);
        }
        return recover(entry.work.ptr, self.alloc, &read, plan, accepted, signer);
    }

    pub fn recoverBaseline(self: *TableHost, read: StatementRead, plan: Activation.Intent, accepted: [32]u8, signer: signing.State) !Activation.Ack {
        if (read.participant != null) return error.InvalidTimelineOwner;
        const entry = (try self.acquire(read.fence.route.group_id)) orelse return error.ReadUnavailable;
        defer self.release(entry);
        const recover = entry.work.recover_baseline orelse return error.ReadUnavailable;
        return recover(entry.work.ptr, self.alloc, &read, plan, accepted, signer);
    }

    const Work = struct {
        baseline_phase: ?*const fn (*anyopaque, std.mem.Allocator, u64) anyerror!BaselinePhase = null,
        installed_owner: ?*const fn (*anyopaque, std.mem.Allocator, *const StatementRead, Activation.Intent, [32]u8, signing.State) anyerror!Activation.OwnerProof = null,
        recover_baseline: ?*const fn (*anyopaque, std.mem.Allocator, *const StatementRead, Activation.Intent, [32]u8, signing.State) anyerror!Activation.Ack = null,
        install_baseline: ?*const fn (*anyopaque, std.mem.Allocator, *const StatementRead, BaselineCut, Activation.Intent, [32]u8) anyerror!StatementCut = null,
        ensure_baseline_protocol: ?*const fn (*anyopaque, std.mem.Allocator, *const StatementRead, BaselineCut, ?StatementDrain) anyerror!BaselineCut = null,
        observe_baseline: ?*const fn (*anyopaque, *const StatementRead, BaselineRequest) anyerror!BaselineCut = null,
        submit_statement: ?*const fn (*anyopaque, std.mem.Allocator, *const StatementRead, *const StatementCut, StatementAction) anyerror!u64 = null,
        observe_statement: ?*const fn (*anyopaque, *const StatementRead) anyerror!StatementCut = null,
        ptr: *anyopaque,
        acquire: *const fn (*anyopaque, types.CancellationToken, WorkMode) anyerror!WorkToken,
        claim: *const fn (*anyopaque, u64, types.CancellationToken) anyerror!WorkToken,
        batch: *const fn (*anyopaque, std.mem.Allocator, metadata.CatalogRouteFence, []const u8, types.BatchRequest, types.CancellationToken, WorkToken, ?*types.OrderedApplyReceipt, ?*const merge_write.Admission) anyerror!void,
        observe_split: *const fn (*anyopaque, std.mem.Allocator) anyerror!projection_wire.SplitControlObservation,
        observe_merge: *const fn (*anyopaque, std.mem.Allocator, []const u8, WorkToken, operation.RequestContext, bool, ?u16, bool) anyerror!MergeReadCut,
        release_merge: *const fn (*anyopaque, std.mem.Allocator, []const u8, types.BatchRequest, WorkToken, merge_write.Admission, operation.RequestContext) anyerror!void,
        split_page: *const fn (*anyopaque, std.mem.Allocator, metadata.CatalogRouteFence, transition_state.SplitTransitionRecord, ?SplitSourceCursor, usize, operation.RequestContext, WorkToken) anyerror!SplitSourcePage,
        split_deltas: *const fn (*anyopaque, std.mem.Allocator, metadata.CatalogRouteFence, transition_state.SplitTransitionRecord, ?u64, operation.RequestContext, WorkToken) anyerror!SplitDeltaPage,
    };

    pub const Registration = struct {
        host: *TableHost,
        group: u64,
        generation: u64,

        /// Stop admitting new calls, then join any call that borrowed the mount.
        pub fn unmount(reg: Registration) !void {
            const entry = try reg.beginRetirement();
            reg.finishRetirement(entry);
        }

        fn beginRetirement(reg: Registration) !*Entry {
            const host = reg.host;
            host.mutex.lockUncancelable(host.io);
            defer host.mutex.unlock(host.io);
            const slot = host.groups.get(reg.group) orelse return error.TableNotMounted;
            if (slot.generation != reg.generation) return error.TableNotMounted;
            const entry = slot.entry orelse return error.TableNotMounted;
            if (entry.retiring) return error.TableMountRetiring;
            entry.retiring = true;
            while (entry.active != 0) entry.drained.waitUncancelable(host.io, &host.mutex);
            return entry;
        }

        fn finishRetirement(reg: Registration, entry: *Entry) void {
            const host = reg.host;
            host.mutex.lockUncancelable(host.io);
            defer host.mutex.unlock(host.io);
            // Siblings may grow the map while either route drains.
            const slot = host.groups.getPtr(reg.group).?;
            std.debug.assert(slot.generation == reg.generation and slot.entry == entry and entry.retiring);
            slot.entry = null;
            host.alloc.destroy(entry);
        }
    };

    pub fn mount(self: *TableHost, table: anytype) !Registration {
        try self.mutex.lock(self.io);
        defer self.mutex.unlock(self.io);
        return self.mountLocked(table);
    }

    pub fn ReplicaRegistration(comptime Router: type) type {
        return struct {
            application: Registration,
            peer: Router.Registration,

            /// Finish local callers while the peer can still serve quorum
            /// traffic, then drain inbound peer calls before returning.
            pub fn unmount(reg: @This()) !void {
                const entry = try reg.application.beginRetirement();
                defer reg.application.finishRetirement(entry);
                try reg.peer.unmount();
            }
        };
    }

    /// Publish the application and peer routes for the same validated replica.
    /// The router never calls a peer while holding its own registry mutex.
    pub fn mountReplica(self: *TableHost, router: anytype, table: anytype) !ReplicaRegistration(@TypeOf(router.*)) {
        try self.mutex.lock(self.io);
        defer self.mutex.unlock(self.io);
        const group = table.peer.log.config.group;
        const prior = self.groups.get(group);
        const application = try self.mountLocked(table);
        // Local calls cannot acquire this entry before both mounts succeed.
        // Restore the prior identity, including an as-yet unused group ID.
        const peer = router.mount(table.peer) catch |err| {
            const slot = self.groups.getPtr(group).?;
            self.alloc.destroy(slot.entry.?);
            if (prior) |old| slot.* = old else _ = self.groups.remove(group);
            return err;
        };
        return .{ .application = application, .peer = peer };
    }

    fn mountLocked(self: *TableHost, table: anytype) !Registration {
        const cfg = table.peer.log.config;
        const binding = table.binding;
        const application = try binding.applicationId();
        if (cfg.application != application) return error.WrongTableApplication;
        if (binding.restore_binding) |restore_binding| {
            if (restore_binding.target.shard_id != cfg.group) return error.WrongTableApplication;
        }
        if (binding.native_first) {
            if (comptime @hasDecl(@TypeOf(table.sink.*), "nativeFirstApplication")) {
                if (table.sink.nativeFirstApplication() != @as(?u64, application)) return error.WrongTableApplication;
            } else {
                return error.ApplicationResultsUnavailable;
            }
        }
        if (cfg.node != self.node or binding.metadata_group != self.metadata_group or
            !std.meta.eql(binding.metadata_incarnation, self.metadata_incarnation)) return error.WrongTableHost;

        const entry = try self.alloc.create(Entry);
        errdefer self.alloc.destroy(entry);
        const slot = try self.groups.getOrPut(self.alloc, cfg.group);
        if (!slot.found_existing) {
            // A new host can reopen the same log at the same applied hash.
            // Seed the local generation once, then increment on every remount.
            // This is only a handle fence. Quorum and placement still govern
            // every observation and proposal.
            const entropy: std.Random.IoSource = .{ .io = self.io };
            slot.value_ptr.* = .{
                .application = application,
                .table_id = binding.table_id,
                .generation = entropy.interface().int(u63),
            };
        }
        if (slot.value_ptr.application != application or slot.value_ptr.table_id != binding.table_id) return error.WrongTableApplication;
        if (slot.value_ptr.entry != null) return error.TableAlreadyMounted;
        const generation = try std.math.add(u64, slot.value_ptr.generation, 1);
        entry.* = .{
            .generation = generation,
            .reads = table.readSafetyBarrier(),
            .writes = table.batcher(),
            .identified_batch = @TypeOf(table.*).batchIdentified,
            .work = table.workDispatch(),
            .parent_generation = @TypeOf(table.*).parentGeneration,
            .private_child = @TypeOf(table.*).privateChild,
            .split_destination = @TypeOf(table.*).writeSplitDestination,
            .split_median_key = @TypeOf(table.*).splitMedianKey,
            .attest_split_cutover = @TypeOf(table.*).attestSplitCutover,
            .restore_control = @TypeOf(table.*).restoreControl,
            .return_source_control = if (@hasDecl(@TypeOf(table.*), "controlReturnSource")) @TypeOf(table.*).controlReturnSource else null,
        };
        slot.value_ptr.generation = generation;
        slot.value_ptr.entry = entry;
        return .{ .host = self, .group = cfg.group, .generation = generation };
    }

    /// Call after stopping application callers and unregistering the mounts.
    pub fn deinit(self: *TableHost) void {
        var it = self.groups.valueIterator();
        while (it.next()) |slot| std.debug.assert(slot.entry == null);
        self.groups.deinit(self.alloc);
        self.* = undefined;
    }

    fn acquire(self: *TableHost, group: u64) !?*Entry {
        try self.mutex.lock(self.io);
        defer self.mutex.unlock(self.io);
        const slot = self.groups.get(group) orelse return null;
        const entry = slot.entry orelse return null;
        if (entry.retiring) return null;
        entry.active += 1;
        return entry;
    }

    fn release(self: *TableHost, entry: *Entry) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        entry.active -= 1;
        if (entry.retiring and entry.active == 0) entry.drained.signal(self.io);
    }

    pub fn acquireWork(self: *TableHost, group: u64, cancellation: types.CancellationToken) !WorkToken {
        const entry = (try self.acquire(group)) orelse return error.TableNotMounted;
        defer self.release(entry);
        return entry.work.acquire(entry.work.ptr, cancellation, .current);
    }

    /// Obtain authority before starting producer work, allowing a new
    /// assignment after the previous holder stops answering peer probes.
    pub fn acquireAvailableWork(self: *TableHost, group: u64, cancellation: types.CancellationToken) !WorkToken {
        const entry = (try self.acquire(group)) orelse return error.TableNotMounted;
        defer self.release(entry);
        return entry.work.acquire(entry.work.ptr, cancellation, .recover);
    }

    pub fn claimWork(self: *TableHost, group: u64, expected_generation: u64, cancellation: types.CancellationToken) !WorkToken {
        const entry = (try self.acquire(group)) orelse return error.TableNotMounted;
        defer self.release(entry);
        return entry.work.claim(entry.work.ptr, expected_generation, cancellation);
    }

    pub fn observeOnlineMerge(self: *TableHost, a: std.mem.Allocator, table_name: []const u8, token: WorkToken, context: operation.RequestContext, inspect_transitions: bool, required_decoder: ?u16, retained: bool) !MergeReadCut {
        const entry = (try self.acquire(token.group)) orelse return error.TableNotMounted;
        defer self.release(entry);
        return entry.work.observe_merge(entry.work.ptr, a, table_name, token, context, inspect_transitions, required_decoder, retained);
    }

    pub fn releaseOnlineMerge(self: *TableHost, a: std.mem.Allocator, table_name: []const u8, req: types.BatchRequest, token: WorkToken, merge: merge_write.Admission, context: operation.RequestContext) !void {
        const entry = (try self.acquire(token.group)) orelse return error.TableNotMounted;
        defer self.release(entry);
        return entry.work.release_merge(entry.work.ptr, a, table_name, req, token, merge, context);
    }

    pub fn observeSplitSource(self: *TableHost, a: std.mem.Allocator, group: u64) !projection_wire.SplitControlObservation {
        const entry = (try self.acquire(group)) orelse return error.TableNotMounted;
        defer self.release(entry);
        return entry.work.observe_split(entry.work.ptr, a);
    }

    pub fn splitMedianKey(self: *TableHost, a: std.mem.Allocator, group: u64, root_generation: u64) !?[]u8 {
        const entry = (try self.acquire(group)) orelse return error.ReadUnavailable;
        defer self.release(entry);
        return entry.split_median_key(entry.work.ptr, a, root_generation);
    }

    pub fn attestSplitCutover(self: *TableHost, a: std.mem.Allocator, request: split_cutover.Request, record: transition_state.SplitTransitionRecord, storage: TableStorageSettings, member: placement.Genesis.Member, root: signing.State, context: operation.RequestContext) !split_cutover.Observation {
        const entry = (try self.acquire(request.group())) orelse return error.TableNotMounted;
        defer self.release(entry);
        return entry.attest_split_cutover(entry.work.ptr, a, request, record, storage, member, root, context);
    }

    pub fn splitSourceDeltas(self: *TableHost, a: std.mem.Allocator, fence: metadata.CatalogRouteFence, record: transition_state.SplitTransitionRecord, through: ?u64, context: operation.RequestContext, token: WorkToken) !SplitDeltaPage {
        const entry = (try self.acquire(record.source_group_id)) orelse return error.TableNotMounted;
        defer self.release(entry);
        return entry.work.split_deltas(entry.work.ptr, a, fence, record, through, context, token);
    }

    /// Copy one page from the authorized split range at the chosen source
    /// prefix. A continuation must use the index returned by the first page.
    pub fn splitSourcePage(
        self: *TableHost,
        a: std.mem.Allocator,
        fence: metadata.CatalogRouteFence,
        record: transition_state.SplitTransitionRecord,
        cursor: ?SplitSourceCursor,
        max_entries: usize,
        context: operation.RequestContext,
        token: WorkToken,
    ) !SplitSourcePage {
        const entry = (try self.acquire(fence.route.group_id)) orelse return error.TableNotMounted;
        defer self.release(entry);
        return entry.work.split_page(entry.work.ptr, a, fence, record, cursor, max_entries, context, token);
    }

    pub fn batchOwned(self: *TableHost, a: std.mem.Allocator, fence: metadata.CatalogRouteFence, table: []const u8, req: types.BatchRequest, cancellation: types.CancellationToken, token: WorkToken) !void {
        return self.batchOwnedObserved(a, fence, table, req, cancellation, token, null);
    }

    /// Return the command's chosen position even when local apply fails.
    /// If the decision reply is lost, return the only position where this
    /// command could have won so observers can wait for that slot to settle.
    pub fn batchOwnedObserved(self: *TableHost, a: std.mem.Allocator, fence: metadata.CatalogRouteFence, table: []const u8, req: types.BatchRequest, cancellation: types.CancellationToken, token: WorkToken, receipt: ?*types.OrderedApplyReceipt) !void {
        if (receipt) |out| out.* = .{ .term = 0, .index = 0 };
        const entry = (try self.acquire(fence.route.group_id)) orelse return error.TableNotMounted;
        defer self.release(entry);
        try entry.work.batch(entry.work.ptr, a, fence, table, req, cancellation, token, receipt, null);
    }

    pub fn batchOwnedMerge(self: *TableHost, a: std.mem.Allocator, fence: metadata.CatalogRouteFence, table: []const u8, req: types.BatchRequest, cancellation: types.CancellationToken, token: WorkToken, merge: merge_write.Admission) !void {
        const entry = (try self.acquire(fence.route.group_id)) orelse return error.TableNotMounted;
        defer self.release(entry);
        return entry.work.batch(entry.work.ptr, a, fence, table, req, cancellation, token, null, &merge);
    }

    /// Submit an identified document batch through the mounted shard's normal
    /// admission. Callers scope the identity to their authenticated request.
    pub fn batchIdentified(self: *TableHost, a: std.mem.Allocator, fence: metadata.CatalogRouteFence, table: []const u8, req: types.BatchRequest, cancellation: types.CancellationToken, id: u128) !void {
        const entry = (try self.acquire(fence.route.group_id)) orelse return error.TableNotMounted;
        defer self.release(entry);
        entry.identified_batch(entry.writes.ptr, a, fence, table, req, cancellation, id) catch |err| return switch (err) {
            error.UnsupportedTableCommand, error.UnsupportedRaftBatchProtocolVersion, error.UnsupportedWriteGuarantee => error.IdentifiedBatchUnsupported,
            else => err,
        };
    }

    pub fn controlReturnSource(self: *TableHost, a: std.mem.Allocator, group: u64, table: []const u8, command: return_source.Command, context: operation.RequestContext) ![]u8 {
        const entry = (try self.acquire(group)) orelse return error.TableNotMounted;
        defer self.release(entry);
        const control = entry.return_source_control orelse return error.UnsupportedOperation;
        return control(entry.work.ptr, a, table, command, context);
    }

    /// Only the private policy owner may supply the immutable catalog
    /// bundle. Ordinary routed batches cannot enter this port.
    pub fn installPolicy(self: *TableHost, a: std.mem.Allocator, fence: metadata.CatalogRouteFence, table: []const u8, req: types.BatchRequest, cancellation: types.CancellationToken) !void {
        try validatePolicyControl(req, fence);
        const entry = (try self.acquire(fence.route.group_id)) orelse return error.StorageReadTemporarilyUnavailable;
        defer self.release(entry);
        try entry.writes.batchGroupRoutedWithCancellation(a, fence, table, req, cancellation);
    }

    pub fn submitSqlLock(self: *TableHost, a: std.mem.Allocator, fence: metadata.CatalogRouteFence, table: []const u8, req: types.BatchRequest, cancellation: types.CancellationToken) !void {
        try sql_locks.validateBatch(req);
        const entry = (try self.acquire(fence.route.group_id)) orelse return error.StorageReadTemporarilyUnavailable;
        defer self.release(entry);
        try entry.writes.batchGroupRoutedWithCancellation(a, fence, table, req, cancellation);
    }

    /// Only owner controls with a validated metadata decision call this.
    pub fn retireSqlDrop(self: *TableHost, a: std.mem.Allocator, fence: metadata.CatalogRouteFence, table: []const u8, req: types.BatchRequest, cancellation: types.CancellationToken) !void {
        try validateRetirementControl(req);
        const entry = (try self.acquire(fence.route.group_id)) orelse return error.GenerationAdmissionPending;
        defer self.release(entry);
        try entry.writes.batchGroupRoutedWithCancellation(a, fence, table, req, cancellation);
    }

    /// Called by the authenticated parent control after reading its metadata decision.
    pub fn applyParentGeneration(self: *TableHost, a: std.mem.Allocator, fence: metadata.CatalogRouteFence, table: []const u8, command: TopologyCommand, cancellation: types.CancellationToken) !void {
        const entry = (try self.acquire(fence.route.group_id)) orelse return error.GenerationAdmissionPending;
        defer self.release(entry);
        return entry.parent_generation(entry.work.ptr, a, fence, table, command, cancellation);
    }

    /// Bounded quorum read or conditional durable apply for a child that
    /// has no public route. The predecessor comes from the private preflight.
    pub fn initialChild(self: *TableHost, a: std.mem.Allocator, group: u64, table: []const u8, catalog_incarnation: metadata.MetadataClusterIncarnation, bootstrap: InitialChildBootstrap, context: operation.RequestContext, mutation: ?InitialChildMutation) !u64 {
        const entry = (try self.acquire(group)) orelse return error.GenerationAdmissionPending;
        defer self.release(entry);
        return entry.private_child(entry.work.ptr, a, table, catalog_incarnation, bootstrap, context, mutation);
    }

    /// Apply a checkpoint or copy batch to a catalog-reserved private replica.
    pub fn importSplit(self: *TableHost, a: std.mem.Allocator, group: u64, batch: types.BatchRequest, context: operation.RequestContext, token: WorkToken) !u64 {
        const entry = (try self.acquire(group)) orelse return error.TableNotMounted;
        defer self.release(entry);
        return entry.split_destination(entry.work.ptr, a, batch, context, token);
    }

    pub fn restore(self: *TableHost, a: std.mem.Allocator, group: u64, table: []const u8, mutation: ?RestoreMutation, owner: OwnerDescriptor, context: operation.RequestContext) !u64 {
        const entry = (try self.acquire(group)) orelse return error.GenerationAdmissionPending;
        defer self.release(entry);
        return entry.restore_control(entry.work.ptr, a, table, mutation, owner, context);
    }

    pub fn readSafetyBarrier(self: *TableHost) ReadSafetyBarrier {
        return .{ .ptr = self, .vtable = &.{
            .wait_read_safe = wait,
            .wait_read_safe_controlled = waitControlled,
            .capture_frozen = captureFrozen,
            .validate_frozen = validateFrozen,
            .validate_retained = validateRetained,
        } };
    }

    fn captureFrozen(ptr: *anyopaque, group: u64) !ReadSafetyBarrier.FrozenProof {
        const self: *TableHost = @ptrCast(@alignCast(ptr));
        const entry = (try self.acquire(group)) orelse return error.ReadUnavailable;
        defer self.release(entry);
        const capture = entry.reads.vtable.capture_frozen orelse return error.ReadUnavailable;
        var proof = try capture(entry.reads.ptr, group);
        if (proof.quepaxa) |*cut| {
            cut.mount_generation = entry.generation;
            return proof;
        }
        return error.ReadUnavailable;
    }

    fn validateFrozen(ptr: *anyopaque, group: u64, proof: ReadSafetyBarrier.FrozenProof, deadline: ?u64, cancellation: types.CancellationToken) !void {
        const self: *TableHost = @ptrCast(@alignCast(ptr));
        const cut = proof.quepaxa orelse return error.ReadUnavailable;
        const entry = (try self.acquire(group)) orelse return error.ReadUnavailable;
        defer self.release(entry);
        if (cut.mount_generation != entry.generation) return error.ReadUnavailable;
        const validate = entry.reads.vtable.validate_frozen orelse return error.ReadUnavailable;
        try validate(entry.reads.ptr, group, proof, deadline, cancellation);
    }

    fn validateRetained(ptr: *anyopaque, group: u64, proof: ReadSafetyBarrier.FrozenProof, deadline: ?u64, cancellation: types.CancellationToken) !void {
        const self: *TableHost = @ptrCast(@alignCast(ptr));
        const cut = proof.quepaxa orelse return error.SqlRelationOwnerChanged;
        const entry = (try self.acquire(group)) orelse return error.SqlRelationOwnerChanged;
        defer self.release(entry);
        if (cut.mount_generation != entry.generation) return error.SqlRelationOwnerChanged;
        try entry.reads.validateRetainedProof(group, proof, deadline, cancellation);
    }

    fn wait(ptr: *anyopaque, group: u64, context: []const u8) anyerror!void {
        return waitControlled(ptr, group, context, .{});
    }

    fn waitControlled(ptr: *anyopaque, group: u64, context: []const u8, controls: ReadSafetyBarrier.Controls) anyerror!void {
        const self: *TableHost = @ptrCast(@alignCast(ptr));
        const entry = (try self.acquire(group)) orelse return error.ReadUnavailable;
        defer self.release(entry);
        try entry.reads.waitReadSafeControlled(group, context, controls);
    }

    pub fn batcher(self: *TableHost) writes.RaftBatcher {
        return .{ .ptr = self, .vtable = &.{
            .batch_group = missingFence,
            .batch_group_local = missingFence,
            .batch_group_routed_with_cancellation = routed,
            .batch_group_identified = routedIdentified,
        } };
    }

    fn routedIdentified(ptr: *anyopaque, alloc: std.mem.Allocator, fence: metadata.CatalogRouteFence, table: []const u8, req: types.BatchRequest, cancellation: types.CancellationToken, id: u128) anyerror!void {
        const self: *TableHost = @ptrCast(@alignCast(ptr));
        return self.batchIdentified(alloc, fence, table, req, cancellation, id);
    }

    /// Receiver for Antfly's authenticated group batch transport. Any mounted
    /// voter can propose locally, including on the last allowed forwarding hop.
    pub fn forwardedWriter(self: *TableHost) group_ops.RoutedRaftBatchWriter {
        return .{ .ptr = self, .write_fn = forwarded };
    }

    fn forwarded(ptr: *anyopaque, a: std.mem.Allocator, authority: group_ops.RoutedBatchAuthority, group: u64, table: []const u8, req: types.BatchRequest, hop: forwarding.Context, request: operation.RequestContext) anyerror!?void {
        const self: *TableHost = @ptrCast(@alignCast(ptr));
        const fence = try forwardedFence(authority, group, req, hop, request);
        if (fence.statement_timeline != null or fence.protocol == metadata.CatalogRouteFence.decision_protocol) return error.TopologyChanged;
        const batch = if (request.batch_identity) |identity|
            self.batchIdentified(a, fence, table, req, request.cancellation, identity.id)
        else
            self.batcher().batchGroupRoutedWithCancellation(a, fence, table, req, request.cancellation);
        return forwardedResult(batch);
    }

    pub fn forwardedFence(authority: group_ops.RoutedBatchAuthority, group: u64, req: types.BatchRequest, hop: forwarding.Context, request: operation.RequestContext) !metadata.CatalogRouteFence {
        if (req.sql_lock != null or req.row_policy_publication != null or req.row_policy_install_bundle.len != 0) return error.InvalidBatchRequest;
        const context = try request.platformDeadline();
        var fence = switch (authority) {
            .catalog => |route| route,
            else => return error.InvalidBatchRequest,
        };
        if (fence.route.group_id != group or fence.route.execution != .raft) return error.TopologyChanged;
        if (hop.remaining_ms == 0) return error.DeadlineExceeded;
        const admission = try (operation.RequestContext{ .deadline_ns = fence.admission_deadline_ns, .deadline_io = fence.admission_deadline_io, .cancellation = fence.admission_cancellation }).platformDeadline();
        const hop_deadline = @import("antfly_platform").time.monotonicNs() +| @as(u64, hop.remaining_ms) * std.time.ns_per_ms;
        fence.admission_deadline_ns = @min(hop_deadline, admission.deadline_ns orelse hop_deadline, context.deadline_ns orelse hop_deadline);
        fence.admission_deadline_io = null;
        if (fence.protocol == metadata.CatalogRouteFence.decision_protocol and
            (req.transaction == null or req.transaction.? != .resolve or request.batch_identity != null)) return error.TopologyChanged;
        if (request.batch_identity) |identity| if (identity.group != group) return error.TopologyChanged;
        return fence;
    }

    pub fn forwardedResult(batch: anyerror!void) !?void {
        batch catch |err| return switch (err) {
            // Read repair and profile activation precede the caller's row.
            // The mount wraps uncertainty from the row proposal separately.
            error.TableNotMounted, error.PreDispatchDecisionAdmissionUnavailable, error.QuorumUnavailable, error.ReadSlotUnavailable, error.PayloadUnavailable, error.ProposalBudgetExhausted, error.ReadApplyBudgetExhausted => error.StorageReadTemporarilyUnavailable,
            error.ConfigurationSealed => error.TopologyChanged,
            error.UnsupportedTableCommand, error.UnsupportedRaftBatchProtocolVersion => error.InvalidBatchRequest,
            else => err,
        };
        return {};
    }

    fn routed(ptr: *anyopaque, a: std.mem.Allocator, fence: metadata.CatalogRouteFence, table: []const u8, req: types.BatchRequest, cancellation: types.CancellationToken) anyerror!void {
        const self: *TableHost = @ptrCast(@alignCast(ptr));
        if (req.sql_lock != null or req.row_policy_publication != null or req.row_policy_install_bundle.len != 0) return error.UnsupportedTableCommand;
        if (req.relational_topology) |command| {
            if (command.fence.role != .backup_snapshot) return error.UnsupportedTableCommand;
        }
        try cancellation.check();
        const entry = (try self.acquire(fence.route.group_id)) orelse return error.PreDispatchDecisionAdmissionUnavailable;
        defer self.release(entry);
        try entry.writes.batchGroupRoutedWithCancellation(a, fence, table, req, cancellation);
    }
};

pub fn Mount(comptime Peer: type, comptime Sink: type) type {
    return struct {
        const Self = @This();

        peer: *Peer,
        sink: *Sink,
        apply: *runtime.RaftTableApplyStateMachine,
        checkpoint_binding: ?*const runtime.RaftTableApplyStateMachine.CheckpointBinding = null,
        binding: Binding,
        sql_lock_authorizer: ?SqlLockAuthorizer = null,
        split_authority: ?StatusSource = null,
        split_public: std.atomic.Value(bool) = .init(false),
        max_rounds: usize = 128,
        max_entries: usize = 128,
        max_local_batch: usize = 1,
        return_source_mutex: std.Io.Mutex = .init,
        write_queue: WriteQueue = .{},
        work_probe_mutex: std.Io.Mutex = .init,
        work_probe: ?WorkProbe = null,

        const WorkProbe = struct {
            const interval_ns = 250 * std.time.ns_per_ms;
            const grace_ns = 2 * std.time.ns_per_s;
            const max_gap_ns = 5 * std.time.ns_per_s;

            owner: WorkToken,
            checked_ns: i128,
            unavailable_since_ns: ?i128,
        };

        fn workDispatch(self: *Self) TableHost.Work {
            return .{ .ptr = self, .acquire = acquireMountedWork, .claim = claimMountedWork, .observe_baseline = observeMountedBaseline, .ensure_baseline_protocol = ensureMountedBaselineProtocol, .install_baseline = installMountedBaseline, .recover_baseline = recoverMountedBaseline, .installed_owner = proveMountedOwner, .baseline_phase = readBaselinePhase, .observe_statement = observeMountedStatement, .submit_statement = submitMountedStatement, .batch = batchMountedWork, .observe_split = observeMountedSplit, .observe_merge = observeMountedMerge, .release_merge = releaseMountedMerge, .split_page = readSplitSourcePage, .split_deltas = readSplitSourceDeltas };
        }

        pub fn publicServing(self: *const Self) bool {
            return self.binding.split_binding == null or self.split_public.load(.acquire);
        }

        /// A published route may be discovered before this voter has replayed
        /// the certified cut. Leave its peer open and retry after local apply.
        pub fn publishSplitDestination(self: *Self, a: std.mem.Allocator, owner: placement.SplitOwner, table: table_manager.TableRecord) !void {
            if (comptime !linked_storage) return error.StorageKernelOwnerUnavailable;
            const binding = self.binding;
            const split = binding.split_binding orelse return error.WrongReplicaPlacement;
            const publication = owner.publication orelse return error.InvalidQuePaxaSplitCutover;
            if (split.destination_group != self.peer.log.config.group or binding.table_id != table.table_id or
                !std.mem.eql(u8, binding.table, table.name) or !std.mem.eql(u8, owner.table_name, table.name))
                return error.WrongReplicaPlacement;
            if (self.publicServing()) return;
            try publication.cut.validate();
            try owner.identity.validate();

            if (!self.peer.mutex.tryLock()) return error.SplitBootstrapIncomplete;
            defer self.peer.mutex.unlock(self.peer.io);
            const applied = try self.sink.appliedIndex(split.destination_group);
            if (applied < publication.cut.index) return error.SplitBootstrapIncomplete;
            if (!std.meta.eql(try self.peer.log.prefixHash(publication.cut.index), publication.cut.digest))
                return error.InvalidQuePaxaSplitCutover;

            try self.requireSplitImport(a, split, .{
                .table_id = table.table_id,
                .table_name = table.name,
                .schema_json = table.schema_json,
                .indexes_json = table.indexes_json,
                .read_schema_json = table.read_schema_json,
                .source_identity = owner.identity,
                .target_identity = owner.identity,
            }, table.storage, .{ .start = owner.start_key, .end = owner.end_key }, publication.sequence);
            self.split_public.store(true, .release);
        }

        fn requireSplitImport(self: *Self, a: std.mem.Allocator, split: SplitBinding, contract: transition_state.TransitionTableContract, storage: TableStorageSettings, range: types.ByteRange, sequence: u64) !void {
            const owner = self.apply.kernel_owner_source orelse return error.StorageKernelOwnerUnavailable;
            var descriptor = try owner.loadSplitDestinationDescriptor(a, split.destination_group, contract, storage);
            defer descriptor.deinit(a);
            var lease = try owner.leaseTransitionOwner(split.destination_group, self.binding.table, descriptor.view());
            defer lease.deinit();
            const progress = try lease.splitImportProgress(range);
            if (progress.complete != 1 or progress.transition_id != split.reservation.transition_id or
                progress.attempt_epoch != split.reservation.attempt_epoch or
                progress.source_group_id != split.reservation.source_group_id or
                progress.destination_group_id != split.destination_group or
                progress.sequence != sequence) return error.SplitBootstrapIncomplete;
        }

        fn splitMedianKey(ptr: *anyopaque, a: std.mem.Allocator, root_generation: u64) !?[]u8 {
            const self: *Self = @ptrCast(@alignCast(ptr));
            const group = self.peer.log.config.group;
            try waitReadSafeControlled(self, group, "split median key", .{ .timeout_ms = 5000 });
            return self.apply.write_source.findMedianKeyForTableGroup(a, group, root_generation, self.binding.table);
        }

        fn attestSplitCutover(ptr: *anyopaque, a: std.mem.Allocator, request: split_cutover.Request, record: transition_state.SplitTransitionRecord, storage: TableStorageSettings, member: placement.Genesis.Member, root: signing.State, context: operation.RequestContext) !split_cutover.Observation {
            if (comptime !linked_storage) return error.StorageKernelOwnerUnavailable;
            const self: *Self = @ptrCast(@alignCast(ptr));
            const cfg = self.peer.log.config;
            const binding = self.binding;
            const scope = request.scope;
            try request.validate();
            if (cfg.node != member.node_id or cfg.group != request.group() or cfg.epoch != scope.epochFor(request.role) or
                binding.metadata_group != scope.metadata_group or !std.meta.eql(binding.metadata_incarnation, scope.metadata_incarnation) or
                binding.table_id != scope.table_id or record.table_contract.table_id != scope.table_id or
                !std.mem.eql(u8, binding.table, record.table_contract.table_name) or
                record.phase != .finalizing or record.rollback_reason != null or
                !std.meta.eql(scope.reservation, placement.SplitReservation.fromRecord(record)) or
                scope.destination_group != record.destination_group_id) return error.TopologyChanged;
            try record.table_contract.validateForSplit();
            const split_key = record.split_key orelse return error.TopologyChanged;
            switch (request.role) {
                .source => if (!self.publicServing()) return error.TopologyChanged,
                .destination => {
                    const split = binding.split_binding orelse return error.TopologyChanged;
                    if (split.destination_group != scope.destination_group or !std.meta.eql(split.reservation, scope.reservation))
                        return error.TopologyChanged;
                },
            }

            const Capture = struct {
                mount: *Self,
                alloc: std.mem.Allocator,
                request: split_cutover.Request,
                record: transition_state.SplitTransitionRecord,
                storage: TableStorageSettings,
                split_key: []const u8,
                cut: split_cutover.Cut = undefined,

                pub fn open(capture: *@This(), index: u64) !void {
                    const mount = capture.mount;
                    const projection = mount.apply.topology_apply_store orelse return error.StorageKernelOwnerUnavailable;
                    const group = capture.request.group();
                    const scope_at_cut = capture.request.scope;
                    const cut: split_cutover.Cut = .{ .index = index, .digest = try mount.peer.log.prefixHash(index) };
                    if (capture.request.expected_cut) |expected| {
                        if (!std.meta.eql(expected, cut)) return error.PrefixChanged;
                    }
                    switch (capture.request.role) {
                        .source => {
                            var observed = try projection.observeSplitControl(capture.alloc, group);
                            defer observed.deinit(capture.alloc);
                            const terminal = observed.terminal orelse return error.SplitSourceProjectionNotReady;
                            const ack = observed.acknowledgement orelse return error.SplitSourceProjectionNotReady;
                            if (observed.state != null or terminal.outcome != .finalized or
                                terminal.transition_id != scope_at_cut.reservation.transition_id or
                                terminal.attempt_epoch != scope_at_cut.reservation.attempt_epoch or
                                terminal.destination_group_id != scope_at_cut.destination_group or
                                ack.transition_id != terminal.transition_id or ack.attempt_epoch != terminal.attempt_epoch or
                                ack.destination_group_id != terminal.destination_group_id or ack.delta_sequence != scope_at_cut.sequence or
                                !std.mem.eql(u8, terminal.split_key, capture.split_key)) return error.SplitSourceProjectionNotReady;
                        },
                        .destination => {
                            try mount.requireSplitImport(capture.alloc, mount.binding.split_binding.?, capture.record.table_contract, capture.storage, .{
                                .start = capture.split_key,
                                .end = capture.record.source_range_end orelse "",
                            }, scope_at_cut.sequence);
                        },
                    }
                    capture.cut = cut;
                }
            };
            try context.ensureActive();
            var quorum = self.workWait(context.cancellation);
            quorum.clock.deadline_ns = @min(quorum.clock.deadline_ns.?, quorum.clock.deadlineFrom(.{ .deadline_ns = context.deadline_ns, .io = context.deadline_io }) orelse std.math.maxInt(u64));
            var capture: Capture = .{ .mount = self, .alloc = a, .request = request, .record = record, .storage = storage, .split_key = split_key };
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            const random = entropy.interface();
            while (true) {
                _ = quorum.run(.admission, Peer.readSnapshot, .{ self.peer, self.sink, random, self.max_entries, self.max_rounds, &capture }) catch |err| switch (err) {
                    error.RaftApplyWriterUnavailable, error.StorageOwnerAdmissionPending => {
                        // A cold voter can learn the cut before its local
                        // writer is ready to replay the committed entries.
                        _ = try quorum.nextWait();
                        try self.peer.io.sleep(.fromMilliseconds(1), .awake);
                        continue;
                    },
                    else => return err,
                };
                break;
            }
            try context.ensureActive();
            return .{ .cut = capture.cut, .receipt = try split_cutover.Receipt.sign(scope, request.role, capture.cut, member, root) };
        }

        /// The checkpoint cursor, prefix and native receipt must describe
        /// one applied state. The configuration is a replay identity only.
        fn statementWait(self: *Self, read: *const TableHost.StatementRead) !ConsensusWait {
            const fence = read.fence;
            try read.cancellation.check();
            try fence.admission_cancellation.check();
            if (!self.publicServing() or self.binding.native_first or self.binding.restore_binding != null or
                self.binding.fk_reservation != null or self.apply.kernel_owner_source != read.owner or
                fence.route.execution != .raft or fence.route.group_id != self.peer.log.config.group or
                fence.table_id != self.binding.table_id or fence.metadata_group_id != self.binding.metadata_group or
                !std.meta.eql(fence.metadata_incarnation, @as(?metadata.MetadataClusterIncarnation, self.binding.metadata_incarnation)) or
                !std.mem.eql(u8, self.binding.table, read.table)) return error.InvalidTimelineOwner;
            const target: @import("statement_entry.zig").Target = .{ .table = read.table, .fence = &read.fence, .descriptor = read.descriptor.view() };
            try target.validate();
            const remaining = read.deadline_ns -| @import("antfly_platform").time.monotonicNs();
            if (remaining == 0) return error.DeadlineExceeded;
            var quorum = self.workWait(read.cancellation);
            quorum.clock.cancellation = fence.admission_cancellation;
            quorum.clock.deadline_ns = @min(quorum.clock.deadline_ns.?, quorum.clock.nowNs() +| remaining);
            return quorum;
        }

        fn observeMountedBaseline(ptr: *anyopaque, read: *const TableHost.StatementRead, request: TableHost.BaselineRequest) !TableHost.BaselineCut {
            if (comptime !linked_storage) return error.StorageKernelOwnerUnavailable;
            const self: *Self = @ptrCast(@alignCast(ptr));
            const drain = if (request == .drained) request.drained else null;
            return self.captureBaseline(read, null, drain) catch |err| {
                // Only catalog discovery may establish missing work. An idle
                // range need not have received its first user mutation yet.
                // A claim advances the log, so discard the old observation
                // and certify a new prefix under the same request deadline.
                if (request != .discover or err != error.ShardWorkChanged) return err;
                _ = try self.acquireAvailableWorkWithin(try self.statementWait(read));
                return self.captureBaseline(read, null, null);
            };
        }

        fn ensureMountedBaselineProtocol(ptr: *anyopaque, alloc: std.mem.Allocator, read: *const TableHost.StatementRead, expected: TableHost.BaselineCut, drain: ?StatementDrain) !TableHost.BaselineCut {
            if (comptime !linked_storage) return error.StorageKernelOwnerUnavailable;
            const self: *Self = @ptrCast(@alignCast(ptr));
            var prefix: Peer.AppliedPrefix = undefined;
            var current = try self.captureBaseline(read, &prefix, null);
            current.mount_generation = expected.mount_generation;
            if (!std.meta.eql(current, expected)) return error.PrefixChanged;
            const floor = protocol.mounted_timeline_batch_floor;
            if (drain == null and current.batch_protocol >= floor) return current;
            if (drain != null and current.batch_protocol < floor) return error.UnsupportedRaftBatchProtocolVersion;

            const barrier = if (drain) |sealed|
                try std.json.Stringify.valueAlloc(alloc, sealed, .{})
            else
                try @import("raft_batch.zig").encodeProtocolBarrier(alloc, read.table, floor);
            defer alloc.free(barrier);
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            const random = entropy.interface();
            const quorum = try self.statementWait(read);
            const applied = try quorum.run(.admission, Peer.submitAtPrefix, .{
                self.peer, prefix, random.int(u128) | 1, barrier, random, self.max_rounds, self.sink, self.max_entries,
            });
            const after = try self.captureBaseline(read, null, if (drain) |sealed| sealed.logical else null);
            if (after.index != applied.cut.index or !std.meta.eql(after.hash, applied.cut.hash) or
                (drain == null and !std.meta.eql(current.authority, after.authority)) or current.primary_root != after.primary_root or
                current.predecessor != after.predecessor or !std.meta.eql(current.placement, after.placement) or
                !std.meta.eql(current.enrollment, after.enrollment)) return error.PrefixChanged;
            if (after.batch_protocol < floor) return error.UnsupportedRaftBatchProtocolVersion;
            return after;
        }

        fn readBaselinePhase(ptr: *anyopaque, alloc: std.mem.Allocator, group: u64) !TableHost.BaselinePhase {
            if (comptime !linked_storage) return error.StorageKernelOwnerUnavailable;
            const self: *Self = @ptrCast(@alignCast(ptr));
            const projection = self.apply.topology_apply_store orelse return error.StorageKernelOwnerUnavailable;
            const held = try projection.observeMergeMembership(alloc, group);
            if (held.installed()) return .installed;
            return if (held.statement_drain != null) .drained else .legacy;
        }

        fn recoverMountedBaseline(ptr: *anyopaque, alloc: std.mem.Allocator, read: *const TableHost.StatementRead, plan: Activation.Intent, accepted: [32]u8, signer: signing.State) !Activation.Ack {
            return readInstalled(false, ptr, alloc, read, plan, accepted, signer);
        }

        fn proveMountedOwner(ptr: *anyopaque, alloc: std.mem.Allocator, read: *const TableHost.StatementRead, plan: Activation.Intent, accepted: [32]u8, signer: signing.State) !Activation.OwnerProof {
            return readInstalled(true, ptr, alloc, read, plan, accepted, signer);
        }

        // A lost response must never cause a new proposal. Observe a
        // quorum before and after checking the raw route and native owner.
        fn readInstalled(comptime rebinding: bool, ptr: *anyopaque, alloc: std.mem.Allocator, read: *const TableHost.StatementRead, plan: Activation.Intent, accepted: [32]u8, signer: signing.State) !(if (rebinding) Activation.OwnerProof else Activation.Ack) {
            if (comptime !linked_storage) return error.StorageKernelOwnerUnavailable;
            const self: *Self = @ptrCast(@alignCast(ptr));
            const checkpoint = self.checkpoint_binding orelse return error.InvalidTimelineOwner;
            if (checkpoint.owner != self.apply or self.binding.split_binding != null) return error.InvalidTimelineOwner;
            const group = read.fence.route.group_id;
            const before = try observeMountedStatement(ptr, read);
            const proof = before.proof.quepaxa orelse return error.InvalidTimelineOwner;
            const member = try checkpoint.placementFor(group, proof.configuration, read.fence);
            const config = checkpoint.statement_config orelse return error.InvalidTimelineOwner;
            const store = self.apply.topology_apply_store orelse return error.StorageKernelOwnerUnavailable;
            const record = try store.installedStatementRoute(alloc, group);
            defer record.deinit();
            const target = @import("statement_entry.zig").Target{ .table = read.table, .fence = &read.fence, .descriptor = read.descriptor.view() };
            if (!std.meta.eql(try record.value.target().admissionDigest(alloc), try target.admissionDigest(alloc))) return error.InvalidTimelineOwner;
            const verifier = read.owner.statementVerifier(group, read.table, read.descriptor, read.deadline_ns);
            const prefix = Activation.QuePaxaPrefix{
                .config = config,
                .index = before.proof.applied_index,
                .hash = proof.prefix,
            };
            const attestation = if (rebinding)
                try Activation.Ack.installedOwner(alloc, plan, accepted, &record.value, member, before.observed.progress.binding.root, verifier, signer, prefix)
            else
                try Activation.Ack.recoverOrdered(alloc, plan, accepted, &record.value, member, verifier, signer, prefix);
            const after = try observeMountedStatement(ptr, read);
            if (!std.meta.eql(before.proof, after.proof)) return error.PrefixChanged;
            return attestation;
        }

        fn installMountedBaseline(ptr: *anyopaque, alloc: std.mem.Allocator, read: *const TableHost.StatementRead, expected: TableHost.BaselineCut, plan: Activation.Intent, accepted: [32]u8) !TableHost.StatementCut {
            if (comptime !linked_storage) return error.StorageKernelOwnerUnavailable;
            const self: *Self = @ptrCast(@alignCast(ptr));
            const quorum = try self.statementWait(read);
            try quorum.run(.admission, Peer.requireStatementCapability, .{ self.peer, protocol.mounted_timeline_batch_floor, protocol.mounted_timeline_profile, protocol.statement_install_format });
            var prefix: Peer.AppliedPrefix = undefined;
            var current = try self.captureBaseline(read, &prefix, plan.logicalDigest());
            current.mount_generation = expected.mount_generation;
            if (!std.meta.eql(current, expected)) return error.PrefixChanged;
            // Catch stale range metadata before committing an entry the
            // mounted primary would reject during ordered replay.
            const bounds = for (plan.ranges) |r| {
                if (r.group == read.fence.route.group_id) break r.bounds;
            } else return error.InvalidTimelineOwner;
            const verifier = read.owner.statementVerifier(read.fence.route.group_id, read.table, read.descriptor, read.deadline_ns);
            try verifier.verifyUninstalledRange((try plan.timeline()).lineage, bounds, current.primary_root);
            const bytes = try @import("statement_route.zig").encodeInstall(alloc, plan, accepted, .{
                .table = read.table,
                .fence = &read.fence,
                .descriptor = read.descriptor.view(),
            }, current.predecessor);
            defer alloc.free(bytes);
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            const random = entropy.interface();
            const applied = try quorum.run(.admission, Peer.submitAtPrefix, .{
                self.peer, prefix, random.int(u128) | 1, bytes, random, self.max_rounds, self.sink, self.max_entries,
            });
            const after = try observeMountedStatement(ptr, read);
            const proof = after.proof.quepaxa orelse return error.InvalidTimelineOwner;
            if (after.proof.applied_index != applied.cut.index or !std.meta.eql(proof.prefix, applied.cut.hash) or
                proof.configuration != expected.config.epoch or after.observed.progress.binding.root != expected.primary_root)
                return error.PrefixChanged;
            return after;
        }

        fn captureBaseline(self: *Self, read: *const TableHost.StatementRead, captured: ?*Peer.AppliedPrefix, drain: ?[32]u8) !TableHost.BaselineCut {
            const checkpoint = self.checkpoint_binding orelse return error.InvalidTimelineOwner;
            if (checkpoint.owner != self.apply or self.binding.split_binding != null) return error.InvalidTimelineOwner;
            const quorum = try self.statementWait(read);
            // Raising the decoder floor requires every voter. Reading an
            // already sealed drain only requires a capable local decoder
            // and matching quorum prefixes. The result carries no work
            // authority and cannot authorize a protocol proposal.
            if (drain != null) {
                const capability = self.peer.config;
                if (capability.decoder_version < protocol.mounted_timeline_batch_floor or
                    capability.statement_profile != protocol.mounted_timeline_profile or
                    capability.statement_install_format != protocol.statement_install_format)
                    return error.ApplicationDecoderUnavailable;
            } else try quorum.run(.admission, Peer.requireStatementCapability, .{ self.peer, protocol.mounted_timeline_batch_floor, protocol.mounted_timeline_profile, protocol.statement_install_format });
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            var initial: WorkObservation = .{ .mount = self, .prefix_only = drain != null };
            const index = try quorum.run(.admission, observeWork, .{ self, &initial, entropy.interface() });
            const work = if (drain == null) try self.requireLocalWork(initial) else null;
            const config = initial.prefix.config;
            const member = try checkpoint.placementFor(config.group, config.epoch, read.fence);
            if (config.application != try self.binding.applicationId() or !config.ordered_membership or
                !std.meta.eql(config.incarnation orelse return error.InvalidTimelineOwner, self.binding.metadata_incarnation) or
                member.node != config.node)
                return error.InvalidTimelineOwner;

            if (work) |token| {
                if (member.node != token.node or !std.meta.eql(token.incarnation, self.binding.metadata_incarnation))
                    return error.InvalidTimelineOwner;
            }

            // A concurrent barrier must invalidate the earlier observation,
            // including the no-op path when recovering a lost response.
            const projection = self.apply.topology_apply_store orelse return error.StorageKernelOwnerUnavailable;
            const active = try projection.raftBatchProtocolVersionForRequest(config.group);
            if (active > decoder_version) return error.UnsupportedRaftBatchProtocolVersion;
            const held = try projection.observeMergeMembership(self.peer.alloc, config.group);
            if (held.applied_index != index or held.installed() or held.receiver != null or held.source_scope != null)
                return error.InvalidTimelinePosition;
            if (!std.meta.eql(held.statement_drain, drain)) return error.InvalidTableTransitionFence;
            if (drain != null and active < protocol.mounted_timeline_batch_floor) return error.UnsupportedRaftBatchProtocolVersion;
            // Cold recovery may briefly own the apply latch. Only retry
            // contention within the original observation budget. Each
            // attempt releases its native lease before yielding. The final
            // quorum observation still has to match the original prefix.
            const verifier = read.owner.statementVerifier(config.group, read.table, read.descriptor, read.deadline_ns);
            var delay: u64 = std.time.ns_per_ms;
            const primary = while (true) {
                break verifier.baseline() catch |err| switch (err) {
                    error.StorageBusy => {
                        const remaining = quorum.clock.deadline_ns.? -| quorum.clock.nowNs();
                        if (remaining <= delay) return error.StorageBusy;
                        try self.peer.io.sleep(.fromNanoseconds(delay), .awake);
                        delay = @min(delay * 2, 16 * std.time.ns_per_ms);
                        continue;
                    },
                    else => return err,
                };
            };
            const ns = read.fence.route.identity_namespace;
            if (!primary.binding.namespace.eql(.{ .table_id = ns.table_id, .shard_id = ns.shard_id, .range_id = ns.range_id }) or
                primary.binding.root == 0 or primary.predecessor > index) return error.InvalidTimelinePosition;
            var confirmation: WorkObservation = .{ .mount = self, .prefix_only = drain != null };
            _ = try quorum.run(.admission, observeWork, .{ self, &confirmation, entropy.interface() });
            if (!self.publicServing() or !std.meta.eql(initial.prefix, confirmation.prefix)) return error.PrefixChanged;
            if (work) |token| if (!token.equals(try self.requireLocalWork(confirmation))) return error.PrefixChanged;
            if (captured) |out| out.* = confirmation.prefix;
            return .{
                .placement = member,
                .authority = if (work) |token| .{ .work = token } else .{ .drain = drain.? },
                .config = try Activation.QuePaxaConfig.init(config.epoch, config.application, &config.members),
                .enrollment = try config.enrollmentIdentity(),
                .index = index,
                .hash = initial.prefix.cut.hash,
                .primary_root = primary.binding.root,
                .predecessor = primary.predecessor,
                .batch_protocol = active,
            };
        }

        fn observeMountedStatement(ptr: *anyopaque, read: *const TableHost.StatementRead) !TableHost.StatementCut {
            return captureMountedStatement(ptr, read, null);
        }

        fn submitMountedStatement(ptr: *anyopaque, alloc: std.mem.Allocator, read: *const TableHost.StatementRead, expected: *const TableHost.StatementCut, action: TableHost.StatementAction) !u64 {
            if (comptime !linked_storage) return error.StorageKernelOwnerUnavailable;
            const self: *Self = @ptrCast(@alignCast(ptr));
            const checkpoint = self.checkpoint_binding orelse return error.InvalidTimelineOwner;
            if (checkpoint.owner != self.apply or self.binding.split_binding != null) return error.InvalidTimelineOwner;
            const group = read.fence.route.group_id;
            const quorum = try self.statementWait(read);
            var prefix: Peer.AppliedPrefix = undefined;
            var current = captureMountedStatement(ptr, read, &prefix) catch |err| return @import("statement_recovery.zig").beforeMountedProposal(err);
            current.proof.quepaxa.?.mount_generation = expected.proof.quepaxa.?.mount_generation;
            if (!std.meta.eql(current.proof, expected.proof) or !std.meta.eql(current.observed.progress.binding, expected.observed.progress.binding) or
                !std.meta.eql(current.observed.participant, expected.observed.participant)) return error.PrefixChanged;
            const config = prefix.config;
            const member = try checkpoint.placementFor(group, config.epoch, read.fence);
            if (member.node != config.node or !std.meta.eql(checkpoint.statement_config orelse return error.InvalidTimelineOwner, try Activation.QuePaxaConfig.init(config.epoch, config.application, &config.members))) return error.InvalidTimelineOwner;
            const projection = self.apply.topology_apply_store orelse return error.StorageKernelOwnerUnavailable;
            const active = try projection.raftBatchProtocolVersionForRequest(group);
            if (active < protocol.mounted_timeline_batch_floor or active > decoder_version) return error.UnsupportedRaftBatchProtocolVersion;
            const commands = @import("statement_entry.zig");
            const admission = @import("statement_close.zig");
            const target = commands.Target{ .table = read.table, .fence = &read.fence, .descriptor = read.descriptor.view() };
            const installed = try projection.installedStatementRoute(alloc, group);
            defer installed.deinit();
            if (!std.meta.eql(try installed.value.target().admissionDigest(alloc), try target.admissionDigest(alloc))) return error.InvalidTimelineOwner;
            const timeline = installed.value.fence.statement_timeline orelse return error.MissingTimelineBaseline;
            const now = try admission.Admission.atPrefix(group, timeline, current.proof);
            const probe = current.observed.progress;
            if (action == .mutation) {
                const rows = action.mutation.rows;
                if (rows.transaction != null) try self.validateTransaction(rows, read.fence, if (action.mutation.decision) |plan| plan.purge != null else false) else try requireRows(rows);
                if (try runtime.DataServer.requiredRaftBatchProtocolVersion(alloc, rows) > active) return error.UnsupportedRaftBatchProtocolVersion;
            }
            const identity: ?RequestIdentity = if (action == .mutation and action.mutation.request_id != null) blk: {
                const id = action.mutation.request_id.?;
                if (id == 0) return error.InvalidRequestIdentity;
                const rows = action.mutation.rows;
                if (rows.sync_level != .write or read.participant != null or action.mutation.decision != null) return error.IdentifiedBatchUnsupported;
                const canonical = try @import("raft_batch.zig").encodeIdentifiedRows(alloc, read.table, rows);
                defer alloc.free(canonical);
                break :blk .{ .id = id, .digest = request_identity.digest(canonical) };
            } else null;
            if (identity) |request| {
                if (try self.peer.committedRequest(alloc, request.id)) |original| {
                    defer original.content.deinit(alloc);
                    if (original.index > prefix.cut.index) return error.PrefixChanged;
                    var replay_admission = try self.admitStatement(alloc, read, action, target);
                    defer replay_admission.deinit();
                    if (!std.meta.eql(try request_identity.fromAdmitted(original.content.bytes()), @as(?request_identity.Digest, request.digest)))
                        return error.RequestConflict;
                    const outcome = self.peer.commandResult(original.index, request.id, original.content.bytes(), self.sink) catch
                        return error.RaftBatchWriteOutcomeUnknown;
                    _ = try outcome.requireSuccess();
                    return original.index;
                }
            }
            const plain = switch (action) {
                .mutation => |write| blk: {
                    if (!std.meta.eql(read.participant, try commands.transactionId(write.rows))) return error.InvalidTimelineVote;
                    try @import("../api/internal_batch_forwarding.zig").validateExternalVoteAdmission(write.rows, write.clock.physical);
                    const admitted = try runtime.DataServer.raftBatchRequestForActiveProtocol(write.rows, active, write.clock.physical);
                    break :blk try commands.proposeMutation(alloc, target, expected.proof, probe, now, prefix.cut.index, write.clock, admitted, current.observed.participant, write.decision);
                },
                .close => |physical| blk: {
                    if (read.participant != null) return error.InvalidTimelineVote;
                    const through = try admission.eligibleThrough(&read.fence, expected.proof, probe.binding, probe.progress, now, physical) orelse return error.ReadUnavailable;
                    break :blk try commands.encode(alloc, target, .{ .close = through }, null);
                },
            };
            defer alloc.free(plain);
            const bytes = if (identity) |request| try request_identity.addToBatch(alloc, request.digest, plain) else plain;
            defer if (identity != null) alloc.free(bytes);
            if (bytes.len > commands.max_bytes) return error.InvalidReplicatedBatch;
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            const random = entropy.interface();
            const id = if (identity) |request| request.id else random.int(u128) | 1;
            const index = chosen: {
                var gate = self.admitStatement(alloc, read, action, target) catch |err| return @import("statement_recovery.zig").beforeMountedProposal(err);
                defer gate.deinit();
                _ = try quorum.nextWait();
                var dispatched = false;
                break :chosen quorum.runTracked(.row, Peer.chooseAtPrefix, .{
                    self.peer, prefix, id, bytes, random, self.max_rounds,
                }, &dispatched) catch |err| switch (err) {
                    error.PrefixChanged => return err,
                    else => return if (dispatched) error.RaftBatchWriteOutcomeUnknown else err,
                };
            };
            // Apply may re-enter the write source. A chosen slot is never
            // reproposed to resolve local writer contention.
            while (true) {
                quorum.run(.row, Peer.applyThrough, .{ self.peer, index, self.sink, self.max_entries }) catch |err| switch (err) {
                    error.RaftApplyWriterUnavailable, error.StorageOwnerAdmissionPending => {
                        _ = quorum.nextWait() catch return error.RaftBatchWriteOutcomeUnknown;
                        self.peer.io.sleep(.fromMilliseconds(1), .awake) catch return error.RaftBatchWriteOutcomeUnknown;
                        continue;
                    },
                    else => return error.RaftBatchWriteOutcomeUnknown,
                };
                break;
            }
            const outcome = self.peer.commandResult(index, id, bytes, self.sink) catch return error.RaftBatchWriteOutcomeUnknown;
            _ = try outcome.requireSuccess();
            return index;
        }

        fn admitStatement(self: *Self, alloc: std.mem.Allocator, read: *const TableHost.StatementRead, action: TableHost.StatementAction, target: @import("statement_entry.zig").Target) !writes.ProvisionedTableWriteSource.RoutedWriteAdmission {
            // The local baseline can precede metadata publication. Require
            // the currently published route even on the first mutation.
            const source = &self.apply.write_source;
            const remaining = read.deadline_ns -| @import("antfly_platform").time.monotonicNs();
            if (remaining == 0) return error.DeadlineExceeded;
            const deadline = source.catalog.budget(null).nowNs() +| remaining;
            const rows = if (action == .mutation) action.mutation.rows else types.BatchRequest{};
            var gate = try source.acquireProposalAdmission(alloc, read.table, read.fence, deadline, read.cancellation, if (rows.transaction) |txn| switch (txn) {
                .begin => .begin,
                .resolve => .decision,
                else => .ordinary,
            } else .ordinary);
            errdefer gate.deinit();
            if (action == .mutation) {
                var routing = try catalog.authoritativeTableRoutingSnapshot(alloc, source.catalog, read.table, deadline) orelse return error.TopologyChanged;
                defer routing.deinit(alloc);
                try self.checkRouting(alloc, read.table, read.fence, &routing, rows, false, false);
                var verified = try self.preflightRows(alloc, rows, read.fence, routing.snapshot.value, deadline, read.cancellation) orelse return error.InvalidTimelineOwner;
                defer verified.deinit(alloc);
                var checked = target;
                checked.descriptor = verified.view();
                if (!std.meta.eql(try checked.admissionDigest(alloc), try target.admissionDigest(alloc))) return error.InvalidTimelineOwner;
            }
            try checkActive(source, read.fence, read.cancellation, deadline);
            return gate;
        }

        fn captureMountedStatement(ptr: *anyopaque, read: *const TableHost.StatementRead, captured: ?*Peer.AppliedPrefix) !TableHost.StatementCut {
            if (comptime !linked_storage) return error.StorageKernelOwnerUnavailable;
            const self: *Self = @ptrCast(@alignCast(ptr));
            const fence = read.fence;
            if (fence.statement_timeline == null) return error.MissingTimelineBaseline;
            const quorum = try self.statementWait(read);
            const Capture = struct {
                mount: *Self,
                request: *const TableHost.StatementRead,
                cut: TableHost.StatementCut = undefined,
                captured: ?*Peer.AppliedPrefix,

                pub fn open(c: *@This(), index: u64) !void {
                    const m = c.mount;
                    const req = c.request;
                    const prefix = try m.peer.appliedPrefixLocked(index);
                    const config = prefix.config;
                    if (!m.publicServing() or config.application != try m.binding.applicationId()) return error.WrongTableApplication;
                    const incarnation = config.incarnation orelse return error.ReadUnavailable;
                    if (!config.ordered_membership or !std.meta.eql(incarnation, m.binding.metadata_incarnation)) return error.InvalidTimelineOwner;
                    const observed = try req.owner.observeResidentStatement(config.group, req.table, req.descriptor, req.fence.statement_timeline.?.lineage, req.participant, req.deadline_ns);
                    const position = observed.progress.progress.position;
                    const ns = req.fence.route.identity_namespace;
                    if (index == 0 or position.index != index or position.term != config.epoch or
                        !observed.progress.binding.namespace.eql(.{ .table_id = ns.table_id, .shard_id = ns.shard_id, .range_id = ns.range_id })) return error.InvalidTimelinePosition;
                    if (c.captured) |out| out.* = prefix;
                    c.cut = .{ .proof = .{ .applied_index = index, .quepaxa = .{
                        .incarnation = incarnation,
                        .configuration = config.epoch,
                        .prefix = prefix.cut.hash,
                    } }, .observed = observed };
                }
            };
            var capture: Capture = .{ .mount = self, .request = read, .captured = captured };
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            // The quorum read may learn committed slots on a cold voter.
            // Let local apply obtain its writer outside the peer lock and
            // recapture the entire proof within the original read budget.
            const warm_deadline = @min(read.deadline_ns, @import("antfly_platform").time.monotonicNs() +| (quorum.clock.deadline_ns.? -| quorum.clock.nowNs()));
            while (true) {
                _ = quorum.run(.admission, Peer.readSnapshot, .{ self.peer, self.sink, entropy.interface(), self.max_entries, self.max_rounds, &capture }) catch |err| switch (err) {
                    error.StatementOwnerNotResident => {
                        _ = try quorum.nextWait();
                        try read.owner.warmStatementOwner(fence.route.group_id, read.table, read.descriptor, warm_deadline, read.cancellation);
                        continue;
                    },
                    error.RaftApplyWriterUnavailable, error.StorageOwnerAdmissionPending => {
                        _ = try quorum.nextWait();
                        try self.peer.io.sleep(.fromMilliseconds(1), .awake);
                        continue;
                    },
                    else => return err,
                };
                break;
            }
            return capture.cut;
        }

        fn observeMountedMerge(ptr: *anyopaque, a: std.mem.Allocator, table_name: []const u8, token: WorkToken, context: operation.RequestContext, inspect_transitions: bool, required_decoder: ?u16, retained: bool) !MergeReadCut {
            const self: *Self = @ptrCast(@alignCast(ptr));
            try context.ensureActive();
            if ((!retained and !self.publicServing()) or self.binding.native_first or self.binding.fk_reservation != null or
                self.binding.restore_binding != null or !std.mem.eql(u8, table_name, self.binding.table))
                return error.OnlineSourceScopeChanged;
            var quorum = self.workWait(context.cancellation);
            quorum.clock.deadline_ns = @min(quorum.clock.deadline_ns.?, quorum.clock.deadlineFrom(.{
                .deadline_ns = context.deadline_ns,
                .io = context.deadline_io,
            }) orelse quorum.clock.deadline_ns.?);
            if (required_decoder) |version| {
                quorum.run(.admission, Peer.requireDecoderVersion, .{ self.peer, version }) catch |err| return switch (err) {
                    error.CatalogRoutingSnapshotTimeout => error.DeadlineExceeded,
                    else => err,
                };
            }
            const Capture = struct {
                work: WorkObservation,
                token: WorkToken,
                alloc: std.mem.Allocator,
                inspect: bool,
                cut: MergeReadCut = undefined,

                pub fn open(capture: *@This(), index: u64) !void {
                    try capture.work.open(index);
                    const mount = capture.work.mount;
                    const current = try mount.requireLocalWork(capture.work);
                    if (!capture.token.equals(current)) return error.ShardWorkChanged;
                    capture.cut = .{ .configuration = current.configuration };
                    if (!capture.inspect) return;
                    const projection = mount.apply.topology_apply_store orelse return error.StorageKernelOwnerUnavailable;
                    const group = current.group;
                    capture.cut.ordinary_source = try projection.currentMergeSourceState(capture.alloc, group);
                    var split = try projection.observeSplitControl(capture.alloc, group);
                    defer split.deinit(capture.alloc);
                    capture.cut.split_active = split.state != null;
                    capture.cut.receiver_active = (try projection.observeMergeMembership(capture.alloc, group)).receiver != null;
                }
            };
            var capture: Capture = .{ .work = .{ .mount = self }, .token = token, .alloc = a, .inspect = inspect_transitions };
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            _ = quorum.run(.admission, Peer.readSnapshot, .{ self.peer, self.sink, entropy.interface(), self.max_entries, self.max_rounds, &capture }) catch |err| return switch (err) {
                error.CatalogRoutingSnapshotTimeout => error.DeadlineExceeded,
                else => err,
            };
            try context.ensureActive();
            return capture.cut;
        }

        fn observeMountedSplit(ptr: *anyopaque, a: std.mem.Allocator) !projection_wire.SplitControlObservation {
            if (comptime !linked_storage) return error.StorageKernelOwnerUnavailable;
            const self: *Self = @ptrCast(@alignCast(ptr));
            if (!self.publicServing()) return error.TopologyChanged;
            const projection = self.apply.topology_apply_store orelse return error.StorageKernelOwnerUnavailable;
            return projection.observeSplitControl(a, self.peer.log.config.group);
        }

        fn acquireMountedWork(ptr: *anyopaque, cancellation: types.CancellationToken, mode: TableHost.WorkMode) !WorkToken {
            const self: *Self = @ptrCast(@alignCast(ptr));
            return switch (mode) {
                .current => self.acquireWork(cancellation),
                .recover => self.acquireAvailableWork(cancellation),
            };
        }

        fn claimMountedWork(ptr: *anyopaque, expected_generation: u64, cancellation: types.CancellationToken) !WorkToken {
            const self: *Self = @ptrCast(@alignCast(ptr));
            return self.claimWork(expected_generation, cancellation);
        }

        fn batchMountedWork(ptr: *anyopaque, a: std.mem.Allocator, fence: metadata.CatalogRouteFence, table: []const u8, req: types.BatchRequest, cancellation: types.CancellationToken, token: WorkToken, receipt: ?*types.OrderedApplyReceipt, merge: ?*const merge_write.Admission) !void {
            const self: *Self = @ptrCast(@alignCast(ptr));
            if (req.sync_level == .propose) return error.ApplicationResultsUnavailable;
            try self.batchRouted(a, fence, table, req, cancellation, token, receipt, false, null, merge);
        }

        fn releaseMountedMerge(ptr: *anyopaque, a: std.mem.Allocator, table_name: []const u8, req: types.BatchRequest, token: WorkToken, merge: merge_write.Admission, context: operation.RequestContext) !void {
            if (comptime !linked_storage) return error.StorageKernelOwnerUnavailable;
            const self: *Self = @ptrCast(@alignCast(ptr));
            const group = self.peer.log.config.group;
            const state = merge.state;
            const transition = merge.placement.retained_merge orelse return error.OnlineSourceScopeChanged;
            if (self.binding.native_first or self.binding.fk_reservation != null or self.binding.restore_binding != null or
                !std.mem.eql(u8, table_name, self.binding.table) or merge.placement.node != self.peer.log.config.node or
                group != state.scope.fence.owner_group_id or transition != state.scope.fence.transition_id or
                state.phase != .release or merge.cancel) return error.OnlineSourceScopeChanged;
            try merge_write.validate(req, state, group);
            const command = req.online_source orelse return error.InvalidOnlineMergeCommand;
            if (command != .release and command != .reclaim) return error.InvalidOnlineMergeCommand;

            var quorum = self.workWait(context.cancellation);
            quorum.clock.deadline_ns = @min(quorum.clock.deadline_ns.?, quorum.clock.deadlineFrom(.{
                .deadline_ns = context.deadline_ns,
                .io = context.deadline_io,
            }) orelse quorum.clock.deadline_ns.?);
            const catalog_context: operation.RequestContext = .{
                .deadline_ns = quorum.clock.deadline_ns,
                .deadline_io = quorum.clock.io,
                .cancellation = context.cancellation,
            };
            const authority = self.split_authority orelse return error.UnsupportedTableCommand;
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            const random = entropy.interface();
            const source = self.apply.kernel_owner_source orelse return error.StorageKernelOwnerUnavailable;
            const projection = self.apply.topology_apply_store orelse return error.StorageKernelOwnerUnavailable;
            const required = @max(row_protocol, try runtime.DataServer.requiredRaftBatchProtocolVersion(a, req));
            while (true) {
                try context.ensureActive();
                const prefix = try quorum.run(.admission, ownedPredecessor, .{ self, token, random });
                var snapshot = (try authority.linearizableSnapshot(catalog_context)) orelse return error.CatalogRoutingUnavailable;
                defer authority.freeAdminSnapshot(&snapshot);
                const record = try merge_write.catalogRecord(&snapshot, merge.placement, group, transition);
                if (!@import("../metadata/online_merge.zig").retainedDonor(&snapshot, record) or !state.eql(record.online.?) or
                    !std.mem.eql(u8, record.table_contract.table_name, table_name)) return error.OnlineMergeRevisionChanged;
                const active = try projection.legacyBatchProtocolVersionForRequest(group);
                if (active < required or active > decoder_version) return error.UnsupportedRaftBatchProtocolVersion;
                var owner = try source.loadOnlineMergeMaintenanceDescriptor(a, group, table_name, state.scope);
                defer owner.deinit(a);
                const encoded = try self.encodeRows(a, req, required, owner.view());
                defer a.free(encoded);
                try self.peer.validateProposalSize(encoded.len);
                _ = quorum.run(.row, Peer.submitResultAfter, .{
                    self.peer, prefix, random.int(u128) | 1, encoded, random, self.max_rounds, self.sink, self.max_entries,
                }) catch |err| switch (err) {
                    error.PrefixChanged => continue,
                    else => return err,
                };
                return;
            }
        }

        pub fn batcher(self: *@This()) writes.RaftBatcher {
            return .{ .ptr = self, .vtable = &.{
                .batch_group = missingFence,
                .batch_group_local = missingFence,
                .batch_group_routed_with_cancellation = routed,
            } };
        }

        /// Attach to the provisioned read source and its storage owner for
        /// this group. A strong lookup needs a new quorum proof on each call.
        pub fn readSafetyBarrier(self: *@This()) ReadSafetyBarrier {
            return .{ .ptr = self, .vtable = &.{
                .wait_read_safe = waitReadSafe,
                .wait_read_safe_controlled = waitReadSafeControlled,
                .capture_frozen = captureFrozen,
                .validate_frozen = validateFrozen,
                .validate_retained = validateRetained,
            } };
        }

        fn captureFrozen(ptr: *anyopaque, group: u64) !ReadSafetyBarrier.FrozenProof {
            const self: *Self = @ptrCast(@alignCast(ptr));
            if (!self.publicServing()) return error.ReadUnavailable;
            const config = self.peer.log.config;
            if (group != config.group) return error.UnknownGroup;
            const replica_incarnation = config.incarnation orelse return error.ReadUnavailable;
            const prefix = try self.peer.captureFrozenPrefix(self.sink);
            return .{ .applied_index = prefix.index, .quepaxa = .{
                .incarnation = replica_incarnation,
                .configuration = config.epoch,
                .prefix = prefix.hash,
            } };
        }

        fn validateFrozen(ptr: *anyopaque, group: u64, proof: ReadSafetyBarrier.FrozenProof, deadline: ?u64, cancellation: types.CancellationToken) !void {
            const self: *Self = @ptrCast(@alignCast(ptr));
            if (!self.publicServing()) return error.ReadUnavailable;
            const config = self.peer.log.config;
            const cut = proof.quepaxa orelse return error.ReadUnavailable;
            if (group != config.group or proof.native != null or proof.incarnation != 0 or proof.term != 0 or
                cut.configuration != config.epoch or
                !std.meta.eql(config.incarnation, @as(?[32]u8, cut.incarnation))) return error.ReadUnavailable;
            try cancellation.check();
            const io = self.peer.io;
            const remaining = if (deadline) |end| end -| @import("antfly_platform").time.monotonicNs() else std.math.maxInt(u64);
            if (remaining == 0) return error.DeadlineExceeded;
            var clock = catalog.RoutingBudget.initIo(null, io);
            clock.deadline_ns = clock.nowNs() +| @min(remaining, 250 * std.time.ns_per_ms);
            const wait: ConsensusWait = .{ .io = io, .clock = clock, .cancellation = cancellation };
            const prefix: Peer.FrozenPrefix = .{ .index = proof.applied_index, .hash = cut.prefix };
            _ = wait.run(.admission, Peer.validateFrozenPrefix, .{ self.peer, self.sink, prefix }) catch |err| switch (err) {
                error.QuorumUnavailable, error.CatalogRoutingSnapshotTimeout, error.PreDispatchDecisionAdmissionUnavailable => return error.ReadUnavailable,
                else => return err,
            };
            if (comptime linked_storage) {
                const projection = self.apply.topology_apply_store orelse return error.StorageKernelOwnerUnavailable;
                var observed = try projection.observeSplitControl(self.peer.alloc, group);
                defer observed.deinit(self.peer.alloc);
                if (observed.terminal) |terminal| if (terminal.outcome == .finalized) {
                    const budget = self.apply.write_source.catalog.budget(null);
                    const catalog_deadline = budget.nowNs() +| (clock.deadline_ns.? -| clock.nowNs());
                    var routing = (try catalog.authoritativeTableRoutingSnapshot(self.peer.alloc, self.apply.write_source.catalog, self.binding.table, catalog_deadline)) orelse
                        return error.TopologyChanged;
                    defer routing.deinit(self.peer.alloc);
                    try self.requireFinalizedSourceRange(self.peer.alloc, &routing, observed);
                };
            }
        }

        fn validateRetained(ptr: *anyopaque, group: u64, proof: ReadSafetyBarrier.FrozenProof, deadline: ?u64, cancellation: types.CancellationToken) !void {
            const self: *Self = @ptrCast(@alignCast(ptr));
            if (!self.publicServing()) return error.SqlRelationOwnerChanged;
            const config = self.peer.log.config;
            const cut = proof.quepaxa orelse return error.SqlRelationOwnerChanged;
            if (group != config.group or proof.native != null or proof.incarnation != 0 or proof.term != 0 or
                cut.configuration != config.epoch or
                !std.meta.eql(config.incarnation, @as(?[32]u8, cut.incarnation))) return error.SqlRelationOwnerChanged;

            try cancellation.check();
            const io = self.peer.io;
            const remaining = if (deadline) |end| end -| @import("antfly_platform").time.monotonicNs() else std.math.maxInt(u64);
            if (remaining == 0) return error.DeadlineExceeded;
            var clock = catalog.RoutingBudget.initIo(null, io);
            clock.deadline_ns = clock.nowNs() +| @min(remaining, 250 * std.time.ns_per_ms);
            const wait: ConsensusWait = .{ .io = io, .clock = clock, .cancellation = cancellation };
            const prefix: Peer.FrozenPrefix = .{ .index = proof.applied_index, .hash = cut.prefix };
            const entropy: std.Random.IoSource = .{ .io = io };
            wait.run(.admission, Peer.validateRetainedPrefix, .{ self.peer, self.sink, prefix, entropy.interface(), self.max_entries, self.max_rounds }) catch |err| switch (err) {
                error.QuorumUnavailable, error.CatalogRoutingSnapshotTimeout, error.PreDispatchDecisionAdmissionUnavailable, error.PayloadUnavailable, error.ReadSlotUnavailable, error.ReadApplyBudgetExhausted, error.ProposalBudgetExhausted => return error.ReadUnavailable,
                error.ConfigurationSealed => return error.SqlRelationOwnerChanged,
                else => return err,
            };
        }

        fn waitReadSafe(ptr: *anyopaque, group: u64, ctx: []const u8) anyerror!void {
            return waitReadSafeControlled(ptr, group, ctx, .{});
        }

        fn waitReadSafeControlled(ptr: *anyopaque, group: u64, _: []const u8, controls: ReadSafetyBarrier.Controls) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (!self.publicServing()) return error.ReadUnavailable;
            if (group != self.peer.log.config.group) return error.UnknownGroup;
            if (self.peer.log.config.application != try self.binding.applicationId()) return error.WrongTableApplication;
            try controls.cancellation.check();
            if (controls.timeout_ms == 0) return error.Timeout;
            const io = self.peer.io;
            if (controls.timeout_ms == null and controls.cancellation.ptr == null)
                return self.proveRead(group, null, null);
            const deadline: ?std.Io.Clock.Timestamp = if (controls.timeout_ms) |ms|
                .fromNow(io, .{ .clock = .awake, .raw = .fromMilliseconds(ms) })
            else
                null;
            const catalog_deadline = if (controls.timeout_ms) |ms|
                self.apply.write_source.catalog.budget(null).nowNs() +| @as(u64, ms) * std.time.ns_per_ms
            else
                null;
            var done: std.Io.Event = .unset;
            var task = io.concurrent(proveRead, .{ self, group, catalog_deadline, &done }) catch
                return error.StorageReadTemporarilyUnavailable;
            defer task.cancel(io) catch {};
            while (true) {
                if (controls.cancellation.isCancelled()) return error.Canceled;
                if (deadline) |end| if (std.Io.Clock.Timestamp.now(io, .awake).compare(.gte, end)) return error.Timeout;
                if (done.isSet()) return task.await(io);
                // The completion event wakes ordinary reads immediately. Poll
                // only for externally owned cancellation tokens, on the caller.
                const until = if (controls.cancellation.ptr != null) blk: {
                    const poll = std.Io.Clock.Timestamp.fromNow(io, .{ .clock = .awake, .raw = .fromMilliseconds(10) });
                    break :blk if (deadline) |end| (if (end.compare(.lt, poll)) end else poll) else poll;
                } else deadline.?;
                done.waitTimeout(io, .{ .deadline = until }) catch |err| switch (err) {
                    error.Timeout => continue,
                    error.Canceled => return err,
                };
            }
        }

        fn proveRead(self: *@This(), group: u64, catalog_deadline: ?u64, done: ?*std.Io.Event) anyerror!void {
            defer if (done) |event| event.set(self.peer.io);
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            _ = self.peer.readBarrier(self.sink, entropy.interface(), self.max_entries, self.max_rounds) catch |err| switch (err) {
                error.NotLeader, error.QuorumUnavailable, error.ReadSlotUnavailable, error.PayloadUnavailable, error.ProposalBudgetExhausted, error.ReadApplyBudgetExhausted => return error.ReadUnavailable,
                // The compiled owner opens cold writers on its control worker.
                // Let the public read path retry with a fresh route and proof.
                error.RaftApplyWriterUnavailable, error.StorageOwnerAdmissionPending, error.ConcurrencyUnavailable => return error.StorageReadTemporarilyUnavailable,
                error.ConfigurationSealed => return error.TopologyChanged,
                else => return err,
            };
            var routing = (catalog.authoritativeTableRoutingSnapshot(self.peer.alloc, self.apply.write_source.catalog, self.binding.table, catalog_deadline) catch |err| switch (err) {
                // A metadata leadership change cannot authorize stale shard reads.
                error.NotLeader => return error.CatalogRoutingUnavailable,
                error.ConcurrencyUnavailable => return error.StorageReadTemporarilyUnavailable,
                else => return err,
            }) orelse return error.TopologyChanged;
            defer routing.deinit(self.peer.alloc);
            const snapshot = routing.snapshot.value;
            if (routing.table_id != self.binding.table_id or snapshot.metadata_group_id != self.binding.metadata_group or
                !std.meta.eql(snapshot.metadata_incarnation, @as(?metadata.MetadataClusterIncarnation, self.binding.metadata_incarnation))) return error.TopologyChanged;
            for (routing.ranges) |range| if (range.group_id == group and routing.execution == .raft) {
                if (comptime linked_storage) {
                    const projection = self.apply.topology_apply_store orelse return error.StorageKernelOwnerUnavailable;
                    var observed = try projection.observeSplitControl(self.peer.alloc, group);
                    defer observed.deinit(self.peer.alloc);
                    try self.requireFinalizedSourceRange(self.peer.alloc, &routing, observed);
                }
                return;
            };
            return error.TopologyChanged;
        }

        /// The old catalog can outlive the ordered source finalization.
        /// Require the catalog to describe the narrowed range before reading
        /// or admitting any ordinary command under that source's route.
        fn requireFinalizedSourceRange(self: *Self, a: std.mem.Allocator, routing: *const catalog.AuthoritativeTableRoutingSnapshot, observed: anytype) !void {
            const terminal = observed.terminal orelse return;
            if (terminal.outcome != .finalized) return;
            const group = self.peer.log.config.group;
            const projection = self.apply.topology_apply_store orelse return error.StorageKernelOwnerUnavailable;
            const projected = try projection.currentRange(a, group);
            defer a.free(projected.start);
            defer a.free(projected.end);
            const end = if (observed.state) |state| state.original_range_end else projected.end;
            for (routing.ranges) |range| {
                if (range.group_id == group and std.mem.eql(u8, range.start_key, projected.start) and
                    std.mem.eql(u8, range.end_key orelse "", end)) return;
            }
            return error.TopologyChanged;
        }

        const WorkObservation = struct {
            mount: *Self,
            prefix_only: bool = false,
            assignment: ?shard_work.Assignment = null,
            decision: u256 = 0,
            prefix: Peer.AppliedPrefix = undefined,

            pub fn open(capture: *WorkObservation, index: u64) !void {
                const self = capture.mount;
                const projection = self.apply.topology_apply_store orelse return error.StorageKernelOwnerUnavailable;
                const group = self.peer.log.config.group;
                capture.prefix = try self.peer.appliedPrefixLocked(index);
                capture.assignment = null;
                capture.decision = 0;
                if (capture.prefix_only) return;
                const assignment = (try projection.workAssignment(group)) orelse return;
                if (assignment.generation > index) return error.InvalidShardWorkClaim;
                const entry = (try self.peer.log.next(self.peer.alloc, assignment.generation - 1)) orelse return error.InvalidShardWorkClaim;
                defer entry.content.deinit(self.peer.alloc);
                if (entry.disposition != .execute or entry.slot.configuration != assignment.configuration or
                    !std.mem.eql(u8, entry.content.bytes(), &assignment.claim.encode()))
                    return error.InvalidShardWorkClaim;
                capture.assignment = assignment;
                capture.decision = entry.value;
            }
        };

        fn privateChild(ptr: *anyopaque, a: std.mem.Allocator, table: []const u8, catalog_incarnation: metadata.MetadataClusterIncarnation, bootstrap: InitialChildBootstrap, context: operation.RequestContext, mutation: ?InitialChildMutation) anyerror!u64 {
            if (comptime !linked_storage) return error.StorageKernelOwnerUnavailable;
            const self: *Self = @ptrCast(@alignCast(ptr));
            try context.ensureActive();
            try bootstrap.validate();
            const binding = self.binding;
            const proof = binding.fk_reservation orelse return error.InitialChildPublicationChanged;
            if (!std.mem.eql(u8, table, binding.table) or !std.meta.eql(catalog_incarnation, binding.metadata_incarnation) or
                proof.child_table_id != bootstrap.namespace.table_id or
                !std.mem.eql(u8, &proof.plan_id, &bootstrap.plan_id) or !std.mem.eql(u8, &proof.plan_digest, &bootstrap.plan_digest) or
                self.peer.log.config.application != try binding.applicationId()) return error.InitialChildPublicationChanged;
            const group = self.peer.log.config.group;
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            const random = entropy.interface();
            var quorum = self.workWait(context.cancellation);
            quorum.clock.deadline_ns = @min(quorum.clock.deadline_ns.?, quorum.clock.deadlineFrom(.{ .deadline_ns = context.deadline_ns, .io = context.deadline_io }) orelse std.math.maxInt(u64));
            const change = mutation orelse return quorum.run(.admission, Peer.readBarrier, .{ self.peer, self.sink, random, self.max_entries, self.max_rounds });
            const command = change.command;
            switch (command.action) {
                .provision_initial_child, .release_initial_child, .cancel_initial_child => {},
                else => return error.UnsupportedTableCommand,
            }
            if (command.fence.role != .child_generation_source or command.fence.owner_group_id != group or
                command.fence.peer_group_id != group or command.fence.transition_id != binding.table_id or
                command.fence.attempt != 1 or command.fence.admission_epoch != 1 or !command.fence.namespace.eql(bootstrap.namespace) or
                !std.mem.eql(u8, &command.fence.catalog_digest, &bootstrap.catalog_digest)) return error.InitialChildPublicationChanged;
            const source = self.apply.kernel_owner_source orelse return error.StorageKernelOwnerUnavailable;
            var owner = try source.loadInitialChildDescriptor(a, group, table, bootstrap);
            defer owner.deinit(a);
            const time: u64 = @intCast(@max(1, std.Io.Clock.real.now(self.peer.io).nanoseconds));
            const proposal = try runtime.DataServer.raftBatchRequestForActiveProtocol(.{ .relational_topology = command }, row_protocol, time);
            if (try runtime.DataServer.requiredRaftBatchProtocolVersion(a, proposal) > row_protocol) return error.UnsupportedRaftBatchProtocolVersion;
            const encoded = try runtime.DataServer.encodeAdmittedTableBatch(a, table, proposal, row_protocol, time, owner.view());
            defer a.free(encoded);
            try self.peer.validateProposalSize(encoded.len);

            const legacy_store = self.apply.topology_apply_store orelse return error.StorageKernelOwnerUnavailable;
            _ = try legacy_store.legacyBatchProtocolVersionForRequest(self.peer.log.config.group);
            var predecessor = change.predecessor;
            if (predecessor == 0) {
                const activation = try binding.activation(a);
                defer a.free(activation);
                predecessor = quorum.run(.admission, Peer.submitAfter, .{ self.peer, @as(u64, 0), @as(u128, 0), activation, random, self.max_rounds }) catch |err| switch (err) {
                    error.PrefixChanged => return error.GenerationAdmissionPending,
                    else => return err,
                };
            }
            return quorum.run(.row, Peer.submitResultAfter, .{ self.peer, predecessor, random.int(u128) | 1, encoded, random, self.max_rounds, self.sink, self.max_entries }) catch |err| switch (err) {
                error.PrefixChanged => error.GenerationAdmissionPending,
                else => err,
            };
        }

        fn writeSplitDestination(ptr: *anyopaque, a: std.mem.Allocator, batch: types.BatchRequest, context: operation.RequestContext, token: WorkToken) !u64 {
            if (comptime !linked_storage) return error.StorageKernelOwnerUnavailable;
            const self: *Self = @ptrCast(@alignCast(ptr));
            const binding = self.binding;
            const scope = binding.split_binding orelse return error.TopologyChanged;
            if (self.publicServing()) return error.TopologyChanged;
            const authority = self.split_authority orelse return error.CatalogRoutingUnavailable;
            const group = self.peer.log.config.group;
            const replication = batch.split_replication orelse return error.InvalidBatchRequest;
            if (scope.destination_group != group or replication.destination_group_id != group or
                replication.source_group_id != scope.reservation.source_group_id or
                replication.transition_id != scope.reservation.transition_id or replication.attempt_epoch != scope.reservation.attempt_epoch)
                return error.TopologyChanged;
            try context.ensureActive();

            const owner = self.apply.kernel_owner_source orelse return error.StorageKernelOwnerUnavailable;
            const source = &self.apply.write_source;
            const budget = source.catalog.budget(source.catalog.deadlineFrom(.{ .deadline_ns = context.deadline_ns, .io = context.deadline_io }));
            const deadline = @min(budget.deadline_ns orelse std.math.maxInt(u64), budget.nowNs() +| 5 * std.time.ns_per_s);
            var quorum = self.workWait(context.cancellation);
            quorum.clock.deadline_ns = quorum.clock.deadlineFrom(source.catalog.budget(deadline));
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            const random = entropy.interface();
            var prefix = try quorum.run(.admission, ownedPredecessor, .{ self, token, random });

            var snapshot = (try authority.linearizableSnapshot(.{ .deadline_ns = deadline, .deadline_io = budget.io, .cancellation = context.cancellation })) orelse
                return error.CatalogRoutingUnavailable;
            defer authority.freeAdminSnapshot(&snapshot);
            if (snapshot.peer_view or snapshot.planning_view or snapshot.status.metadata_group_id != binding.metadata_group or
                !std.meta.eql(snapshot.status.metadata_incarnation, @as(?metadata.MetadataClusterIncarnation, binding.metadata_incarnation))) return error.TopologyChanged;
            for (snapshot.ranges) |range| if (range.group_id == group) return error.TopologyChanged;
            const split = for (snapshot.split_transitions) |record| {
                if (record.destination_group_id == group and std.meta.eql(scope.reservation, placement.SplitReservation.fromRecord(record))) break record;
            } else return error.TopologyChanged;
            if (!placement.SplitReservation.allowsDestination(split)) return error.TopologyChanged;
            const contract = split.table_contract;
            try contract.validateForSplit();
            const table = catalog.findTableByName(snapshot.tables, binding.table) orelse return error.TopologyChanged;
            if (table.table_id != binding.table_id or table.storage.engine != .local or table.storage_migration != null or table.sql_persistence != null or
                contract.table_id != table.table_id or !std.mem.eql(u8, contract.table_name, table.name) or
                !std.mem.eql(u8, contract.schema_json, table.schema_json) or !std.mem.eql(u8, contract.read_schema_json, table.read_schema_json) or
                !std.mem.eql(u8, contract.indexes_json, table.indexes_json) or contract.integrity_protocol != .none or
                try runtime.DataServer.transitionHasCoordinatedConstraints(a, contract)) return error.TopologyChanged;
            const range: types.ByteRange = .{ .start = split.split_key orelse return error.TopologyChanged, .end = split.source_range_end orelse "" };
            if (!replication.identity_namespace.eql(.{
                .table_id = binding.table_id,
                .shard_id = contract.target_identity.shard_id,
                .range_id = contract.target_identity.range_id,
            })) return error.IdentityNamespaceMismatch;
            try validateSplitImport(batch, replication, split.phase, range);
            var descriptor = try owner.loadSplitDestinationDescriptor(a, group, contract, table.storage);
            defer descriptor.deinit(a);

            const projection = self.apply.topology_apply_store orelse return error.StorageKernelOwnerUnavailable;
            const active = try projection.legacyBatchProtocolVersionForRequest(group);
            const required = @max(row_protocol, try runtime.DataServer.requiredRaftBatchProtocolVersion(a, batch));
            if (required > protocol.batch_protocol_version) return error.UnsupportedRaftBatchProtocolVersion;
            const time: u64 = @intCast(@max(1, std.Io.Clock.real.now(self.peer.io).nanoseconds));
            const proposal = try runtime.DataServer.raftBatchRequestForActiveProtocol(batch, required, time);
            const encoded = try runtime.DataServer.encodeAdmittedTableBatch(a, binding.table, proposal, required, time, descriptor.view());
            defer a.free(encoded);
            try self.peer.validateProposalSize(encoded.len);
            const destination_protocol = @max(required, protocol.batch_split_destination_protocol_version);
            if (active < destination_protocol) {
                try quorum.run(.admission, Peer.requireDecoderVersion, .{ self.peer, destination_protocol });
                const barrier = try @import("raft_batch.zig").encodeProtocolBarrier(a, binding.table, destination_protocol);
                defer a.free(barrier);
                prefix = try quorum.run(.admission, Peer.submitAfter, .{ self.peer, prefix, random.int(u128) | 1, barrier, random, self.max_rounds });
            }
            if (self.publicServing()) return error.TopologyChanged;
            return quorum.run(.row, commitSplitImport, .{ self, prefix, random.int(u128) | 1, encoded, random });
        }

        fn commitSplitImport(self: *Self, prefix: u64, request_id: u128, encoded: []const u8, random: std.Random) !u64 {
            const index = try self.peer.submitAfter(prefix, request_id, encoded, random, self.max_rounds);
            while (true) {
                self.peer.applyThrough(index, self.sink, self.max_entries) catch |err| switch (err) {
                    error.RaftApplyWriterUnavailable, error.StorageOwnerAdmissionPending => {
                        try self.peer.io.sleep(.fromMilliseconds(1), .awake);
                        continue;
                    },
                    else => return err,
                };
                break;
            }
            return (try self.peer.commandResult(index, request_id, encoded, self.sink)).requireSuccess();
        }

        fn validateSplitImport(batch: types.BatchRequest, replication: types.SplitReplicationContext, phase: transition_state.TransitionPhase, range: types.ByteRange) !void {
            const expected: types.BatchRequest = .{
                .writes = batch.writes,
                .deletes = batch.deletes,
                .sync_level = .write,
                .split_replication = replication,
                .split_checkpoint = batch.split_checkpoint,
            };
            if (!std.meta.eql(batch, expected)) return error.InvalidBatchRequest;
            for (batch.writes) |row| {
                if (!range.contains(row.key) or row.prepared_domain != null or row.json_null_fields.len != 0) return error.InvalidBatchRequest;
            }
            for (batch.deletes) |key| if (!range.contains(key)) return error.InvalidBatchRequest;
            switch (replication.operation) {
                .bootstrap_chunk => {
                    if (phase != .bootstrap_peer or replication.bootstrap_sequence == null or replication.sequence != 0 or
                        replication.previous_sequence != null or batch.split_checkpoint != null or batch.writes.len == 0 or batch.deletes.len != 0)
                        return error.InvalidBatchRequest;
                },
                .delta => {
                    const previous = replication.previous_sequence orelse return error.InvalidBatchRequest;
                    if (!phase.allowsSplitReplay() or replication.bootstrap_sequence != null or
                        previous >= replication.sequence or batch.split_checkpoint != null) return error.InvalidBatchRequest;
                },
                .checkpoint => {
                    const checkpoint = batch.split_checkpoint orelse return error.InvalidBatchRequest;
                    if (batch.writes.len != 0 or batch.deletes.len != 0 or replication.previous_sequence != null or
                        checkpoint.kind == .source_ack or checkpoint.transition_id != replication.transition_id or
                        checkpoint.attempt_epoch != replication.attempt_epoch or checkpoint.source_group_id != replication.source_group_id or
                        checkpoint.destination_group_id != replication.destination_group_id or checkpoint.delta_sequence != replication.sequence or
                        !std.mem.eql(u8, checkpoint.range_start, range.start) or !std.mem.eql(u8, checkpoint.range_end, range.end))
                        return error.InvalidBatchRequest;
                    if (replication.bootstrap_sequence) |sequence| {
                        if (phase != .bootstrap_peer or sequence != replication.sequence) return error.InvalidBatchRequest;
                    } else if (checkpoint.kind == .destination_begin or checkpoint.history_policy != null or
                        !phase.allowsSplitReplay()) return error.InvalidBatchRequest;
                    if (checkpoint.kind == .destination_begin and checkpoint.history_policy != null) return error.InvalidBatchRequest;
                },
            }
        }

        fn restoreControl(ptr: *anyopaque, a: std.mem.Allocator, table: []const u8, mutation: ?RestoreMutation, owner: OwnerDescriptor, context: operation.RequestContext) anyerror!u64 {
            const self: *Self = @ptrCast(@alignCast(ptr));
            try context.ensureActive();
            const binding = self.binding.restore_binding orelse return error.RestoreStagingScopeChanged;
            if (!std.mem.eql(u8, table, self.binding.table) or self.peer.log.config.group != binding.target.shard_id or
                self.peer.log.config.application != try self.binding.applicationId() or
                !owner.identity.eql(.{ .table_id = binding.target.table_id, .shard_id = binding.target.shard_id, .range_id = binding.target.range_id }) or owner.sql_persistence != null or
                owner.restore_bootstrap_json.len == 0) return error.RestoreStagingScopeChanged;
            const bootstrap = try std.json.parseFromSlice(restore.OwnerBootstrap, a, owner.restore_bootstrap_json, .{});
            defer bootstrap.deinit();
            try bootstrap.value.validate();
            if (!std.mem.eql(u8, bootstrap.value.table_name, table) or !std.meta.eql(binding, try RestoreBinding.fromScope(bootstrap.value.scope)))
                return error.RestoreStagingScopeChanged;
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            const random = entropy.interface();
            var quorum = self.workWait(context.cancellation);
            quorum.clock.deadline_ns = @min(quorum.clock.deadline_ns.?, quorum.clock.deadlineFrom(.{ .deadline_ns = context.deadline_ns, .io = context.deadline_io }) orelse std.math.maxInt(u64));
            const change = mutation orelse return quorum.run(.admission, Peer.readBarrier, .{ self.peer, self.sink, random, self.max_entries, self.max_rounds });
            const admitted = try binding.requireBatch(change.batch);
            if (try runtime.DataServer.requiredRaftBatchProtocolVersion(a, admitted) > restore_protocol)
                return error.UnsupportedRaftBatchProtocolVersion;
            const now: u64 = @intCast(@max(1, std.Io.Clock.real.now(self.peer.io).nanoseconds));
            const proposal = try runtime.DataServer.raftBatchRequestForActiveProtocol(admitted, restore_protocol, now);
            const encoded = try runtime.DataServer.encodeAdmittedTableBatch(a, table, proposal, restore_protocol, now, owner);
            defer a.free(encoded);
            try self.peer.validateProposalSize(encoded.len);

            const legacy_store = self.apply.topology_apply_store orelse return error.StorageKernelOwnerUnavailable;
            _ = try legacy_store.legacyBatchProtocolVersionForRequest(self.peer.log.config.group);
            var predecessor = change.predecessor;
            if (predecessor == 0) {
                const activation = try self.binding.activation(a);
                defer a.free(activation);
                predecessor = quorum.run(.admission, Peer.submitAfter, .{ self.peer, @as(u64, 0), @as(u128, 0), activation, random, self.max_rounds }) catch |err| switch (err) {
                    error.PrefixChanged => return error.RestoreStagingProgressChanged,
                    else => return err,
                };
            }
            // A competing worker can move the cursor between preparation
            // and submission. Re-prepare from the current owner on retry.
            return quorum.run(.row, Peer.submitResultAfter, .{ self.peer, predecessor, random.int(u128) | 1, encoded, random, self.max_rounds, self.sink, self.max_entries }) catch |err| switch (err) {
                error.PrefixChanged => error.RestoreStagingProgressChanged,
                else => err,
            };
        }

        fn workWait(self: *@This(), cancellation: types.CancellationToken) ConsensusWait {
            var clock = catalog.RoutingBudget.initIo(null, self.peer.io);
            clock.deadline_ns = clock.nowNs() +| 5 * std.time.ns_per_s;
            return .{ .io = self.peer.io, .clock = clock, .cancellation = cancellation };
        }

        fn observeWork(self: *@This(), observation: *WorkObservation, random: std.Random) !u64 {
            while (true) {
                // A returning voter may need its storage owner opened before
                // it can apply the prefix that authorizes the assignment.
                return self.peer.readSnapshot(self.sink, random, self.max_entries, self.max_rounds, observation) catch |err| switch (err) {
                    error.RaftApplyWriterUnavailable, error.StorageOwnerAdmissionPending => {
                        try self.peer.io.sleep(.fromMilliseconds(1), .awake);
                        continue;
                    },
                    else => return err,
                };
            }
        }

        pub fn acquireWork(self: *@This(), cancellation: types.CancellationToken) !WorkToken {
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            var observation: WorkObservation = .{ .mount = self };
            _ = try self.workWait(cancellation).run(.admission, observeWork, .{ self, &observation, entropy.interface() });
            return self.requireLocalWork(observation);
        }

        fn acquireAvailableWork(self: *Self, cancellation: types.CancellationToken) !WorkToken {
            return self.acquireAvailableWorkWithin(self.workWait(cancellation));
        }

        fn acquireAvailableWorkWithin(self: *Self, quorum: ConsensusWait) !WorkToken {
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            var observation: WorkObservation = .{ .mount = self };
            _ = try quorum.run(.admission, observeWork, .{ self, &observation, entropy.interface() });
            const assignment = observation.assignment orelse return self.claimWorkWithin(0, quorum);
            const owner = assignment.token(self.peer.log.config, observation.decision) orelse
                return self.claimWorkWithin(assignment.generation, quorum);
            if (owner.node == self.peer.log.config.node) return owner;

            // One caller samples a remote holder and attempts its takeover.
            // This mutex is independent of the RPC and storage locks.
            if (!self.work_probe_mutex.tryLock()) return error.ShardWorkChanged;
            defer self.work_probe_mutex.unlock(self.peer.io);
            const started_ns = std.Io.Clock.now(.awake, self.peer.io).nanoseconds;
            const previous: ?WorkProbe = if (self.work_probe) |last| relevant: {
                if (!last.owner.equals(owner)) break :relevant null;
                const elapsed = started_ns -| last.checked_ns;
                if (elapsed < WorkProbe.interval_ns) return error.ShardWorkChanged;
                break :relevant if (elapsed < WorkProbe.max_gap_ns) last else null;
            } else null;

            const healthy = if (quorum.run(.admission, Peer.probeVoter, .{ self.peer, owner.node })) |_| true else |err| switch (err) {
                error.Canceled, error.OutOfMemory, error.UnknownVoter, error.CatalogRoutingSnapshotTimeout, error.PreDispatchDecisionAdmissionUnavailable => return err,
                else => false,
            };
            const checked_ns = std.Io.Clock.now(.awake, self.peer.io).nanoseconds;
            const since_ns = if (previous) |last| last.unavailable_since_ns orelse checked_ns else checked_ns;
            self.work_probe = .{
                .owner = owner,
                .checked_ns = checked_ns,
                .unavailable_since_ns = if (healthy) null else since_ns,
            };
            if (healthy or checked_ns -| since_ns < WorkProbe.grace_ns) return error.ShardWorkChanged;

            // A probe supplies scheduling evidence. The second quorum read
            // and conditional proposal below must still authorize the same
            // predecessor. No probe or elapsed interval authorizes writes.
            return self.claimWorkWithin(owner.generation, quorum);
        }

        /// The caller's scheduler chooses when to take over. Repeating a claim
        /// against its original predecessor recovers the installed assignment.
        pub fn claimWork(self: *@This(), expected_generation: u64, cancellation: types.CancellationToken) !WorkToken {
            return self.claimWorkWithin(expected_generation, self.workWait(cancellation));
        }

        fn claimWorkWithin(self: *Self, expected_generation: u64, quorum: ConsensusWait) !WorkToken {
            if (self.peer.log.config.application != try self.binding.applicationId()) return error.WrongTableApplication;
            const config = self.peer.log.config;
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            const random = entropy.interface();
            var observation: WorkObservation = .{ .mount = self };
            const prefix = try quorum.run(.admission, observeWork, .{ self, &observation, random });
            if (prefix == 0) {
                if (expected_generation != 0) return error.ShardWorkChanged;
                const barrier = try self.binding.activation(self.peer.alloc);
                defer self.peer.alloc.free(barrier);
                if (quorum.run(.admission, Peer.submitAfter, .{ self.peer, prefix, @as(u128, 0), barrier, random, self.max_rounds })) |_| {} else |err| {
                    if (err != error.PrefixChanged) return err;
                }
                _ = try quorum.run(.admission, observeWork, .{ self, &observation, random });
            }
            const previous = if (observation.assignment) |assignment| assignment.generation else 0;
            if (observation.assignment) |assignment| {
                if (assignment.claim.previous == expected_generation and assignment.claim.node == config.node)
                    if (assignment.token(config, observation.decision)) |token| return token;
            }
            if (expected_generation != previous) return error.ShardWorkChanged;
            // Already decided claims can be observed after a drain. A new
            // legacy claim must not take the next position from installation.
            const projection = self.apply.topology_apply_store orelse return error.StorageKernelOwnerUnavailable;
            _ = try projection.legacyBatchProtocolVersionForRequest(config.group);
            const claim = shard_work.Claim{ .previous = previous, .node = config.node };
            const command = claim.encode();
            const request_id = random.int(u128) | 1;
            const applied = quorum.run(.admission, Peer.submitAtPrefix, .{
                self.peer, observation.prefix, request_id, &command, random, self.max_rounds, self.sink, self.max_entries,
            }) catch |err| switch (err) {
                error.PrefixChanged => return error.ShardWorkChanged,
                else => return err,
            };
            _ = try quorum.run(.admission, observeWork, .{ self, &observation, random });
            const token = try self.requireLocalWork(observation);
            if (token.generation != applied.cut.index) return error.ShardWorkChanged;
            return token;
        }

        fn requireLocalWork(self: *@This(), observation: WorkObservation) !WorkToken {
            const holder = observation.assignment orelse return error.ShardWorkChanged;
            const token = holder.token(self.peer.log.config, observation.decision) orelse return error.ShardWorkChanged;
            if (token.node != self.peer.log.config.node) return error.ShardWorkChanged;
            return token;
        }

        fn ownedPredecessor(self: *@This(), token: WorkToken, random: std.Random) !u64 {
            var observation: WorkObservation = .{ .mount = self };
            const index = try self.observeWork(&observation, random);
            if (!token.equals(try self.requireLocalWork(observation))) return error.ShardWorkChanged;
            return index;
        }

        fn routed(ptr: *anyopaque, a: std.mem.Allocator, fence: metadata.CatalogRouteFence, table: []const u8, incoming: types.BatchRequest, cancellation: types.CancellationToken) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.batchRouted(a, fence, table, incoming, cancellation, null, null, false, null, null);
        }

        pub fn controlReturnSource(ptr: *anyopaque, a: std.mem.Allocator, table: []const u8, command: return_source.Command, context: operation.RequestContext) anyerror![]u8 {
            const self: *Self = @ptrCast(@alignCast(ptr));
            if (comptime !@hasDecl(Sink, "prepareRaftReturnSnapshot")) return error.UnsupportedOperation;
            if (!std.mem.eql(u8, self.binding.table, table) or self.binding.fk_reservation != null or self.binding.native_first or self.binding.split_binding != null)
                return error.WrongReplicaPlacement;
            if (!self.return_source_mutex.tryLock()) return error.RaftReturnSourceBusy;
            defer self.return_source_mutex.unlock(self.peer.io);
            return return_source.execute(a, self.peer, self.sink, command, context);
        }

        fn batchIdentified(ptr: *anyopaque, a: std.mem.Allocator, fence: metadata.CatalogRouteFence, table: []const u8, incoming: types.BatchRequest, cancellation: types.CancellationToken, id: u128) anyerror!void {
            const self: *Self = @ptrCast(@alignCast(ptr));
            if (id == 0) return error.InvalidRequestIdentity;
            var req = incoming;
            req.seed_report = null;
            try requireRows(req);
            if (req.sync_level != .write) return error.UnsupportedWriteGuarantee;
            const fingerprint = blk: {
                const canonical = try @import("raft_batch.zig").encodeIdentifiedRows(a, table, req);
                defer a.free(canonical);
                break :blk request_identity.digest(canonical);
            };
            const identity: RequestIdentity = .{ .id = id, .digest = fingerprint };
            return self.batchRouted(a, fence, table, req, cancellation, null, null, false, identity, null);
        }

        pub fn batchOwned(self: *@This(), a: std.mem.Allocator, fence: metadata.CatalogRouteFence, table: []const u8, incoming: types.BatchRequest, cancellation: types.CancellationToken, token: WorkToken) !void {
            if (incoming.sync_level == .propose) return error.ApplicationResultsUnavailable;
            return self.batchRouted(a, fence, table, incoming, cancellation, token, null, false, null, null);
        }

        fn parentGeneration(ptr: *anyopaque, a: std.mem.Allocator, fence: metadata.CatalogRouteFence, table: []const u8, command: TopologyCommand, cancellation: types.CancellationToken) anyerror!void {
            const self: *Self = @ptrCast(@alignCast(ptr));
            try validateParentGeneration(command);
            return self.batchRouted(a, fence, table, .{ .relational_topology = command }, cancellation, null, null, true, null, null);
        }

        fn validateTransaction(self: *Self, req: types.BatchRequest, fence: metadata.CatalogRouteFence, allow_cleanup: bool) !void {
            const txn = req.transaction orelse return error.UnsupportedTableCommand;
            if (self.binding.native_first or req.restore_staging_scope != null or req.commit_requires == .direct_enrichments)
                return error.UnsupportedTableCommand;
            // Phase-two delivery can acknowledge consensus before local
            // application. The coordinator keeps the participant enlisted
            // until recovery confirms application at write level.
            if (req.sync_level == .propose and txn != .resolve) return error.UnsupportedTableCommand;
            switch (txn) {
                .begin => |begin| if (begin.topology_epoch != fence.topology_epoch) return error.TopologyChanged,
                .prepare => |prepare| if (prepare.topology_epoch != fence.topology_epoch) return error.TopologyChanged,
                .resolve, .acknowledge, .acknowledge_many => {},
                .cleanup => if (!allow_cleanup or req.sync_level != .write) return error.ShardWorkChanged,
                else => return error.UnsupportedTableCommand,
            }
        }

        fn batchRouted(self: *@This(), a: std.mem.Allocator, fence: metadata.CatalogRouteFence, table: []const u8, incoming: types.BatchRequest, cancellation: types.CancellationToken, work_token: ?WorkToken, proposal_receipt: ?*types.OrderedApplyReceipt, parent_generation: bool, identity: ?RequestIdentity, merge: ?*const merge_write.Admission) !void {
            if (!self.publicServing()) return error.UnsupportedTableCommand;
            // Public ingress attaches this local callback even to an ordinary
            // insert. This profile admits no prepared seed packets to report.
            var req = incoming;
            req.seed_report = null;
            if (self.peer.log.config.application != try self.binding.applicationId()) return error.WrongTableApplication;
            const group = self.peer.log.config.group;
            // Never acknowledge an unstamped mutation under an activated
            // route. The replicated execution tag is common to both drivers.
            if (fence.statement_timeline != null or fence.route.execution != .raft or fence.route.group_id != group or fence.table_id != self.binding.table_id or
                fence.metadata_group_id != self.binding.metadata_group or
                !std.meta.eql(fence.metadata_incarnation, @as(?metadata.MetadataClusterIncarnation, self.binding.metadata_incarnation)) or
                !std.mem.eql(u8, self.binding.table, table)) return error.TopologyChanged;
            if (merge) |private| {
                if (self.split_authority == null or self.binding.native_first or self.binding.fk_reservation != null or
                    self.binding.restore_binding != null or work_token == null or proposal_receipt != null or identity != null or
                    fence.protocol == metadata.CatalogRouteFence.decision_protocol) return error.UnsupportedTableCommand;
                try merge_write.validate(req, private.state, group);
            } else if (req.split_transition) |command| {
                if (self.split_authority == null or self.binding.native_first or self.binding.fk_reservation != null or
                    self.binding.restore_binding != null or work_token == null or proposal_receipt != null or identity != null or
                    fence.protocol == metadata.CatalogRouteFence.decision_protocol or
                    !std.meta.eql(req, types.BatchRequest{ .split_transition = command, .sync_level = .write }))
                    return error.UnsupportedTableCommand;
            } else if (req.split_checkpoint) |ack| {
                if (self.split_authority == null or self.binding.native_first or self.binding.fk_reservation != null or
                    self.binding.restore_binding != null or work_token == null or proposal_receipt != null or identity != null or
                    fence.protocol == metadata.CatalogRouteFence.decision_protocol or ack.kind != .source_ack or
                    ack.source_group_id != group or ack.range_start.len != 0 or ack.range_end.len != 0 or ack.history_policy != null or
                    !std.meta.eql(req, types.BatchRequest{ .sync_level = .write, .split_checkpoint = ack })) return error.UnsupportedTableCommand;
            } else if (req.row_policy_publication != null or req.row_policy_install_bundle.len != 0) {
                if (self.binding.native_first or work_token != null or identity != null or parent_generation) return error.UnsupportedTableCommand;
                try validatePolicyControl(req, fence);
            } else if (req.sql_lock) |command| {
                if (self.binding.native_first or self.sql_lock_authorizer == null or req.sync_level != .write or
                    work_token != null or identity != null or command.native_control != null) return error.UnsupportedTableCommand;
                try sql_locks.validateBatch(req);
                try validateSqlLockRoute(command, fence);
            } else if (req.activate_range_tracking) {
                if (self.binding.native_first or req.sync_level != .write) return error.UnsupportedTableCommand;
                try local.storage_range_protection.validateRequest(req);
            } else if (artifactNamespace(req)) |namespace| {
                if (work_token == null or self.binding.native_first or req.sync_level != .write) return error.UnsupportedTableCommand;
                const expected = fence.route.identity_namespace;
                if (!local.storage_db_artifact_publication.namespaceFromBytes(namespace).eql(.{
                    .table_id = expected.table_id,
                    .shard_id = expected.shard_id,
                    .range_id = expected.range_id,
                })) return error.IdentityNamespaceMismatch;
                try validateArtifactCommand(a, req);
            } else if (req.relational_topology) |control| {
                if (self.binding.native_first) return error.UnsupportedTableCommand;
                if (control.fence.role == .backup_snapshot) {
                    if (req.sync_level != .write or work_token != null or identity != null)
                        return error.UnsupportedTableCommand;
                    try local.storage_db_relational_integrity_topology_contract.validateBackupControlBatch(req);
                } else if (!parent_generation) try validateRetirementControl(req);
                if (control.fence.role == .document_retirement_source and work_token == null) return error.ShardWorkChanged;
                if (control.fence.owner_group_id != group or !control.fence.namespace.eql(.{
                    .table_id = fence.table_id,
                    .shard_id = fence.route.identity_namespace.shard_id,
                    .range_id = fence.route.identity_namespace.range_id,
                })) return error.IdentityNamespaceMismatch;
            } else if (req.transaction != null) {
                try self.validateTransaction(req, fence, work_token != null);
            } else try requireRows(req);
            const minimum = try runtime.DataServer.requiredRaftBatchProtocolVersion(a, req);
            const required_protocol = if (merge != null) @max(row_protocol, minimum) else writeProtocol(req);
            if (required_protocol > row_decoder_version or minimum > required_protocol)
                return error.UnsupportedRaftBatchProtocolVersion;
            if (req.sync_level != .propose and !self.sink.supportsCommandResults()) return error.ApplicationResultsUnavailable;

            const source = &self.apply.write_source;
            const deadline = source.catalog.routeFenceDeadline(fence) orelse source.catalog.budget(null).nowNs() +| 5 * std.time.ns_per_s;
            var clock = catalog.RoutingBudget.initIo(null, self.peer.io);
            clock.deadline_ns = clock.deadlineFrom(source.catalog.budget(deadline));
            clock.cancellation = fence.admission_cancellation;
            const quorum = ConsensusWait{ .io = self.peer.io, .clock = clock, .cancellation = cancellation };

            {
                var waiter: WriteQueue.Waiter = .{ .work = .{ .req = req, .fence = fence, .deadline = deadline, .quorum = quorum, .work_token = work_token, .proposal_receipt = proposal_receipt, .identity = identity, .merge = merge } };
                if (!try self.write_queue.acquire(&waiter)) return;
                defer self.write_queue.release(self.peer.io);
                try self.submitQueuedRows(a, table, waiter.work);
            }
            if (req.sync_level == .propose or req.sync_level == .write) return;
            if (comptime linked_storage) {
                const owner = self.apply.kernel_owner_source orelse return error.RaftBatchWriteOutcomeUnknown;
                owner.waitForCurrentSyncGroupLocalWithCancellation(group, table, req.sync_level, cancellation) catch |err| return visibilityError(err);
                source.publishStorageOwnerRuntimeStatusChange(a, group, table);
            } else source.syncReplicatedBatchGroupLocalWithCancellation(a, group, table, req.sync_level, cancellation) catch |err| return visibilityError(err);
        }

        fn submitQueuedRows(self: *@This(), a: std.mem.Allocator, table: []const u8, first: QueuedRows) !void {
            var batch = RowBatch.init(first);
            self.write_queue.collect(self.peer.io, &batch, @min(self.max_local_batch, RowBatch.capacity));
            if (batch.count == 0) return self.submitRows(a, table, first, null);

            // The owner borrowed other callers' work. Their deadlines bound
            // the shared submission even if this owner's task is canceled.
            const protection = self.peer.io.swapCancelProtection(.blocked);
            defer _ = self.peer.io.swapCancelProtection(protection);
            var may_have_effects = false;
            const shared = self.submitRows(a, table, batch.combined(), &may_have_effects);
            if (shared) |_| {
                for (batch.followers[0..batch.count]) |waiter| self.write_queue.complete(self.peer.io, waiter, null);
            } else |_| {
                if (may_have_effects) {
                    for (batch.followers[0..batch.count]) |waiter| self.write_queue.complete(self.peer.io, waiter, error.RaftBatchWriteOutcomeUnknown);
                    return error.RaftBatchWriteOutcomeUnknown;
                }
                // Retry each original route and budget after a known
                // pre-dispatch failure or a durable rejection with no effects.
                const first_result = self.submitRows(a, table, first, null);
                for (batch.followers[0..batch.count]) |waiter| {
                    const result = self.submitRows(a, table, waiter.work, null);
                    self.write_queue.complete(self.peer.io, waiter, if (result) |_| null else |err| err);
                }
                return first_result;
            }
        }

        fn submitRows(self: *@This(), a: std.mem.Allocator, table: []const u8, work: QueuedRows, may_have_effects: ?*bool) !void {
            const fence = work.fence;
            const deadline = work.deadline;
            const quorum = work.quorum;
            const shared = may_have_effects != null;
            // A member may disconnect after the batch enters consensus.
            // Keep resolving the shared command for the other members within
            // the earliest deadline picked at admission.
            var proposal_wait = quorum;
            if (shared) proposal_wait.cancellation = .none;
            const group = self.peer.log.config.group;
            const source = &self.apply.write_source;
            const cancellation = quorum.cancellation;
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            const random = entropy.interface();
            const id = if (work.identity) |identity| identity.id else blk: {
                var random_id: u128 = 0;
                while (random_id == 0) try self.peer.io.randomSecure(std.mem.asBytes(&random_id));
                break :blk random_id;
            };
            const barrier = try self.binding.activation(a);
            defer a.free(barrier);
            // An identified retry may have committed on another voter. Repair
            // before deciding whether to execute its batch or return its result.
            var repair_prefix = work.identity != null;
            while (true) {
                try checkActive(source, fence, cancellation, deadline);
                const candidate = if (repair_prefix or work.work_token != null) null else self.peer.locallyAppliedPredecessor(self.sink) catch |err| switch (@as(anyerror, err)) {
                    error.RaftApplyWriterUnavailable, error.StorageOwnerAdmissionPending => null,
                    else => return err,
                };
                const observed = if (work.work_token) |token|
                    quorum.run(.admission, ownedPredecessor, .{ self, token, random })
                else if (candidate) |prefix|
                    @as(anyerror!u64, prefix)
                else
                    quorum.run(.admission, Peer.readBarrier, .{ self.peer, self.sink, random, self.max_entries, self.max_rounds });
                const prefix = observed catch |err| switch (err) {
                    error.RaftApplyWriterUnavailable, error.StorageOwnerAdmissionPending => {
                        try self.peer.io.sleep(.fromMilliseconds(1), .awake);
                        continue;
                    },
                    // The caller's row has not been dispatched. Reconcile a
                    // cold quorum within the original admission budget.
                    error.QuorumUnavailable, error.ReadSlotUnavailable, error.PayloadUnavailable, error.ConcurrencyUnavailable => {
                        try self.peer.io.sleep(.fromMilliseconds(25), .awake);
                        continue;
                    },
                    error.ProposalBudgetExhausted, error.ReadApplyBudgetExhausted => return error.StorageReadTemporarilyUnavailable,
                    error.ConfigurationSealed => return error.TopologyChanged,
                    else => return err,
                };
                var req = work.req;
                var lock_arena = std.heap.ArenaAllocator.init(a);
                defer lock_arena.deinit();
                if (req.sql_lock) |command| {
                    // Obtain live authority after observing this prefix. A
                    // losing append loops and obtains authority for the new
                    // prefix before the next conditional proposal.
                    const authorizer = self.sql_lock_authorizer orelse return error.UnsupportedTableCommand;
                    const checked = try authorizer.check(authorizer.ptr, lock_arena.allocator(), group, table, command, .{
                        .deadline_ns = fence.admission_deadline_ns,
                        .deadline_io = fence.admission_deadline_io,
                        .cancellation = cancellation,
                    });
                    try validateSqlLockRoute(checked, fence);
                    req.sql_lock = checked;
                }
                // Hold the local structural admission only through the chosen
                // position. Local application may itself acquire storage gates.
                var encoded: []u8 = undefined;
                const index = blk: {
                    const decision = fence.protocol == metadata.CatalogRouteFence.decision_protocol;
                    var admission = try source.acquireProposalAdmission(a, table, fence, deadline, cancellation, if (decision) .decision else .ordinary);
                    defer admission.deinit();
                    var routing = (try catalog.authoritativeTableRoutingSnapshot(a, source.catalog, table, deadline)) orelse return error.TopologyChanged;
                    defer routing.deinit(a);
                    try self.checkRouting(a, table, fence, &routing, req, shared, work.merge != null);
                    if (work.merge) |private| try self.checkMergeAuthority(fence, &routing, req, private, deadline, cancellation);
                    var owner = try self.preflightRows(a, req, fence, routing.snapshot.value, deadline, cancellation);
                    defer if (owner) |*value| value.deinit(a);
                    if (work.identity) |identity| {
                        if (try self.peer.committedRequest(a, identity.id)) |original| {
                            defer original.content.deinit(a);
                            if (original.index > prefix) continue;
                            if (!std.meta.eql(try request_identity.fromAdmitted(original.content.bytes()), @as(?request_identity.Digest, identity.digest)))
                                return error.RequestConflict;
                            // The quorum read has already applied the original
                            // command through the same durable result sink.
                            const result = self.peer.commandResult(original.index, id, original.content.bytes(), self.sink) catch
                                return error.RaftBatchWriteOutcomeUnknown;
                            _ = try result.requireSuccess();
                            return;
                        }
                    }
                    const projection = self.apply.topology_apply_store orelse return error.StorageKernelOwnerUnavailable;
                    if (prefix == 0) {
                        // Every voter in this application understands this exact row
                        // profile. Persist the shared projection floor first so a
                        // cold follower enforces it before executing a producer row.
                        try checkActive(source, fence, cancellation, deadline);
                        _ = quorum.run(.admission, Peer.submitAfter, .{ self.peer, @as(u64, 0), @as(u128, 0), barrier, random, self.max_rounds }) catch |err| {
                            switch (err) {
                                error.PrefixChanged => continue,
                                error.QuorumUnavailable, error.ProposalBudgetExhausted => return error.StorageReadTemporarilyUnavailable,
                                error.ConfigurationSealed => return error.TopologyChanged,
                                else => return err,
                            }
                        };
                        continue;
                    }
                    {
                        try self.peer.mutex.lock(self.peer.io);
                        defer self.peer.mutex.unlock(self.peer.io);
                        const activation = try self.peer.log.receipt(0, @TypeOf(self.peer.log.*).digest(0, barrier));
                        if (activation != 1) return error.WrongTableApplication;
                    }
                    const active = try projection.legacyBatchProtocolVersionForRequest(group);
                    if (active < row_protocol or active > decoder_version) return error.UnsupportedRaftBatchProtocolVersion;
                    const required = if (work.merge != null) @max(row_protocol, try runtime.DataServer.requiredRaftBatchProtocolVersion(a, req)) else writeProtocol(req);
                    // Consult the local projection of the prefix that will
                    // authorize the slot. The receiver may copy into a wider
                    // physical range before metadata publishes it.
                    {
                        var arena = std.heap.ArenaAllocator.init(a);
                        defer arena.deinit();
                        const temp = arena.allocator();
                        if (req.split_transition == null and req.split_checkpoint == null) {
                            var split_control = try projection.observeSplitControl(temp, group);
                            defer split_control.deinit(temp);
                            if (split_control.state != null) return error.TopologyChanged;
                            try self.requireFinalizedSourceRange(temp, &routing, split_control);
                        }
                        if (work.merge == null) {
                            if (try projection.currentMergeSourceState(temp, group)) |donor|
                                if (donor.phase != .rolled_back) return error.TopologyChanged;
                            if (try projection.currentMergeReceiverState(temp, group)) |receiver|
                                try merge_rows.requireRows(receiver, req);
                        }
                        if (req.split_transition) |command| {
                            const source_range = try self.checkSplitAuthority(temp, fence, &routing, command, deadline, cancellation, .control);
                            const observation = try projection.observeSplitControl(temp, group);
                            const policy = splitPolicy(@TypeOf(observation));
                            // An absent rollback has no terminal in the
                            // existing projection format. Acknowledge it only
                            // once the source has a durable attempt fence.
                            if (command.kind == .rollback) {
                                const active_split = if (observation.state) |state| state.phase != .none else false;
                                const covered_attempt = if (observation.terminal) |terminal| terminal.attempt_epoch >= command.attempt_epoch else false;
                                if (!active_split and !covered_attempt) return error.SplitInProgress;
                            }
                            const plan = try policy.plan(observation.state, observation.terminal, command.transition_id, command.attempt_epoch, command.destination_group_id, command.kind, command.split_key);
                            if (command.kind == .finalize) {
                                if (plan == .idempotent) {
                                    const terminal = observation.terminal orelse return error.SplitInProgress;
                                    if (terminal.outcome != .finalized or terminal.attempt_epoch != command.attempt_epoch)
                                        return error.SplitInProgress;
                                    return;
                                }
                                const ack = observation.acknowledgement orelse return error.SplitSourceProjectionNotReady;
                                if (ack.transition_id != command.transition_id or ack.attempt_epoch != command.attempt_epoch or
                                    ack.destination_group_id != command.destination_group_id or ack.delta_sequence != observation.delta_sequence)
                                    return error.SplitSourceProjectionNotReady;
                            }
                            if (plan == .idempotent) return;
                            const projected = try projection.currentRange(temp, group);
                            const original_end = if (observation.state) |state| state.original_range_end else projected.end;
                            if (!std.mem.eql(u8, projected.start, source_range.start_key) or
                                !std.mem.eql(u8, original_end, source_range.end_key orelse "")) return error.TopologyChanged;
                        } else if (req.split_checkpoint) |ack| {
                            var observation = try projection.observeSplitControl(temp, group);
                            defer observation.deinit(temp);
                            const state = observation.state orelse return error.SplitInProgress;
                            if (ack.delta_sequence > observation.delta_sequence) return error.SplitReplicationSequenceGap;
                            const command: types.SplitTransitionMutation = .{
                                .kind = .start,
                                .transition_id = ack.transition_id,
                                .attempt_epoch = ack.attempt_epoch,
                                .destination_group_id = ack.destination_group_id,
                                .split_key = state.split_key,
                            };
                            try validateSplitPageState(observation, command, state.original_range_end);
                            const range = try self.checkSplitAuthority(temp, fence, &routing, command, deadline, cancellation, .acknowledge);
                            if (!std.mem.eql(u8, state.original_range_end, range.end_key orelse "")) return error.TopologyChanged;
                            if (observation.acknowledgement) |prior| {
                                if (prior.transition_id == ack.transition_id and prior.attempt_epoch == ack.attempt_epoch and
                                    prior.destination_group_id == ack.destination_group_id and prior.delta_sequence >= ack.delta_sequence) return;
                            }
                        }
                    }
                    if (active < required) {
                        try quorum.run(.admission, Peer.requireDecoderVersion, .{ self.peer, required });
                        const activation = try @import("raft_batch.zig").encodeProtocolBarrier(a, table, required);
                        defer a.free(activation);
                        _ = quorum.run(.admission, Peer.submitAfter, .{ self.peer, prefix, random.int(u128) | 1, activation, random, self.max_rounds }) catch |err| switch (err) {
                            error.PrefixChanged => continue,
                            error.QuorumUnavailable, error.ProposalBudgetExhausted => return error.PreDispatchDecisionAdmissionUnavailable,
                            else => return err,
                        };
                        repair_prefix = true;
                        continue;
                    }
                    encoded = try self.encodeRows(a, req, required, if (owner) |*value| value.view() else null);
                    if (work.identity) |identity| {
                        const batch = encoded;
                        defer a.free(batch);
                        encoded = try request_identity.addToBatch(a, identity.digest, batch);
                    }
                    if (shared) self.peer.validateProposalSize(encoded.len) catch |err| {
                        a.free(encoded);
                        return err;
                    };
                    checkActive(source, fence, cancellation, deadline) catch |err| {
                        a.free(encoded);
                        return err;
                    };
                    var dispatched = false;
                    const dispatch_flag = if (work.proposal_receipt != null) &dispatched else may_have_effects;
                    break :blk proposal_wait.runTracked(.row, Peer.submitAfter, .{ self.peer, prefix, id, encoded, random, self.max_rounds }, dispatch_flag) catch |err| {
                        a.free(encoded);
                        switch (err) {
                            error.PrefixChanged => {
                                if (may_have_effects) |flag| flag.* = false;
                                repair_prefix = true;
                                continue;
                            },
                            error.RequestConflict => {
                                if (work.identity == null) return err;
                                repair_prefix = true;
                                continue;
                            },
                            error.FrameTooLarge, error.ConfigurationSealed, error.PreDispatchDecisionAdmissionUnavailable => return err,
                            else => {
                                if (dispatched) {
                                    work.proposal_receipt.?.* = .{ .term = work.work_token.?.configuration, .index = prefix +| 1 };
                                }
                                return error.RaftBatchWriteOutcomeUnknown;
                            },
                        }
                    };
                };
                defer a.free(encoded);
                if (work.proposal_receipt) |receipt| receipt.* = .{ .term = work.work_token.?.configuration, .index = index };
                if (req.sync_level == .propose) return;
                while (true) {
                    self.peer.applyThrough(index, self.sink, self.max_entries) catch |err| switch (err) {
                        error.RaftApplyWriterUnavailable, error.StorageOwnerAdmissionPending => {
                            if (shared) {
                                _ = proposal_wait.nextWait() catch return error.RaftBatchWriteOutcomeUnknown;
                            } else {
                                checkActive(source, fence, cancellation, deadline) catch return error.RaftBatchWriteOutcomeUnknown;
                            }
                            self.peer.io.sleep(.fromMilliseconds(1), .awake) catch return error.RaftBatchWriteOutcomeUnknown;
                            continue;
                        },
                        else => return error.RaftBatchWriteOutcomeUnknown,
                    };
                    break;
                }
                const result = self.peer.commandResult(index, id, encoded, self.sink) catch return error.RaftBatchWriteOutcomeUnknown;
                if (result.rejection) |rejection| {
                    if (result.primary_effect_absent and (self.binding.native_first or
                        (req.writes.len == 0 and req.deletes.len == 0 and rejection == error.IntentConflict)))
                    {
                        if (may_have_effects) |flag| flag.* = false;
                    }
                }
                _ = try result.requireSuccess();
                return;
            }
        }

        fn preflightRows(self: *@This(), a: std.mem.Allocator, req: types.BatchRequest, fence: metadata.CatalogRouteFence, snapshot: metadata.CatalogRoutingSnapshot, deadline: u64, cancellation: types.CancellationToken) !?KernelOwner.LoadedDescriptor {
            const table = self.binding.table;
            const source = &self.apply.write_source;
            const capabilities = source.catalog.vtable;
            const has_point = capabilities.linearizable_table_routing_snapshot != null or capabilities.table_routing_snapshot_with_budget != null;
            if (!linked_storage or !has_point) {
                try source.preflightDenseRepairWriteAdmission(fence.route.group_id, table);
                if (req.writes.len != 0 or req.transforms.len != 0) try source.preflightGroupedSourceWriteAdmission(a, fence.route.group_id, table, req);
            }
            if (comptime linked_storage) {
                const owner_source = self.apply.kernel_owner_source orelse return error.StorageKernelOwnerUnavailable;
                var owner = if (has_point)
                    try owner_source.loadDescriptorFromRoutingSnapshot(a, fence.route.group_id, table, snapshot)
                else
                    try owner_source.loadDescriptorWithDeadline(a, fence.route.group_id, table, deadline);
                errdefer owner.deinit(a);
                const observed = owner.catalog_observation orelse return error.TopologyChanged;
                if (!observed.eql(.fromSnapshot(snapshot)) or owner.identity.table_id != fence.table_id or
                    owner.identity.shard_id != fence.route.identity_namespace.shard_id or owner.identity.range_id != fence.route.range_id or
                    owner.restore != null or owner.initial_child_bootstrap_json != null) return error.TopologyChanged;
                if (has_point) try owner_source.preflightReplicatedWrite(a, fence.route.group_id, table, &owner, req, .{
                    .deadline_ns = deadline,
                    .deadline_io = source.catalog.budget(null).io,
                    .cancellation = cancellation,
                });
                return owner;
            }
            return null;
        }

        fn encodeRows(self: *@This(), a: std.mem.Allocator, req: types.BatchRequest, active: u16, owner: ?OwnerDescriptor) ![]u8 {
            const time: u64 = @intCast(@max(1, std.Io.Clock.real.now(self.peer.io).nanoseconds));
            try forwarding.validateExternalVoteAdmission(req, time);
            var proposal = try runtime.DataServer.raftBatchRequestForActiveProtocol(req, active, time);
            if (proposal.sql_lock) |*command| {
                if (command.checked) |*cut| {
                    cut.admitted_at_ms = @max(1, time / std.time.ns_per_ms);
                    try cut.validate(command.admission);
                    if (command.operation != .close) try cut.requireExecuting(command.admission);
                }
            } else if (req.split_transition == null and req.row_policy_publication == null) proposal.document_version_scheme = req.admittedDocumentVersionScheme(true);
            return runtime.DataServer.encodeAdmittedTableBatch(a, self.binding.table, proposal, active, time, owner);
        }

        fn readSplitSourcePage(
            ptr: *anyopaque,
            a: std.mem.Allocator,
            fence: metadata.CatalogRouteFence,
            record: transition_state.SplitTransitionRecord,
            cursor: ?SplitSourceCursor,
            max_entries: usize,
            context: operation.RequestContext,
            token: WorkToken,
        ) !SplitSourcePage {
            if (comptime !linked_storage) return error.StorageKernelOwnerUnavailable;
            const self: *Self = @ptrCast(@alignCast(ptr));
            const group = self.peer.log.config.group;
            const table = self.binding.table;
            if (self.binding.native_first or self.binding.restore_binding != null or self.binding.fk_reservation != null or !self.publicServing())
                return error.UnsupportedTableCommand;
            if (record.source_group_id != group or !std.mem.eql(u8, record.table_contract.table_name, table) or
                fence.route.group_id != group or fence.statement_timeline != null or fence.route.execution != .raft or fence.table_id != self.binding.table_id or
                fence.metadata_group_id != self.binding.metadata_group or
                !std.meta.eql(fence.metadata_incarnation, @as(?metadata.MetadataClusterIncarnation, self.binding.metadata_incarnation)))
                return error.TopologyChanged;
            if (max_entries == 0 or max_entries > 128) return error.InvalidBatchRequest;
            try context.ensureActive();

            const source = &self.apply.write_source;
            const projection = self.apply.topology_apply_store orelse return error.StorageKernelOwnerUnavailable;
            const owner = self.apply.kernel_owner_source orelse return error.StorageKernelOwnerUnavailable;
            const requested_budget: catalog.RoutingBudget = .{ .deadline_ns = context.deadline_ns, .io = context.deadline_io };
            const now = source.catalog.budget(null).nowNs();
            const deadline = @min(source.catalog.deadlineFrom(requested_budget) orelse std.math.maxInt(u64), @min(source.catalog.routeFenceDeadline(fence) orelse std.math.maxInt(u64), now +| 5 * std.time.ns_per_s));
            var quorum = self.workWait(context.cancellation);
            quorum.clock.deadline_ns = quorum.clock.deadlineFrom(source.catalog.budget(deadline));
            quorum.clock.cancellation = fence.admission_cancellation;
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            const random = entropy.interface();
            const command: types.SplitTransitionMutation = .{
                .kind = .start,
                .transition_id = record.transition_id,
                .attempt_epoch = record.attempt_epoch,
                .destination_group_id = record.destination_group_id,
                .split_key = record.split_key orelse return error.TopologyChanged,
            };
            var routing = (try catalog.authoritativeTableRoutingSnapshot(a, source.catalog, table, deadline)) orelse return error.TopologyChanged;
            defer routing.deinit(a);
            try self.checkRouting(a, table, fence, &routing, .{}, false, false);
            const source_range = try self.checkSplitAuthority(a, fence, &routing, command, deadline, context.cancellation, .{ .bootstrap = record.table_contract });
            const prefix = try quorum.run(.admission, ownedPredecessor, .{ self, token, random });
            if (cursor) |after| {
                if (after.index != prefix) return error.PrefixChanged;
                if (after.after_key.len == 0 or !(types.ByteRange{
                    .start = command.split_key,
                    .end = source_range.end_key orelse "",
                }).contains(after.after_key)) return error.InvalidBatchRequest;
            }
            const watermark = (try projection.latestBatchForTransition(group)) orelse return error.SplitSourceProjectionNotReady;
            if (watermark.last_entry_index != prefix) return error.PrefixChanged;
            {
                var observed = try projection.observeSplitControl(a, group);
                defer observed.deinit(a);
                try validateSplitPageState(observed, command, source_range.end_key orelse "");
            }

            // Reconcile from the native writer before paging. The writer
            // lease may enter the routing/read barrier, so do not hold the
            // QuePaxa peer mutex at this point.
            try checkActive(source, fence, context.cancellation, deadline);
            try source.finishManagedWriterAutoBulkForTransition(group, table);
            var reconciled = try owner.reconcileDataRaftProjection(projection, a, group, table, watermark, true, 256, 2 * 1024 * 1024);
            defer reconciled.deinit(a);
            const handoff = switch (reconciled) {
                .handoff => |value| value,
                .advanced => return error.PrefixChanged,
                .reconciled => return error.SplitSourceProjectionNotReady,
            };
            if (!std.mem.eql(u8, handoff.byte_range.start, command.split_key) or
                !std.mem.eql(u8, handoff.byte_range.end, source_range.end_key orelse "")) return error.TopologyChanged;
            const Capture = struct {
                work: WorkObservation,
                token: WorkToken,
                alloc: std.mem.Allocator,
                watermark: @TypeOf(watermark),
                range: projection_wire.ByteRange,
                command: types.SplitTransitionMutation,
                sequence: u64,
                after: ?[]const u8,
                max_entries: usize,
                rows: ?projection_wire.GroupStatePage = null,

                pub fn open(capture: *@This(), index: u64) !void {
                    const mount = capture.work.mount;
                    const store = mount.apply.topology_apply_store orelse return error.StorageKernelOwnerUnavailable;
                    const source_group = mount.peer.log.config.group;
                    try capture.work.open(index);
                    if (!capture.token.equals(try mount.requireLocalWork(capture.work))) return error.ShardWorkChanged;
                    if (index != capture.watermark.last_entry_index) return error.PrefixChanged;
                    const latest = (try store.latestBatchForTransition(source_group)) orelse return error.SplitSourceProjectionNotReady;
                    if (!std.meta.eql(latest, capture.watermark)) return error.PrefixChanged;
                    var observation = try store.observeSplitControl(capture.alloc, source_group);
                    defer observation.deinit(capture.alloc);
                    try validateSplitPageState(observation, capture.command, capture.range.end);
                    if (observation.delta_sequence != capture.sequence) return error.PrefixChanged;
                    capture.rows = try store.groupStatePageInRange(
                        capture.alloc,
                        source_group,
                        capture.range,
                        capture.after,
                        capture.max_entries,
                        2 * 1024 * 1024,
                    );
                }
            };
            var capture: Capture = .{
                .work = .{ .mount = self },
                .token = token,
                .alloc = a,
                .watermark = watermark,
                .range = handoff.byte_range,
                .command = command,
                .sequence = handoff.base_delta_sequence,
                .after = if (cursor) |after| after.after_key else null,
                .max_entries = max_entries,
            };
            errdefer if (capture.rows) |*rows| rows.deinit(a);
            _ = try quorum.run(.admission, Peer.readSnapshot, .{ self.peer, self.sink, random, self.max_entries, self.max_rounds, &capture });
            try checkActive(source, fence, context.cancellation, deadline);
            const rows = capture.rows orelse return error.SplitSourceProjectionNotReady;
            reconciled = .reconciled; // Transfer the owned handoff metadata.
            return .{ .index = prefix, .handoff = handoff, .rows = rows };
        }

        fn readSplitSourceDeltas(
            ptr: *anyopaque,
            a: std.mem.Allocator,
            fence: metadata.CatalogRouteFence,
            record: transition_state.SplitTransitionRecord,
            through: ?u64,
            context: operation.RequestContext,
            token: WorkToken,
        ) !SplitDeltaPage {
            if (comptime !linked_storage) return error.StorageKernelOwnerUnavailable;
            const self: *Self = @ptrCast(@alignCast(ptr));
            const group = self.peer.log.config.group;
            const table = self.binding.table;
            if (self.binding.native_first or self.binding.restore_binding != null or self.binding.fk_reservation != null or !self.publicServing())
                return error.UnsupportedTableCommand;
            if (record.source_group_id != group or fence.route.group_id != group or fence.statement_timeline != null or fence.route.execution != .raft or
                fence.table_id != self.binding.table_id or fence.metadata_group_id != self.binding.metadata_group or
                !std.meta.eql(fence.metadata_incarnation, @as(?metadata.MetadataClusterIncarnation, self.binding.metadata_incarnation)) or
                !std.mem.eql(u8, record.table_contract.table_name, table)) return error.TopologyChanged;
            try context.ensureActive();
            const source = &self.apply.write_source;
            const now = source.catalog.budget(null).nowNs();
            const requested = source.catalog.deadlineFrom(.{ .deadline_ns = context.deadline_ns, .io = context.deadline_io });
            const deadline = @min(requested orelse std.math.maxInt(u64), @min(source.catalog.routeFenceDeadline(fence) orelse std.math.maxInt(u64), now +| 5 * std.time.ns_per_s));
            var quorum = self.workWait(context.cancellation);
            quorum.clock.deadline_ns = quorum.clock.deadlineFrom(source.catalog.budget(deadline));
            quorum.clock.cancellation = fence.admission_cancellation;
            const command: types.SplitTransitionMutation = .{
                .kind = .start,
                .transition_id = record.transition_id,
                .attempt_epoch = record.attempt_epoch,
                .destination_group_id = record.destination_group_id,
                .split_key = record.split_key orelse return error.TopologyChanged,
            };
            var routing = (try catalog.authoritativeTableRoutingSnapshot(a, source.catalog, table, deadline)) orelse return error.TopologyChanged;
            defer routing.deinit(a);
            try self.checkRouting(a, table, fence, &routing, .{}, false, false);
            const range = try self.checkSplitAuthority(a, fence, &routing, command, deadline, context.cancellation, .{ .replay = record.table_contract });
            const Capture = struct {
                work: WorkObservation,
                token: WorkToken,
                alloc: std.mem.Allocator,
                command: types.SplitTransitionMutation,
                range_end: []const u8,
                through: ?u64,
                page: ?SplitDeltaPage = null,

                pub fn open(capture: *@This(), index: u64) !void {
                    const mount = capture.work.mount;
                    const store = mount.apply.topology_apply_store orelse return error.StorageKernelOwnerUnavailable;
                    const source_group = mount.peer.log.config.group;
                    try capture.work.open(index);
                    if (!capture.token.equals(try mount.requireLocalWork(capture.work))) return error.ShardWorkChanged;
                    var observed = try store.observeSplitControl(capture.alloc, source_group);
                    defer observed.deinit(capture.alloc);
                    try validateSplitPageState(observed, capture.command, capture.range_end);
                    const ack = observed.acknowledgement orelse return error.SplitBootstrapIncomplete;
                    if (ack.transition_id != capture.command.transition_id or ack.attempt_epoch != capture.command.attempt_epoch or
                        ack.destination_group_id != capture.command.destination_group_id) return error.ConflictingSplitTransition;
                    const last = capture.through orelse observed.delta_sequence;
                    if (ack.delta_sequence > last or last > observed.delta_sequence) return error.PrefixChanged;
                    capture.page = .{
                        .after = ack.delta_sequence,
                        .through = last,
                        .deltas = if (ack.delta_sequence == last) .{ .items = &.{} } else try store.listSplitDeltasPage(capture.alloc, source_group, ack.delta_sequence, last, 64, 2 * 1024 * 1024),
                    };
                }
            };
            var capture: Capture = .{
                .work = .{ .mount = self },
                .token = token,
                .alloc = a,
                .command = command,
                .range_end = range.end_key orelse "",
                .through = through,
            };
            errdefer if (capture.page) |*page| page.deltas.deinit(a);
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            _ = try quorum.run(.admission, Peer.readSnapshot, .{ self.peer, self.sink, entropy.interface(), self.max_entries, self.max_rounds, &capture });
            try checkActive(source, fence, context.cancellation, deadline);
            return capture.page orelse error.SplitSourceProjectionNotReady;
        }

        fn splitPolicy(comptime Observation: type) type {
            return split_source.Policy(
                @typeInfo(@FieldType(Observation, "state")).optional.child,
                @typeInfo(@FieldType(Observation, "terminal")).optional.child,
                types.SplitTransitionMutation.Kind,
            );
        }

        fn validateSplitPageState(
            observation: anytype,
            command: types.SplitTransitionMutation,
            range_end: []const u8,
        ) !void {
            const state = observation.state orelse return error.SplitInProgress;
            const policy = splitPolicy(@TypeOf(observation));
            try policy.validateTransfer(state, command.transition_id, command.attempt_epoch, command.destination_group_id);
            if (!std.mem.eql(u8, state.split_key, command.split_key) or
                !std.mem.eql(u8, state.original_range_end, range_end)) return error.TopologyChanged;
        }

        const SplitPermission = union(enum) {
            control,
            bootstrap: transition_state.TransitionTableContract,
            replay: transition_state.TransitionTableContract,
            acknowledge,
        };

        fn checkSplitAuthority(
            self: *@This(),
            a: std.mem.Allocator,
            fence: metadata.CatalogRouteFence,
            routing: *const catalog.AuthoritativeTableRoutingSnapshot,
            command: types.SplitTransitionMutation,
            deadline: u64,
            cancellation: types.CancellationToken,
            permission: SplitPermission,
        ) !*const table_manager.RangeRecord {
            const authority = self.split_authority orelse return error.UnsupportedTableCommand;
            var snapshot = (try authority.linearizableSnapshot(.{
                .deadline_ns = deadline,
                .deadline_io = self.apply.write_source.catalog.budget(null).io,
                .cancellation = cancellation,
            })) orelse return error.CatalogRoutingUnavailable;
            defer authority.freeAdminSnapshot(&snapshot);
            const group = fence.route.group_id;
            if (snapshot.peer_view or snapshot.planning_view or snapshot.status.metadata_group_id != fence.metadata_group_id or
                !std.meta.eql(snapshot.status.metadata_incarnation, fence.metadata_incarnation)) return error.TopologyChanged;
            const source_range = for (routing.ranges) |range| {
                if (range.group_id == group and std.meta.eql(routing.routeForRange(range), fence.route)) break range;
            } else return error.TopologyChanged;
            // The administrative epoch can advance on ordered commands that
            // leave the compact routing revision unchanged. Compare the range
            // binding across the cuts and authorize from the full snapshot.
            for (snapshot.ranges) |range| {
                if (range.group_id != group) continue;
                if (range.table_id != fence.table_id or table_manager.rangeDocIdentityShardId(range) != fence.route.identity_namespace.shard_id or
                    table_manager.rangeDocIdentityRangeId(range) != fence.route.range_id or
                    !std.mem.eql(u8, range.start_key, source_range.start_key) or
                    !std.mem.eql(u8, range.end_key orelse "", source_range.end_key orelse "")) return error.TopologyChanged;
                break;
            } else return error.TopologyChanged;
            const table = catalog.findTableByName(snapshot.tables, self.binding.table) orelse return error.TopologyChanged;
            if (table.table_id != fence.table_id or table.storage.engine != .local or
                table.storage_migration != null or table.sql_persistence != null) return error.TopologyChanged;
            for (snapshot.split_transitions) |record| {
                if (record.source_group_id != group or record.transition_id != command.transition_id or
                    record.attempt_epoch != command.attempt_epoch or record.destination_group_id != command.destination_group_id) continue;
                const contract = record.table_contract;
                try contract.validateForSplit();
                if (contract.table_id != fence.table_id or !std.mem.eql(u8, contract.table_name, table.name) or
                    !std.mem.eql(u8, contract.schema_json, table.schema_json) or
                    !std.mem.eql(u8, contract.read_schema_json, table.read_schema_json) or
                    !std.mem.eql(u8, contract.indexes_json, table.indexes_json) or
                    contract.source_identity.shard_id != fence.route.identity_namespace.shard_id or
                    contract.source_identity.range_id != fence.route.range_id or
                    !std.mem.eql(u8, record.split_key orelse return error.TopologyChanged, command.split_key) or
                    !std.mem.eql(u8, record.source_range_end orelse "", source_range.end_key orelse "")) return error.TopologyChanged;
                if (try runtime.DataServer.transitionHasCoordinatedConstraints(a, contract)) return error.UnsupportedTableCommand;
                const rolling_back = record.rollback_reason != null or record.phase == .rolling_back;
                const replaying = record.phase.allowsSplitReplay();
                const allowed = switch (permission) {
                    .bootstrap => |expected| !rolling_back and record.phase == .bootstrap_peer and expected.eql(contract),
                    .replay => |expected| !rolling_back and replaying and expected.eql(contract),
                    .acknowledge => !rolling_back and (record.phase == .bootstrap_peer or replaying),
                    .control => switch (command.kind) {
                        .prepare => !rolling_back and record.phase == .prepare,
                        .start => !rolling_back and (record.phase == .prepare or record.phase == .bootstrap_peer),
                        .rollback, .cancel => rolling_back and record.phase != .rolled_back and record.phase != .finalized,
                        .finalize => !rolling_back and record.phase == .finalizing,
                    },
                };
                if (!allowed or command.attempt_epoch == 0 or command.destination_group_id == 0 or command.destination_group_id == group or
                    std.mem.order(u8, command.split_key, source_range.start_key) != .gt or
                    (source_range.end_key != null and std.mem.order(u8, command.split_key, source_range.end_key.?) != .lt))
                    return error.TopologyChanged;
                return source_range;
            }
            return error.TopologyChanged;
        }

        fn checkMergeAuthority(
            self: *Self,
            fence: metadata.CatalogRouteFence,
            routing: *const catalog.AuthoritativeTableRoutingSnapshot,
            req: types.BatchRequest,
            merge: *const merge_write.Admission,
            deadline: u64,
            cancellation: types.CancellationToken,
        ) !void {
            const authority = self.split_authority orelse return error.UnsupportedTableCommand;
            var snapshot = (try authority.linearizableSnapshot(.{
                .deadline_ns = deadline,
                .deadline_io = self.apply.write_source.catalog.budget(null).io,
                .cancellation = cancellation,
            })) orelse return error.CatalogRoutingUnavailable;
            defer authority.freeAdminSnapshot(&snapshot);
            const group = self.peer.log.config.group;
            const assigned = merge.placement;
            const state = merge.state;
            if (assigned.retained_merge != null or assigned.table_id != fence.table_id or
                assigned.node != self.peer.log.config.node) return error.TopologyChanged;
            const record = try merge_write.catalogRecord(&snapshot, assigned, group, state.scope.fence.transition_id);
            const actual = record.online orelse return error.OnlineMergeRevisionChanged;
            if (!state.eql(actual) or (record.rollback_reason != null) != merge.cancel)
                return error.OnlineMergeRevisionChanged;
            try actual.validateRecord(record);
            if (merge.cancel and @backingInt(state.phase) < @backingInt(@TypeOf(state.phase).cutover))
                return error.OnlineMergeRevisionChanged;
            try record.table_contract.validateForMerge(record.allow_doc_identity_reassignment);
            const expected = if (group == record.donor_group_id) state.scope.fence.namespace else state.scope.receiver_namespace;
            if (!std.mem.eql(u8, record.table_contract.table_name, self.binding.table) or expected.table_id != fence.table_id or
                expected.shard_id != fence.route.identity_namespace.shard_id or expected.range_id != fence.route.range_id)
                return error.IdentityNamespaceMismatch;
            const owner = for (routing.ranges) |range| {
                if (range.group_id == group and std.meta.eql(routing.routeForRange(range), fence.route)) break range;
            } else return error.TopologyChanged;
            if (group == record.receiver_group_id) {
                const donor = for (routing.ranges) |range| {
                    if (range.group_id != record.donor_group_id) continue;
                    if (table_manager.rangeDocIdentityShardId(range.*) != state.scope.fence.namespace.shard_id or
                        table_manager.rangeDocIdentityRangeId(range.*) != state.scope.fence.namespace.range_id) return error.IdentityNamespaceMismatch;
                    break range;
                } else return error.TopologyChanged;
                try merge_write.validateReceiverRange(req, donor, owner);
            }
        }

        fn checkRouting(self: *@This(), a: std.mem.Allocator, table: []const u8, fence: metadata.CatalogRouteFence, routing: *const catalog.AuthoritativeTableRoutingSnapshot, req: types.BatchRequest, grouped: bool, online_merge: bool) !void {
            const group = self.peer.log.config.group;
            const record = catalog.findTableByName(routing.snapshot.value.tables, table) orelse return error.TopologyChanged;
            if (routing.has_dag or record.sql_persistence != null or record.sql_materialized_view_id != null or
                record.storage.engine != .local or record.storage_migration != null) return error.UnsupportedTableCommand;
            const custom_schema = record.schema_json.len != 0 and
                (self.binding.native_first or !std.mem.eql(u8, record.schema_json, local.api_local_tables.default_schema_json));
            const index_free = std.mem.eql(u8, record.indexes_json, "{}");
            if (custom_schema or record.read_schema_json.len != 0 or
                !std.mem.eql(u8, record.replication_sources_json, "[]") or record.restore_backup_id.len != 0 or
                (!index_free and (self.binding.native_first or !hasOnlyDefaultFullText(a, record.indexes_json))))
            {
                // The queue owner already fetched this catalog cut while
                // admitting the write. Reuse it to skip futile grouping at
                // the same revision, and check the profile on the next cut.
                // Mounted timeline writes bypass the queue owner.
                if (fence.statement_timeline == null) self.write_queue.incompatible_revision = routing.snapshot.value.catalog_revision;
                if (grouped) return error.IncompatibleQueuedRows;
                if (self.binding.native_first) return error.UnsupportedTableCommand;
            }
            const current = routing.fenceForRoute(fence.route);
            if (current.table_id != fence.table_id or current.metadata_group_id != fence.metadata_group_id or
                !std.meta.eql(current.metadata_incarnation, fence.metadata_incarnation) or current.topology_epoch != fence.topology_epoch) return error.TopologyChanged;
            if (req.activate_range_tracking or artifactNamespace(req) != null or req.transaction != null or req.relational_topology != null or req.sql_lock != null or req.row_policy_publication != null) {
                for (routing.ranges) |range| {
                    if (range.group_id == group and std.meta.eql(routing.routeForRange(range), fence.route)) break;
                } else return error.TopologyChanged;
            }
            if (online_merge) return;
            for (req.writes) |row| try checkKey(routing, fence, row.key);
            for (req.transforms) |row| try checkKey(routing, fence, row.key);
            for (req.deletes) |key| try checkKey(routing, fence, key);
            for (req.predicates) |predicate| try checkKey(routing, fence, predicate.key);
        }
    };
}

/// The system full-text index derives per-document effects from the same
/// ordered row commit. Admit only its uncustomized definition here.
fn hasOnlyDefaultFullText(a: std.mem.Allocator, indexes_json: []const u8) bool {
    const Index = struct {
        name: []const u8,
        type: []const u8,
        _index_incarnation: ?u64 = null,
    };
    const Indexes = struct { full_text_index_v0: Index };
    const parsed = std.json.parseFromSlice(Indexes, a, indexes_json, .{}) catch return false;
    defer parsed.deinit();
    const index = parsed.value.full_text_index_v0;
    return std.mem.eql(u8, index.name, local.api_local_tables.default_full_text_index_name) and
        std.mem.eql(u8, index.type, "full_text") and index._index_incarnation != 0;
}

test "QuePaxa coalesces only the uncustomized system full-text index" {
    const a = std.testing.allocator;
    try std.testing.expect(hasOnlyDefaultFullText(a, local.api_local_tables.default_indexes_json));
    try std.testing.expect(hasOnlyDefaultFullText(a,
        \\{"full_text_index_v0":{"name":"full_text_index_v0","type":"full_text","_index_incarnation":7}}
    ));
    try std.testing.expect(!hasOnlyDefaultFullText(a,
        \\{"full_text_index_v0":{"name":"full_text_index_v0","type":"full_text","field":"label","_index_incarnation":7}}
    ));
    try std.testing.expect(!hasOnlyDefaultFullText(a,
        \\{"full_text_index_v0":{"name":"full_text_index_v0","type":"full_text"},"another":{"type":"full_text"}}
    ));
}

/// Keep competing local callers out of the optimistic predecessor path until
/// the current writer publishes its decision and required local result.
/// Remote proposers and recovery still arbitrate through consensus.
const WriteQueue = struct {
    mutex: std.Io.Mutex = .init,
    pending: std.DoublyLinkedList = .{},
    held: bool = false,
    /// Accessed only by the current queue owner.
    incompatible_revision: ?u64 = null,

    const Waiter = struct {
        node: std.DoublyLinkedList.Node = .{},
        ready: std.Io.Event = .unset,
        work: QueuedRows,
        state: enum { pending, owner, selected, completed } = .pending,
        failure: ?anyerror = null,
    };

    /// Only queue owners propose. A selected follower stays parked until
    /// the owner has released all borrowed request memory and set its result.
    fn acquire(self: *WriteQueue, waiter: *Waiter) !bool {
        const budget = waiter.work.quorum;
        _ = try budget.nextWait();
        const io = budget.io;
        try self.mutex.lock(io);
        if (!self.held) {
            self.held = true;
            waiter.state = .owner;
            self.mutex.unlock(io);
            return true;
        }
        self.pending.append(&waiter.node);
        self.mutex.unlock(io);
        const woke = budget.wait(&waiter.ready);
        self.mutex.lockUncancelable(io);
        switch (waiter.state) {
            .pending => {
                self.pending.remove(&waiter.node);
                self.mutex.unlock(io);
                try woke;
                unreachable;
            },
            .owner => {
                self.mutex.unlock(io);
                errdefer self.release(io);
                try woke;
                _ = try budget.nextWait();
                return true;
            },
            .selected => {
                self.mutex.unlock(io);
                waiter.ready.waitUncancelable(io);
                self.mutex.lockUncancelable(io);
            },
            .completed => {},
        }
        defer self.mutex.unlock(io);
        std.debug.assert(waiter.state == .completed);
        if (waiter.failure) |failure| return failure;
        return false;
    }

    fn collect(self: *WriteQueue, io: std.Io, batch: *RowBatch, limit: usize) void {
        if (limit <= 1 or self.incompatible_revision == batch.first.fence.catalog_revision or batch.first.singleKey() == null) return;
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        while (batch.count + 1 < limit) {
            const node = self.pending.first orelse return;
            const next: *Waiter = @alignCast(@fieldParentPtr("node", node));
            if (!batch.tryAppend(next)) return;
            self.pending.remove(node);
            next.state = .selected;
        }
    }

    fn complete(self: *WriteQueue, io: std.Io, waiter: *Waiter, failure: ?anyerror) void {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        std.debug.assert(waiter.state == .selected);
        waiter.failure = failure;
        waiter.state = .completed;
        waiter.ready.set(io);
    }

    fn release(self: *WriteQueue, io: std.Io) void {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        std.debug.assert(self.held);
        if (self.pending.popFirst()) |node| {
            const next: *Waiter = @alignCast(@fieldParentPtr("node", node));
            next.state = .owner;
            next.ready.set(io);
        } else self.held = false;
    }
};

const RequestIdentity = struct { id: u128, digest: request_identity.Digest };

const QueuedRows = struct {
    req: types.BatchRequest,
    fence: metadata.CatalogRouteFence,
    deadline: u64,
    quorum: ConsensusWait,
    work_token: ?WorkToken = null,
    proposal_receipt: ?*types.OrderedApplyReceipt = null,
    identity: ?RequestIdentity = null,
    merge: ?*const merge_write.Admission = null,

    fn singleKey(self: QueuedRows) ?[]const u8 {
        const req = self.req;
        const fence = self.fence;
        if (self.identity != null or self.work_token != null or req.sql_lock != null or req.transaction != null or req.relational_topology != null or req.sync_level != .write or req.timestamp_ns != 0 or req.commit_requires != null or
            self.quorum.cancellation.check_fn != null or fence.admission_cancellation.check_fn != null or
            fence.native_participant != null or fence.admission_sql_relation_owner != null or
            fence.admission_relation_minter != null or fence.admission_relation_grant.len != 0 or
            fence.admission_trigger_minter != null or fence.admission_trigger_grant.len != 0 or
            fence.admission_body_digest != null or fence.admission_command_digest != null) return null;
        if (req.writes.len + req.transforms.len + req.deletes.len != 1) return null;
        if (req.writes.len == 1) {
            if (req.writes[0].prepared_domain != null or req.writes[0].json_null_fields.len != 0) return null;
            return req.writes[0].key;
        }
        if (req.transforms.len == 1) return req.transforms[0].key;
        return req.deletes[0];
    }

    fn matches(self: QueuedRows, other: QueuedRows) bool {
        const a = self.fence;
        const b = other.fence;
        return self.req.source_producer == other.req.source_producer and
            self.req.document_version_scheme == other.req.document_version_scheme and
            a.protocol == b.protocol and a.metadata_group_id == b.metadata_group_id and
            std.meta.eql(a.metadata_incarnation, b.metadata_incarnation) and
            a.catalog_revision == b.catalog_revision and a.table_id == b.table_id and
            a.topology_epoch == b.topology_epoch and std.meta.eql(a.route, b.route);
    }
};

const RowBatch = struct {
    const capacity = 32;
    first: QueuedRows,
    followers: [capacity - 1]*WriteQueue.Waiter = undefined,
    keys: [capacity][]const u8 = undefined,
    count: usize = 0,
    rows: [capacity]types.BatchWrite = undefined,
    transforms: [capacity]types.DocumentTransform = undefined,
    deletes: [capacity][]const u8 = undefined,

    fn init(first: QueuedRows) RowBatch {
        var batch: RowBatch = .{ .first = first };
        if (first.singleKey()) |key| batch.keys[0] = key;
        return batch;
    }

    fn tryAppend(self: *RowBatch, candidate: *WriteQueue.Waiter) bool {
        const key = candidate.work.singleKey() orelse return false;
        if (!self.first.matches(candidate.work)) return false;
        for (self.keys[0 .. self.count + 1]) |existing| {
            if (std.mem.eql(u8, key, existing)) return false;
        }
        self.keys[self.count + 1] = key;
        self.followers[self.count] = candidate;
        self.count += 1;
        return true;
    }

    fn combined(self: *RowBatch) QueuedRows {
        var work = self.first;
        var has_cancellation = false;
        var num_rows: usize = 0;
        var num_transforms: usize = 0;
        var num_deletes: usize = 0;
        for (0..self.count + 1) |i| {
            const next = if (i == 0) self.first else self.followers[i - 1].work;
            if (next.req.writes.len > 0) {
                self.rows[num_rows] = next.req.writes[0];
                num_rows += 1;
            } else if (next.req.transforms.len > 0) {
                self.transforms[num_transforms] = next.req.transforms[0];
                num_transforms += 1;
            } else {
                self.deletes[num_deletes] = next.req.deletes[0];
                num_deletes += 1;
            }
            work.deadline = @min(work.deadline, next.deadline);
            work.quorum.clock.deadline_ns = @min(work.quorum.clock.deadline_ns.?, next.quorum.clock.deadline_ns.?);
            has_cancellation = has_cancellation or next.quorum.cancellation.ptr != null or next.fence.admission_cancellation.ptr != null;
        }
        work.quorum.cancellation = if (has_cancellation) .{ .ptr = self, .is_cancelled_fn = isCancelled } else .none;
        work.quorum.clock.cancellation = .none;
        work.fence.admission_cancellation = .none;
        work.req.writes = self.rows[0..num_rows];
        work.req.transforms = self.transforms[0..num_transforms];
        work.req.deletes = self.deletes[0..num_deletes];
        return work;
    }

    fn isCancelled(ptr: *const anyopaque) bool {
        const self: *const RowBatch = @ptrCast(@alignCast(ptr));
        for (0..self.count + 1) |i| {
            const work = if (i == 0) self.first else self.followers[i - 1].work;
            if (work.quorum.cancellation.isCancelled() or work.fence.admission_cancellation.isCancelled()) return true;
        }
        return false;
    }
};

test "QuePaxa coalesces passive cancellation and preserves the earliest deadline" {
    const io = std.testing.io;
    const fence: metadata.CatalogRouteFence = .{
        .metadata_group_id = 1,
        .catalog_revision = 1,
        .table_id = 2,
        .topology_epoch = 1,
        .route = .{
            .group_id = 3,
            .range_id = 4,
            .identity_namespace = .{ .table_id = 2, .shard_id = 3, .range_id = 4 },
        },
    };
    var first_cancelled = std.atomic.Value(bool).init(false);
    var follower_cancelled = std.atomic.Value(bool).init(false);
    const first: QueuedRows = .{
        .req = .{ .deletes = &.{"a"}, .sync_level = .write },
        .fence = fence,
        .deadline = 60,
        .quorum = .{ .io = io, .clock = catalog.RoutingBudget.initIo(50, io), .cancellation = .fromAtomic(&first_cancelled) },
    };
    var follower: WriteQueue.Waiter = .{ .work = first };
    follower.work.req.deletes = &.{"b"};
    follower.work.deadline = 40;
    follower.work.quorum.clock.deadline_ns = 30;
    follower.work.quorum.cancellation = .none;
    follower.work.fence.admission_cancellation = .fromAtomic(&follower_cancelled);
    var batch = RowBatch.init(first);
    try std.testing.expect(batch.tryAppend(&follower));
    const work = batch.combined();
    try std.testing.expectEqual(@as(u64, 40), work.deadline);
    try std.testing.expectEqual(@as(?u64, 30), work.quorum.clock.deadline_ns);
    try std.testing.expectEqual(@as(usize, 2), work.req.deletes.len);
    try work.quorum.cancellation.check();
    follower_cancelled.store(true, .release);
    try std.testing.expectError(error.Canceled, work.quorum.cancellation.check());
    follower_cancelled.store(false, .release);
    first_cancelled.store(true, .release);
    try std.testing.expectError(error.Canceled, work.quorum.cancellation.check());

    follower.work.fence.admission_cancellation.check_fn = struct {
        fn check(_: *const anyopaque) !void {
            return error.TestUnexpectedResult;
        }
    }.check;
    try std.testing.expect(follower.work.singleKey() == null);
}

const ConsensusWait = struct {
    io: std.Io,
    clock: catalog.RoutingBudget,
    cancellation: types.CancellationToken,

    /// Peer RPC timeouts are independent of the caller's routing budget.
    /// Wait on that budget and join the peer task before releasing its
    /// borrowed command bytes or the structural admission held by routed.
    const Phase = enum { admission, row };

    fn Result(comptime call: anytype) type {
        const returned = @typeInfo(@TypeOf(call)).@"fn".return_type.?;
        return anyerror!@typeInfo(returned).error_union.payload;
    }

    fn run(self: ConsensusWait, comptime phase: Phase, comptime call: anytype, args: anytype) Result(call) {
        return self.runTracked(phase, call, args, null);
    }

    fn runTracked(self: ConsensusWait, comptime phase: Phase, comptime call: anytype, args: anytype, dispatched: ?*bool) Result(call) {
        const Task = struct {
            fn run(io: std.Io, arguments: @TypeOf(args), done: *std.Io.Event) Result(call) {
                defer done.set(io);
                return @call(.auto, call, arguments);
            }
        };
        const io = self.io;
        var done: std.Io.Event = .unset;
        var task = io.concurrent(Task.run, .{ io, args, &done }) catch return error.PreDispatchDecisionAdmissionUnavailable;
        if (dispatched) |flag| flag.* = true;
        defer _ = task.cancel(io) catch {};
        self.wait(&done) catch |err| {
            // Only a reply from the peer can prove another row won the
            // slot. A caller-owned checkpoint may return any error.
            return if (phase == .row) error.RaftBatchWriteOutcomeUnknown else err;
        };
        return task.await(io);
    }

    fn wait(self: ConsensusWait, done: *std.Io.Event) !void {
        while (!done.isSet()) {
            done.waitTimeout(self.io, try self.nextWait()) catch |err| switch (err) {
                error.Timeout => continue,
                error.Canceled => return err,
            };
        }
    }

    fn nextWait(self: ConsensusWait) !std.Io.Timeout {
        try self.cancellation.check();
        try self.clock.cancellation.check();
        const remaining = self.clock.deadline_ns.? -| self.clock.nowNs();
        if (remaining == 0) return error.CatalogRoutingSnapshotTimeout;
        const wait_ns = if (self.cancellation.ptr != null or self.clock.cancellation.ptr != null)
            @min(remaining, 10 * std.time.ns_per_ms)
        else
            remaining;
        return .{ .duration = .{ .clock = .awake, .raw = .fromNanoseconds(wait_ns) } };
    }
};

fn visibilityError(err: anyerror) anyerror {
    return switch (err) {
        error.EnrichmentWaitCanceled, error.EnrichmentWaitTimeout, error.EnrichmentRetryInProgress, error.EnrichmentWorkerFailed => err,
        else => error.RaftBatchWriteOutcomeUnknown,
    };
}

fn checkActive(source: *writes.ProvisionedTableWriteSource, fence: metadata.CatalogRouteFence, cancellation: types.CancellationToken, deadline: u64) !void {
    try cancellation.check();
    try fence.admission_cancellation.check();
    if (source.catalog.budget(null).nowNs() >= deadline) return error.CatalogRoutingSnapshotTimeout;
}

fn checkKey(routing: *const catalog.AuthoritativeTableRoutingSnapshot, fence: metadata.CatalogRouteFence, key: []const u8) !void {
    const route = routing.resolveRouteForKey(key) orelse return error.TopologyChanged;
    if (!std.meta.eql(route, fence.route)) return error.TopologyChanged;
}

fn artifactNamespace(req: types.BatchRequest) ?[24]u8 {
    if (req.artifact_catalog) |command| return command.namespace;
    if (req.artifact_publication) |command| return command.namespace;
    if (req.artifact_publication_transport) |command| return command.namespace;
    return null;
}

fn validateArtifactCommand(a: std.mem.Allocator, req: types.BatchRequest) !void {
    if (req.artifact_catalog) |command| {
        if (command.dag_activations != null or req.online_source != null or req.merge_checkpoint != null or req.merge_replication != null)
            return error.UnsupportedTableCommand;
        return local.storage_db_artifact_inventory.validateRequest(req);
    }
    if (req.artifact_publication != null) return local.storage_db_artifact_publication.validateRequest(a, req);
    return local.storage_db_artifact_publication_transport.validateBatchRequest(req);
}

fn validateParentGeneration(command: TopologyCommand) !void {
    if (command.fence.role != .child_generation_parent or command.sql_drop_control) return error.UnsupportedTableCommand;
    if (command.transfer != null or command.parent_retirement != null or command.parent_activation != null or
        command.child_schema_install != null or command.initial_child_provision != null or command.initial_child_control != null or
        command.graph_retirement != null or command.generation_handoff != null or command.generation_handoff_seal != null or
        command.generation_handoff_install != null or command.document_schema_digest != null) return error.InvalidBatchRequest;
    if ((command.child_generation_reference_coverage_required and command.action != .activate_child_generation) or
        (command.child_reference_coverage_ready and command.action != .acknowledge_child_generation)) return error.InvalidBatchRequest;
    switch (command.action) {
        .begin => if (command.child_generations != null) return error.InvalidBatchRequest,
        .stage_child_generation, .activate_child_generation, .acknowledge_child_generation, .cancel => {
            const transitions = command.child_generations orelse return error.InvalidBatchRequest;
            if (transitions.len == 0) return error.InvalidBatchRequest;
        },
        else => return error.UnsupportedTableCommand,
    }
}

fn validateRetirementControl(req: types.BatchRequest) !void {
    const control = req.relational_topology orelse return error.InvalidBatchRequest;
    if (req.sync_level != .write) return error.UnsupportedTableCommand;
    if ((control.child_generation_reference_coverage_required and control.action != .activate_child_generation) or
        (control.child_reference_coverage_ready and control.action != .acknowledge_child_generation))
        return error.InvalidBatchRequest;
    try local.storage_db_relational_integrity_topology_contract.validateSqlDropBatch(req);
}

fn validateSqlLockRoute(command: sql_locks.Command, fence: metadata.CatalogRouteFence) !void {
    const expected = fence.route.identity_namespace;
    const binding = command.admission.binding;
    if (binding.namespace.group != fence.route.group_id or command.admission.source.group != fence.metadata_group_id or
        !std.meta.eql(fence.metadata_incarnation, @as(?metadata.MetadataClusterIncarnation, std.fmt.bytesToHex(binding.namespace.incarnation, .lower))) or
        !binding.identity.eql(.{ .table_id = expected.table_id, .shard_id = expected.shard_id, .range_id = expected.range_id }))
        return error.IdentityNamespaceMismatch;
    const captured = if (command.retirement_control) |control| control.route else if (command.checked) |checked| checked.participant.spec.route else return;
    if (captured.metadata_group_id != fence.metadata_group_id or !std.meta.eql(captured.metadata_incarnation, fence.metadata_incarnation) or
        captured.table_id != fence.table_id or captured.topology_epoch != fence.topology_epoch or !std.meta.eql(captured.route, fence.route))
        return error.TopologyChanged;
}

fn validatePolicyControl(req: types.BatchRequest, fence: metadata.CatalogRouteFence) !void {
    try local.api_internal_batch.validateRowPolicyPublicationRequest(req);
    const command = req.row_policy_publication orelse return error.InvalidBatchRequest;
    if (command.table_id != fence.table_id or command.owner_group_id != fence.route.group_id or
        fence.protocol == metadata.CatalogRouteFence.decision_protocol) return error.TopologyChanged;
}

test "QuePaxa policy installs reject ordinary ingress and mismatched or mixed controls" {
    const fence: metadata.CatalogRouteFence = .{
        .metadata_group_id = 1,
        .catalog_revision = 1,
        .table_id = 2,
        .topology_epoch = 1,
        .route = .{ .group_id = 3, .range_id = 4, .identity_namespace = .{ .table_id = 2, .shard_id = 3, .range_id = 4 } },
    };
    var req: types.BatchRequest = .{
        .row_policy_publication = .{ .table_id = 2, .owner_group_id = 3, .expected_generation = 5, .expected_catalog_epoch = 9, .expected_phase = .pending_install, .expected_descriptor_digest = @splat(7) },
        .row_policy_install_bundle = "{}",
    };
    try validatePolicyControl(req, fence);
    var host: TableHost = undefined;
    try std.testing.expectError(error.UnsupportedTableCommand, TableHost.routed(&host, std.testing.allocator, fence, "docs", req, .{}));
    req.row_policy_publication.?.owner_group_id = 4;
    try std.testing.expectError(error.TopologyChanged, validatePolicyControl(req, fence));
    req.row_policy_publication.?.owner_group_id = 3;
    req.deletes = &.{"a"};
    try std.testing.expectError(error.InvalidBatchRequest, validatePolicyControl(req, fence));
}

fn writeProtocol(req: types.BatchRequest) u16 {
    if (req.row_policy_publication != null) return protocol.batch_coupled_schema_policy_protocol_version;
    // Qualify cancellation before preparing a split so losing a voter after
    // preparation does not leave the surviving quorum unable to roll it back.
    if (req.split_transition != null or req.split_checkpoint != null) return protocol.batch_split_cancel_protocol_version;
    if (forwarding.retirementControlProtocol(req)) |floor| return floor;
    if (req.relational_topology != null) return retirement_protocol;
    if (forwarding.externalTransactionProtocol(req)) |floor| return floor;
    if (req.transaction != null) return transaction_protocol;
    return row_protocol;
}

fn requireRows(req: types.BatchRequest) !void {
    if (req.source_producer != .unlabelled and req.source_producer != .ordinary) return error.UnsupportedTableCommand;
    if (req.commit_requires == .direct_enrichments or (req.writes.len == 0 and req.transforms.len == 0 and req.deletes.len == 0))
        return error.UnsupportedTableCommand;
    // Internal row forwarding decodes an unmarked revision scheme as legacy.
    // encodeRows preserves that decision through the shared Raft row encoder.
    const defaults: types.BatchRequest = .{};
    inline for (@typeInfo(types.BatchRequest).@"struct".field_names) |field| {
        if (comptime std.mem.eql(u8, field, "writes") or std.mem.eql(u8, field, "transforms") or std.mem.eql(u8, field, "deletes") or
            std.mem.eql(u8, field, "source_producer") or std.mem.eql(u8, field, "sync_level") or std.mem.eql(u8, field, "timestamp_ns") or
            std.mem.eql(u8, field, "document_version_scheme") or std.mem.eql(u8, field, "commit_requires")) continue;
        const v = @field(req, field);
        if (comptime @typeInfo(@TypeOf(v)) == .pointer and @typeInfo(@TypeOf(v)).pointer.size == .slice) {
            if (v.len != 0) return error.UnsupportedTableCommand;
        } else if (!std.meta.eql(v, @field(defaults, field))) return error.UnsupportedTableCommand;
    }
}

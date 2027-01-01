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
const record_reader = @import("antfly-json").records;
const WindowedKey = @import("quepaxa").WindowedKey;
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
const ReadSafetyBarrier = @import("antfly_local_sources").storage_read_consistency.ReadSafetyBarrier;
const types = @import("antfly_local_sources").storage_db_types;
const runtime = @import("runtime.zig");
const KernelOwner = @import("../api/kernel_owner_source.zig").ProvisionedKernelOwnerSource;
const OwnerDescriptor = @import("../storage/kernel_owner_descriptor.zig").Descriptor;
const protocol = @import("../common/data_raft_protocol.zig");
const shard_work = @import("quepaxa_work.zig");
const local = @import("antfly_local_sources");
const sql_locks = local.storage_pessimistic_lock_control;
const OrderedControl = @import("ordered_control.zig").Command;
const HistoryCommand = local.api_local_table_writes.table_write_source.history_consumer.Command;
const TopologyCommand = local.storage_db_relational_integrity_topology_contract.Command;
const InitialChildBootstrap = local.storage_db_relational_initial_child_publication.Bootstrap;
const InitialChildMutation = struct {
    predecessor: u64,
    command: TopologyCommand,
};
pub const WorkToken = shard_work.Token;

// Work assignment indexes survive a remount. The host generation only
// identifies the local entry held for this synchronous dispatch.
const BatchWork = struct {
    token: WorkToken,
    receipt: ?*types.OrderedApplyReceipt = null,
    mount_generation: ?u64,
};

// Only the private install port has the catalog decision. The voter handling
// that request need not hold a background worker's assignment. Both kinds
// of authority are local and must pin the proposing mount through admission.
const MountedBatch = union(enum) {
    work: BatchWork,
    policy: u64,
};

const MountedControl = struct {
    command: OrderedControl,
    receipt: *?types.OrderedApplyReceipt,
    mount_generation: u64,
};

// Internal continuation identity. Reopening at the same numeric slot is
// insufficient if the installed route, primary or voter roster changed.
const SplitReadIdentity = struct {
    prefix: Activation.QuePaxaPrefix,
    primary_root: u128,
    target: [32]u8,
};

pub const SplitSourceCursor = struct {
    statement: ?SplitReadIdentity = null,
    index: u64,
    after_key: []const u8,
};

pub const SplitSourcePage = struct {
    statement: ?SplitReadIdentity = null,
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

    // Rows can reach the projection before the owner records a durable
    // refusal and empties their delta. The quorum read certifies only its
    // applied prefix, even if the projection has a later sequence.
    fn upperBound(after: u64, projected: u64, requested: ?u64, applied: u64) !u64 {
        const last = requested orelse projected;
        if (after > last or last > projected or last > applied) return error.PrefixChanged;
        return last;
    }
};

pub const OnlineReadAccess = enum { live_merge, retained_merge, rewrite_source };

pub const MergeReadCut = struct {
    configuration: u64,
    requires_live_route: bool = false,
    ordinary_source: ?projection_wire.AppliedMergeSourceState = null,
    split_active: bool = false,
    receiver_active: bool = false,
};

pub const SqlLockAuthorizer = struct {
    ptr: *anyopaque,
    check: *const fn (*anyopaque, std.mem.Allocator, u64, []const u8, sql_locks.Command, operation.RequestContext) anyerror!sql_locks.Command,
};

pub const ReplicatedTransactionAuthorizer = struct {
    ptr: *anyopaque,
    check: *const fn (*anyopaque, std.mem.Allocator, u64, []const u8, types.BatchRequest, operation.RequestContext) anyerror!void,

    /// Both statement and ordinary proposals must validate the captured
    /// publication or source grant immediately before attempting consensus.
    fn require(
        hook: ?ReplicatedTransactionAuthorizer,
        alloc: std.mem.Allocator,
        group: u64,
        table: []const u8,
        req: types.BatchRequest,
        context: operation.RequestContext,
    ) !void {
        const txn = req.transaction orelse return;
        if (req.replicationSourcePermit() == null and (txn != .prepare or txn.prepare.publication_capture == null)) return;
        const authorizer = hook orelse return error.UnsupportedTableCommand;
        try authorizer.check(authorizer.ptr, alloc, group, table, req, context);
    }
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
pub const protected_snapshot_decoder_version = protocol.quepaxa_portable_native_snapshot_protocol_version;
pub const consensus_proof_decoder_version = protocol.batch_protocol_version;
pub const generation_successor_decoder_version: u16 = protocol.quepaxa_generation_successor_decoder_version;
pub const context_capability: u64 = 1 << 8;
pub const model_rotation_capability: u64 = 1 << 9;
pub const ordered_repair_capability: u64 = 1 << 10;
/// Snapshot and generation decoder floors do not imply support for
/// producer seals. Probe the authenticated capability on every member.
pub const guarded_vector_capability: u64 = 1 << 11;
pub const statement_audience_capability: u64 = 1 << 12;
pub const linked_storage_capabilities = context_capability | model_rotation_capability | ordered_repair_capability | guarded_vector_capability | statement_audience_capability;
const context_protocol = protocol.batch_context_inherited_rows_protocol_version;

pub fn artifactReaderCapabilities(reader: @import("batch_requirements.zig").ArtifactReader) u64 {
    return switch (reader) {
        .model_rotation => model_rotation_capability,
        .ordered_repair => model_rotation_capability | ordered_repair_capability,
        .statement_audience => context_capability | statement_audience_capability,
    };
}

fn validActivatedWriteProtocol(version: u16) bool {
    return version <= decoder_version or protocol.isQuePaxaDirectoryMarker(version);
}

/// Only after the live transfer probe. Preserve restored Raft and statement
/// markers. Probe-only decoders and reserved gaps are never durable floors.
fn needsProtectedCompactionBarrier(active: u16) !bool {
    if (protocol.isQuePaxaDirectoryMarker(active)) return false;
    if (active > decoder_version) return error.WrongHandoffApplication;
    return true;
}

test "QuePaxa mounted protected compaction preserves backend markers after live transfer admission" {
    const t = std.testing;
    try t.expect(try needsProtectedCompactionBarrier(0));
    try t.expect(try needsProtectedCompactionBarrier(protocol.batch_protocol_version));
    for ([_]u16{ protected_snapshot_decoder_version, protocol.raft_portable_native_snapshot_protocol_version, protocol.statement_version }) |version| {
        try t.expect(validActivatedWriteProtocol(version));
        try t.expect(!try needsProtectedCompactionBarrier(version));
    }
    for (protocol.quepaxa_generation_successor_decoder_version..protocol.statement_version) |candidate| {
        const version: u16 = @intCast(candidate);
        try t.expect(!validActivatedWriteProtocol(version));
        try t.expectError(error.WrongHandoffApplication, needsProtectedCompactionBarrier(version));
    }
    try t.expectError(error.WrongHandoffApplication, needsProtectedCompactionBarrier(protocol.statement_version + 1));
}

pub const five_voter_successor_decoder_version: u16 = protocol.quepaxa_five_voter_merge_decoder_version + 1;
pub const decoder_version = protocol.batch_protocol_version;
// The first hosted release includes schema controls, SQL DROP fencing,
// distributed transactions, and SQL locks. A decoding quorum can activate them.
const baseline_decoder_version = protocol.batch_sql_lock_protocol_version;
comptime {
    std.debug.assert(decoder_version >= baseline_decoder_version);
    std.debug.assert(baseline_decoder_version >= protocol.batch_schema_owner_control_protocol_version);
    std.debug.assert(baseline_decoder_version >= retirement_protocol);
}
const restore_protocol = protocol.batch_document_retirement_protocol_version;
const restore = local.storage_db_restore_staging_contract;

pub const RestoreBinding = struct {
    const Origin = @import("../replication/quepaxa_table_identity.zig").RestoreOrigin;
    reservation: @import("../metadata/initial_placement.zig").RestoreReservation,
    scope_digest: [32]u8,
    target: local.storage_db_doc_identity_namespace.Namespace,

    frozen_base: ?local.storage_db_relational_frozen_contract.Binding = null,

    pub fn fromScope(scope: restore.Scope) !RestoreBinding {
        var result = fromOrigin(try Origin.fromScope(scope));
        result.frozen_base = scope.frozen_base;
        return result;
    }

    pub fn fromOrigin(proof: Origin) RestoreBinding {
        return .{
            .reservation = proof.reservation,
            .scope_digest = proof.scope_digest,
            .target = proof.target,
        };
    }

    // One group orders both images. Only the live scope can delegate, and
    // only to the frozen receipt it committed to before provisioning.
    fn forOwner(self: RestoreBinding, scope: restore.Scope) !RestoreBinding {
        const candidate = try fromScope(scope);
        if (std.meta.eql(self, candidate)) return self;
        const expected = self.frozen_base orelse return error.RestoreStagingScopeChanged;
        if (candidate.frozen_base != null or !std.meta.eql(candidate.reservation, self.reservation) or
            !candidate.target.eql(self.target)) return error.RestoreStagingScopeChanged;
        const actual = local.storage_db_relational_frozen_contract.Binding.fromScope(scope) catch return error.RestoreStagingScopeChanged;
        if (!std.meta.eql(expected, actual)) return error.RestoreStagingScopeChanged;
        return candidate;
    }

    // A published restore keeps its application and physical namespace
    // through later route changes. Never substitute a routed table root.
    fn requireNamespace(self: RestoreBinding, group: u64, table: u64, shard: u64, range: u64) !void {
        if (group != self.target.shard_id or !self.target.eql(.{
            .table_id = table,
            .shard_id = shard,
            .range_id = range,
        })) return error.IdentityNamespaceMismatch;
    }

    pub fn origin(self: RestoreBinding) Origin {
        return .{ .reservation = self.reservation, .scope_digest = self.scope_digest, .target = self.target };
    }

    fn requireValidationTransaction(req: types.BatchRequest, txn: types.TransactionMutation, recovery: bool) !types.BatchRequest {
        const allowed: types.TransactionMutation = switch (txn) {
            .begin => |begin| .{ .begin = .{
                .txn_id = begin.txn_id,
                .begin_timestamp = begin.begin_timestamp,
                .created_at_ns = begin.created_at_ns,
                .topology_epoch = begin.topology_epoch,
                .retain_terminal = begin.retain_terminal,
                .participants = begin.participants,
                .ordinary_producer = begin.ordinary_producer,
            } },
            .prepare => |prepare| .{ .prepare = .{
                .txn_id = prepare.txn_id,
                .topology_epoch = prepare.topology_epoch,
                .ordinary_producer = prepare.ordinary_producer,
            } },
            .resolve => |resolve| .{ .resolve = .{
                .txn_id = resolve.txn_id,
                .status = resolve.status,
                .commit_version = resolve.commit_version,
            } },
            .acknowledge => |ack| .{ .acknowledge = .{ .txn_id = ack.txn_id, .participant = ack.participant } },
            .acknowledge_many => |ack| .{ .acknowledge_many = .{ .txn_id = ack.txn_id, .participants = ack.participants } },
            .cleanup => |cleanup| if (recovery) .{ .cleanup = cleanup } else return error.InvalidRestoreStagingCommand,
            .publish_completion => return error.InvalidRestoreStagingCommand,
        };
        if (!std.meta.eql(txn, allowed)) return error.InvalidRestoreStagingCommand;
        var admitted = req;
        // Scoped resolution has a durable applied result even when the
        // coordinator only requires proposal admission for its phase-two RPC.
        if (txn == .resolve and req.sync_level == .propose) admitted.sync_level = .write;
        if (admitted.sync_level != .write) return error.InvalidRestoreStagingCommand;
        if (txn == .prepare) {
            try merge_write.validateFields(admitted, &.{
                "transaction",               "restore_staging_scope",               "restore_staging_plan_id", "timestamp_ns",
                "relational_schema_version", "relational_integrity_generation_set", "schema_version",          "predicates",
                "integrity",                 "integrity_commands",                  "relational_activation",
            });
        } else try merge_write.validateFields(admitted, &.{ "transaction", "restore_staging_scope", "restore_staging_plan_id" });
        return admitted;
    }

    fn requireBatch(self: RestoreBinding, req: types.BatchRequest, recovery: bool) !types.BatchRequest {
        if (!std.meta.eql(req.restore_staging_scope, @as(?[32]u8, self.scope_digest)) or
            !std.meta.eql(req.restore_staging_plan_id, @as(?[16]u8, self.reservation.plan_id))) return error.RestoreStagingScopeChanged;
        if (req.transaction) |txn| return requireValidationTransaction(req, txn, recovery);
        if (req.sync_level != .write) return error.InvalidRestoreStagingCommand;
        if (req.relational_topology) |command| {
            const install = command.generation_handoff_install orelse return error.InvalidRestoreStagingCommand;
            const fence = command.fence;
            if (command.action != .install_generation_handoff or fence.role != .rewrite_destination or
                fence.owner_group_id != self.target.shard_id or !fence.namespace.eql(self.target) or
                !std.mem.eql(u8, &install.scope, &self.scope_digest) or
                !std.mem.eql(u8, &try @import("../metadata/restore_staging.zig").idForAttempt(fence.transition_id, fence.attempt), &self.reservation.plan_id))
                return error.RestoreStagingScopeChanged;
            const allowed: @TypeOf(command) = .{ .action = .install_generation_handoff, .fence = fence, .generation_handoff_install = install };
            if (!std.meta.eql(command, allowed)) return error.InvalidRestoreStagingCommand;
            try install.validate();
            try merge_write.validateFields(req, &.{ "relational_topology", "restore_staging_scope", "restore_staging_plan_id" });
            var admitted = req;
            admitted.document_version_scheme = .admit_current;
            return admitted;
        }
        const control = req.restore_staging orelse return error.InvalidRestoreStagingCommand;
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
    recovery_work: ?WorkToken = null,
    batch: types.BatchRequest,
    predecessor: u64,
};

pub const SplitBinding = struct {
    reservation: placement.SplitReservation,
    destination_group: u64,
};

/// Provision this binding independently on each voter, including on restart.
/// The manifest and authenticated peer frames use its application ID. Slot one
/// also binds the complete activation payload in the ordered history.
const Activation = @import("../metadata/storage/statement_activation.zig");
const ParentReply = @import("../api/distributed_txn.zig").ParentReply;
const StatementDrain = @import("statement_route.zig").Drain;

// Legacy cutover and committed statement cutover have distinct authorities.
// A pending transition by itself never permits signing either side's cut.
fn checkSplitCutoverGrant(phase: @FieldType(transition_state.SplitTransitionRecord, "phase"), cut: ?split_cutover.Cut, requested: ?[32]u8, decision: ?[]const u8) !void {
    if (decision) |bytes| {
        if (phase != .cutover_pending or cut == null or !Activation.Split.Decision.isSplit(bytes) or
            !std.meta.eql(requested orelse return error.TopologyChanged, Activation.Split.Publication.identity(bytes)))
            return error.TopologyChanged;
        try cut.?.validate();
    } else if (phase != .finalizing or requested != null) return error.TopologyChanged;
}

fn checkExecutedSplitCut(cut: split_cutover.Cut, config: Activation.QuePaxaConfig, executed: Activation.QuePaxaPrefix) !void {
    if (executed.index != cut.index or !std.meta.eql(executed.config, config) or !std.meta.eql(executed.hash, cut.digest))
        return error.PrefixChanged;
}

// A real seal belongs to its selected voter. A replica answering a retry
// does not prove the selected voter moved. Only a fresh retirement grant
// may substitute another voter of the same ordered application.
fn splitParentChallenge(route: Activation.Range, mounted: Activation.Range, early: bool, retirement: ?[32]u8) !?[32]u8 {
    if (route.quepaxa == null) return error.InvalidTimelineOwner;
    if ((early or retirement == null) and !std.meta.eql(mounted, route)) return error.StatementPlacementChanged;
    const base = retirement orelse return null;
    return try Activation.Split.Retirement.mountedChallenge(base, route, mounted);
}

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
        if (self.fk_reservation) |proof| {
            if (self.native_first or self.restore_binding != null or self.split_binding != null) return error.InvalidTableBinding;
            return identity.initialForeignKey(self.metadata_group, self.metadata_incarnation, self.table_id, self.table, proof);
        }
        if (self.restore_binding) |binding| {
            if (self.native_first or self.split_binding != null) return error.InvalidTableBinding;
            return binding.origin().applicationId(self.metadata_group, self.metadata_incarnation, self.table_id, self.table);
        }
        if (self.split_binding) |binding| {
            if (self.native_first) return error.InvalidTableBinding;
            return identity.splitDestination(self.metadata_group, self.metadata_incarnation, self.table_id, self.table, binding.reservation, binding.destination_group);
        }
        const domain = if (self.native_first) "antfly-quepaxa-native-first-table-v1" else identity.routed_domain;
        var hash = try identity.start(domain, self.metadata_group, self.metadata_incarnation, self.table_id);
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

const WorkProbe = @import("quepaxa_work_probe.zig").WorkProbe;
const RemoteWorkProbe = @import("quepaxa_work_probe.zig").RemoteWorkProbe;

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
    const Anchor = @import("quepaxa").membership.Anchor;
    // A receipt lives only on the surviving host. A regular remount,
    // process restart or second voter change cannot reuse it. The host slot
    // already binds the group, table, application, node and catalog realm.
    const SealedMount = struct {
        generation: u64,
        epoch: u64,
        incarnation: [32]u8,
        floor: u64,
        parent_seal: ?u64,
        seal: Anchor,

        fn admits(self: @This(), generation: u64, proof: ReadSafetyBarrier.FrozenProof) bool {
            const cut = proof.quepaxa orelse return false;
            return generation > 1 and self.generation == generation - 1 and cut.mount_generation == self.generation and
                cut.configuration == self.epoch and std.meta.eql(cut.incarnation, self.incarnation) and
                proof.applied_index >= self.floor and proof.applied_index < self.seal.index and
                cut.parent_seal == (if (self.parent_seal == proof.applied_index) self.parent_seal else null);
        }
    };
    const Slot = struct {
        table_id: u64,
        application: u64,
        generation: u64 = 0,
        entry: ?*Entry = null,
        sealed: ?SealedMount = null,
    };
    const Entry = struct {
        generation: u64,
        predecessor: ?SealedMount,
        validate_predecessor: *const fn (*anyopaque, u64, ReadSafetyBarrier.FrozenProof, Anchor, ?u64, types.CancellationToken) anyerror!void,
        reads: ReadSafetyBarrier,
        writes: writes.ReplicatedBatcher,
        statement_queue: WriteQueue = .{},
        max_local_batch: usize,
        identified_batch: *const fn (*anyopaque, std.mem.Allocator, metadata.CatalogRouteFence, []const u8, types.BatchRequest, types.CancellationToken, RequestKey) anyerror!void,
        issue_windowed_key: *const fn (*anyopaque, []const u8, operation.RequestContext) anyerror!WindowedKey,
        ordered_control: *const fn (*anyopaque, std.mem.Allocator, metadata.CatalogRouteFence, []const u8, MountedControl) anyerror!void,
        work: Work,
        generation_control: *const fn (*anyopaque, std.mem.Allocator, metadata.CatalogRouteFence, []const u8, TopologyCommand, types.CancellationToken) anyerror!void,
        private_child: *const fn (*anyopaque, std.mem.Allocator, []const u8, metadata.MetadataClusterIncarnation, InitialChildBootstrap, operation.RequestContext, ?InitialChildMutation) anyerror!u64,
        split_destination: *const fn (*anyopaque, std.mem.Allocator, types.BatchRequest, operation.RequestContext, WorkToken) anyerror!u64,
        split_topology_read_barrier: *const fn (*anyopaque, placement.SplitReservation, types.CancellationToken) anyerror!void,
        split_median_key: *const fn (*anyopaque, std.mem.Allocator, u64) anyerror!?[]u8,
        attest_split_cutover: *const fn (*anyopaque, std.mem.Allocator, split_cutover.Request, transition_state.SplitTransitionRecord, TableStorageSettings, placement.Genesis.Member, signing.State, *const signing.PqIdentity, operation.RequestContext, ?Activation.Split.Delivery.Checked) anyerror!split_cutover.Observation,
        restore_control: *const fn (*anyopaque, std.mem.Allocator, []const u8, ?RestoreMutation, OwnerDescriptor, operation.RequestContext) anyerror!u64,
        return_source_control: ?*const fn (*anyopaque, std.mem.Allocator, []const u8, return_source.Membership, return_source.Command, operation.RequestContext) anyerror![]u8 = null,
        active: usize = 0,
        retiring: bool = false,
        drained: std.Io.Condition = .init,
    };
    const WorkMode = enum { current, recover, context, artifact_control };
    /// Tracks fresh anonymous document rows, queued or submitted directly.
    /// Receipt lookups and worker mutations may have an earlier decision.
    pub const RowAttempt = struct {
        shared_effects: ?*bool,
        dispatch: @import("../replication/write_outcome.zig").RowDispatch = .preparing,

        fn noteSubmission(self: *RowAttempt) void {
            self.dispatch = .submitted;
            if (self.shared_effects) |flag| flag.* = true;
        }

        // The proposal or apply task has joined. Another local driver
        // may have checkpointed the choice in the meantime. Probe
        // once without waiting for the replica lock or advancing the log.
        fn completedResult(self: RowAttempt, peer: anytype, sink: anytype, index: u64, proposal: TableProposal, bytes: []const u8) ?@import("../common/replicated_write.zig").CommandResult {
            if (self.dispatch != .submitted or proposal != .anonymous) return null;
            return completedSlot(peer, sink, index, proposal.anonymous, bytes);
        }

        // Results.outcome verified the slot, command digest and prefix.
        // Only the matching durable no-effect decision can release all
        // members of this batch. Preserve dispatch for individual requests.
        fn noteResult(self: RowAttempt, result: @import("../common/replicated_write.zig").CommandResult) void {
            const flag = self.shared_effects orelse return;
            const rejection = result.rejection orelse return;
            if (result.primary_effect_absent and (rejection == error.IntentConflict or rejection == error.HistoryFull))
                flag.* = false;
        }

        pub fn failure(self: RowAttempt, err: anyerror) anyerror {
            // The queue needs the original cause to resolve the entire batch.
            // Only the result of a single request goes back to the caller.
            if (self.shared_effects != null) return err;
            return self.dispatch.failure(err);
        }
    };

    pub const StatementRead = struct {
        owner: *KernelOwner,
        table: []const u8,
        descriptor: KernelOwner.LoadedDescriptor,
        fence: metadata.CatalogRouteFence,
        participant: ?[16]u8,
        /// Only the isolated SQL group route admits predecessor controls.
        sql_predecessor: bool = false,
        /// Internal owner-only controls authenticate the work assignment at
        /// the very prefix used for statement admission. Never sent on RPC.
        work: ?struct {
            token: WorkToken,
            receipt: ?*types.OrderedApplyReceipt,
            predecessor: ?*const merge_write.OrderedAdmission = null,
        } = null,
        // Topology admission and receipt destination are local to one
        // submission. They never cross the consensus or RPC boundary.
        control: ?MountedControl = null,
        policy_install: bool = false,
        evidence: KernelOwner.StatementEvidence = .decision,
        // The precomputed admission digest, only for a local projection
        // pass after all participants replied. Never send across an RPC.
        delivery_target: ?[32]u8 = null,
        row_attempt: ?*RowAttempt = null,
        deadline_ns: u64,
        cancellation: types.CancellationToken = .none,

        // All mounted probes use the original native deadline and owner
        // cancellation, including retries while a receipt is being applied.
        fn verifierFor(self: *const @This(), group: u64) KernelOwner.StatementVerifier {
            return self.owner.statementVerifier(group, self.table, self.descriptor, .{
                .deadline_ns = self.deadline_ns,
                .cancellation = self.cancellation,
            });
        }

        fn recordChoice(self: *const @This(), epoch: u64, index: u64) void {
            if (self.work) |work| if (work.receipt) |out| {
                out.* = .{ .term = work.token.configuration, .index = index };
            };
            if (self.control) |control| control.receipt.* = .{ .term = epoch, .index = index };
        }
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

        // The range is a value selected from this request's authenticated
        // preparation. Check each new observation against that same owner.
        // The ordered proposal still verifies the exact mounted prefix.
        fn requirePreparedOwner(self: *const @This(), route: Activation.Range) !void {
            if (route.primary_root != self.primary_root or !std.meta.eql(route.placement, self.placement) or
                !std.meta.eql(route.quepaxa orelse return error.InvalidTimelineOwner, self.config))
                return error.InvalidTimelineOwner;
        }
    };

    pub const BaselinePhase = enum { uninstalled, drained, installed };

    // This is only a routing hint. Each operation verifies the durable
    // cut again against a live quorum on its own mount.
    pub fn baselinePhase(self: *TableHost, group: u64) !BaselinePhase {
        const entry = (try self.acquire(group)) orelse return error.ReadUnavailable;
        defer self.release(entry);
        const phase = entry.work.baseline_phase orelse return error.ReadUnavailable;
        return phase(entry.work.ptr, self.alloc, group);
    }

    pub fn inspectInitialOwner(self: *TableHost, read: StatementRead, challenge: [32]u8, signer: *const Activation.StatementSigner) !Activation.OwnerProof {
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
    pub fn prepareDrain(self: *TableHost, read: StatementRead, plan: Activation.Intent, accepted: [32]u8, signer: *const Activation.StatementSigner) !Activation.OwnerProof {
        const route = try self.preparedBaselineRange(read, plan, accepted);
        const initial = try self.observeBaseline(read);
        if (initial.authority != .work or signer.root.root_incarnation != initial.placement.root or
            !std.meta.eql(route.quepaxa.?, initial.config)) return error.InvalidTimelineOwner;
        if (initial.placement.node != route.placement.node) {
            // A non-selected voter cannot raise the floor or drain. Allow
            // metadata to reselect it, then require a new drain request.
            var candidate = route;
            candidate.placement = initial.placement;
            candidate.primary_root = initial.primary_root;
            _ = try plan.validateMountedRange(candidate);
            const candidate_verifier = read.verifierFor(route.group);
            try candidate_verifier.verifyUninstalledRange((try plan.timeline()).lineage, route.bounds, initial.primary_root);
            return Activation.OwnerProof.signReplacement(accepted, plan.table, route.group, initial.placement, initial.primary_root, .{
                .config = initial.config,
                .index = initial.index,
                .hash = initial.hash,
            }, signer);
        }
        try initial.requirePreparedOwner(route);
        const verifier = read.verifierFor(route.group);
        try verifier.verifyUninstalledRange((try plan.timeline()).lineage, route.bounds, initial.primary_root);
        const ready = if (initial.batch_protocol >= protocol.statement_version) initial else try self.ensureBaselineProtocol(read, initial);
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
    pub fn proveDrainedOwner(self: *TableHost, read: StatementRead, plan: Activation.Intent, accepted: [32]u8, signer: *const Activation.StatementSigner) !Activation.OwnerProof {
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
            cut.batch_protocol < protocol.statement_version) return error.InvalidTimelineOwner;
        mounted_range.placement = cut.placement;
        mounted_range.primary_root = cut.primary_root;
        mounted_range.quepaxa = cut.config;
        _ = try plan.validateMountedRange(mounted_range);
        const verifier = read.verifierFor(group);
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
            .decoder = protocol.statement_version,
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
        try expected.requirePreparedOwner(route);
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
        delivery: ?DeliveryProof = null,

        fn bindMount(cut: *StatementCut, generation: u64) !void {
            const mounted = cut.proof.quepaxa orelse return error.InvalidTimelinePosition;
            if (generation == 0) return error.InvalidTimelinePosition;
            if (mounted.mount_generation != 0 and mounted.mount_generation != generation) return error.PrefixChanged;
            cut.proof.quepaxa.?.mount_generation = generation;
            if (cut.delivery) |*delivery| delivery.cut.mount_generation = generation;
        }
    };

    /// Local evidence for one committed participant. Never authorize another
    /// proposal, a statement read or a remote request with this observation.
    pub const DeliveryProof = struct {
        group: u64,
        root: u128,
        index: u64,
        cut: ReadSafetyBarrier.FrozenProof.QuePaxaCut,

        // Peer.readSnapshot holds the replica mutex after application. Bind
        // the raw split projection to this same checkpoint. A pristine group
        // can lack a separate range key until split PREPARE. Require positive
        // evidence from the installed statement route even for such a group.
        fn atCheckpoint(store: anytype, a: std.mem.Allocator, group: u64, root: u128, proof: ReadSafetyBarrier.FrozenProof, target: [32]u8) ?DeliveryProof {
            const cut = proof.quepaxa orelse return null;
            if (group == 0 or root == 0 or proof.applied_index == 0 or cut.configuration == 0) return null;
            var split = store.observeSplitControl(a, group) catch return null;
            defer split.deinit(a);
            if (split.state != null or split.terminal != null or
                split.acknowledgement != null or split.delta_sequence != 0) return null;
            const projected = store.observeMergeMembership(a, group) catch return null;
            const head = projected.statement_head orelse return null;
            if (projected.applied_index != proof.applied_index or !proof.matchesStatement(head.position) or
                head.seal != null or projected.statement_drain != null or
                projected.receiver != null or projected.source_scope != null or
                !std.meta.eql(projected.statement_target orelse return null, target)) return null;
            return .{ .group = group, .root = root, .index = proof.applied_index, .cut = cut };
        }

        fn matches(self: @This(), group: u64, root: u128, proof: ReadSafetyBarrier.FrozenProof) bool {
            return self.group == group and self.root == root and self.index == proof.applied_index and
                self.cut.mount_generation != 0 and std.meta.eql(self.cut, proof.quepaxa orelse return false);
        }
    };

    pub const SourceStep = struct {
        token: WorkToken,
        command: types.SplitTransitionMutation,
        sequence: ?u64,
        ptr: *anyopaque,
        authorize: *const fn (*anyopaque, std.mem.Allocator, @import("../metadata/http_routes.zig").StatementPreparationRequest, operation.RequestContext) anyerror!@import("../metadata/http_routes.zig").StatementSourceGrant,
    };

    pub const StatementAction = union(enum) {
        source: SourceStep,
        mutation: struct {
            rows: types.BatchRequest,
            clock: local.storage_db_apply_receipts.visibility.RowClock,
            decision: ?*const @import("statement_entry.zig").DecisionPlan = null,
            client: ?RequestIdentity = null,
        },
        close: @import("statement_close.zig").CloseSchedule.Target,
    };

    pub const CloseObserver = struct {
        pub const Progress = local.storage_db_apply_receipts.visibility.Progress;
        ptr: *anyopaque,
        sampled: *const fn (*anyopaque, Progress) void,
    };

    const Submission = union(enum) {
        prepared: *const StatementCut,
        rows: struct { generation: u64, root: *u128 },
        scheduled: struct { generation: u64, observer: CloseObserver },
    };

    /// No external vote or decision depends on an earlier observation
    /// for an idle close. Sample once under this mount and submit against
    /// exactly that prefix. Null means the captured range already covers
    /// the target or has been sealed.
    pub fn tryCloseStatement(self: *TableHost, read: StatementRead, goal: @import("statement_close.zig").CloseSchedule.Target, observer: CloseObserver) !?u64 {
        if (read.participant != null or read.delivery_target != null) return error.InvalidTimelineVote;
        const entry = (try self.acquire(read.fence.route.group_id)) orelse return error.ReadUnavailable;
        defer self.release(entry);
        const submit = entry.work.submit_statement orelse return error.ReadUnavailable;
        return submit(entry.work.ptr, self.alloc, &read, .{ .scheduled = .{ .generation = entry.generation, .observer = observer } }, .{ .close = goal });
    }

    /// Park the real FIFO until two normal callers are pending. The tests
    /// can then force a combined command without depending on scheduling.
    pub const HeldStatementQueue = if (@import("builtin").is_test) struct {
        host: *TableHost,
        entry: ?*Entry,

        pub fn hold(host: *TableHost, group: u64) !@This() {
            const entry = (try host.acquire(group)) orelse return error.TableNotMounted;
            errdefer host.release(entry);
            const queue = &entry.statement_queue;
            try queue.mutex.lock(host.io);
            defer queue.mutex.unlock(host.io);
            if (queue.held or entry.max_local_batch < 2) return error.TestUnexpectedResult;
            queue.held = true;
            return .{ .host = host, .entry = entry };
        }

        pub fn waitForPair(self: @This()) !void {
            const queue = &self.entry.?.statement_queue;
            const io = self.host.io;
            const deadline = std.Io.Clock.Timestamp.fromNow(io, .{ .clock = .awake, .raw = .fromSeconds(3) });
            while (true) {
                try queue.mutex.lock(io);
                const ready = queue.pending.first != queue.pending.last;
                queue.mutex.unlock(io);
                if (ready) return;
                if (std.Io.Clock.Timestamp.now(io, .awake).compare(.gte, deadline)) return error.Timeout;
                try io.sleep(.fromMilliseconds(1), .awake);
            }
        }

        pub fn release(self: *@This()) void {
            const entry = self.entry orelse return;
            entry.statement_queue.release(self.host.io);
            self.host.release(entry);
            self.entry = null;
        }
    } else void;

    // The caller has sampled peer votes against expected. No command can
    // inherit votes from another mount or be re-encoded on a later slot.
    /// Queue before observing the statement prefix. Concurrent writers on
    /// this mount then prepare against the result of the previous proposal.
    /// Registration pins the queue, never a consensus lock or a write proof.
    pub fn queueStatementRows(self: *TableHost, alloc: std.mem.Allocator, table: []const u8, req: types.BatchRequest, fence: metadata.CatalogRouteFence, clock: catalog.RoutingBudget, cancellation: types.CancellationToken, context: anytype, comptime submit: anytype) !void {
        const entry = (try self.acquire(fence.route.group_id)) orelse return error.PreDispatchDecisionAdmissionUnavailable;
        defer self.release(entry);
        const queue = &entry.statement_queue;
        var waiter: WriteQueue.Waiter = .{ .work = .{
            .table = table,
            .req = req,
            .fence = fence,
            .required_protocol = protocol.statement_version,
            .deadline = clock.deadline_ns.?,
            .quorum = .{ .io = self.io, .clock = clock, .cancellation = cancellation },
        } };
        const acquired = queue.acquire(&waiter) catch |err| {
            if (waiter.state == .completed) return err;
            return @import("../replication/write_outcome.zig").preDispatchRoutingError(err, true);
        };
        if (!acquired) return;
        defer queue.release(self.io);
        try queue.submit(alloc, table, waiter.work, entry.max_local_batch, context, submit);
    }

    pub fn directStatementRows(rows: types.BatchRequest) bool {
        return rows.source_producer == .ordinary and rows.hasOnlyOrdinaryDocumentEffects();
    }

    /// A routed row mutation has no participant plan to build between
    /// observation and ordering. Pin one mount across both steps and return
    /// the very root used for admission, including on a receipt replay.
    pub fn submitMutation(self: *TableHost, read: StatementRead, prepared: ?StatementCut, mutation: @FieldType(StatementAction, "mutation")) !u128 {
        if (prepared) |cut| {
            _ = try self.submitStatement(read, cut, .{ .mutation = mutation });
            return cut.observed.progress.binding.root;
        }
        if (read.participant != null or read.work != null or read.control != null or read.sql_predecessor or
            read.delivery_target != null or (read.evidence != .decision and read.evidence != .client) or mutation.decision != null or
            !directStatementRows(mutation.rows)) return error.InvalidTimelineVote;

        const entry = (try self.acquire(read.fence.route.group_id)) orelse return error.MountedOwnerPending;
        defer self.release(entry);
        const submit = entry.work.submit_statement orelse return error.ReadUnavailable;
        var root: u128 = 0;
        _ = (try submit(entry.work.ptr, self.alloc, &read, .{ .rows = .{ .generation = entry.generation, .root = &root } }, .{ .mutation = mutation })) orelse return error.ReadUnavailable;
        return root;
    }

    pub fn submitStatement(self: *TableHost, read: StatementRead, expected: StatementCut, action: StatementAction) !u64 {
        const entry = (try self.acquire(read.fence.route.group_id)) orelse return error.MountedOwnerPending;
        defer self.release(entry);
        const proof = expected.proof.quepaxa orelse return error.InvalidTimelineOwner;
        if (entry.generation != proof.mount_generation) return error.SqlRelationOwnerChanged;
        const submit = entry.work.submit_statement orelse return error.ReadUnavailable;
        return (try submit(entry.work.ptr, self.alloc, &read, .{ .prepared = &expected }, action)) orelse return error.ReadUnavailable;
    }

    pub fn observeStatement(self: *TableHost, read: StatementRead) !StatementCut {
        const group = read.fence.route.group_id;
        const entry = (try self.acquire(group)) orelse return error.ReadUnavailable;
        defer self.release(entry);
        const observe = entry.work.observe_statement orelse return error.ReadUnavailable;
        var cut = try observe(entry.work.ptr, &read);
        try cut.bindMount(entry.generation);
        return cut;
    }

    pub const DeliveryValidation = enum { local_prefix, quorum };

    pub fn validateDeliveredProjection(self: *TableHost, group: u64, proof: ReadSafetyBarrier.FrozenProof, root: u128, evidence: ?DeliveryProof, deadline: u64, cancellation: types.CancellationToken) !DeliveryValidation {
        return validateDelivery(self.readSafetyBarrier(), group, proof, root, evidence, deadline, cancellation);
    }

    fn validateDelivery(barrier: ReadSafetyBarrier, group: u64, proof: ReadSafetyBarrier.FrozenProof, root: u128, evidence: ?DeliveryProof, deadline: u64, cancellation: types.CancellationToken) !DeliveryValidation {
        try cancellation.check();
        if (@import("antfly_platform").time.monotonicNs() >= deadline) return error.DeadlineExceeded;
        // The original quorum already observed the irreversible decision.
        // Only an exact local freeze can preserve its split observation.
        // Published-prefix validation permits a later suffix and cannot
        // establish this. Keep full quorum and catalog validation otherwise.
        if (evidence) |cert| if (cert.matches(group, root, proof)) {
            if (barrier.vtable.try_capture_frozen) |capture| {
                const current: ?ReadSafetyBarrier.FrozenProof = capture(barrier.ptr, group) catch null;
                if (current) |now| if (std.meta.eql(proof, now)) {
                    try cancellation.check();
                    if (@import("antfly_platform").time.monotonicNs() >= deadline) return error.DeadlineExceeded;
                    return .local_prefix;
                };
            }
        };
        const validate = barrier.vtable.validate_frozen orelse return error.ReadUnavailable;
        try validate(barrier.ptr, group, proof, deadline, cancellation);
        return .quorum;
    }

    pub const Barrier = struct {
        round: [32]u8,
        mode: enum { inspect, order } = .order,
        ptr: *anyopaque,
        authorize: *const fn (*anyopaque, std.mem.Allocator, @import("../metadata/http_routes.zig").StatementPreparationRequest, operation.RequestContext) anyerror!@import("../metadata/http_routes.zig").StatementBarrierGrant,
        signer: *const Activation.StatementSigner,
    };

    /// The coordinator samples the predecessor before requesting the
    /// grant. Reopening the mount invalidates that sample even at the
    /// same numeric position.
    pub fn orderBarrier(self: *TableHost, read: StatementRead, before: StatementCut, barrier: Barrier) !Activation.OwnerProof {
        if (read.participant != null) return error.InvalidTimelineOwner;
        const entry = (try self.acquire(read.fence.route.group_id)) orelse return error.ReadUnavailable;
        defer self.release(entry);
        const cut = before.proof.quepaxa orelse return error.InvalidTimelineOwner;
        if (entry.generation != cut.mount_generation) return error.SqlRelationOwnerChanged;
        const order = entry.work.order_barrier orelse return error.ReadUnavailable;
        return order(entry.work.ptr, self.alloc, &read, &before, barrier);
    }

    pub fn proveInstalledOwner(self: *TableHost, read: StatementRead, plan: Activation.Intent, accepted: [32]u8, signer: *const Activation.StatementSigner) !Activation.OwnerProof {
        if (read.participant != null) return error.InvalidTimelineOwner;
        const entry = (try self.acquire(read.fence.route.group_id)) orelse return error.ReadUnavailable;
        defer self.release(entry);
        const prove = entry.work.installed_owner orelse return error.ReadUnavailable;
        return prove(entry.work.ptr, self.alloc, &read, plan, accepted, signer);
    }

    /// Delivery is authorized by a freshly loaded metadata preparation.
    /// A lost response is recovered on the same mount without another
    /// proposal. Failure to read the projection never implies absence.
    pub fn deliverBaseline(self: *TableHost, read: StatementRead, plan: Activation.Intent, accepted: [32]u8, signer: *const Activation.StatementSigner) !Activation.Ack {
        const route = try self.preparedBaselineRange(read, plan, accepted);
        if (read.participant != null or !std.meta.eql(read.fence.statement_timeline orelse return error.InvalidTimelineOwner, try plan.timeline()) or
            signer.root.root_incarnation != route.placement.root) return error.InvalidTimelineOwner;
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
            try expected.requirePreparedOwner(route);
            if (expected.authority != .drain or !std.meta.eql(expected.authority.drain, logical))
                return error.InvalidTableTransitionFence;
            _ = try install(entry.work.ptr, self.alloc, &read, expected, plan, accepted);
        }
        return recover(entry.work.ptr, self.alloc, &read, plan, accepted, signer);
    }

    pub fn recoverBaseline(self: *TableHost, read: StatementRead, plan: Activation.Intent, accepted: [32]u8, signer: *const Activation.StatementSigner) !Activation.Ack {
        if (read.participant != null) return error.InvalidTimelineOwner;
        const entry = (try self.acquire(read.fence.route.group_id)) orelse return error.ReadUnavailable;
        defer self.release(entry);
        const recover = entry.work.recover_baseline orelse return error.ReadUnavailable;
        return recover(entry.work.ptr, self.alloc, &read, plan, accepted, signer);
    }

    pub fn deliverSuccessor(self: *TableHost, a: std.mem.Allocator, read: StatementRead, install: runtime.DataServer.SplitInstallation, selected: Activation.Range, verifier: KernelOwner.StatementVerifier, signer: *const Activation.StatementSigner) !Activation.Split.Installed {
        if (read.participant != null or selected.group != read.fence.route.group_id or selected.quepaxa == null or
            !std.meta.eql(try self.preparedBaselineRange(read, install.plan.next, install.plan.next_preparation), selected))
            return error.InvalidTimelineOwner;
        const entry = (try self.acquire(selected.group)) orelse return error.ReadUnavailable;
        defer self.release(entry);
        const deliver = entry.work.deliver_successor orelse return error.ReadUnavailable;
        return deliver(entry.work.ptr, a, &read, install, selected, verifier, signer);
    }

    pub fn inspectSplitCopy(self: *TableHost, a: std.mem.Allocator, group: u64, row: transition_state.SplitTransitionRecord, nonce: [32]u8, verifier: KernelOwner.StatementVerifier, signer: *const Activation.StatementSigner, context: operation.RequestContext) !Activation.Split.CopyProof {
        const entry = (try self.acquire(group)) orelse return error.ReadUnavailable;
        defer self.release(entry);
        const inspect = entry.work.inspect_copy orelse return error.ReadUnavailable;
        return inspect(entry.work.ptr, a, group, row, nonce, verifier, signer, context);
    }

    pub fn orderSplitParent(self: *TableHost, a: std.mem.Allocator, group: u64, server: *runtime.DataServer, input: runtime.DataServer.ParentRequest, signer: *const Activation.StatementSigner, context: operation.RequestContext) !ParentReply {
        const entry = (try self.acquire(group)) orelse return error.ReadUnavailable;
        defer self.release(entry);
        const order = entry.work.order_parent orelse return error.ReadUnavailable;
        return order(entry.work.ptr, a, group, server, input, signer, context);
    }

    const Work = struct {
        inspect_copy: ?*const fn (*anyopaque, std.mem.Allocator, u64, transition_state.SplitTransitionRecord, [32]u8, KernelOwner.StatementVerifier, *const Activation.StatementSigner, operation.RequestContext) anyerror!Activation.Split.CopyProof = null,
        order_parent: ?*const fn (*anyopaque, std.mem.Allocator, u64, *runtime.DataServer, runtime.DataServer.ParentRequest, *const Activation.StatementSigner, operation.RequestContext) anyerror!ParentReply = null,
        deliver_successor: ?*const fn (*anyopaque, std.mem.Allocator, *const StatementRead, runtime.DataServer.SplitInstallation, Activation.Range, KernelOwner.StatementVerifier, *const Activation.StatementSigner) anyerror!Activation.Split.Installed = null,
        baseline_phase: ?*const fn (*anyopaque, std.mem.Allocator, u64) anyerror!BaselinePhase = null,
        order_barrier: ?*const fn (*anyopaque, std.mem.Allocator, *const StatementRead, *const StatementCut, Barrier) anyerror!Activation.OwnerProof = null,
        installed_owner: ?*const fn (*anyopaque, std.mem.Allocator, *const StatementRead, Activation.Intent, [32]u8, *const Activation.StatementSigner) anyerror!Activation.OwnerProof = null,
        recover_baseline: ?*const fn (*anyopaque, std.mem.Allocator, *const StatementRead, Activation.Intent, [32]u8, *const Activation.StatementSigner) anyerror!Activation.Ack = null,
        install_baseline: ?*const fn (*anyopaque, std.mem.Allocator, *const StatementRead, BaselineCut, Activation.Intent, [32]u8) anyerror!StatementCut = null,
        ensure_baseline_protocol: ?*const fn (*anyopaque, std.mem.Allocator, *const StatementRead, BaselineCut, ?StatementDrain) anyerror!BaselineCut = null,
        observe_baseline: ?*const fn (*anyopaque, *const StatementRead, BaselineRequest) anyerror!BaselineCut = null,
        submit_statement: ?*const fn (*anyopaque, std.mem.Allocator, *const StatementRead, Submission, StatementAction) anyerror!?u64 = null,
        observe_statement: ?*const fn (*anyopaque, *const StatementRead) anyerror!StatementCut = null,
        ptr: *anyopaque,
        context_owner: *const std.atomic.Value(bool),
        statement_readers: *const fn (*anyopaque, types.CancellationToken) anyerror!bool,
        remote_probe: *RemoteWorkProbe,
        owner_hint: *const fn (*anyopaque) ?u64,
        still_assigned: *const fn (*anyopaque, WorkToken) bool,
        acquire: *const fn (*anyopaque, types.CancellationToken, WorkMode) anyerror!WorkToken,
        claim: *const fn (*anyopaque, u64, types.CancellationToken) anyerror!WorkToken,
        batch: *const fn (*anyopaque, std.mem.Allocator, metadata.CatalogRouteFence, []const u8, types.BatchRequest, types.CancellationToken, MountedBatch, ?*const merge_write.OrderedAdmission, ?u64) anyerror!void,
        capture_work_prefix: *const fn (*anyopaque, u64, WorkToken, operation.RequestContext) anyerror!WorkPrefix,
        schema_replica_id: *const fn (*anyopaque, []const u8, u64) anyerror!u64,
        schema_control: *const fn (*anyopaque, std.mem.Allocator, []const u8, u64, []const u8, WorkToken, operation.RequestContext) anyerror!void,
        observe_split: *const fn (*anyopaque, std.mem.Allocator) anyerror!projection_wire.SplitControlObservation,
        observe_merge: *const fn (*anyopaque, std.mem.Allocator, []const u8, WorkToken, operation.RequestContext, bool, ?u16, bool, OnlineReadAccess) anyerror!MergeReadCut,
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
            reg.finishRetirement(entry, null);
        }

        /// Only the ordered membership path calls this after validating
        /// the sealed decision and its hash against the predecessor log.
        pub fn unmountSealed(reg: Registration, cfg: anytype, seal: Anchor) !void {
            if (cfg.group != reg.group or cfg.node != reg.host.node) return error.WrongPredecessorHistory;
            const entry = try reg.beginRetirement();
            const receipt: ?SealedMount = if (cfg.ordered_membership and cfg.incarnation != null) .{
                .generation = reg.generation,
                .epoch = cfg.epoch,
                .incarnation = cfg.incarnation.?,
                .floor = if (cfg.parent orelse cfg.snapshot_base) |base| base.index else 1,
                .parent_seal = if (cfg.parent) |parent| parent.index else null,
                .seal = seal,
            } else null;
            reg.finishRetirement(entry, receipt);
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

        fn finishRetirement(reg: Registration, entry: *Entry, sealed: ?SealedMount) void {
            const host = reg.host;
            host.mutex.lockUncancelable(host.io);
            defer host.mutex.unlock(host.io);
            // Siblings may grow the map while either route drains.
            const slot = host.groups.getPtr(reg.group).?;
            std.debug.assert(slot.generation == reg.generation and slot.entry == entry and entry.retiring);
            slot.entry = null;
            slot.sealed = sealed;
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
                defer reg.application.finishRetirement(entry, null);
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
            .predecessor = slot.value_ptr.sealed,
            .validate_predecessor = @TypeOf(table.*).validatePredecessorStatement,
            .reads = table.readSafetyBarrier(),
            .writes = table.batcher(),
            .max_local_batch = if (@hasField(@TypeOf(table.*), "max_local_batch")) table.max_local_batch else 1,
            .identified_batch = @TypeOf(table.*).batchIdentified,
            .issue_windowed_key = @TypeOf(table.*).issueWindowedKey,
            .ordered_control = @TypeOf(table.*).submitOrderedControl,
            .work = table.workDispatch(),
            .generation_control = @TypeOf(table.*).generationControl,
            .private_child = @TypeOf(table.*).privateChild,
            .split_destination = @TypeOf(table.*).writeSplitDestination,
            .split_topology_read_barrier = @TypeOf(table.*).waitForSplitTopologyRead,
            .split_median_key = @TypeOf(table.*).splitMedianKey,
            .attest_split_cutover = @TypeOf(table.*).attestSplitCutover,
            .restore_control = @TypeOf(table.*).restoreControl,
            .return_source_control = if (@hasDecl(@TypeOf(table.*), "controlReturnSource")) @TypeOf(table.*).controlReturnSource else null,
        };
        slot.value_ptr.generation = generation;
        slot.value_ptr.sealed = null;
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

    /// The hint is only for scheduling inside a storage callback. Do not
    /// run a read barrier there: applying its prefix may need the same owner.
    pub fn contextOwner(self: *TableHost, group: u64) bool {
        const entry = (self.acquire(group) catch return false) orelse return false;
        defer self.release(entry);
        return entry.work.context_owner.load(.acquire);
    }

    pub fn statementAudienceReady(self: *TableHost, group: u64, cancellation: types.CancellationToken) !bool {
        const entry = (try self.acquire(group)) orelse return false;
        defer self.release(entry);
        if (!entry.work.context_owner.load(.acquire)) return false;
        return entry.work.statement_readers(entry.work.ptr, cancellation);
    }

    pub fn acquireContextWork(self: *TableHost, group: u64, cancellation: types.CancellationToken) !WorkToken {
        return self.acquireWorkToken(group, cancellation, .context, null);
    }

    pub fn acquireWork(self: *TableHost, group: u64, cancellation: types.CancellationToken) !WorkToken {
        return self.acquireWorkToken(group, cancellation, .current, null);
    }

    /// Obtain authority before starting producer work, allowing a new
    /// assignment after the previous holder stops answering peer probes.
    pub fn acquireAvailableWork(self: *TableHost, group: u64, cancellation: types.CancellationToken) !WorkToken {
        return self.acquireAvailableWorkAt(group, cancellation, null);
    }

    /// Native callbacks cannot wait for quorum while holding a DB lease.
    /// Remember the registration without pinning the entry across queueing.
    pub const DeferredWork = struct { group: u64, generation: u64, artifact_control: bool = false };

    pub fn deferWork(self: *TableHost, group: u64) !DeferredWork {
        try self.mutex.lock(self.io);
        defer self.mutex.unlock(self.io);
        return self.deferredWorkLocked(group, null);
    }

    /// Unowned controls are retried from the durable ledger. Apply follower
    /// backpressure before reserving queue capacity and maintenance workers.
    /// Authored results keep their original ownership token and bypass this.
    pub fn deferArtifactControl(self: *TableHost, group: u64) !DeferredWork {
        if (!self.mutex.tryLock()) return error.ShardWorkChanged;
        defer self.mutex.unlock(self.io);
        return self.deferredWorkLocked(group, std.Io.Clock.now(.awake, self.io).nanoseconds);
    }

    /// Retryable document obligations may run with a previously captured
    /// token. This hint cannot replace that token or clear its fence.
    pub fn deferAuthoredDocumentControl(self: *TableHost, group: u64) bool {
        if (!self.mutex.tryLock()) return false;
        defer self.mutex.unlock(self.io);
        const slot = self.groups.get(group) orelse return false;
        const entry = slot.entry orelse return false;
        return entry.work.remote_probe.deferAuthoredControl(self.io, std.Io.Clock.now(.awake, self.io).nanoseconds);
    }

    fn deferredWorkLocked(self: *TableHost, group: u64, control_ns: ?i128) !DeferredWork {
        const slot = self.groups.get(group) orelse return error.TableNotMounted;
        const entry = slot.entry orelse return error.TableNotMounted;
        if (entry.retiring) return error.TableNotMounted;
        if (control_ns) |now_ns| {
            if (entry.work.remote_probe.deferControl(self.io, now_ns)) return error.ShardWorkChanged;
        }
        return .{ .group = group, .generation = entry.generation, .artifact_control = control_ns != null };
    }

    pub fn acquireAvailableWorkAt(self: *TableHost, group: u64, cancellation: types.CancellationToken, scheduled: ?DeferredWork) !WorkToken {
        return self.acquireWorkToken(group, cancellation, .recover, scheduled);
    }

    fn acquireWorkToken(self: *TableHost, group: u64, cancellation: types.CancellationToken, mode: WorkMode, scheduled: ?DeferredWork) !WorkToken {
        const entry = (try self.acquire(group)) orelse return error.TableNotMounted;
        defer self.release(entry);
        // Check the very entry pinned through acquisition. A lookup before
        // acquire would allow a reopen between the check and the quorum call.
        if (scheduled) |work| {
            if (work.group != group or work.generation != entry.generation) return error.ShardWorkChanged;
        }
        // All modes must prove the applied assignment before granting
        // work. A voter awaiting WAL recovery cannot supply that proof.
        // Keep the peer's recovery latch intact and decline this admission.
        return entry.work.acquire(entry.work.ptr, cancellation, if (scheduled != null and scheduled.?.artifact_control) .artifact_control else mode) catch |err| return replicaStorageAvailabilityError(err);
    }

    /// An applied assignment is a routing hint. The destination still
    /// establishes the graph read's quorum and projection fences.
    pub fn workOwnerHint(self: *TableHost, group: u64) ?u64 {
        const entry = (self.acquire(group) catch return null) orelse return null;
        defer self.release(entry);
        return entry.work.owner_hint(entry.work.ptr);
    }

    /// Reject a stale local repair after scheduling. This cannot grant
    /// authority or replace the quorum fence on shared publication.
    pub fn stillAssigned(self: *TableHost, token: WorkToken) bool {
        const entry = (self.acquire(token.group) catch return false) orelse return false;
        defer self.release(entry);
        return entry.work.still_assigned(entry.work.ptr, token);
    }

    pub const WorkPrefix = struct {
        replica_id: u64,
        completed: ReadSafetyBarrier.FrozenProof,
    };

    /// Return the applied prefix that still authorizes the exact worker.
    pub fn captureWorkPrefix(self: *TableHost, table_id: u64, token: WorkToken, context: operation.RequestContext) !WorkPrefix {
        const entry = (try self.acquire(token.group)) orelse return error.TableNotMounted;
        defer self.release(entry);
        var result = try entry.work.capture_work_prefix(entry.work.ptr, table_id, token, context);
        result.completed.quepaxa.?.mount_generation = entry.generation;
        return result;
    }

    pub fn schemaReplicaId(self: *TableHost, group: u64, table: []const u8, table_id: u64) !u64 {
        const entry = (try self.acquire(group)) orelse return error.TableNotMounted;
        defer self.release(entry);
        return entry.work.schema_replica_id(entry.work.ptr, table, table_id);
    }

    pub fn applySchemaControl(self: *TableHost, a: std.mem.Allocator, group: u64, table: []const u8, generation: u64, bytes: []const u8, token: WorkToken, context: operation.RequestContext) !void {
        const entry = (try self.acquire(group)) orelse return error.TableNotMounted;
        defer self.release(entry);
        return entry.work.schema_control(entry.work.ptr, a, table, generation, bytes, token, context);
    }

    pub fn claimWork(self: *TableHost, group: u64, expected_generation: u64, cancellation: types.CancellationToken) !WorkToken {
        const entry = (try self.acquire(group)) orelse return error.TableNotMounted;
        defer self.release(entry);
        return entry.work.claim(entry.work.ptr, expected_generation, cancellation);
    }

    pub fn observeOnlineMerge(self: *TableHost, a: std.mem.Allocator, table_name: []const u8, token: WorkToken, context: operation.RequestContext, inspect_transitions: bool, required_decoder: ?u16, guarded_vectors: bool, access: OnlineReadAccess) !MergeReadCut {
        const entry = (try self.acquire(token.group)) orelse return error.TableNotMounted;
        defer self.release(entry);
        return entry.work.observe_merge(entry.work.ptr, a, table_name, token, context, inspect_transitions, required_decoder, guarded_vectors, access);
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

    pub fn attestSplitCutover(self: *TableHost, a: std.mem.Allocator, request: split_cutover.Request, record: transition_state.SplitTransitionRecord, storage: TableStorageSettings, member: placement.Genesis.Member, root: signing.State, pq: *const signing.PqIdentity, context: operation.RequestContext) !split_cutover.Observation {
        const entry = (try self.acquire(request.group())) orelse return error.TableNotMounted;
        defer self.release(entry);
        return entry.attest_split_cutover(entry.work.ptr, a, request, record, storage, member, root, pq, context, null);
    }

    pub fn attestStatementSplitCutover(self: *TableHost, a: std.mem.Allocator, request: split_cutover.Request, record: transition_state.SplitTransitionRecord, storage: TableStorageSettings, member: placement.Genesis.Member, root: signing.State, pq: *const signing.PqIdentity, context: operation.RequestContext, delivery: Activation.Split.Delivery.Checked) !split_cutover.Observation {
        const entry = (try self.acquire(request.group())) orelse return error.TableNotMounted;
        defer self.release(entry);
        return entry.attest_split_cutover(entry.work.ptr, a, request, record, storage, member, root, pq, context, delivery);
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
        const artifact_control = req.dag_source_fence == null and ownedControlNamespace(req) != null;
        entry.work.batch(entry.work.ptr, a, fence, table, req, cancellation, .{ .work = .{ .token = token, .receipt = receipt, .mount_generation = entry.generation } }, null, null) catch |err| {
            // Apply backpressure only to retryable control scheduling.
            // Preserve the exact error and observed position for the caller.
            if (err == error.TopologyChanged and artifact_control)
                entry.work.remote_probe.topologyBlocked(self.io, std.Io.Clock.now(.awake, self.io).nanoseconds);
            return err;
        };
        if (artifact_control) entry.work.remote_probe.controlApplied(self.io);
    }

    pub fn batchIndexOwner(self: *TableHost, a: std.mem.Allocator, fence: metadata.CatalogRouteFence, table: []const u8, req: types.BatchRequest, cancellation: types.CancellationToken, token: WorkToken, mount_generation: u64, root_generation: u64) !void {
        if (root_generation == 0 or req.relational_index_owner_control == null) return error.InvalidBatchRequest;
        const entry = (try self.acquire(fence.route.group_id)) orelse return error.TableNotMounted;
        defer self.release(entry);
        if (entry.generation != mount_generation) return error.PrivateIndexRootRecoveryRequired;
        try entry.work.batch(entry.work.ptr, a, fence, table, req, cancellation, .{ .work = .{ .token = token, .mount_generation = entry.generation } }, null, root_generation);
    }

    pub fn batchOwnedTopology(self: *TableHost, a: std.mem.Allocator, fence: metadata.CatalogRouteFence, table: []const u8, req: types.BatchRequest, cancellation: types.CancellationToken, token: WorkToken, control: merge_write.OrderedAdmission) !void {
        const entry = (try self.acquire(fence.route.group_id)) orelse return error.TableNotMounted;
        defer self.release(entry);
        return entry.work.batch(entry.work.ptr, a, fence, table, req, cancellation, .{ .work = .{ .token = token, .mount_generation = entry.generation } }, &control, null);
    }

    /// Submit an identified document batch through the mounted shard's normal
    /// admission. Callers scope the identity to their authenticated request.
    pub fn batchIdentified(self: *TableHost, a: std.mem.Allocator, fence: metadata.CatalogRouteFence, table: []const u8, req: types.BatchRequest, cancellation: types.CancellationToken, id: u128) !void {
        var submission = types.mutation_admission.Submission{ .id = id, .intent = .rows };
        try self.batchWithIdentity(a, fence, table, req, cancellation, .{ .command = &submission });
        try submission.requireRows();
    }

    /// Submit using a key authenticated and scoped by the caller.
    pub fn batchWindowed(self: *TableHost, a: std.mem.Allocator, fence: metadata.CatalogRouteFence, table: []const u8, req: types.BatchRequest, cancellation: types.CancellationToken, key: WindowedKey) !void {
        return self.batchWithIdentity(a, fence, table, req, cancellation, .{ .windowed = key });
    }

    fn batchWithIdentity(self: *TableHost, a: std.mem.Allocator, fence: metadata.CatalogRouteFence, table: []const u8, req: types.BatchRequest, cancellation: types.CancellationToken, key: RequestKey) !void {
        // A retained voter can briefly have no mount during a cutover. No
        // proposal was dispatched, so return the stable retryable error.
        const entry = (try self.acquire(fence.route.group_id)) orelse return error.StorageReadTemporarilyUnavailable;
        defer self.release(entry);
        entry.identified_batch(entry.writes.ptr, a, fence, table, req, cancellation, key) catch |err| return switch (err) {
            error.UnsupportedTableCommand, error.UnsupportedRaftBatchProtocolVersion, error.UnsupportedWriteGuarantee => error.IdentifiedBatchUnsupported,
            else => err,
        };
    }

    pub fn issueWindowedKey(self: *TableHost, group: u64, table: []const u8, context: operation.RequestContext) !WindowedKey {
        const entry = (try self.acquire(group)) orelse return error.StorageReadTemporarilyUnavailable;
        defer self.release(entry);
        return entry.issue_windowed_key(entry.writes.ptr, table, context);
    }

    pub fn controlReturnSource(self: *TableHost, a: std.mem.Allocator, group: u64, table: []const u8, membership: return_source.Membership, command: return_source.Command, context: operation.RequestContext) ![]u8 {
        const entry = (try self.acquire(group)) orelse return error.TableNotMounted;
        defer self.release(entry);
        const control = entry.return_source_control orelse return error.UnsupportedOperation;
        return control(entry.work.ptr, a, table, membership, command, context);
    }

    /// Only the private policy owner may supply the immutable catalog
    /// bundle. Ordinary routed batches cannot enter this port.
    pub fn installPolicy(self: *TableHost, a: std.mem.Allocator, fence: metadata.CatalogRouteFence, table: []const u8, req: types.BatchRequest, cancellation: types.CancellationToken) !void {
        try validatePolicyControl(req, fence);
        const entry = (try self.acquire(fence.route.group_id)) orelse return error.StorageReadTemporarilyUnavailable;
        defer self.release(entry);
        try entry.work.batch(entry.work.ptr, a, fence, table, req, cancellation, .{ .policy = entry.generation }, null, null);
    }

    pub fn submitSqlLock(self: *TableHost, a: std.mem.Allocator, fence: metadata.CatalogRouteFence, table: []const u8, req: types.BatchRequest, cancellation: types.CancellationToken) !void {
        try sql_locks.validateBatch(req);
        const entry = (try self.acquire(fence.route.group_id)) orelse return error.StorageReadTemporarilyUnavailable;
        defer self.release(entry);
        try entry.writes.batchGroupRoutedWithCancellation(a, fence, table, req, cancellation);
    }

    pub fn submitHistoryControl(self: *TableHost, a: std.mem.Allocator, fence: metadata.CatalogRouteFence, table: []const u8, command: HistoryCommand, receipt: *?types.OrderedApplyReceipt) !void {
        return self.submitOrderedControl(a, fence, table, .{ .history = command }, receipt);
    }

    pub fn submitOrderedControl(self: *TableHost, a: std.mem.Allocator, fence: metadata.CatalogRouteFence, table: []const u8, command: OrderedControl, receipt: *?types.OrderedApplyReceipt) !void {
        const entry = (try self.acquire(fence.route.group_id)) orelse return error.StorageReadTemporarilyUnavailable;
        defer self.release(entry);
        try entry.ordered_control(entry.writes.ptr, a, fence, table, .{ .command = command, .receipt = receipt, .mount_generation = entry.generation });
    }

    /// Only owner controls with a validated metadata decision call this.
    pub fn retireSqlDrop(self: *TableHost, a: std.mem.Allocator, fence: metadata.CatalogRouteFence, table: []const u8, req: types.BatchRequest, cancellation: types.CancellationToken) !void {
        try validateRetirementControl(req);
        const entry = (try self.acquire(fence.route.group_id)) orelse return error.GenerationAdmissionPending;
        defer self.release(entry);
        return entry.writes.batchGroupRoutedWithCancellation(a, fence, table, req, cancellation) catch |err| switch (err) {
            error.ApplicationDecoderUnavailable => error.TableTopologyProtocolUpgradeRequired,
            else => err,
        };
    }

    /// Submit an owner control derived from an authenticated metadata decision.
    pub fn applyGenerationControl(self: *TableHost, a: std.mem.Allocator, fence: metadata.CatalogRouteFence, table: []const u8, command: TopologyCommand, initial_parent_loss: ?[32]u8, cancellation: types.CancellationToken) !void {
        try local.storage_db_relational_integrity_topology_contract.requireReplicatedParentLossDecision(types.BatchRequest{ .relational_topology = command }, fence.route.group_id, initial_parent_loss);
        const entry = (try self.acquire(fence.route.group_id)) orelse return error.GenerationAdmissionPending;
        defer self.release(entry);
        return entry.generation_control(entry.work.ptr, a, fence, table, command, cancellation) catch |err| switch (err) {
            error.ApplicationDecoderUnavailable => error.TableTopologyProtocolUpgradeRequired,
            else => err,
        };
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

    /// Establish a quorum cut after the caller admits the exact catalog split.
    pub fn waitSplitTopologyRead(self: *TableHost, group: u64, reservation: placement.SplitReservation, cancellation: types.CancellationToken) !void {
        const entry = (try self.acquire(group)) orelse return error.ReadUnavailable;
        defer self.release(entry);
        try entry.split_topology_read_barrier(entry.work.ptr, reservation, cancellation);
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
            .published_prefix = publishedPrefix,
            .try_capture_frozen = tryCaptureFrozen,
            .validate_frozen = validateFrozen,
            .validate_retained = validateRetained,
        } };
    }

    fn publishedPrefix(ptr: *anyopaque, group: u64, expected: ?ReadSafetyBarrier.FrozenProof) !ReadSafetyBarrier.FrozenProof {
        const self: *TableHost = @ptrCast(@alignCast(ptr));
        const entry = (try self.acquire(group)) orelse return error.ReadUnavailable;
        defer self.release(entry);
        if (expected) |prior| {
            const cut = prior.quepaxa orelse return error.SqlRelationOwnerChanged;
            if (cut.mount_generation != entry.generation) return error.SqlRelationOwnerChanged;
        }
        const observe = entry.reads.vtable.published_prefix orelse return error.ReadUnavailable;
        var proof = try observe(entry.reads.ptr, group, expected);
        if (proof.quepaxa == null) return error.ReadUnavailable;
        proof.quepaxa.?.mount_generation = entry.generation;
        return proof;
    }

    fn tryCaptureFrozen(ptr: *anyopaque, group: u64) !?ReadSafetyBarrier.FrozenProof {
        const self: *TableHost = @ptrCast(@alignCast(ptr));
        const entry = (try self.acquire(group)) orelse return error.ReadUnavailable;
        defer self.release(entry);
        const capture = entry.reads.vtable.try_capture_frozen orelse return error.ReadUnavailable;
        var proof = (try capture(entry.reads.ptr, group)) orelse return null;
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

    pub fn validateRetainedStatement(self: *TableHost, group: u64, proof: ReadSafetyBarrier.FrozenProof, deadline: ?u64, cancellation: types.CancellationToken) !void {
        const cut = proof.quepaxa orelse return error.SqlRelationOwnerChanged;
        const entry = (try self.acquire(group)) orelse return error.SqlRelationOwnerChanged;
        defer self.release(entry);
        if (cut.mount_generation == entry.generation)
            return entry.reads.validateRetainedProof(group, proof, deadline, cancellation);
        const predecessor = entry.predecessor orelse return error.SqlRelationOwnerChanged;
        if (!predecessor.admits(entry.generation, proof)) return error.SqlRelationOwnerChanged;
        return entry.validate_predecessor(entry.reads.ptr, group, proof, predecessor.seal, deadline, cancellation);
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

    pub fn batcher(self: *TableHost) writes.ReplicatedBatcher {
        return .{ .ptr = self, .vtable = &.{
            .batch_group = missingFence,
            .batch_group_local = missingFence,
            .batch_group_routed_with_cancellation = routed,
            .batch_group_identified = routedIdentified,
            .batch_group_windowed = routedWindowed,
        } };
    }

    fn routedIdentified(ptr: *anyopaque, alloc: std.mem.Allocator, fence: metadata.CatalogRouteFence, table: []const u8, req: types.BatchRequest, cancellation: types.CancellationToken, submission: *types.mutation_admission.Submission) anyerror!void {
        const self: *TableHost = @ptrCast(@alignCast(ptr));
        return self.batchWithIdentity(alloc, fence, table, req, cancellation, .{ .command = submission });
    }

    fn routedWindowed(ptr: *anyopaque, alloc: std.mem.Allocator, fence: metadata.CatalogRouteFence, table: []const u8, req: types.BatchRequest, cancellation: types.CancellationToken, id: u128, incarnation: [32]u8) anyerror!void {
        const self: *TableHost = @ptrCast(@alignCast(ptr));
        return self.batchWindowed(alloc, fence, table, req, cancellation, .{
            .group = fence.route.group_id,
            .incarnation = incarnation,
            .request = id,
        });
    }

    pub fn batchRoutedIdentity(self: *TableHost, alloc: std.mem.Allocator, fence: metadata.CatalogRouteFence, table: []const u8, req: types.BatchRequest, cancellation: types.CancellationToken, identity: operation.ShardWriteIdentity, submission: ?*types.mutation_admission.Submission) !void {
        return self.batchWithIdentity(alloc, fence, table, req, cancellation, try RequestKey.routed(fence.route.group_id, identity, submission));
    }

    /// Receiver for Antfly's authenticated group batch transport. Any mounted
    /// voter can propose locally, including on the last allowed forwarding hop.
    pub fn forwardedWriter(self: *TableHost) group_ops.RoutedBatchWriter {
        return .{ .ptr = self, .write_fn = forwarded };
    }

    fn forwarded(ptr: *anyopaque, a: std.mem.Allocator, authority: group_ops.RoutedBatchAuthority, group: u64, table: []const u8, req: types.BatchRequest, hop: forwarding.Context, request: operation.RequestContext) anyerror!?void {
        const self: *TableHost = @ptrCast(@alignCast(ptr));
        const fence = try forwardedFence(authority, group, req, hop, request);
        if (fence.statement_timeline != null or (fence.protocol == metadata.CatalogRouteFence.decision_protocol and !request.internal_dag_source_resolution)) return error.TopologyChanged;
        const batch = if (request.batch_identity) |identity|
            self.batchRoutedIdentity(a, fence, table, req, request.cancellation, identity, request.batch_submission)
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
        if (fence.route.group_id != group or fence.route.execution != .replicated) return error.TopologyChanged;
        if (hop.remaining_ms == 0) return error.DeadlineExceeded;
        const admission = try (operation.RequestContext{ .deadline_ns = fence.admission_deadline_ns, .deadline_io = fence.admission_deadline_io, .cancellation = fence.admission_cancellation }).platformDeadline();
        const hop_deadline = @import("antfly_platform").time.monotonicNs() +| @as(u64, hop.remaining_ms) * std.time.ns_per_ms;
        fence.admission_deadline_ns = @min(hop_deadline, admission.deadline_ns orelse hop_deadline, context.deadline_ns orelse hop_deadline);
        fence.admission_deadline_io = null;
        if (fence.protocol == metadata.CatalogRouteFence.decision_protocol and !request.internal_dag_source_resolution and
            (req.transaction == null or req.transaction.? != .resolve or request.batch_identity != null)) return error.TopologyChanged;
        if (request.batch_identity) |identity| if (identity.group != group) return error.TopologyChanged;
        return fence;
    }

    pub fn forwardedResult(batch: anyerror!void) !?void {
        @import("statement_recovery.zig").mountedDelivery(batch) catch |err| {
            return switch (err) {
                // Read repair and profile activation precede the caller's row.
                // The mount wraps uncertainty from the row proposal separately.
                error.ReadUnavailable, error.StorageOwnerAdmissionPending, error.PreDispatchDecisionAdmissionUnavailable, error.QuorumUnavailable => error.StorageReadTemporarilyUnavailable,
                error.PreDispatchCatalogGenerationChanged => error.TopologyChanged,
                error.UnsupportedTableCommand, error.UnsupportedRaftBatchProtocolVersion => error.InvalidBatchRequest,
                else => err,
            };
        };
        return {};
    }

    // These controls must acquire the current route before admission. A
    // destination install uses the private scoped restore path instead.
    pub fn routedTopology(req: types.BatchRequest) bool {
        const command = req.relational_topology orelse return false;
        return command.fence.role == .backup_snapshot or command.fence.role == .rewrite_source;
    }

    fn routed(ptr: *anyopaque, a: std.mem.Allocator, fence: metadata.CatalogRouteFence, table: []const u8, req: types.BatchRequest, cancellation: types.CancellationToken) anyerror!void {
        const self: *TableHost = @ptrCast(@alignCast(ptr));
        if (req.sql_lock != null or req.row_policy_publication != null or req.row_policy_install_bundle.len != 0) return error.UnsupportedTableCommand;
        if (req.relational_topology != null and !routedTopology(req)) return error.UnsupportedTableCommand;
        try cancellation.check();
        const entry = (try self.acquire(fence.route.group_id)) orelse return error.PreDispatchDecisionAdmissionUnavailable;
        defer self.release(entry);
        entry.writes.batchGroupRoutedWithCancellation(a, fence, table, req, cancellation) catch |err| return switch (err) {
            error.ConfigurationSealed => error.TopologyChanged,
            else => err,
        };
    }
};

const replicaStorageAvailabilityError = @import("statement_recovery.zig").replicaStorageAvailabilityError;

// A certified prefix can end in slots with no application payload.
// Never infer that a gap is harmless from the index difference. The raw
// statement cursor was advanced atomically with each non-empty command.
// Read it and its watermark in one transaction, under the same peer lock
// as the completed prefix and the resident owner's progress.
fn bindStatementCursor(proof: *ReadSafetyBarrier.FrozenProof, progress: anytype, projection: @import("merge_membership_admission.zig").Observation) !void {
    const head = projection.statement_head orelse return error.InvalidTimelinePosition;
    if (projection.applied_index != proof.applied_index or projection.statement_drain != null or
        !std.meta.eql(head.position, progress.position) or !std.meta.eql(head.seal, progress.seal)) return error.InvalidTimelinePosition;
    var candidate = proof.*;
    candidate.local_statement = .{ .through = proof.applied_index, .index = head.position.index, .term = head.position.term };
    if (!candidate.matchesStatement(progress.position)) return error.InvalidTimelinePosition;
    proof.* = candidate;
}

fn parentSealAt(config: anytype, index: u64) ?u64 {
    const parent = config.parent orelse return null;
    return if (parent.index == index) index else null;
}

// Only certified consecutive reconfigurations may intervene between the
// last applied statement and the parent. The caller must confirm the exact
// control slots under the peer lock before proposing the first work claim.
// A repeated close is never a read or delivery proof.
fn successorClaimClose(
    prefix: anytype,
    claim: shard_work.Claim,
    incarnation: metadata.MetadataClusterIncarnation,
    target: [32]u8,
    projected: @import("merge_membership_admission.zig").Observation,
    native: TableHost.CloseObserver.Progress,
) !local.storage_statement_timeline.Time {
    const config = prefix.config;
    const parent = config.parent orelse return error.InvalidTimelineOwner;
    if (!config.ordered_membership or config.epoch < 2 or claim.node != config.node or claim.context_ready or
        !std.meta.eql(config.incarnation orelse return error.InvalidTimelineOwner, incarnation)) return error.InvalidTimelineOwner;
    if (parent.index < 2 or parent.index != prefix.cut.index or !std.meta.eql(parent.hash, prefix.cut.hash) or
        projected.applied_index != parent.index) return error.PrefixChanged;
    const head = projected.statement_head orelse return error.TopologyChanged;
    if (head.seal != null or native.seal != null or projected.statement_drain != null or
        projected.receiver != null or projected.source_scope != null or
        !std.meta.eql(projected.statement_target orelse return error.TopologyChanged, target)) return error.TopologyChanged;
    if (head.position.index == 0 or head.position.index >= parent.index or
        head.position.term == 0 or head.position.term >= config.epoch or
        parent.index - head.position.index != config.epoch - head.position.term or
        claim.previous > head.position.index or !std.meta.eql(head.position, native.position)) return error.InvalidTimelinePosition;
    return native.closed;
}

pub fn Mount(comptime Peer: type, comptime Sink: type) type {
    return struct {
        const Self = @This();

        peer: *Peer,
        sink: *Sink,
        apply: *runtime.RaftTableApplyStateMachine,
        checkpoint_binding: ?*const runtime.RaftTableApplyStateMachine.CheckpointBinding = null,
        binding: Binding,
        sql_lock_authorizer: ?SqlLockAuthorizer = null,
        replicated_transaction_authorizer: ?ReplicatedTransactionAuthorizer = null,
        split_authority: ?StatusSource = null,
        split_public: std.atomic.Value(bool) = .init(false),
        max_rounds: usize = 128,
        max_entries: usize = 128,
        max_local_batch: usize = 1,
        return_source_mutex: std.Io.Mutex = .init,
        write_queue: WriteQueue = .{},
        work_probe: RemoteWorkProbe = .{},
        context_owner: std.atomic.Value(bool) = .init(false),
        context_activated: std.atomic.Value(bool) = .init(false),

        fn workDispatch(self: *Self) TableHost.Work {
            return .{
                .ptr = self,
                .context_owner = &self.context_owner,
                .statement_readers = mountedStatementReaders,
                .remote_probe = &self.work_probe,
                .owner_hint = mountedWorkOwnerHint,
                .still_assigned = mountedStillAssigned,
                .acquire = acquireMountedWork,
                .claim = claimMountedWork,
                .observe_baseline = observeMountedBaseline,
                .ensure_baseline_protocol = ensureMountedBaselineProtocol,
                .install_baseline = installMountedBaseline,
                .recover_baseline = recoverMountedBaseline,
                .deliver_successor = deliverMountedSuccessor,
                .inspect_copy = inspectMountedCopy,
                .order_parent = orderMountedParent,
                .installed_owner = proveMountedOwner,
                .order_barrier = orderMountedBarrier,
                .baseline_phase = readBaselinePhase,
                .observe_statement = observeMountedStatement,
                .submit_statement = submitMountedStatement,
                .batch = batchMountedWork,
                .capture_work_prefix = captureMountedWorkPrefix,
                .schema_replica_id = schemaMountedReplicaId,
                .schema_control = applyMountedSchemaControl,
                .observe_split = observeMountedSplit,
                .observe_merge = observeMountedMerge,
                .release_merge = releaseMountedMerge,
                .split_page = readSplitSourcePage,
                .split_deltas = readSplitSourceDeltas,
            };
        }

        fn mountedStatementReaders(ptr: *anyopaque, cancellation: types.CancellationToken) !bool {
            const self: *Self = @ptrCast(@alignCast(ptr));
            if (comptime !linked_storage) return false;
            if (!self.publicServing() or self.binding.native_first) return false;
            // Do not treat a prior context_ready claim as evidence of this
            // reader. Admission probes again against the work token.
            const wait = self.workWait(cancellation);
            try wait.run(.admission, Peer.requireStorageReaders, .{ self.peer, artifactReaderCapabilities(.statement_audience) });
            return self.context_owner.load(.acquire);
        }

        fn mountedStillAssigned(ptr: *anyopaque, token: WorkToken) bool {
            const self: *Self = @ptrCast(@alignCast(ptr));
            // Activation runs inside storage. Never wait for a peer that
            // could itself be waiting for the storage apply lock.
            if (!self.peer.mutex.tryLock()) return false;
            defer self.peer.mutex.unlock(self.peer.io);
            if (!self.publicServing() or self.peer.log.sealed != null) return false;
            var observed: WorkObservation = .{ .mount = self };
            observed.open(token.generation) catch return false;
            return token.equals(self.requireLocalWork(observed) catch return false);
        }

        fn mountedWorkOwnerHint(ptr: *anyopaque) ?u64 {
            const self: *Self = @ptrCast(@alignCast(ptr));
            const config = self.peer.log.config;
            const projection = self.apply.topology_apply_store orelse return null;
            const assignment = (projection.workAssignment(config.group) catch return null) orelse return null;
            if (assignment.configuration != config.epoch or
                std.mem.indexOfScalar(u64, &config.members, assignment.claim.node) == null) return null;
            return assignment.claim.node;
        }

        fn captureMountedWorkPrefix(ptr: *anyopaque, table_id: u64, token: WorkToken, context: operation.RequestContext) !TableHost.WorkPrefix {
            const self: *Self = @ptrCast(@alignCast(ptr));
            try context.ensureActive();
            if (!self.publicServing() or self.binding.table_id != table_id or self.binding.native_first)
                return error.ShardWorkChanged;
            const config = self.peer.log.config;
            const ordinal = std.mem.indexOfScalar(u64, &config.members, config.node) orelse return error.WrongReplicaPlacement;
            var quorum = self.workWait(context.cancellation);
            quorum.clock.deadline_ns = @min(quorum.clock.deadline_ns.?, quorum.clock.deadlineFrom(.{
                .deadline_ns = context.deadline_ns,
                .io = context.deadline_io,
            }) orelse quorum.clock.deadline_ns.?);

            const Capture = struct {
                work: WorkObservation,
                token: WorkToken,
                hash: [32]u8 = undefined,

                pub fn open(capture: *@This(), index: u64) !void {
                    try capture.work.open(index);
                    const mount = capture.work.mount;
                    if (!capture.token.equals(try mount.requireLocalWork(capture.work))) return error.ShardWorkChanged;
                    capture.hash = try mount.peer.log.prefixHash(index);
                }
            };
            var capture: Capture = .{ .work = .{ .mount = self }, .token = token };
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            const index = quorum.run(.admission, Peer.readSnapshot, .{ self.peer, self.sink, entropy.interface(), self.max_entries, self.max_rounds, &capture }) catch |err| return switch (err) {
                error.CatalogRoutingSnapshotTimeout => error.DeadlineExceeded,
                else => err,
            };
            try context.ensureActive();
            return .{
                .replica_id = @intCast(ordinal + 1),
                .completed = .{ .applied_index = index, .quepaxa = .{
                    .incarnation = token.incarnation,
                    .configuration = token.configuration,
                    .parent_seal = parentSealAt(config, index),
                    .prefix = capture.hash,
                } },
            };
        }

        fn schemaMountedReplicaId(ptr: *anyopaque, table: []const u8, table_id: u64) !u64 {
            const self: *Self = @ptrCast(@alignCast(ptr));
            if (!self.publicServing() or self.binding.table_id != table_id or
                !std.mem.eql(u8, self.binding.table, table)) return error.SchemaValidationRuntimeRecoveryRequired;
            const config = self.peer.log.config;
            const ordinal = std.mem.indexOfScalar(u64, &config.members, config.node) orelse return error.WrongReplicaPlacement;
            return @intCast(ordinal + 1);
        }

        fn applyMountedSchemaControl(ptr: *anyopaque, a: std.mem.Allocator, table: []const u8, generation: u64, bytes: []const u8, token: WorkToken, context: operation.RequestContext) !void {
            if (comptime !linked_storage) return error.StorageKernelOwnerUnavailable;
            const self: *Self = @ptrCast(@alignCast(ptr));
            const schema_log = @import("schema_control_log.zig");
            try context.ensureActive();
            if (!context.schema_validation_authority) return error.Forbidden;
            const command = try local.storage_db_relational_schema_owner_contract.Command.decodeRaft(bytes);
            const fence = command.binding.fence;
            const group = self.peer.log.config.group;
            if (generation == 0 or fence.owner_group_id != group) return error.SchemaValidationRuntimeRecoveryRequired;
            _ = try schemaMountedReplicaId(ptr, table, fence.namespace.table_id);
            const projection = self.apply.topology_apply_store orelse return error.StorageKernelOwnerUnavailable;
            const wire = try schema_log.encode(a, table, generation - 1, bytes);
            defer a.free(wire);
            try self.peer.validateProposalSize(wire.len);

            var quorum = self.workWait(context.cancellation);
            const deadline = quorum.clock.deadlineFrom(.{ .deadline_ns = context.deadline_ns, .io = context.deadline_io });
            quorum.clock.deadline_ns = @min(quorum.clock.deadline_ns.?, deadline orelse quorum.clock.deadline_ns.?);
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            const random = entropy.interface();
            while (true) {
                try context.ensureActive();
                const prefix = try quorum.run(.admission, ownedPredecessor, .{ self, token, random });
                const active = try projection.raftBatchProtocolVersionForRequest(group);
                if (active < schema_log.protocol_version) {
                    quorum.run(.admission, Peer.requireDecoderQuorum, .{ self.peer, schema_log.protocol_version }) catch |err| switch (err) {
                        error.ApplicationDecoderUnavailable => return error.TableTopologyProtocolUpgradeRequired,
                        else => return err,
                    };
                    const barrier = try @import("raft_batch.zig").encodeProtocolBarrier(a, table, schema_log.protocol_version);
                    defer a.free(barrier);
                    _ = quorum.run(.admission, Peer.submitSlotBoundResultAfter, .{
                        self.peer, prefix, random.int(u64), barrier, random, self.max_rounds, self.sink, self.max_entries,
                    }) catch |err| switch (err) {
                        error.PrefixChanged => continue,
                        else => return err,
                    };
                    continue;
                }
                // Any intervening assignment or configuration change forces a
                // new check of the committed owner before retrying the publish.
                _ = quorum.run(.row, commitPreparedEntry, .{ self, prefix, random.int(u64), wire, random }) catch |err| switch (err) {
                    error.PrefixChanged => continue,
                    else => return err,
                };
                return;
            }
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
            const publication_hash: ?[32]u8 = self.peer.log.prefixHash(publication.cut.index) catch |err| switch (err) {
                error.SnapshotRequired => compacted: {
                    // Recovery has already verified the installed application
                    // checkpoint against the authenticated history. Require
                    // that checkpoint to cover the original publication.
                    const base = self.peer.log.config.snapshot_base orelse return error.InvalidQuePaxaSplitCutover;
                    if (base.index <= publication.cut.index or applied < base.index)
                        return error.InvalidQuePaxaSplitCutover;
                    break :compacted null;
                },
                else => return err,
            };
            if (publication_hash) |hash| if (!std.meta.eql(hash, publication.cut.digest))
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

        fn requireSplitIntegrityCutover(
            self: *Self,
            a: std.mem.Allocator,
            request: split_cutover.Request,
            record: transition_state.SplitTransitionRecord,
            storage: TableStorageSettings,
        ) !void {
            const contract = record.table_contract;
            if (!try runtime.DataServer.transitionHasCoordinatedConstraints(a, contract)) return;
            const group = request.group();
            const is_source = request.role == .source;
            const owner = self.apply.kernel_owner_source orelse return error.StorageKernelOwnerUnavailable;
            const identity = if (is_source) contract.source_identity else contract.target_identity;
            var descriptor = try owner.loadTransitionDescriptor(a, group, contract, identity, storage);
            defer descriptor.deinit(a);
            var lease = try owner.leaseTransitionOwner(group, self.binding.table, descriptor.view());
            defer lease.deinit();
            if ((try lease.relationalTopologyStatus()).fence != null) return error.SplitBootstrapIncomplete;

            const Topology = local.storage_db_relational_integrity_topology_contract;
            const Handoff = local.storage_db_relational_integrity_handoff_contract;
            const mode = if (is_source) "prune_progress" else "completed";
            const bytes = try lease.readRelationalTopologyJson(a, mode);
            defer a.free(bytes);
            const fence = if (is_source) fence: {
                var progress = try record_reader.parseFromSlice(?Handoff.PruneProgress, a, bytes, .{});
                defer progress.deinit();
                const value = progress.value orelse return error.SplitSourceProjectionNotReady;
                if (!value.complete) return error.SplitSourceProjectionNotReady;
                break :fence value.fence;
            } else fence: {
                var completed = try record_reader.parseFromSlice(?Topology.Fence, a, bytes, .{});
                defer completed.deinit();
                break :fence completed.value orelse return error.SplitBootstrapIncomplete;
            };
            if (fence.transition_id != record.transition_id or fence.attempt != record.attempt_epoch or
                fence.owner_group_id != group or
                fence.peer_group_id != (if (is_source) record.destination_group_id else record.source_group_id) or
                fence.role != (if (is_source) Topology.Role.split_source else .split_destination)) return error.TopologyChanged;
        }

        fn attestSplitCutover(ptr: *anyopaque, a: std.mem.Allocator, request: split_cutover.Request, record: transition_state.SplitTransitionRecord, storage: TableStorageSettings, member: placement.Genesis.Member, root: signing.State, pq: *const signing.PqIdentity, context: operation.RequestContext, delivery: ?Activation.Split.Delivery.Checked) !split_cutover.Observation {
            if (comptime !linked_storage) return error.StorageKernelOwnerUnavailable;
            const self: *Self = @ptrCast(@alignCast(ptr));
            const cfg = self.peer.log.config;
            const binding = self.binding;
            const scope = request.scope;
            try request.validate();
            try checkSplitCutoverGrant(record.phase, request.expected_cut, request.statement_decision, if (delivery) |grant| grant.delivery.decision else null);
            if (cfg.node != member.node_id or cfg.group != request.group() or cfg.epoch != scope.epochFor(request.role) or
                binding.metadata_group != scope.metadata_group or !std.meta.eql(binding.metadata_incarnation, scope.metadata_incarnation) or
                binding.table_id != scope.table_id or record.table_contract.table_id != scope.table_id or
                !std.mem.eql(u8, binding.table, record.table_contract.table_name) or
                record.rollback_reason != null or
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
                    try mount.requireSplitIntegrityCutover(capture.alloc, capture.request, capture.record, capture.storage);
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
            if (delivery) |grant| {
                try self.requireInstalledSplitCutover(a, request, record, storage, member, grant, quorum, context);
            }
            try context.ensureActive();
            return .{ .cut = capture.cut, .receipt = try split_cutover.Receipt.sign(scope, request.role, capture.cut, member, root, pq) };
        }

        // Reload the command from the metadata decision and the durable
        // route. A checkpoint at the requested index alone does not prove
        // which operation was chosen. Do owner I/O outside the peer lock.
        fn requireInstalledSplitCutover(self: *Self, a: std.mem.Allocator, request: split_cutover.Request, row: transition_state.SplitTransitionRecord, storage: TableStorageSettings, member: placement.Genesis.Member, opened: Activation.Split.Delivery.Checked, quorum: ConsensusWait, context: operation.RequestContext) !void {
            const platform = try context.platformDeadline();
            try platform.ensureActive();
            const deadline = platform.deadline_ns orelse return error.InvalidTableTransitionFence;
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            const temp = arena.allocator();
            const scope = request.scope;
            const group = request.group();
            const expected = request.expected_cut orelse return error.InvalidQuePaxaSplitCutover;
            // The grant and its decoded plan are borrowed from the same
            // checked authority response for the duration of this request.
            // Recheck installed state and the exact command before signing.
            const delivery = opened.delivery;
            const decision = opened.decision;
            const plan = opened.plan;
            if (plan.next.metadata_group != scope.metadata_group or plan.next.table != scope.table_id or
                !std.meta.eql(plan.next.incarnation, scope.metadata_incarnation) or decision.sequence != scope.sequence or
                plan.transition != row.transition_id or plan.attempt != row.attempt_epoch or plan.source != row.source_group_id or
                plan.destination != row.destination_group_id or !std.mem.eql(u8, plan.boundary, row.split_key orelse return error.TopologyChanged) or
                !std.mem.eql(u8, plan.end, row.source_range_end orelse "")) return error.TopologyChanged;
            const parents = try Activation.Split.Parents.select(&plan, group, &decision, delivery.parent_key, delivery.other_parent_key);
            if (parents.proofs.len != 1 or (group != plan.source and group != plan.destination)) return error.InvalidTimelineOwner;
            var mounted = for (plan.next.ranges) |range| {
                if (range.group == group) break range;
            } else return error.InvalidTimelineOwner;
            const config = mounted.quepaxa orelse return error.InvalidTimelineOwner;
            const checkpoint = self.checkpoint_binding orelse return error.InvalidTimelineOwner;
            const store = self.apply.topology_apply_store orelse return error.StorageKernelOwnerUnavailable;
            const active = try store.raftBatchProtocolVersionForRequest(group);
            if (active < protocol.statement_version or !validActivatedWriteProtocol(active)) return error.UnsupportedRaftBatchProtocolVersion;
            const installed = try store.installedStatementRoute(temp, group);
            defer installed.deinit();
            const route = &installed.value;
            if (route.installed.term != config.epoch or route.installed.index != expected.index or
                !std.mem.eql(u8, route.table, self.binding.table)) return error.InvalidTimelinePosition;
            try route.verifySplitSide(temp, &plan, .next);
            mounted.placement = try checkpoint.placementFor(group, config.epoch, route.fence);
            if (mounted.placement.node != member.node_id or mounted.placement.store != member.store_id or
                mounted.placement.root != member.root_incarnation) return error.InvalidTimelineOwner;
            const owner = self.apply.kernel_owner_source orelse return error.StorageKernelOwnerUnavailable;
            const contract = row.table_contract;
            const identity = if (request.role == .source) contract.source_identity else contract.target_identity;
            var descriptor = try owner.loadTransitionDescriptor(temp, group, contract, identity, storage);
            defer descriptor.deinit(temp);
            var verifier = owner.statementVerifier(group, self.binding.table, descriptor, .{ .deadline_ns = deadline, .cancellation = platform.cancellation });
            verifier.split_io = self.peer.io;
            const binding = try verifier.statementBindingWithCancellation(platform.cancellation);
            if (!binding.namespace.eql(.{ .table_id = scope.table_id, .shard_id = mounted.shard, .range_id = mounted.range })) return error.InvalidTimelineOwner;
            mounted.primary_root = binding.root;
            const change = try parents.derive(&plan, mounted, route.copy_predecessor, route.installed);
            _ = try verifier.verifyOrderedTimelineSuccessor(change.entry, change.bounds, change.parents(), change.receiver);
            const bytes = try @import("statement_route.zig").encodeSuccessor(temp, delivery.decision, delivery.parent_key, delivery.other_parent_key, route.target(), route.copy_predecessor);
            const Capture = struct {
                mount: *Self,
                group: u64,
                cut: split_cutover.Cut,
                config: Activation.QuePaxaConfig,
                command: []const u8,

                pub fn open(c: *@This(), index: u64) !void {
                    if (index != c.cut.index) return error.PrefixChanged;
                    const executed = try c.mount.peer.executedPrefixLocked(index, c.config.epoch, index, c.command);
                    const observed = try c.mount.checkedSplitPrefix(c.group, executed);
                    try checkExecutedSplitCut(c.cut, c.config, observed.point);
                }
            };
            var proof = Capture{ .mount = self, .group = group, .cut = expected, .config = config, .command = bytes };
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            _ = try quorum.run(.admission, Peer.readSnapshot, .{ self.peer, self.sink, entropy.interface(), self.max_entries, self.max_rounds, &proof });
        }

        /// The checkpoint cursor, prefix and native receipt must describe
        /// one applied state. The configuration is a replay identity only.
        fn statementWait(self: *Self, read: *const TableHost.StatementRead) !ConsensusWait {
            if (!self.publicServing()) return error.InvalidTimelineOwner;
            return self.boundStatementWait(read);
        }

        // Only a verified split reservation can reach this on a hidden child.
        fn boundStatementWait(self: *Self, read: *const TableHost.StatementRead) !ConsensusWait {
            const fence = read.fence;
            try read.cancellation.check();
            try fence.admission_cancellation.check();
            // Statement discovery has an authoritative catalog fence.
            // Private restore commands have no route through this API.
            if (self.binding.restore_binding) |restore_owner| {
                const ns = fence.route.identity_namespace;
                try restore_owner.requireNamespace(fence.route.group_id, fence.table_id, ns.shard_id, ns.range_id);
            }
            if (self.binding.native_first or self.binding.fk_reservation != null or self.apply.kernel_owner_source != read.owner or
                fence.route.execution != .replicated or fence.route.group_id != self.peer.log.config.group or
                fence.table_id != self.binding.table_id or fence.metadata_group_id != self.binding.metadata_group or
                !std.meta.eql(fence.metadata_incarnation, @as(?metadata.MetadataClusterIncarnation, self.binding.metadata_incarnation)) or
                !std.mem.eql(u8, self.binding.table, read.table)) return error.InvalidTimelineOwner;
            const target = @import("statement_entry.zig").Target.fromMount(read.table, &read.fence, read.descriptor.view());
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
                _ = try self.acquireAvailableWorkWithin(try self.statementWait(read), false);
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
            const floor = protocol.statement_version;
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
            const applied = try quorum.run(.admission, Peer.submitSlotBoundAtPrefix, .{
                self.peer, prefix, random.int(u64), barrier, random, self.max_rounds, self.sink, self.max_entries,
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
            return if (held.statement_drain != null) .drained else .uninstalled;
        }

        // A copy can precede the destination's first installed statement
        // route. Capture the ordered application, not a public read lease.
        // The caller holds the TableHost entry through the final check.
        const SplitPrefix = struct {
            admitted: Peer.AppliedPrefix,
            point: Activation.QuePaxaPrefix,
            voter: ReadSafetyBarrier.Placement,
        };

        fn checkedSplitPrefix(self: *Self, group: u64, applied: Peer.AppliedPrefix) !SplitPrefix {
            const checkpoint = self.checkpoint_binding orelse return error.InvalidTimelineOwner;
            const cfg = applied.config;
            const binding = self.binding;
            if (checkpoint.owner != self.apply or checkpoint.group != group or checkpoint.table != binding.table_id or
                checkpoint.metadata_group != binding.metadata_group or !std.meta.eql(checkpoint.incarnation, binding.metadata_incarnation) or
                checkpoint.configuration != cfg.epoch or checkpoint.member.node != cfg.node or
                cfg.group != group or cfg.application != try binding.applicationId() or !cfg.ordered_membership or
                !std.meta.eql(cfg.incarnation orelse return error.InvalidTimelineOwner, binding.metadata_incarnation) or
                binding.native_first or binding.fk_reservation != null)
                return error.InvalidTimelineOwner;
            // applicationId above includes the original reservation and
            // scope digest. Only a public parent can carry that origin.
            if (binding.restore_binding) |restore_owner| {
                if (binding.split_binding != null or !self.publicServing()) return error.InvalidTimelineOwner;
                try restore_owner.origin().validateFor(binding.table_id, group);
            }
            const config = try Activation.QuePaxaConfig.init(cfg.epoch, cfg.application, &cfg.members);
            if (!std.meta.eql(checkpoint.statement_config orelse return error.InvalidTimelineOwner, config) or applied.cut.index == 0)
                return error.InvalidTimelineOwner;
            return .{
                .admitted = applied,
                .point = .{ .config = config, .index = applied.cut.index, .hash = applied.cut.hash },
                .voter = checkpoint.member,
            };
        }

        fn readSplitPrefix(self: *Self, group: u64, quorum: ConsensusWait) !SplitPrefix {
            const Capture = struct {
                mount: *Self,
                group: u64,
                cut: SplitPrefix = undefined,

                pub fn open(c: *@This(), index: u64) !void {
                    c.cut = try c.mount.checkedSplitPrefix(c.group, try c.mount.peer.appliedPrefixLocked(index));
                }
            };
            var capture = Capture{ .mount = self, .group = group };
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            _ = try quorum.run(.admission, Peer.readSnapshot, .{ self.peer, self.sink, entropy.interface(), self.max_entries, self.max_rounds, &capture });
            return capture.cut;
        }

        fn confirmSplitPrefix(self: *Self, group: u64, quorum: ConsensusWait, expected: SplitPrefix) !void {
            const current = try self.readSplitPrefix(group, quorum);
            if (!std.meta.eql(current.voter, expected.voter) or !std.meta.eql(current.point, expected.point)) return error.PrefixChanged;
        }

        fn inspectMountedCopy(ptr: *anyopaque, a: std.mem.Allocator, group: u64, row: transition_state.SplitTransitionRecord, nonce: [32]u8, verifier: KernelOwner.StatementVerifier, signer: *const Activation.StatementSigner, context: operation.RequestContext) !Activation.Split.CopyProof {
            if (comptime !linked_storage) return error.StorageKernelOwnerUnavailable;
            const self: *Self = @ptrCast(@alignCast(ptr));
            try context.ensureActive();
            const Proof = Activation.Split.CopyProof;
            const challenge = try Proof.challengeFor(nonce, row);
            const contract = row.table_contract;
            const child = group == row.destination_group_id;
            if (verifier.source != self.apply.kernel_owner_source or verifier.group != group or
                contract.table_id != self.binding.table_id or !std.mem.eql(u8, verifier.table, contract.table_name) or
                !std.mem.eql(u8, self.binding.table, contract.table_name)) return error.InvalidTimelineOwner;
            if (child) {
                const split = self.binding.split_binding orelse return error.InvalidTimelineOwner;
                if (split.destination_group != group or !std.meta.eql(split.reservation, placement.SplitReservation.fromRecord(row)) or
                    self.publicServing()) return error.InvalidTimelineOwner;
            } else if (group != row.source_group_id or !self.publicServing()) return error.InvalidTimelineOwner;

            const quorum = self.restoreConsensusWait(context);
            const before = try self.readSplitPrefix(group, quorum);
            const store = self.apply.topology_apply_store orelse return error.StorageKernelOwnerUnavailable;
            const active = try store.raftBatchProtocolVersionForRequest(group);
            const floor = if (child) protocol.batch_split_destination_protocol_version else protocol.statement_version;
            if (active < floor or !validActivatedWriteProtocol(active)) return error.UnsupportedRaftBatchProtocolVersion;
            var primary: u128 = undefined;
            const sequence = if (child) imported: {
                if ((try store.observeMergeMembership(a, group)).installed()) return error.InvalidTimelineOwner;
                const progress = try verifier.importedCopy(row);
                primary = progress.binding.root;
                break :imported progress.sequence;
            } else source: {
                const route = try store.installedStatementRoute(a, group);
                defer route.deinit();
                const target = route.value.target();
                const current = @import("statement_entry.zig").Target.fromMount(verifier.table, target.fence, verifier.descriptor.view());
                if (!std.meta.eql(try current.admissionDigest(a), try target.admissionDigest(a))) return error.InvalidTimelineOwner;
                _ = try self.checkpoint_binding.?.placementFor(group, before.point.config.epoch, target.fence.*);
                const binding = try verifier.statementBindingWithCancellation(context.cancellation);
                if (!binding.namespace.eql(.{ .table_id = contract.table_id, .shard_id = contract.source_identity.shard_id, .range_id = contract.source_identity.range_id }))
                    return error.InvalidTimelineOwner;
                primary = binding.root;
                var copy = try store.observeSplitControl(a, group);
                defer copy.deinit(a);
                const state = copy.state orelse return error.SplitBootstrapIncomplete;
                const ack = copy.acknowledgement orelse return error.SplitBootstrapIncomplete;
                try splitPolicy(@TypeOf(copy)).validateObservation(state, row.transition_id, row.attempt_epoch, row.destination_group_id);
                if (state.phase != .splitting or !std.mem.eql(u8, state.split_key, row.split_key.?) or
                    !std.mem.eql(u8, state.original_range_end, row.source_range_end orelse "") or
                    ack.transition_id != row.transition_id or ack.attempt_epoch != row.attempt_epoch or
                    ack.destination_group_id != row.destination_group_id or ack.delta_sequence != copy.delta_sequence)
                    return error.SplitBootstrapIncomplete;
                break :source copy.delta_sequence;
            };
            // Confirm both the parent and daughter can consume the new
            // successor before signing, even with an existing marker.
            try context.ensureActive();
            try quorum.run(.admission, Peer.requireStatementCapability, .{self.peer});
            // The private daughter has no parent seal. Raise its floor
            // while a failed copy can still roll the split back.
            var chosen = before;
            if (child and active < protocol.statement_version) {
                const barrier = try @import("raft_batch.zig").encodeProtocolBarrier(a, contract.table_name, protocol.statement_version);
                defer a.free(barrier);
                const entropy: std.Random.IoSource = .{ .io = self.peer.io };
                const random = entropy.interface();
                if (before.point.index == std.math.maxInt(u64)) return error.InvalidTimelinePosition;
                const applied = try quorum.run(.admission, Peer.submitSlotBoundAtPrefix, .{ self.peer, before.admitted, random.int(u64), barrier, random, self.max_rounds, self.sink, self.max_entries });
                chosen = try self.checkedSplitPrefix(group, applied);
                if (chosen.point.index != before.point.index + 1 or !std.meta.eql(chosen.point.config, before.point.config) or
                    !std.meta.eql(chosen.voter, before.voter)) return error.PrefixChanged;
                if (try store.raftBatchProtocolVersionForRequest(group) < protocol.statement_version) return error.UnsupportedRaftBatchProtocolVersion;
                const checked = try verifier.importedCopy(row);
                if (checked.sequence != sequence or checked.binding.root != primary) return error.PrefixChanged;
            }
            try self.confirmSplitPrefix(group, quorum, chosen);
            try context.ensureActive();
            return Proof.signPrefix(if (child) .destination else .source, sequence, challenge, contract.table_id, group, chosen.voter, primary, chosen.point, signer);
        }

        fn orderMountedParent(ptr: *anyopaque, a: std.mem.Allocator, group: u64, server: *runtime.DataServer, input: runtime.DataServer.ParentRequest, signer: *const Activation.StatementSigner, context: operation.RequestContext) !ParentReply {
            if (comptime !linked_storage) return error.StorageKernelOwnerUnavailable;
            const self: *Self = @ptrCast(@alignCast(ptr));
            const request = try context.platformDeadline();
            const deadline = request.deadline_ns orelse return error.InvalidTableTransitionFence;
            try request.ensureActive();
            const owner = self.apply.kernel_owner_source orelse return error.StorageKernelOwnerUnavailable;
            const store = self.apply.topology_apply_store orelse return error.StorageKernelOwnerUnavailable;
            if (!self.publicServing() or server.kernel_owner_source != owner or input.table_id != self.binding.table_id or
                !std.mem.eql(u8, self.binding.table, input.table)) return error.InvalidTimelineOwner;

            // Capture the exact predecessor BEFORE loading authority. A grant
            // delayed past a release cannot occupy the next consensus slot.
            const quorum = self.restoreConsensusWait(request);
            const before = try self.readSplitPrefix(group, quorum);
            if (before.point.index == std.math.maxInt(u64)) return error.InvalidTimelinePosition;
            const grant = try input.load(server, a, group, request);
            const authorization = grant.descriptor;
            const encoded_grant = try authorization.encode(a);
            if (!std.meta.eql(Activation.Split.Freeze.identity(encoded_grant), input.digest) or
                input.retire != (grant.retirement != null)) return error.InvalidTableTransitionFence;
            const early = authorization == .aborting;
            if (early and !input.retire) return error.InvalidTableTransitionFence;
            const prior = authorization.cover();
            const ordinal = for (prior.ranges, 0..) |r, i| {
                if (r.group == group) break i;
            } else return error.InvalidTimelineOwner;
            const route = prior.ranges[ordinal];
            if (prior.table != input.table_id or !std.meta.eql(route.quepaxa orelse return error.InvalidTimelineOwner, before.point.config) or
                before.voter.root != signer.root.root_incarnation) return error.InvalidTimelineOwner;
            const installed = try store.installedStatementRoute(a, group);
            defer installed.deinit();
            const plan = if (early) null else try authorization.frozen.split.prepare(a, Activation.Receipt.from(prior), prior);
            if (plan) |*prepared| {
                try installed.value.verifySplitSide(a, prepared, .prior);
            } else {
                try installed.value.verifyPreparation(a, prior, try prior.digest(a));
            }
            const until = owner.catalog.budget(null).nowNs() +| (deadline -| @import("antfly_platform").time.monotonicNs());
            var desc = try owner.loadDescriptorWithDeadline(a, group, input.table, until);
            defer desc.deinit(a);
            const read = TableHost.StatementRead{
                .owner = owner,
                .table = input.table,
                .descriptor = desc,
                .fence = installed.value.fence,
                .participant = null,
                .deadline_ns = deadline,
                .cancellation = request.cancellation,
            };
            _ = try self.statementWait(&read);
            const mounted_target = try self.mountedTarget(a, &read, before.admitted);
            const handoff = try installed.value.target().forHandoff(a, mounted_target);
            const admission = handoff.target;
            const digest = handoff.digest;
            const verifier = owner.statementVerifier(group, input.table, desc, .{ .deadline_ns = deadline, .cancellation = request.cancellation });
            const binding = try verifier.statementBindingWithCancellation(request.cancellation);
            if (!binding.namespace.eql(.{ .table_id = prior.table, .shard_id = route.shard, .range_id = route.range })) return error.InvalidTimelineOwner;
            var mounted = route;
            mounted.placement = before.voter;
            mounted.primary_root = binding.root;
            const retirement = try splitParentChallenge(route, mounted, early, grant.retirement);
            const lineage = (try prior.timeline()).lineage;
            const point = if (input.retire) try verifier.rollbackHead(lineage, route.bounds, binding) else try verifier.drainedParent(lineage, route.bounds);
            const observed = try store.observeMergeMembership(a, group);
            const head = observed.statement_head orelse return error.InvalidTimelineOwner;
            const epoch = before.point.config.epoch;
            if (!std.meta.eql(observed.statement_target orelse return error.InvalidTimelineOwner, digest) or
                observed.applied_index != before.point.index or point.position.term != epoch or point.position.index != before.point.index or
                !std.meta.eql(head.position, point.position) or !std.meta.eql(head.seal, point.seal)) return error.PrefixChanged;
            if (early and point.seal != null) return error.InvalidTableTransitionFence;
            if (!input.retire and point.seal == null and authorization.frozen.split.kind == .split and group == authorization.frozen.split.source) {
                const cut = authorization.frozen.split;
                var copy = try store.observeSplitControl(a, group);
                defer copy.deinit(a);
                const state = copy.state orelse return error.InvalidTableTransitionFence;
                try splitPolicy(@TypeOf(copy)).validateObservation(state, cut.transition, cut.attempt, cut.destination.group);
                if (!std.mem.eql(u8, state.split_key, cut.boundary) or !std.mem.eql(u8, state.original_range_end, cut.end))
                    return error.InvalidTableTransitionFence;
                if (copy.delta_sequence > authorization.frozen.sequence) {
                    try self.confirmSplitPrefix(group, quorum, before);
                    try request.ensureActive();
                    return .{ .advanced = try Activation.Split.CopyProof.signPrefix(.advanced, copy.delta_sequence, input.digest, prior.table, group, before.voter, binding.root, before.point, signer) };
                }
            }
            const entries = @import("statement_entry.zig");
            const transfer = @import("statement_merge.zig");
            const step = if (plan) |*change| transfer.prepare(a, store, .{ .term = epoch, .index = before.point.index + 1, .publication = .atomic_only }, server, input, grant, verifier, admission, point, change, route, request) catch |err| {
                if (input.retire or change.kind != .merge or !transfer.incompatible(err)) return err;
                try self.confirmSplitPrefix(group, quorum, before);
                try request.ensureActive();
                return .{ .ineligible = try Activation.Split.CopyProof.signPrefix(.ineligible, 0, input.digest, prior.table, group, before.voter, binding.root, before.point, signer) };
            } else transfer.Step{};
            var chosen = before;
            if (input.retire or point.seal == null or point.seal.?.drain != null) {
                const inner = step.stage orelse if (input.retire and point.seal == null)
                    try entries.encode(a, admission, .{ .close = point.closed }, null)
                else
                    try (try step.sealCommand(&plan.?, group, point, input.retire, binding.root)).encode(a, admission);
                const source_abort = input.retire and (early or authorization.frozen.split.kind == .split) and group == (if (early) authorization.aborting.header.source else authorization.frozen.split.source);
                const bytes = if (source_abort) try (entries.SourceControl{
                    .transition = if (early) authorization.aborting.header.transition else authorization.frozen.split.transition,
                    .attempt = if (early) authorization.aborting.header.attempt else authorization.frozen.split.attempt,
                    .destination = if (early) authorization.aborting.header.destination else authorization.frozen.split.destination.group,
                    .prior = prior.logicalDigest(),
                    .boundary = if (early) authorization.aborting.boundary else authorization.frozen.split.boundary,
                    .allow_unprepared = early,
                    .original = if (early) .{ .start = authorization.aborting.start, .end = authorization.aborting.end } else null,
                }).encode(a, inner) else inner;
                if (step.stage != null) {
                    const still = try input.load(server, a, group, request);
                    if (!std.meta.eql(grant.retirement, still.retirement) or !std.mem.eql(u8, encoded_grant, try still.descriptor.encode(a))) return error.InvalidTableTransitionFence;
                }
                if (step.stage == null and (source_abort or point.seal != null or !input.retire))
                    try store.checkStatementHandoff(a, group, epoch, before.point.index + 1, bytes);
                try request.ensureActive();
                const entropy: std.Random.IoSource = .{ .io = self.peer.io };
                const random = entropy.interface();
                const applied = try quorum.run(.admission, Peer.submitSlotBoundAtPrefix, .{ self.peer, before.admitted, random.int(u64), bytes, random, self.max_rounds, self.sink, self.max_entries });
                chosen = try self.checkedSplitPrefix(group, applied);
                if (chosen.point.index != before.point.index + 1 or !std.meta.eql(chosen.point.config, before.point.config) or
                    !std.meta.eql(chosen.voter, before.voter)) return error.PrefixChanged;
                if (step.stage != null or step.start_drain or (input.retire and point.seal != null and !early and plan.?.kind == .merge and group == plan.?.destination))
                    return error.StatementMergeAdvanced;
            }

            const after = try store.observeMergeMembership(a, group);
            const raw = after.statement_head orelse return error.InvalidTimelineOwner;
            if (!std.meta.eql(after.statement_target, observed.statement_target) or after.applied_index != chosen.point.index or
                raw.position.index != chosen.point.index or raw.position.term != epoch) return error.PrefixChanged;
            const native = if (input.retire) try verifier.rollbackHead(lineage, route.bounds, binding) else try verifier.drainedParent(lineage, route.bounds);
            const still = try input.load(server, a, group, request);
            if (!std.meta.eql(grant.retirement, still.retirement) or !std.mem.eql(u8, encoded_grant, try still.descriptor.encode(a)))
                return error.InvalidTableTransitionFence;
            try self.confirmSplitPrefix(group, quorum, chosen);
            try request.ensureActive();
            if (!input.retire and try store.raftBatchProtocolVersionForRequest(group) < protocol.statement_version)
                return error.UnsupportedRaftBatchProtocolVersion;
            if (!input.retire) return .{ .frozen = try Activation.Split.Frozen.signAt(&plan.?, ordinal, chosen.voter, native, raw, step.sequence, signer, chosen.point) };
            var current = prior;
            const mounts = try a.dupe(Activation.Range, prior.ranges);
            mounts[ordinal] = mounted;
            current.ranges = mounts;
            const ack = try Activation.Split.Retirement.signAt(retirement orelse return error.InvalidTableTransitionFence, current, ordinal, chosen.voter, before.point.index, native, raw, signer, chosen.point);
            return .{ .retired = .{ .ack = ack, .placement = chosen.voter, .primary_root = binding.root } };
        }

        fn deliverMountedSuccessor(ptr: *anyopaque, a: std.mem.Allocator, read: *const TableHost.StatementRead, install: runtime.DataServer.SplitInstallation, selected: Activation.Range, verifier: KernelOwner.StatementVerifier, signer: *const Activation.StatementSigner) !Activation.Split.Installed {
            if (comptime !linked_storage) return error.StorageKernelOwnerUnavailable;
            const self: *Self = @ptrCast(@alignCast(ptr));
            const group = selected.group;
            const plan = install.plan;
            const child = plan.kind == .split and group == plan.destination;
            if (child) {
                const split = self.binding.split_binding orelse return error.InvalidTimelineOwner;
                if (split.destination_group != group or split.reservation.transition_id != plan.transition or
                    split.reservation.attempt_epoch != plan.attempt or split.reservation.source_group_id != plan.source)
                    return error.InvalidTimelineOwner;
            }
            const quorum = try self.boundStatementWait(read);
            const checkpoint = self.checkpoint_binding orelse return error.InvalidTimelineOwner;
            const config = selected.quepaxa orelse return error.InvalidTimelineOwner;
            // A decided prefix is common to the voters, while each receipt
            // names its actual storage root. Never borrow the original signer's
            // physical identity when completing an interrupted installation.
            const local_member = try checkpoint.placementFor(group, config.epoch, read.fence);
            const binding = try verifier.successorBinding(&read.fence, read.cancellation);
            const mounted = try plan.next.mountedRange(group, local_member, binding.root, config);
            if (checkpoint.owner != self.apply or signer.root.root_incarnation != mounted.placement.root or
                !std.meta.eql(checkpoint.statement_config orelse return error.InvalidTimelineOwner, config))
                return error.InvalidTimelineOwner;
            const store = self.apply.topology_apply_store orelse return error.StorageKernelOwnerUnavailable;
            const target = @import("statement_entry.zig").Target.fromMount(read.table, &read.fence, read.descriptor.view());
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            const random = entropy.interface();
            const Capture = struct {
                mount: *Self,
                expected: Activation.QuePaxaConfig,
                member: u64,
                parent: ?Activation.Split.Frozen,
                prefix: Peer.AppliedPrefix = undefined,
                command: ?[]const u8 = null,
                slot: u64 = 0,

                pub fn open(c: *@This(), index: u64) !void {
                    const peer = c.mount.peer;
                    const cfg = peer.log.config;
                    if (cfg.node != c.member or cfg.application != try c.mount.binding.applicationId() or
                        !cfg.ordered_membership or !std.meta.eql(cfg.incarnation orelse return error.InvalidTimelineOwner, c.mount.binding.metadata_incarnation) or
                        !std.meta.eql(try Activation.QuePaxaConfig.init(cfg.epoch, cfg.application, &cfg.members), c.expected)) return error.InvalidTimelineOwner;
                    if (c.parent) |parent| {
                        const pos = parent.progress.position;
                        if (pos.term != cfg.epoch or pos.index > index) return error.InvalidTimelinePosition;
                        const prior = try peer.appliedPrefixLocked(pos.index);
                        if (!std.meta.eql(prior.cut.hash, parent.prefix_hash orelse return error.InvalidTimelineOwner))
                            return error.PrefixChanged;
                    }
                    if (c.command) |bytes| {
                        if (index != c.slot) return error.InvalidTimelinePosition;
                        c.prefix = try peer.executedPrefixLocked(index, cfg.epoch, c.slot, bytes);
                    } else c.prefix = try peer.appliedPrefixLocked(index);
                }
            };
            var capture = Capture{ .mount = self, .expected = config, .member = mounted.placement.node, .parent = if (child) null else install.parents.proofs[if (install.parents.proofs.len == 2) plan.receiver_slot else 0] };
            _ = try quorum.run(.admission, Peer.readSnapshot, .{ self.peer, self.sink, random, self.max_entries, self.max_rounds, &capture });
            const previous = try runtime.DataServer.storePriorTarget(a, store, group, plan);
            if (!previous.installed) {
                // A previously published split child can reopen hidden after
                // its bounds changed locally but before catalog publication.
                // Only recover an exact installed receipt in that case. No
                // new command may be proposed against a hidden predecessor.
                if (!child and !self.publicServing()) return error.InvalidTimelineOwner;
                const active = try store.raftBatchProtocolVersionForRequest(group);
                // The activated storage marker survives a voter change. A
                // fresh successor command also needs every current voter
                // to decode the parent pins and signed decision.
                if (!protocol.isMountedStatementFloor(active)) return error.UnsupportedRaftBatchProtocolVersion;
                try quorum.run(.admission, Peer.requireStatementCapability, .{self.peer});
                const bytes = try install.preflight(a, store, verifier, target, mounted, config.epoch, capture.prefix.cut.index);
                _ = try quorum.run(.admission, Peer.submitSlotBoundAtPrefix, .{ self.peer, capture.prefix, random.int(u64), bytes, random, self.max_rounds, self.sink, self.max_entries });
            }
            const record = try store.installedStatementRoute(a, group);
            defer record.deinit();
            if (!std.meta.eql(try record.value.target().admissionDigest(a), try target.admissionDigest(a))) return error.InvalidTimelineOwner;
            // Reconstruct with the original route, including its catalog
            // revision. A later route observation is not the chosen command.
            capture.slot = record.value.installed.index;
            capture.command = try @import("statement_route.zig").encodeSuccessor(a, install.delivery.decision, install.delivery.parent_key, install.delivery.other_parent_key, record.value.target(), record.value.copy_predecessor);
            _ = try quorum.run(.admission, Peer.readSnapshot, .{ self.peer, self.sink, random, self.max_entries, self.max_rounds, &capture });
            const prefix = Activation.QuePaxaPrefix{ .config = config, .index = capture.slot, .hash = capture.prefix.cut.hash };
            const receipt = try install.parents.recover(a, plan, mounted, &record.value, verifier, signer, prefix);
            _ = try quorum.run(.admission, Peer.readSnapshot, .{ self.peer, self.sink, random, self.max_entries, self.max_rounds, &capture });
            if (!std.meta.eql(prefix.hash, capture.prefix.cut.hash)) return error.PrefixChanged;
            return receipt;
        }

        fn recoverMountedBaseline(ptr: *anyopaque, alloc: std.mem.Allocator, read: *const TableHost.StatementRead, plan: Activation.Intent, accepted: [32]u8, signer: *const Activation.StatementSigner) !Activation.Ack {
            return readInstalled(false, ptr, alloc, read, plan, accepted, signer);
        }

        fn proveMountedOwner(ptr: *anyopaque, alloc: std.mem.Allocator, read: *const TableHost.StatementRead, plan: Activation.Intent, accepted: [32]u8, signer: *const Activation.StatementSigner) !Activation.OwnerProof {
            return readInstalled(true, ptr, alloc, read, plan, accepted, signer);
        }

        // A lost response must never cause a new proposal. Observe a
        // quorum before and after checking the raw route and native owner.
        fn readInstalled(comptime rebinding: bool, ptr: *anyopaque, alloc: std.mem.Allocator, read: *const TableHost.StatementRead, plan: Activation.Intent, accepted: [32]u8, signer: *const Activation.StatementSigner) !(if (rebinding) Activation.OwnerProof else Activation.Ack) {
            if (comptime !linked_storage) return error.StorageKernelOwnerUnavailable;
            const self: *Self = @ptrCast(@alignCast(ptr));
            const checkpoint = self.checkpoint_binding orelse return error.InvalidTimelineOwner;
            if (checkpoint.owner != self.apply or !self.publicServing()) return error.InvalidTimelineOwner;
            const group = read.fence.route.group_id;
            const before = try observeMountedStatement(ptr, read);
            const proof = before.proof.quepaxa orelse return error.InvalidTimelineOwner;
            const member = try checkpoint.placementFor(group, proof.configuration, read.fence);
            const config = checkpoint.statement_config orelse return error.InvalidTimelineOwner;
            const store = self.apply.topology_apply_store orelse return error.StorageKernelOwnerUnavailable;
            const record = try store.installedStatementRoute(alloc, group);
            defer record.deinit();
            const target = @import("statement_entry.zig").Target.fromMount(read.table, &read.fence, read.descriptor.view());
            if (!std.meta.eql(try record.value.target().admissionDigest(alloc), try target.admissionDigest(alloc))) return error.InvalidTimelineOwner;
            const verifier = read.verifierFor(group);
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
            try quorum.run(.admission, Peer.requireStatementCapability, .{self.peer});
            var prefix: Peer.AppliedPrefix = undefined;
            var current = try self.captureBaseline(read, &prefix, plan.logicalDigest());
            current.mount_generation = expected.mount_generation;
            if (!std.meta.eql(current, expected)) return error.PrefixChanged;
            // Catch stale range metadata before committing an entry the
            // mounted primary would reject during ordered replay.
            const bounds = for (plan.ranges) |r| {
                if (r.group == read.fence.route.group_id) break r.bounds;
            } else return error.InvalidTimelineOwner;
            const verifier = read.verifierFor(read.fence.route.group_id);
            try verifier.verifyUninstalledRange((try plan.timeline()).lineage, bounds, current.primary_root);
            const target = @import("statement_entry.zig").Target.fromMount(read.table, &read.fence, read.descriptor.view());
            const bytes = try @import("statement_route.zig").encodeInstall(alloc, plan, accepted, target, current.predecessor);
            defer alloc.free(bytes);
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            const random = entropy.interface();
            const applied = try quorum.run(.admission, Peer.submitSlotBoundAtPrefix, .{
                self.peer, prefix, random.int(u64), bytes, random, self.max_rounds, self.sink, self.max_entries,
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
            if (checkpoint.owner != self.apply or !self.publicServing()) return error.InvalidTimelineOwner;
            const quorum = try self.statementWait(read);
            // Raising the decoder floor requires every voter. Reading an
            // already sealed drain only requires a capable local decoder
            // and matching quorum prefixes. The result carries no work
            // authority and cannot authorize a protocol proposal.
            if (drain != null) {
                const capability = self.peer.config;
                if (!protocol.supportsStatementDecoder(protocol.mountedStatementDecoder(capability.decoder_version, capability.statement_decoder)))
                    return error.ApplicationDecoderUnavailable;
            } else try quorum.run(.admission, Peer.requireStatementCapability, .{self.peer});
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
            if (!validActivatedWriteProtocol(active)) return error.UnsupportedRaftBatchProtocolVersion;
            const held = try projection.observeMergeMembership(self.peer.alloc, config.group);
            if (held.applied_index != index or held.installed() or held.receiver != null or held.source_scope != null)
                return error.InvalidTimelinePosition;
            if (!std.meta.eql(held.statement_drain, drain)) return error.InvalidTableTransitionFence;
            if (drain != null and active < protocol.statement_version) return error.UnsupportedRaftBatchProtocolVersion;
            // Cold recovery may briefly own the apply latch. Only retry
            // contention within the original observation budget. Each
            // attempt releases its native lease before yielding. The final
            // quorum observation still has to match the original prefix.
            const verifier = read.verifierFor(config.group);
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

        fn mountedTarget(self: *Self, alloc: std.mem.Allocator, read: *const TableHost.StatementRead, prefix: Peer.AppliedPrefix) !@import("statement_entry.zig").Target {
            return (try self.mountedRoute(alloc, read, prefix)).target;
        }

        fn mountedRoute(self: *Self, alloc: std.mem.Allocator, read: *const TableHost.StatementRead, prefix: Peer.AppliedPrefix) !struct { target: @import("statement_entry.zig").Target, bounds: [32]u8 } {
            const checkpoint = self.checkpoint_binding orelse return error.InvalidTimelineOwner;
            if (checkpoint.owner != self.apply or !self.publicServing()) return error.InvalidTimelineOwner;
            const group = read.fence.route.group_id;
            const config = prefix.config;
            const member = try checkpoint.placementFor(group, config.epoch, read.fence);
            if (member.node != config.node or !std.meta.eql(checkpoint.statement_config orelse return error.InvalidTimelineOwner, try Activation.QuePaxaConfig.init(config.epoch, config.application, &config.members))) return error.InvalidTimelineOwner;
            const projection = self.apply.topology_apply_store orelse return error.StorageKernelOwnerUnavailable;
            const active = try projection.raftBatchProtocolVersionForRequest(group);
            if (!protocol.isMountedStatementFloor(active)) return error.UnsupportedRaftBatchProtocolVersion;
            const commands = @import("statement_entry.zig");
            const target = commands.Target.fromMount(read.table, &read.fence, read.descriptor.view());
            const installed = try projection.installedStatementRoute(alloc, group);
            defer installed.deinit();
            if (!std.meta.eql(try installed.value.target().admissionDigest(alloc), try target.admissionDigest(alloc))) return error.InvalidTimelineOwner;
            return .{ .target = target, .bounds = installed.value.bounds };
        }

        fn orderMountedBarrier(ptr: *anyopaque, alloc: std.mem.Allocator, read: *const TableHost.StatementRead, before: *const TableHost.StatementCut, barrier: TableHost.Barrier) !Activation.OwnerProof {
            if (comptime !linked_storage) return error.StorageKernelOwnerUnavailable;
            const self: *Self = @ptrCast(@alignCast(ptr));
            const fence = read.fence;
            const group = fence.route.group_id;
            const timeline = fence.statement_timeline orelse return error.MissingTimelineBaseline;
            const quorum = try self.statementWait(read);
            var prefix: Peer.AppliedPrefix = undefined;
            const current = try captureMountedStatement(ptr, read, &prefix);
            try requireSameStatementPrefix(current, before);
            const proposal = try self.mountedTarget(alloc, read, prefix);
            const checkpoint = self.checkpoint_binding orelse return error.InvalidTimelineOwner;
            const voter_placement = try checkpoint.placementFor(group, prefix.config.epoch, fence);
            if (voter_placement.root != barrier.signer.root.root_incarnation) return error.InvalidTimelineOwner;
            const config = checkpoint.statement_config orelse return error.InvalidTimelineOwner;
            const projection = self.apply.topology_apply_store orelse return error.StorageKernelOwnerUnavailable;
            const installed = try projection.installedStatementRoute(alloc, group);
            defer installed.deinit();
            if (barrier.mode == .inspect) {
                // The active parent challenge is its exact activation
                // digest. A read-only proof can never attest drainage.
                if (!std.meta.eql(barrier.round, installed.value.logical_digest)) return error.InvalidTableTransitionFence;
                try requireSameStatementPrefix(try observeMountedStatement(ptr, read), before);
                return Activation.OwnerProof.signPrefix(barrier.round, fence.table_id, group, voter_placement, current.observed.progress.binding.root, .{ .config = config, .index = prefix.cut.index, .hash = prefix.cut.hash }, barrier.signer, false);
            }
            // No replica mutex or storage transaction spans this RPC.
            // chooseStatement compares both the roster and prefix hash
            // atomically with the proposal after the grant returns.
            const grant = try barrier.authorize(barrier.ptr, alloc, .{
                .table = fence.table_id,
                .name = read.table,
                .digest = installed.value.logical_digest,
                .split_receiver = group,
                .barrier_round = barrier.round,
            }, .{ .deadline_ns = read.deadline_ns, .cancellation = read.cancellation });
            if (grant.metadata_group != fence.metadata_group_id or grant.receiver != group or
                !std.meta.eql(grant.incarnation, fence.metadata_incarnation orelse return error.InvalidTimelineOwner) or
                !std.meta.eql(grant.round, barrier.round)) return error.InvalidTableTransitionFence;
            if (!std.meta.eql(grant.activation, installed.value.logical_digest)) return error.InvalidTableTransitionFence;
            // A merge freezes the table as soon as every parent reports
            // drainage. Check all current voters before signing that proof
            // so a rolling upgrade cannot strand a frozen table. Successor
            // installation checks the actual roster again at proposal time.
            if (grant.merge) try quorum.run(.admission, Peer.requireStatementCapability, .{self.peer});
            const binding = current.observed.progress.binding;
            const verifier = read.verifierFor(group);
            const head = try verifier.rollbackHead(timeline.lineage, installed.value.bounds, binding);
            if (head.seal != null or !std.meta.eql(head.position, current.observed.progress.progress.position)) return error.PrefixChanged;

            // Reassert the same close. The decision occupies the slot a
            // pre-fence BEGIN would need, without inventing new visibility.
            const bytes = try @import("statement_entry.zig").encode(alloc, proposal, .{ .close = head.closed }, null);
            defer alloc.free(bytes);
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            const random = entropy.interface();
            const index = try self.chooseStatement(alloc, read, null, proposal, quorum, prefix, .{ .slot = random.int(u64) }, bytes, random);
            const applied = try observeMountedStatement(ptr, read);
            const cut = applied.proof.quepaxa orelse return error.InvalidTimelineOwner;
            if (applied.proof.applied_index != index or cut.configuration != prefix.config.epoch or
                !std.meta.eql(applied.observed.progress.binding, binding) or
                !std.meta.eql(applied.observed.progress.progress.closed, head.closed)) return error.PrefixChanged;
            const ready = try verifier.splitReady(timeline.lineage, installed.value.bounds, binding);
            try requireSameStatementPrefix(try observeMountedStatement(ptr, read), &applied);
            return Activation.OwnerProof.signPrefix(Activation.splitBarrierChallenge(barrier.round, grant.activation), fence.table_id, group, voter_placement, binding.root, .{ .config = config, .index = index, .hash = cut.prefix }, barrier.signer, ready);
        }

        fn requireSameStatementPrefix(observed: TableHost.StatementCut, expected: *const TableHost.StatementCut) !void {
            var current = observed;
            // TableHost already checked the process-local generation.
            current.proof.quepaxa.?.mount_generation = expected.proof.quepaxa.?.mount_generation;
            if (!std.meta.eql(current.proof, expected.proof) or !std.meta.eql(current.observed.progress.binding, expected.observed.progress.binding) or
                !std.meta.eql(current.observed.participant, expected.observed.participant)) return error.PrefixChanged;
        }

        fn submitSourceStep(self: *Self, alloc: std.mem.Allocator, read: *const TableHost.StatementRead, quorum: ConsensusWait, prefix: Peer.AppliedPrefix, target: @import("statement_entry.zig").Target, expected: *const TableHost.StatementCut, step: TableHost.SourceStep) !u64 {
            const fence = read.fence;
            const group = fence.route.group_id;
            const command = step.command;
            if (read.participant != null or (command.kind != .prepare and command.kind != .start) or
                (step.sequence != null and command.kind != .start)) return error.InvalidTableTransitionFence;
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            const random = entropy.interface();
            var work: WorkObservation = .{ .mount = self };
            _ = try quorum.run(.admission, observeWork, .{ self, &work, random });
            if (!step.token.equals(try self.requireLocalWork(work))) return error.ShardWorkChanged;
            if (!std.meta.eql(work.prefix, prefix)) return error.PrefixChanged;

            var arena = std.heap.ArenaAllocator.init(alloc);
            defer arena.deinit();
            const a = arena.allocator();
            const source = &self.apply.write_source;
            const deadline = source.catalog.budget(null).nowNs() +| (read.deadline_ns -| @import("antfly_platform").time.monotonicNs());
            var routing = try catalog.authoritativeTableRoutingSnapshot(a, source.catalog, read.table, deadline) orelse return error.TopologyChanged;
            defer routing.deinit(a);
            try checkRouteScope(fence, &routing);
            const range = try self.checkSplitAuthority(a, fence, &routing, command, deadline, read.cancellation, if (step.sequence != null) .acknowledge else .control);
            const store = self.apply.topology_apply_store orelse return error.StorageKernelOwnerUnavailable;
            const installed = try store.installedStatementRoute(a, group);
            defer installed.deinit();
            const routes = @import("../metadata/http_routes.zig");
            const requested = routes.StatementSourceStep{
                .transition = command.transition_id,
                .attempt = command.attempt_epoch,
                .destination = command.destination_group_id,
                .boundary = routes.StatementSourceStep.keyDigest(command.split_key),
                .kind = if (step.sequence != null) .acknowledge else if (command.kind == .start) .start else .prepare,
            };
            const grant = try step.authorize(step.ptr, a, .{
                .table = fence.table_id,
                .name = read.table,
                .digest = installed.value.logical_digest,
                .split_receiver = group,
                .source_step = requested,
            }, .{ .deadline_ns = read.deadline_ns, .cancellation = read.cancellation });
            if (grant.metadata_group != fence.metadata_group_id or grant.source != group or
                !std.meta.eql(grant.incarnation, fence.metadata_incarnation orelse return error.InvalidTimelineOwner) or
                !std.meta.eql(grant.step, requested) or !std.meta.eql(grant.activation, installed.value.logical_digest)) return error.InvalidTableTransitionFence;

            // A previous proposal can have committed despite losing its
            // reply. Resolve that outcome from this same authorized cut.
            const observed = try store.observeSplitControl(a, group);
            if (observed.terminal) |terminal| if (terminal.attempt_epoch >= command.attempt_epoch) return error.ConflictingSplitTransition;
            const done = if (step.sequence) |through| ack: {
                try validateSplitPageState(observed, command, range.end_key orelse "");
                if (through > observed.delta_sequence) return error.SplitReplicationSequenceGap;
                const prior = observed.acknowledgement orelse break :ack false;
                if (prior.transition_id != command.transition_id or prior.attempt_epoch != command.attempt_epoch or
                    prior.destination_group_id != command.destination_group_id) return error.ConflictingSplitTransition;
                break :ack prior.delta_sequence >= through;
            } else try splitPolicy(@TypeOf(observed)).plan(observed.state, observed.terminal, command.transition_id, command.attempt_epoch, command.destination_group_id, command.kind, command.split_key) == .idempotent;
            try requireSameStatementPrefix(try observeMountedStatement(self, read), expected);
            if (done) return prefix.cut.index;
            const bytes = try runtime.DataServer.prepareStatementSourceStep(a, store, read.owner, read.descriptor, target, installed.value.bounds, .init(read.deadline_ns), prefix.config.epoch, prefix.cut.index, grant, requested, command.split_key, step.sequence, .{ .start = range.start_key, .end = range.end_key orelse "" });
            return self.chooseStatement(alloc, read, null, target, quorum, prefix, .{ .slot = random.int(u64) }, bytes, random);
        }

        const MountedMutation = struct {
            owner: *Self,
            alloc: std.mem.Allocator,
            read: *const TableHost.StatementRead,
            target: @import("statement_entry.zig").Target,
            quorum: ConsensusWait,
            prefix: Peer.AppliedPrefix,
            id: TableProposal,
            random: std.Random,
            packet: @import("batch_requirements.zig").PreparedRows = .{},
            replay: ?writes.ProvisionedTableWriteSource.RoutedWriteAdmission = null,
            allowed: bool = true,

            fn deinit(self: *@This()) void {
                if (self.replay) |*held| held.deinit();
                self.packet.deinit(self.alloc);
            }

            pub fn preflight(self: *@This(), intent: types.mutation_admission.Intent, rows: types.BatchRequest, prepares: bool) !void {
                try self.read.cancellation.check();
                _ = try self.quorum.nextWait();
                // A wrong owner must never run a producer. Drop this short
                // lease before inference. chooseStatement must revalidate the
                // prepared bytes under the final prefix and route guard.
                if ((prepares or rows.writes.len != 0) and self.id.clientIntent() != null) {
                    var gate = try self.owner.admitStatement(self.alloc, self.read, &rows, self.target, .{ .client = intent });
                    gate.deinit();
                }
            }

            pub fn hasMappings(self: *@This()) !bool {
                return self.read.owner.hasSeedMappings(self.read.fence.route.group_id, self.read.table);
            }

            pub fn freeze(self: *@This(), rows: *types.BatchRequest, _: bool) !void {
                const read = self.read;
                try self.packet.freeze(self.alloc, read.owner, read.fence.route.group_id, read.table, rows, read.deadline_ns, read.cancellation);
                if (try runtime.DataServer.preparedSeedProtocol(rows.*) > protocol.statement_version)
                    return error.UnsupportedRaftBatchProtocolVersion;
            }

            pub fn authorizeResult(self: *@This(), rows: types.BatchRequest, answer: @import("statement_entry.zig").MutationAttempt.Answer) !void {
                if (answer == .rejection) {
                    // A failed preparation skips chooseAtPrefix, so check the
                    // current quorum cut here before returning a local error.
                    return self.owner.requireMountedPrefix(self.quorum, self.random, self.prefix);
                }
                self.replay = try self.owner.admitStatement(self.alloc, self.read, &rows, self.target, .committed_receipt);
            }

            pub fn submit(self: *@This(), bytes: []const u8, rows: types.BatchRequest) !@import("statement_entry.zig").MutationAttempt.Dispatch {
                const index = self.owner.chooseStatement(self.alloc, self.read, &rows, self.target, self.quorum, self.prefix, self.id, bytes, self.random) catch |err| switch (err) {
                    error.MountedVoteRejected => return if (self.packet.bytes != null) error.StaleMountedVote else error.VersionConflict,
                    else => return err,
                };
                return .{ .applied = index };
            }
        };

        fn submitMountedStatement(ptr: *anyopaque, alloc: std.mem.Allocator, read: *const TableHost.StatementRead, submission: TableHost.Submission, action: TableHost.StatementAction) !?u64 {
            if (comptime !linked_storage) return error.StorageKernelOwnerUnavailable;
            const self: *Self = @ptrCast(@alignCast(ptr));
            const group = read.fence.route.group_id;
            const quorum = try self.statementWait(read);
            var prefix: Peer.AppliedPrefix = undefined;
            var current = capture: {
                // Prepared requests already measured their planning read.
                // For direct rows this is the sole admission observation.
                const timer = if (submission == .rows) local.api_query_contract.operation_trace.IoTimer.begin() else null;
                defer if (timer) |sample| {
                    sample.end(.admission_probe_ns);
                    sample.end(.statement_admission_ns);
                };
                const purpose: CapturePurpose = if (submission == .scheduled) .scheduled_close else .foreground;
                break :capture captureForPurpose(ptr, read, &prefix, purpose) catch |err| {
                    // Only the direct row path can renew peer addresses here.
                    // No proposal or receipt evaluation has run for this attempt.
                    if (submission == .rows and err == error.QuorumUnavailable) return error.MountedRowQuorumMiss;
                    return @import("statement_recovery.zig").beforeMountedMutation(if (action == .mutation) &action.mutation.rows else null, err);
                };
            };
            const expected: *const TableHost.StatementCut = switch (submission) {
                .prepared => |prior| blk: {
                    try requireSameStatementPrefix(current, prior);
                    break :blk prior;
                },
                .rows => |rows| blk: {
                    try current.bindMount(rows.generation);
                    rows.root.* = current.observed.progress.binding.root;
                    break :blk &current;
                },
                .scheduled => |visit| blk: {
                    if (action != .close or read.participant != null) return error.InvalidTimelineVote;
                    try current.bindMount(visit.generation);
                    const progress = current.observed.progress.progress;
                    visit.observer.sampled(visit.observer.ptr, progress);
                    if (try action.close.through(progress) == null) return null;
                    break :blk &current;
                },
            };
            const target = try self.mountedTarget(alloc, read, prefix);
            if (action == .source) return try self.submitSourceStep(alloc, read, quorum, prefix, target, expected, action.source);
            const active = protocol.statement_version;
            const commands = @import("statement_entry.zig");
            const admission = @import("statement_close.zig");
            const timeline = read.fence.statement_timeline orelse return error.MissingTimelineBaseline;
            const now = try admission.Admission.atPrefix(group, timeline, expected.proof);
            const probe = current.observed.progress;
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            const random = entropy.interface();
            if (action == .close) {
                if (read.participant != null) return error.InvalidTimelineVote;
                const through = try admission.eligibleThrough(&read.fence, expected.proof, probe.binding, probe.progress, now, action.close) orelse return error.ReadUnavailable;
                const bytes = try commands.encode(alloc, target, .{ .close = through }, null);
                defer alloc.free(bytes);
                if (bytes.len > commands.max_bytes) return error.InvalidReplicatedBatch;
                var closing = quorum;
                closing.write_kind = if (submission == .scheduled) .scheduled_close else .requested_close;
                return try self.chooseStatement(alloc, read, null, target, closing, prefix, .{ .slot = random.int(u64) }, bytes, random);
            }
            const write = &action.mutation;
            const identity = write.client;
            const requirements = required: {
                const rows = action.mutation.rows;
                if (rows.activate_range_tracking) {
                    if (self.binding.native_first or identity != null or write.decision != null or read.participant != null or
                        read.sql_predecessor or read.fence.protocol == metadata.CatalogRouteFence.decision_protocol)
                        return error.UnsupportedTableCommand;
                    try local.storage_range_protection.requireStatementActivation(rows);
                } else if (rows.relational_topology != null) {
                    if (self.binding.native_first or action.mutation.client != null or action.mutation.decision != null or read.participant != null)
                        return error.UnsupportedTableCommand;
                    if (read.sql_predecessor)
                        try commands.validateSqlPredecessor(rows, &read.fence)
                    else
                        try commands.validateBackup(rows, &read.fence);
                } else if (rows.sql_lock) |command| {
                    if (self.binding.native_first or self.sql_lock_authorizer == null or
                        identity != null or write.decision != null or read.participant != null or read.control != null or
                        read.work != null or read.policy_install or read.sql_predecessor or command.native_control != null or
                        rows.sync_level != .write or rows.timestamp_ns != 0 or read.fence.protocol == metadata.CatalogRouteFence.decision_protocol)
                        return error.UnsupportedTableCommand;
                    try sql_locks.validateBatch(rows);
                    try commands.validateSqlLockRoute(command, read.table, read.fence);
                } else if (rows.transaction != null) {
                    try self.validateTransaction(rows, read.fence, if (action.mutation.decision) |plan| plan.* == .purge else false);
                } else if (rows.resolver_review != null or rows.activate_range_tracking or rows.row_policy_publication != null) {
                    if (self.binding.native_first or identity != null or write.decision != null or read.participant != null or
                        read.work != null or read.control != null or rows.sync_level != .write) return error.UnsupportedTableCommand;
                    if (rows.activate_range_tracking)
                        try local.storage_range_protection.validateRequest(rows)
                    else if (rows.row_policy_publication != null)
                        try local.api_internal_batch.validateRowPolicyPublicationRequest(rows)
                    else
                        try types.validateResolverReviewCommand(rows);
                } else try requireRows(rows);
                const reqs = try runtime.DataServer.sharedBatchRequirements(alloc, rows);
                if (reqs.version > active) return error.UnsupportedRaftBatchProtocolVersion;
                break :required reqs;
            };
            if (identity) |key| {
                if (read.participant != null or action.mutation.decision != null) return error.InvalidRequestIdentity;
                switch (key) {
                    .command => |durable| if (read.evidence != .client or !std.meta.eql(read.evidence.client, durable.receipt.key))
                        return error.InvalidRequestIdentity,
                    .windowed => |window| {
                        if (read.evidence != .decision) return error.InvalidRequestIdentity;
                        try window.key.requireScope(group, prefix.config.incarnation);
                    },
                }
                // An earlier position in this same prefix may precede the
                // mounted primary baseline. A window belongs to the log.
                // For durable identities only a proven storage miss can
                // consult that log. Pending and rejected votes stay final
                // for this attempt.
                if (key == .windowed or probe.client_history == .absent) {
                    if (!try admission.admitsProposal(&read.fence, expected.proof, probe.binding, probe.progress, now))
                        return error.ReadUnavailable;
                    const receipts: LogReceipts = .{ .owner = self, .a = alloc, .identity = key, .scope = .{ .mounted = .{
                        .read = read,
                        .rows = &write.rows,
                        .target = target,
                    } } };
                    if (try receipts.recover(prefix.cut.index)) |index| return index;
                }
            }
            if (!std.meta.eql(read.participant, try commands.transactionId(write.rows))) return error.InvalidTimelineVote;
            try @import("../api/internal_batch_forwarding.zig").validateExternalVoteAdmission(write.rows, write.clock.physical);
            var port: MountedMutation = .{
                .owner = self,
                .alloc = alloc,
                .read = read,
                .target = target,
                .quorum = quorum,
                .prefix = prefix,
                .random = random,
                .id = if (identity) |key| key.proposal() else .{ .anonymous = random.int(u64) },
            };
            defer port.deinit();
            const execution_key: commands.MutationAttempt.Key = if (identity) |original| switch (original) {
                .command => |client| .{ .durable = client },
                .windowed => |window| .{ .windowed = window.digest },
            } else .anonymous;
            var request = write.rows;
            // Acquire live authority after observing this exact prefix. A
            // lost conditional proposal must discard the grant with it.
            var lock_arena = std.heap.ArenaAllocator.init(alloc);
            defer lock_arena.deinit();
            if (request.sql_lock) |command| {
                const authorizer = self.sql_lock_authorizer orelse return error.UnsupportedTableCommand;
                var checked = try authorizer.check(authorizer.ptr, lock_arena.allocator(), group, read.table, command, .{
                    .deadline_ns = read.deadline_ns,
                    .cancellation = read.cancellation,
                });
                try commands.validateSqlLockRoute(checked, read.table, read.fence);
                try checked.admitOrdered(@intCast(@max(1, std.Io.Clock.real.now(self.peer.io).nanoseconds)));
                request.sql_lock = checked;
            }
            const attempt = try commands.MutationAttempt.prepare(expected.proof, probe, execution_key, &request, requirements, &port);
            if (@import("builtin").is_test and identity != null and attempt.action == .submit)
                try self.beforeClientOrder();
            const admitted = if (attempt.action == .submit and attempt.action.submit == .rows) try runtime.DataServer.statementBatchRequest(request, active, write.clock.physical) else request;
            return switch (try attempt.order(alloc, .{
                .target = target,
                .current = now,
                .last_index = prefix.cut.index,
                .clock = write.clock,
                .participant = current.observed.participant,
                .decision = write.decision,
            }, admitted, &port)) {
                .applied => |index| index,
                .accepted => error.RaftBatchWriteOutcomeUnknown,
                .before_dispatch => |err| @import("statement_recovery.zig").beforeMountedMutation(&admitted, err),
            };
        }

        fn chooseStatement(self: *Self, alloc: std.mem.Allocator, read: *const TableHost.StatementRead, mutation: ?*const types.BatchRequest, target: @import("statement_entry.zig").Target, quorum: ConsensusWait, prefix: Peer.AppliedPrefix, proposal: TableProposal, bytes: []const u8, random: std.Random) !u64 {
            try self.peer.validateProposalSize(bytes.len);
            const group = read.fence.route.group_id;
            var proposal_wait = quorum;
            if (mutation != null) proposal_wait.write_kind = .statement_mutation;
            proposal_wait.write_position = .{ .group = group, .slot = prefix.cut.index +| 1 };
            var dispatched = false;
            const answer = chosen: {
                const client = proposal.clientIntent();
                var gate = self.admitStatement(alloc, read, mutation, target, if (client) |intent| .{ .client = intent } else .proposal) catch |err| {
                    const cause = @import("statement_recovery.zig").beforeMountedMutation(mutation, err);
                    // A policy refusal bypasses chooseAtPrefix. Another copy
                    // may already own the receipt we sampled as absent. The
                    // failed gate is released before checking the quorum cut.
                    if (client != null) switch (cause) {
                        error.MountedOwnerPending, error.Canceled, error.Cancelled, error.DeadlineExceeded, error.OutOfMemory => {},
                        else => try self.requireMountedPrefix(quorum, random, prefix),
                    };
                    return cause;
                };
                defer gate.deinit();
                _ = try quorum.nextWait();
                if (mutation) |rows| if (rows.sql_lock) |command|
                    try command.requireLiveExecution(@intCast(@max(1, @divFloor(std.Io.Clock.real.now(self.peer.io).nanoseconds, std.time.ns_per_ms))));
                break :chosen switch (proposal) {
                    inline else => |id, kind| proposal_wait.runTracked(TableProposal.phase(kind), switch (kind) {
                        .slot, .anonymous => Peer.chooseSlotBoundAtPrefixUntil,
                        .windowed => Peer.chooseWindowedAtPrefixUntil,
                        .identified => Peer.chooseAtPrefixUntil,
                    }, .{
                        self.peer, prefix, if (kind == .identified) id.id else id, bytes, random, self.max_rounds, quorum.clock.deadline_ns,
                    }, &dispatched),
                };
            };
            // The proposal task has joined and its admission gate is released.
            // A late local receipt must never cause a second submission.
            const choice = try proposal.afterSubmission(self.peer, self.sink, read.row_attempt, prefix.cut.index, bytes, dispatched, answer);
            const index = switch (choice) {
                .decided => |slot| slot,
                .applied => |result| result.applied_index,
                .interrupted => |err| {
                    // Work may probe the attempted slot. An owner-control
                    // receipt certifies a winning choice only.
                    if (read.work) |work| if (work.receipt) |out| {
                        out.* = .{ .term = work.token.configuration, .index = prefix.cut.index +| 1 };
                    };
                    return unknownWriteOutcome(group, prefix.cut.index +| 1, .submit, err);
                },
            };
            read.recordChoice(prefix.config.epoch, index);
            proposal_wait.write_position = .{ .group = group, .slot = index };
            const apply_timer = @import("antfly_local_sources").api_query_contract.operation_trace.IoTimer.begin();
            defer apply_timer.end(.consensus_apply_wait_ns);
            var writer_backoff: WriterBackoff = .{};
            const outcome = if (choice == .applied) choice.applied else while (true) {
                proposal_wait.run(.row, Peer.applyThrough, .{ self.peer, index, self.sink, self.max_entries }) catch |err| {
                    const interrupted = switch (err) {
                        error.RaftApplyWriterUnavailable, error.StorageOwnerAdmissionPending => wait: {
                            proposal_wait.yieldWriter(&writer_backoff) catch |failure| break :wait failure;
                            continue;
                        },
                        error.RaftBatchWriteOutcomeUnknown => err,
                        else => return unknownWriteOutcome(group, index, .apply, err),
                    };
                    // A follower may have finished the exact entry while we
                    // yielded the writer. The same nonblocking receipt check
                    // covers cancellation during apply and during backoff.
                    if (proposal.completedRows(self.peer, self.sink, read.row_attempt, index, bytes)) |completed| break completed;
                    return unknownWriteOutcome(group, index, .apply, interrupted);
                };
                break proposal.commandResult(self.peer, self.sink, index, bytes) catch |err| switch (err) {
                    error.RequestExpired => return err,
                    else => return unknownWriteOutcome(group, index, .result, err),
                };
            };
            if (read.row_attempt) |attempt| attempt.noteResult(outcome);
            _ = outcome.requireSuccess() catch |err| {
                if (err == error.VersionConflict) {
                    if (mutation) |rows| if (rows.transaction != null and rows.transaction.? == .prepare) return error.MountedVoteRejected;
                }
                return err;
            };
            return index;
        }

        fn admitStatement(self: *Self, alloc: std.mem.Allocator, read: *const TableHost.StatementRead, mutation: ?*const types.BatchRequest, target: @import("statement_entry.zig").Target, purpose: union(enum) { proposal, client: types.mutation_admission.Intent, committed_receipt }) !writes.ProvisionedTableWriteSource.RoutedWriteAdmission {
            // The local baseline can precede metadata publication. Require
            // the currently published route even on the first mutation.
            const source = &self.apply.write_source;
            const remaining = read.deadline_ns -| @import("antfly_platform").time.monotonicNs();
            if (remaining == 0) return error.DeadlineExceeded;
            const deadline = source.catalog.budget(null).nowNs() +| remaining;
            const rows = if (mutation) |value| value.* else types.BatchRequest{};
            if (read.policy_install != (rows.row_policy_publication != null)) return error.UnsupportedTableCommand;
            const check_owner = mutation != null or read.control != null;
            var routing: catalog.AuthoritativeTableRoutingSnapshot = undefined;
            var gate = try source.acquireProposalWithRouting(
                alloc,
                read.table,
                read.fence,
                deadline,
                read.cancellation,
                writes.ProvisionedTableWriteSource.ProposalPhase.classify(rows, true),
                if (check_owner) &routing else null,
            );
            errdefer gate.deinit();
            if (check_owner) {
                defer routing.deinit(alloc);
                const predecessor = if (read.work) |work| work.predecessor else null;
                if (rows.group_source) |command| {
                    // Only isolated, mounted work may order these non-row effects on a DAG table.
                    if (read.work == null or read.control != null or predecessor != null) return error.ShardWorkChanged;
                    try checkGroupSourceKey(alloc, &routing, read.fence, command);
                }
                if (rows.graph_endpoint_cleanup) {
                    if (read.work == null or read.control != null or predecessor != null) return error.ShardWorkChanged;
                    try local.storage_db_apply_receipts.visibility.ArtifactEffect.requireGraphCleanup(rows);
                }
                if (rows.resolver_review != null) {
                    if (read.work != null or read.control != null or purpose == .client) return error.UnsupportedTableCommand;
                    try types.validateResolverReviewCommand(rows);
                    const key = try rows.resolver_review.?.ownerDocumentAlloc(alloc);
                    defer alloc.free(key);
                    try checkKey(&routing, read.fence, key);
                }
                const ordered_control = read.control != null or read.policy_install or predecessor != null or rows.group_source != null or rows.graph_endpoint_cleanup or rows.activate_range_tracking or rows.row_policy_publication != null or rows.resolver_review != null;
                // Replays and reservations check the original keys without
                // authorizing a new row mutation against today's DAG.
                const record = try self.checkRouting(read.table, read.fence, &routing, rows, predecessor, ordered_control or purpose != .proposal);
                if (read.row_attempt) |attempt| {
                    if (attempt.shared_effects != null and (!plainDocumentProfile(record, false) or !hasOnlyPlainFullText(alloc, record.indexes_json)))
                        return error.IncompatibleQueuedRows;
                }
                if (purpose == .client)
                    try @import("statement_entry.zig").MutationAttempt.validateFreshClient(alloc, purpose.client, .routed(routing, rows), record.schema_json, rows);
                const reserve = purpose == .client and purpose.client != .rows;
                const proposal = purpose != .committed_receipt and !reserve;
                if (proposal) try ReplicatedTransactionAuthorizer.require(self.replicated_transaction_authorizer, alloc, read.fence.route.group_id, read.table, rows, .{
                    .setting_admin = true,
                    .deadline_ns = read.deadline_ns,
                    .cancellation = read.cancellation,
                });
                if (predecessor) |private| {
                    if (private.* != .rewrite or !proposal) return error.InvalidOnlineMergeCommand;
                    // Resample the current durable plan under the same gate
                    // on every certified prefix retry. Never log this handle.
                    try requireRewriteAuthority(alloc, private.rewrite, .{
                        .deadline_ns = deadline,
                        .deadline_io = source.catalog.budget(null).io,
                        .cancellation = read.cancellation,
                    });
                }
                // The predecessor's own begin has closed the ordinary writer.
                const preflight_write = proposal and read.control == null and
                    (rows.relational_topology == null or runtime.needsDenseRepairWritePreflight(rows));
                var verified = try self.preflightRows(alloc, rows, read.fence, routing.snapshot.value, deadline, read.cancellation, preflight_write) orelse return error.InvalidTimelineOwner;
                defer verified.deinit(alloc);
                // Compare local observations before reducing either one to
                // the ordered route shared by the voting set.
                if (verified.generation != read.descriptor.generation) return error.InvalidTimelineOwner;
                const checked = @import("statement_entry.zig").Target.fromMount(target.table, target.fence, verified.view());
                if (!std.meta.eql(try checked.admissionDigest(alloc), try target.admissionDigest(alloc))) return error.InvalidTimelineOwner;
                // The structural digest intentionally ignores indexes. A
                // replacement since observation requires a fresh proposal
                // cut before ordering any of the old projection bytes.
                const frozen_rows = rows.transaction == null and rows.prepared_enrichments_json != null;
                if (ordered_control or frozen_rows or reserve) {
                    const projection = self.apply.topology_apply_store orelse return error.StorageKernelOwnerUnavailable;
                    var state = try projection.observeBatchAdmission(alloc, read.fence.route.group_id);
                    defer state.deinit(alloc);
                    if (state.split_active or state.merge_source_blocked) return error.TopologyChanged;
                    if (state.split_finalized) try self.requirePublishedSourceRange(alloc, &routing, null);
                    if (state.merge_receiver) |receiver| {
                        if (receiver.phase != .finalized or
                            (!receiver.cutover_qualified and !mergeReceiverRoutePublished(&routing, read.fence, receiver)))
                            return error.TopologyChanged;
                    }
                    if (read.control) |control| try control.command.requireOwner(alloc, source.catalog, read.table, read.fence, checked.mountedDescriptor(), .{
                        .deadline_ns = deadline,
                        .deadline_io = source.catalog.budget(null).io,
                        .cancellation = read.cancellation,
                    });
                }
                if (reserve or read.control != null or read.policy_install or frozen_rows or read.work != null or (rows.transaction != null and rows.transaction.? == .prepare)) {
                    try requireCurrentProjection(target.fence.catalog_revision, target.descriptor.indexes_json, routing.snapshot.value.catalog_revision, checked.descriptor.indexes_json);
                } else if (gate.decision_group != null and !std.mem.eql(u8, checked.descriptor.indexes_json, target.descriptor.indexes_json))
                    return error.StorageReadTemporarilyUnavailable;
            }
            try checkActive(source, read.fence, read.cancellation, deadline);
            return gate;
        }

        fn beforeClientOrder(self: *Self) !void {
            const hook = self.apply.test_faults.before_client_order orelse return;
            self.apply.test_faults.before_client_order = null;
            try hook.run(hook.ptr);
        }

        fn requireMountedPrefix(self: *Self, quorum: ConsensusWait, random: std.Random, expected: Peer.AppliedPrefix) !void {
            return self.requireMountedPrefixAfter(quorum, random, expected, null);
        }

        const HandoffPosition = @FieldType(TableHost.CloseObserver.Progress, "position");

        fn requireMountedPrefixAfter(self: *Self, quorum: ConsensusWait, random: std.Random, expected: Peer.AppliedPrefix, handoff_from: ?HandoffPosition) !void {
            // Compare the full ordered prefix before reopening any document
            // reader. The original descriptor may no longer be installed.
            var current: WorkObservation = .{ .mount = self, .prefix_only = true, .handoff_from = handoff_from };
            _ = quorum.run(.admission, observeWork, .{ self, &current, random }) catch |err|
                return replicaStorageAvailabilityError(err);
            if (!self.publicServing() or !std.meta.eql(expected, current.prefix)) return error.PrefixChanged;
        }

        const CapturePurpose = enum { foreground, scheduled_close };

        fn captureMountedStatement(ptr: *anyopaque, read: *const TableHost.StatementRead, captured: ?*Peer.AppliedPrefix) !TableHost.StatementCut {
            return captureForPurpose(ptr, read, captured, .foreground);
        }

        fn captureForPurpose(ptr: *anyopaque, read: *const TableHost.StatementRead, captured: ?*Peer.AppliedPrefix, purpose: CapturePurpose) !TableHost.StatementCut {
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
                    const prefix = if (req.work) |work| owned: {
                        var observation = WorkObservation{ .mount = m };
                        try observation.open(index);
                        if (!work.token.equals(try m.requireLocalWork(observation))) return error.ShardWorkChanged;
                        break :owned observation.prefix;
                    } else try m.peer.appliedPrefixLocked(index);
                    const config = prefix.config;
                    if (!m.publicServing() or config.application != try m.binding.applicationId()) return error.WrongTableApplication;
                    const incarnation = config.incarnation orelse return error.ReadUnavailable;
                    if (!config.ordered_membership or !std.meta.eql(incarnation, m.binding.metadata_incarnation)) return error.InvalidTimelineOwner;
                    const observed = try req.owner.observeResidentStatement(config.group, req.table, req.descriptor, req.fence.statement_timeline.?.lineage, req.participant, req.evidence, req.deadline_ns);
                    const position = observed.progress.progress.position;
                    const ns = req.fence.route.identity_namespace;
                    const cut = ReadSafetyBarrier.FrozenProof.QuePaxaCut{
                        .incarnation = incarnation,
                        .configuration = config.epoch,
                        .parent_seal = parentSealAt(config, index),
                        .prefix = prefix.cut.hash,
                    };
                    if (!observed.progress.binding.namespace.eql(.{ .table_id = ns.table_id, .shard_id = ns.shard_id, .range_id = ns.range_id })) return error.InvalidTimelinePosition;
                    var proof: ReadSafetyBarrier.FrozenProof = .{ .applied_index = index, .quepaxa = cut };
                    if (position.index < index) {
                        const store = m.apply.topology_apply_store orelse return error.StorageKernelOwnerUnavailable;
                        // The projection and primary were installed together
                        // for compacted slots. For a retained slot also check
                        // its original configuration directly in the WAL.
                        if (m.peer.log.committedPosition(position.index)) |entry| {
                            if (entry.epoch != position.term) return error.InvalidTimelinePosition;
                        } else |err| if (err != error.SnapshotRequired) return err;
                        try bindStatementCursor(&proof, observed.progress.progress, try store.observeMergeMembership(m.peer.alloc, config.group));
                    } else if (!proof.matchesStatement(position)) return error.InvalidTimelinePosition;
                    if (c.captured) |out| out.* = prefix;
                    c.cut = .{ .proof = proof, .observed = observed };
                    const delivery_target = req.delivery_target orelse return;
                    if (c.captured != null or req.evidence != .projection or
                        req.participant == null or m.binding.split_binding != null or observed.progress.progress.seal != null) return;
                    const participant = observed.participant orelse return;
                    if (participant.phase != .committed or participant.retired != 0) return;
                    const store = m.apply.topology_apply_store orelse return;
                    c.cut.delivery = TableHost.DeliveryProof.atCheckpoint(store, m.peer.alloc, config.group, observed.progress.binding.root, c.cut.proof, delivery_target);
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
                        if (purpose == .scheduled_close) {
                            // The metadata fence may still describe the unsplit
                            // parent. A cold close must not displace the owner
                            // verifying its successor just to discover the seal.
                            // Observe the projection outside the peer lock. It
                            // can veto warming but cannot certify a close.
                            const projection = self.apply.topology_apply_store orelse return error.StorageKernelOwnerUnavailable;
                            const held = try projection.observeMergeMembership(self.peer.alloc, fence.route.group_id);
                            const target = @import("statement_entry.zig").Target.fromMount(read.table, &fence, read.descriptor.view());
                            if (!scheduledCloseMayWarm(held, try target.admissionDigest(self.peer.alloc))) return error.ReadUnavailable;
                            _ = try quorum.nextWait();
                        }
                        try read.owner.warmStatementOwner(fence.route.group_id, read.table, read.descriptor, warm_deadline, read.cancellation);
                        continue;
                    },
                    error.RaftApplyWriterUnavailable, error.StorageOwnerAdmissionPending => {
                        _ = try quorum.nextWait();
                        try self.peer.io.sleep(.fromMilliseconds(1), .awake);
                        continue;
                    },
                    else => return replicaStorageAvailabilityError(err),
                };
                break;
            }
            return capture.cut;
        }

        fn observeMountedMerge(ptr: *anyopaque, a: std.mem.Allocator, table_name: []const u8, token: WorkToken, context: operation.RequestContext, inspect_transitions: bool, required_decoder: ?u16, guarded_vectors: bool, access: OnlineReadAccess) !MergeReadCut {
            const self: *Self = @ptrCast(@alignCast(ptr));
            try context.ensureActive();
            if ((access != .retained_merge and !self.publicServing()) or self.binding.native_first or
                !std.mem.eql(u8, table_name, self.binding.table)) return error.OnlineSourceScopeChanged;
            var quorum = self.workWait(context.cancellation);
            quorum.clock.deadline_ns = @min(quorum.clock.deadline_ns.?, quorum.clock.deadlineFrom(.{
                .deadline_ns = context.deadline_ns,
                .io = context.deadline_io,
            }) orelse quorum.clock.deadline_ns.?);
            if (guarded_vectors) try quorum.run(.admission, Peer.requireAllCapabilities, .{ self.peer, guarded_vector_capability });
            if (required_decoder) |version| {
                const minimum = if (self.peer.log.config.members.len == 5) @max(version, protocol.quepaxa_five_voter_merge_decoder_version) else version;
                quorum.run(.admission, Peer.requireDecoderVersion, .{ self.peer, minimum }) catch |err| return switch (err) {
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
                    capture.cut = .{
                        .configuration = current.configuration,
                        .requires_live_route = mount.binding.fk_reservation != null or mount.binding.restore_binding != null,
                    };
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
                .recover, .artifact_control => self.acquireAvailableWork(cancellation, mode == .artifact_control),
                .context => self.acquireContextWork(cancellation),
            };
        }

        fn claimMountedWork(ptr: *anyopaque, expected_generation: u64, cancellation: types.CancellationToken) !WorkToken {
            const self: *Self = @ptrCast(@alignCast(ptr));
            return self.claimWork(expected_generation, cancellation);
        }

        fn batchMountedWork(ptr: *anyopaque, a: std.mem.Allocator, fence: metadata.CatalogRouteFence, table: []const u8, req: types.BatchRequest, cancellation: types.CancellationToken, work: MountedBatch, control: ?*const merge_write.OrderedAdmission, root_generation: ?u64) !void {
            const self: *Self = @ptrCast(@alignCast(ptr));
            if (req.sync_level == .propose) return error.ApplicationResultsUnavailable;
            try self.batchRouted(a, fence, table, req, cancellation, work, false, null, control, root_generation);
        }

        fn releaseMountedMerge(ptr: *anyopaque, a: std.mem.Allocator, table_name: []const u8, req: types.BatchRequest, token: WorkToken, merge: merge_write.Admission, context: operation.RequestContext) !void {
            if (comptime !linked_storage) return error.StorageKernelOwnerUnavailable;
            const self: *Self = @ptrCast(@alignCast(ptr));
            const group = self.peer.log.config.group;
            const state = merge.state;
            const transition = merge.placement.retained_merge orelse return error.OnlineSourceScopeChanged;
            if (self.binding.native_first or !std.mem.eql(u8, table_name, self.binding.table) or
                merge.placement.node != self.peer.log.config.node or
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
            const required = @max(row_protocol, try runtime.DataServer.requiredSharedBatchProtocolVersion(a, req));
            while (true) {
                try context.ensureActive();
                const prefix = try quorum.run(.admission, ownedPredecessor, .{ self, token, random });
                var snapshot = (try authority.linearizableSnapshot(catalog_context)) orelse return error.CatalogRoutingUnavailable;
                defer authority.freeAdminSnapshot(&snapshot);
                const record = try merge_write.catalogRecord(&snapshot, merge.placement, group, transition);
                if (!@import("../metadata/online_merge.zig").retainedDonor(&snapshot, record) or !state.eql(record.online.?) or
                    !std.mem.eql(u8, record.table_contract.table_name, table_name)) return error.OnlineMergeRevisionChanged;
                const active = try projection.legacyBatchProtocolVersionForRequest(group);
                if (active < required or !validActivatedWriteProtocol(active)) return error.UnsupportedRaftBatchProtocolVersion;
                var owner = try source.loadOnlineMergeMaintenanceDescriptor(a, group, table_name, state.scope);
                defer owner.deinit(a);
                const encoded = try self.encodeRows(a, req, required, owner.view());
                defer a.free(encoded);
                try self.peer.validateProposalSize(encoded.len);
                _ = quorum.run(.row, Peer.submitSlotBoundResultAfter, .{
                    self.peer, prefix, random.int(u64), encoded, random, self.max_rounds, self.sink, self.max_entries,
                }) catch |err| switch (err) {
                    error.PrefixChanged => continue,
                    else => return err,
                };
                return;
            }
        }

        pub fn batcher(self: *@This()) writes.ReplicatedBatcher {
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
                .published_prefix = publishedPrefix,
                .try_capture_frozen = tryCaptureFrozen,
                .validate_frozen = validateFrozen,
                .validate_retained = validateRetained,
            } };
        }

        fn publishedPrefix(ptr: *anyopaque, group: u64, expected: ?ReadSafetyBarrier.FrozenProof) !ReadSafetyBarrier.FrozenProof {
            const self: *Self = @ptrCast(@alignCast(ptr));
            if (!self.publicServing()) return error.ReadUnavailable;
            if (!self.peer.mutex.tryLock()) return if (expected != null) error.PublishedPrefixBusy else error.ReadUnavailable;
            defer self.peer.mutex.unlock(self.peer.io);
            const log = self.peer.log;
            const cfg = log.config;
            if (group != cfg.group or log.sealed != null) return error.ReadUnavailable;
            const incarnation = cfg.incarnation orelse return error.ReadUnavailable;
            const applied = try self.sink.appliedIndex(group);
            if (applied == 0 or applied > log.committed) return error.ReadUnavailable;
            if (expected) |prior| {
                const cut = prior.quepaxa orelse return error.SqlRelationOwnerChanged;
                if (cut.configuration != cfg.epoch or cut.parent_seal != parentSealAt(cfg, prior.applied_index) or
                    !std.meta.eql(cut.incarnation, incarnation) or
                    prior.applied_index > applied or prior.applied_index == 0) return error.SqlRelationOwnerChanged;
                const hash = log.prefixHash(prior.applied_index) catch return error.SqlRelationOwnerChanged;
                if (!std.meta.eql(hash, cut.prefix)) return error.SqlRelationOwnerChanged;
                return prior;
            }
            return .{ .applied_index = applied, .quepaxa = .{
                .incarnation = incarnation,
                .configuration = cfg.epoch,
                .parent_seal = parentSealAt(cfg, applied),
                .prefix = try log.prefixHash(applied),
            } };
        }

        fn tryCaptureFrozen(ptr: *anyopaque, group: u64) !?ReadSafetyBarrier.FrozenProof {
            const self: *Self = @ptrCast(@alignCast(ptr));
            if (!self.publicServing()) return error.ReadUnavailable;
            const config = self.peer.log.config;
            if (group != config.group) return error.UnknownGroup;
            const replica_incarnation = config.incarnation orelse return error.ReadUnavailable;
            const prefix = (self.peer.tryCaptureFrozenPrefix(self.sink) catch |err| return replicaStorageAvailabilityError(err)) orelse return null;
            return .{ .applied_index = prefix.index, .quepaxa = .{
                .incarnation = replica_incarnation,
                .configuration = config.epoch,
                .parent_seal = parentSealAt(config, prefix.index),
                .prefix = prefix.hash,
            } };
        }

        fn validateFrozen(ptr: *anyopaque, group: u64, proof: ReadSafetyBarrier.FrozenProof, deadline: ?u64, cancellation: types.CancellationToken) !void {
            const self: *Self = @ptrCast(@alignCast(ptr));
            if (!self.publicServing()) return error.ReadUnavailable;
            const config = self.peer.log.config;
            const cut = proof.quepaxa orelse return error.ReadUnavailable;
            if (group != config.group or proof.native != null or proof.incarnation != 0 or proof.term != 0 or
                cut.configuration != config.epoch or cut.parent_seal != parentSealAt(config, proof.applied_index) or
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
                else => return replicaStorageAvailabilityError(err),
            };
            if (comptime linked_storage) {
                const projection = self.apply.topology_apply_store orelse return error.StorageKernelOwnerUnavailable;
                var observed = try projection.observeSplitControl(self.peer.alloc, group);
                defer observed.deinit(self.peer.alloc);
                if (observed.terminal) |terminal| if (terminal.outcome == .finalized) {
                    var routing = try captureFinalizedSplitRouting(self.peer.alloc, self.apply.write_source.catalog, self.binding.table, clock, cancellation);
                    defer routing.deinit(self.peer.alloc);
                    try self.requireFinalizedSourceRange(self.peer.alloc, &routing, observed);
                };
            }
        }

        fn validateRetained(ptr: *anyopaque, group: u64, proof: ReadSafetyBarrier.FrozenProof, deadline: ?u64, cancellation: types.CancellationToken) !void {
            const self: *Self = @ptrCast(@alignCast(ptr));
            return self.validateRetainedAt(group, proof, null, deadline, cancellation);
        }

        fn validatePredecessorStatement(ptr: *anyopaque, group: u64, proof: ReadSafetyBarrier.FrozenProof, seal: TableHost.Anchor, deadline: ?u64, cancellation: types.CancellationToken) !void {
            const self: *Self = @ptrCast(@alignCast(ptr));
            return self.validateRetainedAt(group, proof, seal, deadline, cancellation);
        }

        fn validateRetainedAt(self: *Self, group: u64, proof: ReadSafetyBarrier.FrozenProof, seal: ?TableHost.Anchor, deadline: ?u64, cancellation: types.CancellationToken) !void {
            if (!self.publicServing()) return error.SqlRelationOwnerChanged;
            const config = self.peer.log.config;
            const cut = proof.quepaxa orelse return error.SqlRelationOwnerChanged;
            if (group != config.group or proof.native != null or proof.incarnation != 0 or proof.term != 0 or
                !std.meta.eql(config.incarnation, @as(?[32]u8, cut.incarnation))) return error.SqlRelationOwnerChanged;
            if (seal != null) {
                if (!config.ordered_membership or config.epoch <= 1 or cut.configuration != config.epoch - 1 or
                    !std.meta.eql(config.parent, seal)) return error.SqlRelationOwnerChanged;
            } else if (cut.configuration != config.epoch or cut.parent_seal != parentSealAt(config, proof.applied_index))
                return error.SqlRelationOwnerChanged;

            try cancellation.check();
            const io = self.peer.io;
            const remaining = if (deadline) |end| end -| @import("antfly_platform").time.monotonicNs() else std.math.maxInt(u64);
            if (remaining == 0) return error.DeadlineExceeded;
            var clock = catalog.RoutingBudget.initIo(null, io);
            clock.deadline_ns = clock.nowNs() +| @min(remaining, 250 * std.time.ns_per_ms);
            const wait: ConsensusWait = .{ .io = io, .clock = clock, .cancellation = cancellation };
            const prefix: Peer.FrozenPrefix = .{ .index = proof.applied_index, .hash = cut.prefix };
            const entropy: std.Random.IoSource = .{ .io = io };
            wait.run(.admission, Peer.validateRetainedPrefixAt, .{ self.peer, self.sink, prefix, seal, entropy.interface(), self.max_entries, self.max_rounds }) catch |err| switch (err) {
                error.QuorumUnavailable, error.CatalogRoutingSnapshotTimeout, error.PreDispatchDecisionAdmissionUnavailable, error.PayloadUnavailable, error.ReadSlotUnavailable, error.ReadApplyBudgetExhausted, error.ProposalBudgetExhausted => return error.ReadUnavailable,
                error.ConfigurationSealed => return error.SqlRelationOwnerChanged,
                else => return replicaStorageAvailabilityError(err),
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
                try controls.cancellation.check();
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
            var trace = @import("../replication/read_admission.zig").AdmissionTrace.start("quepaxa_barrier");
            defer trace.finish();
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            _ = self.peer.readBarrier(self.sink, entropy.interface(), self.max_entries, self.max_rounds) catch |err| switch (err) {
                error.NotLeader, error.QuorumUnavailable, error.ReadSlotUnavailable, error.PayloadUnavailable, error.ProposalBudgetExhausted, error.ReadApplyBudgetExhausted => return error.ReadUnavailable,
                // The compiled owner opens cold writers on its control worker.
                // Let the public read path retry with a fresh route and proof.
                error.RaftApplyWriterUnavailable, error.StorageOwnerAdmissionPending, error.ConcurrencyUnavailable => return error.StorageReadTemporarilyUnavailable,
                // This voter has relinquished read authority. The successor
                // can serve the same range only after its own quorum barrier
                // and catalog checks below. A changed range stays terminal.
                error.ConfigurationSealed => return error.ReadUnavailable,
                else => return replicaStorageAvailabilityError(err),
            };
            trace.enter("quepaxa_route");
            var routing = (catalog.authoritativeTableRoutingSnapshot(self.peer.alloc, self.apply.write_source.catalog, self.binding.table, catalog_deadline) catch |err| switch (err) {
                // A metadata leadership change cannot authorize stale shard reads.
                error.NotLeader => return error.CatalogRoutingUnavailable,
                error.ConcurrencyUnavailable => return error.StorageReadTemporarilyUnavailable,
                else => return err,
            }) orelse return error.TopologyChanged;
            defer routing.deinit(self.peer.alloc);
            trace.enter("quepaxa_projection");
            const snapshot = routing.snapshot.value;
            if (routing.table_id != self.binding.table_id or snapshot.metadata_group_id != self.binding.metadata_group or
                !std.meta.eql(snapshot.metadata_incarnation, @as(?metadata.MetadataClusterIncarnation, self.binding.metadata_incarnation))) return error.TopologyChanged;
            for (routing.ranges) |range| if (range.group_id == group and routing.execution == .replicated) {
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
            try self.requirePublishedSourceRange(a, routing, if (observed.state) |state| state.original_range_end else null);
        }

        fn requirePublishedSourceRange(self: *Self, a: std.mem.Allocator, routing: *const catalog.AuthoritativeTableRoutingSnapshot, original_end: ?[]const u8) !void {
            const group = self.peer.log.config.group;
            const projection = self.apply.topology_apply_store orelse return error.StorageKernelOwnerUnavailable;
            const projected = try projection.currentRange(a, group);
            defer a.free(projected.start);
            defer a.free(projected.end);
            const end = original_end orelse projected.end;
            for (routing.ranges) |range| {
                if (range.group_id == group and std.mem.eql(u8, range.start_key, projected.start) and
                    std.mem.eql(u8, range.end_key orelse "", end)) return;
            }
            return error.TopologyChanged;
        }

        const WorkObservation = struct {
            mount: *Self,
            prefix_only: bool = false,
            handoff_from: ?HandoffPosition = null,
            artifact_control: bool = false,
            assignment: ?shard_work.Assignment = null,
            decision: u256 = 0,
            prefix: Peer.AppliedPrefix = undefined,

            pub fn open(capture: *WorkObservation, index: u64) !void {
                const self = capture.mount;
                const group = self.peer.log.config.group;
                capture.prefix = try self.peer.appliedPrefixLocked(index);
                capture.assignment = null;
                capture.decision = 0;
                if (capture.handoff_from) |from| {
                    const parent = capture.prefix.config.parent orelse return error.PrefixChanged;
                    if (index != parent.index) return error.PrefixChanged;
                    if (!self.peer.log.immediatelyPrecedesHandoffs(from.term, from.index)) return error.InvalidTimelinePosition;
                }
                if (capture.prefix_only) return;
                const projection = self.apply.topology_apply_store orelse return error.StorageKernelOwnerUnavailable;
                defer {
                    const is_local = if (capture.assignment) |observed|
                        observed.claim.node == self.peer.log.config.node and observed.configuration == self.peer.log.config.epoch
                    else
                        false;
                    self.work_probe.local_owner.store(is_local, .release);
                    if (!is_local) self.context_owner.store(false, .release);
                }
                const assignment = (try projection.workAssignment(group)) orelse return;
                if (assignment.generation == 0 or assignment.generation > index) return error.InvalidShardWorkClaim;
                // The compacted log retains execution identities but can
                // discard payloads. A legacy claim reconstructs its bytes
                // directly. An ordered claim also needs its original close.
                const decision = try self.peer.log.executedCommand(assignment.generation, &assignment.claim.encode()) orelse wrapped: {
                    const limit = @import("statement_entry.zig").max_bytes;
                    var owned = if (comptime linked_storage)
                        try projection.committedNormalEntry(group, assignment.configuration, assignment.generation, limit)
                    else
                        try projection.committedNormalEntry(self.peer.alloc, group, assignment.configuration, assignment.generation, limit);
                    defer if (comptime linked_storage) owned.deinit() else self.peer.alloc.free(owned);
                    const bytes = if (comptime linked_storage) owned.bytes() else owned;
                    const assigned = try shard_work.Claim.entry(bytes) orelse return error.InvalidShardWorkClaim;
                    if (assigned.close == null or !std.meta.eql(assigned.claim, assignment.claim)) return error.InvalidShardWorkClaim;
                    break :wrapped try self.peer.log.executedCommand(assignment.generation, bytes) orelse return error.InvalidShardWorkClaim;
                };
                if (decision.epoch != assignment.configuration) return error.InvalidShardWorkClaim;
                capture.assignment = assignment;
                capture.decision = decision.value;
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
            if (try runtime.DataServer.requiredSharedBatchProtocolVersion(a, proposal) > row_protocol) return error.UnsupportedRaftBatchProtocolVersion;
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
            return quorum.run(.row, Peer.submitSlotBoundResultAfter, .{ self.peer, predecessor, random.int(u64), encoded, random, self.max_rounds, self.sink, self.max_entries }) catch |err| switch (err) {
                error.PrefixChanged => error.GenerationAdmissionPending,
                else => err,
            };
        }

        fn waitForSplitTopologyRead(ptr: *anyopaque, reservation: placement.SplitReservation, cancellation: types.CancellationToken) !void {
            const self: *Self = @ptrCast(@alignCast(ptr));
            const group = self.peer.log.config.group;
            if (group == reservation.source_group_id) {
                if (!self.publicServing()) return error.TopologyChanged;
            } else {
                const binding = self.binding.split_binding orelse return error.TopologyChanged;
                if (!std.meta.eql(reservation, binding.reservation) or binding.destination_group != group)
                    return error.TopologyChanged;
            }
            if (self.peer.log.config.application != try self.binding.applicationId()) return error.TopologyChanged;
            try cancellation.check();
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            const quorum = self.workWait(cancellation);
            while (true) {
                _ = quorum.run(.admission, Peer.readBarrier, .{
                    self.peer, self.sink, entropy.interface(), self.max_entries, self.max_rounds,
                }) catch |err| switch (err) {
                    error.RaftApplyWriterUnavailable, error.StorageOwnerAdmissionPending => {
                        _ = try quorum.nextWait();
                        try self.peer.io.sleep(.fromMilliseconds(1), .awake);
                        continue;
                    },
                    error.QuorumUnavailable, error.ReadSlotUnavailable, error.PayloadUnavailable, error.ProposalBudgetExhausted, error.ReadApplyBudgetExhausted => return error.ReadUnavailable,
                    else => return replicaStorageAvailabilityError(err),
                };
                return;
            }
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
            const contract = split.table_contract;
            try contract.validateForSplit();
            const table = catalog.findTableByName(snapshot.tables, binding.table) orelse return error.TopologyChanged;
            if (table.table_id != binding.table_id or table.storage.engine != .local or table.storage_migration != null or table.sql_persistence != null or
                contract.table_id != table.table_id or !std.mem.eql(u8, contract.table_name, table.name) or
                !std.mem.eql(u8, contract.schema_json, table.schema_json) or !std.mem.eql(u8, contract.read_schema_json, table.read_schema_json) or
                !std.mem.eql(u8, contract.indexes_json, table.indexes_json)) return error.TopologyChanged;
            const coordinated = try runtime.DataServer.transitionHasCoordinatedConstraints(a, contract);
            const range: types.ByteRange = .{ .start = split.split_key orelse return error.TopologyChanged, .end = split.source_range_end orelse "" };
            if (!replication.identity_namespace.eql(.{
                .table_id = binding.table_id,
                .shard_id = contract.target_identity.shard_id,
                .range_id = contract.target_identity.range_id,
            })) return error.IdentityNamespaceMismatch;
            if (replication.operation == .bootstrap_vectors) try runtime.DataServer.requireSplitVectorReaders(snapshot, group);
            var ordered = batch;
            if (batch.relational_topology) |control| {
                if (!coordinated) return error.TopologyChanged;
                try validateSplitDestinationIntegrityControl(batch, replication, split, range, control);
                // The split binding authorizes transport. The kernel applies
                // the integrity command on its own with the exact descriptor.
                ordered.split_replication = null;
            } else {
                if (!placement.SplitReservation.allowsDestination(split)) return error.TopologyChanged;
                try validateSplitImport(batch, replication, split.phase, range);
                // A coordinated split copies a stable baseline while the
                // source is fenced. No live mutation tail may cross this cut.
                if (coordinated and replication.operation == .delta) return error.IntegrityHandoffSequenceChanged;
            }
            try runtime.DataServer.validateSplitDagCatalog(a, replication, batch.split_checkpoint, contract, table.statement_timeline != null, snapshot.status.metadata_incarnation);
            if (replication.operation == .dag_checkpoint) try quorum.run(.admission, Peer.requireStatementCapability, .{self.peer});
            var descriptor = try owner.loadSplitDestinationDescriptor(a, group, contract, table.storage);
            defer descriptor.deinit(a);

            const projection = self.apply.topology_apply_store orelse return error.StorageKernelOwnerUnavailable;
            const active = try projection.legacyBatchProtocolVersionForRequest(group);
            const required = @max(row_protocol, try runtime.DataServer.requiredSharedBatchProtocolVersion(a, ordered));
            if (required > protocol.batch_protocol_version) return error.UnsupportedRaftBatchProtocolVersion;
            const time: u64 = @intCast(@max(1, std.Io.Clock.real.now(self.peer.io).nanoseconds));
            const proposal = try runtime.DataServer.raftBatchRequestForActiveProtocol(ordered, required, time);
            const encoded = try runtime.DataServer.encodeAdmittedTableBatch(a, binding.table, proposal, required, time, descriptor.view());
            defer a.free(encoded);
            try self.peer.validateProposalSize(encoded.len);
            const destination_protocol = @max(required, protocol.batch_split_destination_protocol_version);
            if (active < destination_protocol) {
                try quorum.run(.admission, Peer.requireDecoderVersion, .{ self.peer, destination_protocol });
                const barrier = try @import("raft_batch.zig").encodeProtocolBarrier(a, binding.table, destination_protocol);
                defer a.free(barrier);
                prefix = try quorum.run(.admission, Peer.submitSlotBoundAfter, .{ self.peer, prefix, random.int(u64), barrier, random, self.max_rounds });
            }
            if (self.publicServing()) return error.TopologyChanged;
            return quorum.run(.row, commitPreparedEntry, .{ self, prefix, random.int(u64), encoded, random });
        }

        fn commitPreparedEntry(self: *Self, prefix: u64, nonce: u64, encoded: []const u8, random: std.Random) !u64 {
            const index = try self.peer.submitSlotBoundAfter(prefix, nonce, encoded, random, self.max_rounds);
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
            return (try self.peer.slotBoundCommandResult(index, nonce, encoded, self.sink)).requireSuccess();
        }

        fn validateSplitDestinationIntegrityControl(
            batch: types.BatchRequest,
            replication: types.SplitReplicationContext,
            split: transition_state.SplitTransitionRecord,
            range: types.ByteRange,
            control: TopologyCommand,
        ) !void {
            if (!std.meta.eql(batch, types.BatchRequest{ .sync_level = .write, .split_replication = replication, .relational_topology = control }) or
                replication.operation != .bootstrap_chunk or replication.sequence != 0 or replication.previous_sequence != null)
                return error.InvalidBatchRequest;
            if (control.fence.role != .split_destination or
                control.fence.owner_group_id != split.destination_group_id or control.fence.peer_group_id != split.source_group_id or
                control.fence.transition_id != split.transition_id or control.fence.attempt != split.attempt_epoch or
                control.fence.namespace.table_id != replication.identity_namespace.table_id or
                control.fence.namespace.shard_id != replication.identity_namespace.shard_id or
                control.fence.namespace.range_id != replication.identity_namespace.range_id) return error.TopologyChanged;
            const expected: TopologyCommand = .{
                .action = control.action,
                .fence = control.fence,
                .transfer = if (control.action == .transfer) control.transfer orelse return error.InvalidBatchRequest else null,
            };
            if (!std.meta.eql(control, expected)) return error.InvalidBatchRequest;
            if ((replication.bootstrap_sequence != null) != (control.action == .begin or control.action == .transfer))
                return error.InvalidBatchRequest;
            if (control.transfer) |transfer| switch (transfer) {
                .begin => |manifest| {
                    const source = split.table_contract.source_identity;
                    if (!std.mem.eql(u8, manifest.lower, range.start) or !std.mem.eql(u8, manifest.upper, range.end) or
                        !std.mem.eql(u8, manifest.source_range_end, range.end) or
                        manifest.source.namespace.shard_id != source.shard_id or manifest.source.namespace.range_id != source.range_id or
                        manifest.primary_sequence != replication.bootstrap_sequence.?) return error.TopologyChanged;
                },
                .page, .finish => {},
            };

            const rolling_back = split.rollback_reason != null or split.phase == .rolling_back;
            const allowed = switch (control.action) {
                .begin, .transfer => !rolling_back and split.phase == .bootstrap_peer,
                .release => !rolling_back and split.phase == .finalizing,
                .abort_transition => rolling_back and split.phase != .rolled_back and split.phase != .finalized,
                else => false,
            };
            if (!allowed) return error.TopologyChanged;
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
            try replication.validateDagCheckpoint(batch.split_checkpoint);
            if ((replication.operation == .bootstrap_vectors) != (replication.vectors.len != 0))
                return error.InvalidBatchRequest;
            switch (replication.operation) {
                .bootstrap_chunk, .bootstrap_vectors => {
                    if (phase != .bootstrap_peer or replication.bootstrap_sequence == null or replication.sequence != 0 or
                        replication.previous_sequence != null or batch.split_checkpoint != null or batch.writes.len == 0 or batch.deletes.len != 0)
                        return error.InvalidBatchRequest;
                },
                .delta => {
                    const previous = replication.previous_sequence orelse return error.InvalidBatchRequest;
                    if (!phase.allowsSplitReplay() or replication.bootstrap_sequence != null or
                        previous >= replication.sequence or batch.split_checkpoint != null) return error.InvalidBatchRequest;
                },
                .checkpoint, .dag_checkpoint => {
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
            const bootstrap = try record_reader.parseFromSlice(restore.OwnerBootstrap, a, owner.restore_bootstrap_json, .{});
            defer bootstrap.deinit();
            try bootstrap.value.validate();
            if (!std.mem.eql(u8, bootstrap.value.table_name, table)) return error.RestoreStagingScopeChanged;
            const selected = try binding.forOwner(bootstrap.value.scope);
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            const random = entropy.interface();
            const change = mutation orelse {
                const read = self.restoreConsensusWait(context);
                while (true) {
                    return read.run(.admission, Peer.readBarrier, .{ self.peer, self.sink, random, self.max_entries, self.max_rounds }) catch |err| switch (err) {
                        error.RaftApplyWriterUnavailable, error.StorageOwnerAdmissionPending => {
                            _ = read.nextWait() catch |wait_err| return restoreReadError(wait_err);
                            try self.peer.io.sleep(.fromMilliseconds(1), .awake);
                            continue;
                        },
                        else => return restoreReadError(err),
                    };
                }
            };
            if (change.recovery_work) |token| {
                const admission = self.restoreConsensusWait(context);
                const authorized = try admission.run(.admission, ownedPredecessor, .{ self, token, random });
                if (authorized != change.predecessor) return error.RestoreStagingProgressChanged;
                switch (change.batch.transaction orelse return error.InvalidRestoreStagingCommand) {
                    .resolve, .acknowledge, .acknowledge_many, .cleanup => {},
                    else => return error.InvalidRestoreStagingCommand,
                }
            }
            const admitted = try selected.requireBatch(change.batch, change.recovery_work != null);
            if (!std.meta.eql(binding.scope_digest, selected.scope_digest)) {
                const control = admitted.restore_staging orelse return error.InvalidRestoreStagingCommand;
                switch (control) {
                    .begin, .import_page, .finish => {},
                    else => return error.InvalidRestoreStagingCommand,
                }
            }
            const required = @max(restore_protocol, try runtime.DataServer.requiredSharedBatchProtocolVersion(a, admitted));
            if (required > decoder_version) return error.UnsupportedRaftBatchProtocolVersion;
            const now: u64 = @intCast(@max(1, std.Io.Clock.real.now(self.peer.io).nanoseconds));
            const proposal = try runtime.DataServer.raftBatchRequestForActiveProtocol(admitted, required, now);
            const encoded = try runtime.DataServer.encodeAdmittedTableBatch(a, table, proposal, required, now, owner);
            defer a.free(encoded);
            try self.peer.validateProposalSize(encoded.len);
            try context.ensureActive();
            // Keep encoding within the caller's deadline and start the peer
            // budget when the restore page is ready for consensus.
            var quorum = self.restoreConsensusWait(context);

            const legacy_store = self.apply.topology_apply_store orelse return error.StorageKernelOwnerUnavailable;
            _ = try legacy_store.legacyBatchProtocolVersionForRequest(self.peer.log.config.group);
            var predecessor = change.predecessor;
            const projection = self.apply.topology_apply_store orelse return error.StorageKernelOwnerUnavailable;
            const active = if (predecessor == 0) restore_protocol else try projection.raftBatchProtocolVersionForRequest(self.peer.log.config.group);
            if (!validActivatedWriteProtocol(active)) return error.UnsupportedRaftBatchProtocolVersion;
            if (predecessor == 0) {
                // A local version mismatch needs an upgrade. Check it before
                // waiting for remote routes, so it cannot turn into a timeout.
                try self.peer.requireLocalDecoderVersion(restore_protocol);
                // Each peer route opens only after the local journal and owner
                // are durable. Published restores require recovery from those
                // roots, so every voter must be admitted before activation.
                // The read barrier needs only a quorum, so the last route
                // may still be opening. Retry only the read-only probe,
                // before submitting any activation or mutation.
                try quorum.requireRecoveryDecoders(self.peer, restore_protocol, .restore);
                const activation = try self.binding.activation(a);
                defer a.free(activation);
                predecessor = quorum.run(.admission, Peer.submitAfter, .{ self.peer, @as(u64, 0), @as(u128, 0), activation, random, self.max_rounds }) catch |err| switch (err) {
                    error.PrefixChanged => return error.RestoreStagingProgressChanged,
                    else => return err,
                };
            }
            if (required > active) {
                try quorum.run(.admission, Peer.requireDecoderVersion, .{ self.peer, required });
                const barrier = try @import("raft_batch.zig").encodeProtocolBarrier(a, table, required);
                defer a.free(barrier);
                predecessor = quorum.run(.admission, Peer.submitSlotBoundAfter, .{ self.peer, predecessor, random.int(u64), barrier, random, self.max_rounds }) catch |err| switch (err) {
                    error.PrefixChanged => return error.RestoreStagingProgressChanged,
                    else => return err,
                };
            }
            // A competing worker can move the cursor between preparation
            // and submission. Re-prepare from the current owner on retry.
            const nonce = random.int(u64);
            quorum.write_kind = .restore;
            quorum.write_position = .{ .group = binding.target.shard_id, .slot = predecessor +| 1 };
            const index = quorum.run(.row, Peer.submitSlotBoundAfter, .{ self.peer, predecessor, nonce, encoded, random, self.max_rounds }) catch |err| switch (err) {
                error.PrefixChanged => return error.RestoreStagingProgressChanged,
                error.RaftBatchWriteOutcomeUnknown => return reconcileRestoreResult(self.peer, self.sink, predecessor +| 1, nonce, encoded, context),
                else => return err,
            };
            // The page is committed. A busy writer can retry the same slot
            // locally while the caller's deadline still permits it.
            var applying = self.restoreConsensusWait(context);
            applying.write_kind = .restore;
            applying.write_position = .{ .group = binding.target.shard_id, .slot = index };
            return applying.run(.row, finishRestoreMutation, .{ self.peer, self.sink, index, nonce, encoded, self.max_entries }) catch |err| switch (err) {
                error.RaftBatchWriteOutcomeUnknown => return reconcileRestoreResult(self.peer, self.sink, index, nonce, encoded, context),
                else => return err,
            };
        }

        fn restoreConsensusWait(self: *@This(), context: operation.RequestContext) ConsensusWait {
            var quorum = self.workWait(context.cancellation);
            const requested = quorum.clock.deadlineFrom(.{ .deadline_ns = context.deadline_ns, .io = context.deadline_io });
            quorum.clock.deadline_ns = @min(quorum.clock.deadline_ns.?, requested orelse std.math.maxInt(u64));
            return quorum;
        }

        fn workWait(self: *@This(), cancellation: types.CancellationToken) ConsensusWait {
            var clock = catalog.RoutingBudget.initIo(null, self.peer.io);
            clock.deadline_ns = clock.nowNs() +| 5 * std.time.ns_per_s;
            return .{ .io = self.peer.io, .clock = clock, .cancellation = cancellation };
        }

        fn observeWork(self: *@This(), observation: *WorkObservation, random: std.Random) !u64 {
            if (!observation.artifact_control)
                return self.peer.readWorkSnapshot(self.sink, random, self.max_entries, self.max_rounds, observation);

            // Unowned controls can retry from the durable ledger. Leave
            // replay to the follower while the local writer is unavailable.
            return self.peer.readSnapshot(self.sink, random, self.max_entries, self.max_rounds, observation) catch |err| switch (err) {
                error.RaftApplyWriterUnavailable, error.StorageOwnerAdmissionPending => {
                    self.work_probe.local_owner.store(false, .release);
                    return error.ShardWorkChanged;
                },
                else => return err,
            };
        }

        pub fn acquireWork(self: *@This(), cancellation: types.CancellationToken) !WorkToken {
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            var observation: WorkObservation = .{ .mount = self };
            _ = try self.workWait(cancellation).run(.admission, observeWork, .{ self, &observation, entropy.interface() });
            return self.requireLocalWork(observation);
        }

        fn acquireContextWork(self: *Self, cancellation: types.CancellationToken) !WorkToken {
            if (comptime !linked_storage) return error.StorageKernelOwnerUnavailable;
            if (self.binding.native_first or !self.publicServing()) return error.UnsupportedTableCommand;
            var token = try self.acquireAvailableWork(cancellation, false);
            // A high decoder number alone does not imply context support.
            // Reuse the all-voter decision only inside the exact configuration
            // that made it, even when the original owner is now unavailable.
            if (!self.context_activated.load(.acquire)) {
                const projection = self.apply.topology_apply_store orelse return error.StorageKernelOwnerUnavailable;
                const quorum = self.workWait(cancellation);
                const entropy: std.Random.IoSource = .{ .io = self.peer.io };
                const random = entropy.interface();
                var observation: WorkObservation = .{ .mount = self };
                _ = try quorum.run(.admission, observeWork, .{ self, &observation, random });
                if (!token.equals(try self.requireLocalWork(observation))) return error.ShardWorkChanged;
                const ready = observation.assignment.?.contextReady(token.configuration);
                if (!ready) try quorum.run(.admission, Peer.requireAllCapabilities, .{ self.peer, context_capability });
                const active = try projection.raftBatchProtocolVersionForRequest(token.group);
                if (!validActivatedWriteProtocol(active) or active < row_protocol) return error.UnsupportedRaftBatchProtocolVersion;
                if (active < context_protocol) {
                    try quorum.run(.admission, Peer.requireDecoderVersion, .{ self.peer, context_protocol });
                    const barrier = try @import("raft_batch.zig").encodeProtocolBarrier(self.peer.alloc, self.binding.table, context_protocol);
                    defer self.peer.alloc.free(barrier);
                    _ = try quorum.run(.admission, Peer.submitSlotBoundAtPrefix, .{ self.peer, observation.prefix, random.int(u64), barrier, random, self.max_rounds, self.sink, self.max_entries });
                    _ = try quorum.run(.admission, observeWork, .{ self, &observation, random });
                    if (!token.equals(try self.requireLocalWork(observation))) return error.ShardWorkChanged;
                    if (try projection.raftBatchProtocolVersionForRequest(token.group) < context_protocol) return error.UnsupportedRaftBatchProtocolVersion;
                }
                if (!ready) {
                    // An intervening handoff or write invalidates the prefix.
                    // Publish only with the new generation bound to the proof.
                    token = try self.commitClaim(.{
                        .previous = token.generation,
                        .node = token.node,
                        .context_ready = true,
                    }, observation.prefix, quorum, random);
                }
                self.context_activated.store(true, .release);
            }
            self.context_owner.store(true, .release);
            return token;
        }

        fn acquireAvailableWork(self: *Self, cancellation: types.CancellationToken, artifact_control: bool) !WorkToken {
            try cancellation.check();
            // Repeated scheduling on a follower can defer during the probe
            // interval without reading the quorum for each queued producer.
            // A new local assignment or an expired probe still takes the
            // normal quorum path. The hint can never grant authority.
            if (self.work_probe.mutex.tryLock()) {
                const probe = self.work_probe.sample;
                self.work_probe.mutex.unlock(self.peer.io);
                if (probe) |last| {
                    const elapsed = std.Io.Clock.now(.awake, self.peer.io).nanoseconds -| last.checked_ns;
                    if (elapsed < WorkProbe.interval_ns and mountedWorkOwnerHint(self) == last.owner.node)
                        return error.ShardWorkChanged;
                }
            }
            return self.acquireAvailableWorkWithin(self.workWait(cancellation), artifact_control);
        }

        fn acquireAvailableWorkWithin(self: *Self, quorum: ConsensusWait, artifact_control: bool) !WorkToken {
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            var observation: WorkObservation = .{ .mount = self, .artifact_control = artifact_control };
            _ = try quorum.run(.admission, observeWork, .{ self, &observation, entropy.interface() });
            const assignment = observation.assignment orelse return self.claimWorkWithin(0, quorum);
            const owner = assignment.token(self.peer.log.config, observation.decision) orelse
                return self.claimWorkWithin(assignment.generation, quorum);
            if (owner.node == self.peer.log.config.node) return owner;

            // One caller samples a remote holder and attempts its takeover.
            // This mutex is independent of the RPC and storage locks.
            if (!self.work_probe.mutex.tryLock()) return error.ShardWorkChanged;
            defer self.work_probe.mutex.unlock(self.peer.io);
            const started_ns = std.Io.Clock.now(.awake, self.peer.io).nanoseconds;
            const previous: ?WorkProbe = if (self.work_probe.sample) |last| relevant: {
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
            self.work_probe.sample = .{
                .owner = owner,
                .checked_ns = checked_ns,
                .unavailable_since_ns = if (healthy) null else since_ns,
            };
            if (healthy or checked_ns -| since_ns < WorkProbe.grace_ns) return error.ShardWorkChanged;

            // A probe supplies scheduling evidence. The second quorum read
            // and conditional proposal below must still authorize the same
            // predecessor. No probe or elapsed interval authorizes writes.
            const claimed = try self.claimWorkWithin(owner.generation, quorum);
            self.work_probe.sample = null;
            return claimed;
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
            return self.commitClaim(.{
                .previous = previous,
                .node = config.node,
                .context_ready = if (observation.assignment) |prior| prior.contextReady(config.epoch) else false,
            }, observation.prefix, quorum, random);
        }

        fn commitClaim(self: *Self, claim: shard_work.Claim, prefix: Peer.AppliedPrefix, quorum: ConsensusWait, random: std.Random) !WorkToken {
            // Already decided claims can be observed after a drain. A new
            // legacy claim must not take the next position from installation.
            const projection = self.apply.topology_apply_store orelse return error.StorageKernelOwnerUnavailable;
            const nonce = random.int(u64);
            const index = chosen: {
                _ = projection.legacyBatchProtocolVersionForRequest(prefix.config.group) catch |err| {
                    if (err != error.TopologyChanged) return err;
                    if (comptime !linked_storage) return error.TopologyChanged;
                    break :chosen self.claimInstalledWork(quorum, prefix, claim, nonce, random) catch |failure| switch (failure) {
                        error.PrefixChanged => return error.ShardWorkChanged,
                        else => return failure,
                    };
                };
                const command = claim.encode();
                const applied = quorum.run(.admission, Peer.submitSlotBoundAtPrefix, .{
                    self.peer, prefix, nonce, &command, random, self.max_rounds, self.sink, self.max_entries,
                }) catch |err| switch (err) {
                    error.PrefixChanged => return error.ShardWorkChanged,
                    else => return err,
                };
                break :chosen applied.cut.index;
            };
            var observation: WorkObservation = .{ .mount = self };
            _ = try quorum.run(.admission, observeWork, .{ self, &observation, random });
            const token = try self.requireLocalWork(observation);
            if (token.generation != index or !std.meta.eql(observation.assignment.?.claim, claim)) return error.ShardWorkChanged;
            return token;
        }

        // A raw claim would advance consensus without advancing the native
        // position. Reassert the existing closed time in the very same slot.
        // The caller retains the mount and the original assignment prefix.
        fn claimInstalledWork(self: *Self, quorum: ConsensusWait, expected: Peer.AppliedPrefix, claim: shard_work.Claim, id: u64, random: std.Random) !u64 {
            const group = expected.config.group;
            const projection = self.apply.topology_apply_store orelse return error.StorageKernelOwnerUnavailable;
            const a = self.peer.alloc;
            const held = try projection.observeMergeMembership(a, group);
            if (!held.installed() or held.isSealed()) return error.TopologyChanged;
            if (held.applied_index != expected.cut.index) return error.PrefixChanged;
            const owner = self.apply.kernel_owner_source orelse return error.StorageKernelOwnerUnavailable;
            const table = self.binding.table;
            const remaining = quorum.clock.deadline_ns.? -| quorum.clock.nowNs();
            if (remaining == 0) return error.DeadlineExceeded;
            const deadline = @import("antfly_platform").time.monotonicNs() +| remaining;
            // The quorum uses the peer's awake clock. Legacy catalog
            // callbacks accept only an absolute deadline in their own clock.
            const until = owner.catalog.deadlineFrom(quorum.clock) orelse return error.DeadlineExceeded;
            var budget = owner.catalog.budget(until);
            budget.cancellation = quorum.cancellation;
            var fence = try runtime.DataServer.captureShardWriteFence(a, owner.catalog, group, table, budget);
            if (fence.statement_timeline == null) return error.TopologyChanged;
            catalog.narrowRouteFenceBudget(&fence, quorum.clock);
            fence.admission_cancellation = quorum.clock.cancellation;
            var read = TableHost.StatementRead{
                .owner = owner,
                .table = table,
                .descriptor = try owner.loadDescriptorWithDeadline(a, group, table, until),
                .fence = fence,
                .participant = null,
                .deadline_ns = deadline,
                .cancellation = quorum.cancellation,
            };
            defer read.descriptor.deinit(a);
            if (claim.node != expected.config.node) return error.InvalidTimelineOwner;
            const commands = @import("statement_entry.zig");
            const handoff = if (expected.config.parent) |parent| parent.index == expected.cut.index else false;
            var prefix = expected;
            const current = if (handoff) null else try captureMountedStatement(self, &read, &prefix);
            if (!std.meta.eql(prefix, expected)) return error.PrefixChanged;
            if (handoff) _ = try self.statementWait(&read);
            const route = try self.mountedRoute(a, &read, prefix);
            const target = route.target;
            const closed = if (current) |cut| ordinary: {
                const progress = cut.observed.progress.progress;
                if (progress.seal != null) return error.TopologyChanged;
                break :ordinary progress.closed;
            } else inherited: {
                // Keep the current placement, descriptor and owner. Validate
                // the mounted root and range against the installed route,
                // then recapture the entire quorum prefix before proposing.
                if (prefix.config.application != try self.binding.applicationId()) return error.WrongTableApplication;
                const verifier = read.verifierFor(group);
                const binding = try verifier.statementBindingWithCancellation(read.cancellation);
                const ns = fence.route.identity_namespace;
                if (!binding.namespace.eql(.{ .table_id = ns.table_id, .shard_id = ns.shard_id, .range_id = ns.range_id })) return error.InvalidTimelineOwner;
                const native = try verifier.rollbackHead(fence.statement_timeline.?.lineage, route.bounds, binding);
                const at = try successorClaimClose(prefix, claim, self.binding.metadata_incarnation, try target.admissionDigest(a), held, native);
                try self.requireMountedPrefixAfter(quorum, random, prefix, native.position);
                break :inherited at;
            };
            const close = try commands.encode(a, target, .{ .close = closed }, null);
            defer a.free(close);
            const bytes = try claim.atStatement(a, close);
            defer a.free(bytes);
            if (bytes.len > commands.max_bytes) return error.InvalidReplicatedBatch;
            const chosen = try self.chooseStatement(a, &read, null, target, quorum, prefix, .{ .slot = id }, bytes, random);
            if (@import("builtin").is_test) if (self.apply.test_faults.work_reply_lost_once_at_index == chosen) {
                self.apply.test_faults.work_reply_lost_once_at_index = null;
                return error.RaftBatchWriteOutcomeUnknown;
            };
            return chosen;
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
            return self.batchRouted(a, fence, table, incoming, cancellation, null, false, null, null, null);
        }

        /// Commit one decoder barrier while every current voter is available.
        /// Compaction, replacement and return captures share this transition.
        pub fn prepareProtectedCompaction(self: *Self, context: operation.RequestContext) !u64 {
            if (comptime !linked_storage) return error.UnsupportedOperation;
            const projection = self.apply.topology_apply_store orelse return error.StorageKernelOwnerUnavailable;
            if (!projection.snapshot_transfer_configured) return error.ApplicationDecoderUnavailable;
            try context.ensureActive();
            try self.peer.requireDecoderVersion(protected_snapshot_decoder_version);
            const group = self.peer.log.config.group;
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            const random = entropy.interface();
            for (0..self.max_rounds) |_| {
                try context.ensureActive();
                const prefix = try self.peer.readBarrier(self.sink, random, self.max_entries, self.max_rounds);
                const active = try projection.raftBatchProtocolVersionForRequest(group);
                if (!try needsProtectedCompactionBarrier(active)) return prefix;
                const barrier = try @import("raft_batch.zig").encodeProtocolBarrier(self.peer.alloc, self.binding.table, protected_snapshot_decoder_version);
                defer self.peer.alloc.free(barrier);
                _ = self.peer.submitSlotBoundAfter(prefix, random.int(u64), barrier, random, self.max_rounds) catch |err| switch (err) {
                    error.PrefixChanged => continue,
                    else => return err,
                };
            }
            return error.ProposalBudgetExhausted;
        }

        pub fn controlReturnSource(ptr: *anyopaque, a: std.mem.Allocator, table: []const u8, membership: return_source.Membership, command: return_source.Command, context: operation.RequestContext) anyerror![]u8 {
            const self: *Self = @ptrCast(@alignCast(ptr));
            if (comptime !@hasDecl(Sink, "prepareRaftReturnSnapshot")) return error.UnsupportedOperation;
            if (!std.mem.eql(u8, self.binding.table, table) or self.binding.fk_reservation != null or self.binding.native_first or self.binding.split_binding != null or self.binding.restore_binding != null)
                return error.WrongReplicaPlacement;
            if (!self.return_source_mutex.tryLock()) return error.RaftReturnSourceBusy;
            defer self.return_source_mutex.unlock(self.peer.io);
            return return_source.execute(a, self, membership, command, context);
        }

        fn batchIdentified(ptr: *anyopaque, a: std.mem.Allocator, fence: metadata.CatalogRouteFence, table: []const u8, incoming: types.BatchRequest, cancellation: types.CancellationToken, key: RequestKey) anyerror!void {
            const self: *Self = @ptrCast(@alignCast(ptr));
            if (key == .windowed) try key.windowed.requireScope(self.peer.log.config.group, self.peer.log.config.incarnation);
            var req = incoming;
            req.seed_report = null;
            const identity = try key.bind(a, fence.route.group_id, table, req);
            if (identity.intent() != .rows and self.binding.native_first) return error.IdentifiedBatchUnsupported;
            return self.batchRouted(a, fence, table, req, cancellation, null, false, identity, null, null);
        }

        /// The log owns expiry, archival evidence and exact result lookup.
        /// Both queryable and non-statement tables use the same lookup.
        const LogReceipts = struct {
            owner: *Self,
            a: std.mem.Allocator,
            identity: RequestIdentity,
            scope: union(enum) {
                mounted: struct { read: *const TableHost.StatementRead, rows: *const types.BatchRequest, target: @import("statement_entry.zig").Target },
                routed: struct { routing: *const catalog.AuthoritativeTableRoutingSnapshot, fence: metadata.CatalogRouteFence, rows: types.BatchRequest },
            },

            fn recover(self: @This(), through: u64) !?u64 {
                return self.identity.receipts().resolve(.{ .through = through }, self);
            }

            pub fn lookup(self: @This()) !?Peer.CommittedRequest {
                return switch (self.identity) {
                    .command => |command| self.owner.peer.committedRequest(self.a, command.submission.id),
                    .windowed => |window| self.owner.peer.committedWindowedRequest(self.a, window.key),
                };
            }

            pub fn position(_: @This(), found: Peer.CommittedRequest) u64 {
                return found.index;
            }

            pub fn authorizedResult(self: @This(), found: Peer.CommittedRequest) !@import("../common/replicated_write.zig").CommandResult {
                var gate: ?writes.ProvisionedTableWriteSource.RoutedWriteAdmission = switch (self.scope) {
                    .mounted => |scope| try self.owner.admitStatement(self.a, scope.read, scope.rows, scope.target, .committed_receipt),
                    .routed => |scope| blk: {
                        _ = try self.owner.checkRouting(self.owner.binding.table, scope.fence, scope.routing, scope.rows, null, true);
                        break :blk null;
                    },
                };
                defer if (gate) |*held| held.deinit();
                return self.owner.peer.commandResultByDigest(found.index, found.value, self.owner.sink) catch |err| switch (err) {
                    error.RequestExpired => return err,
                    else => return error.RaftBatchWriteOutcomeUnknown,
                };
            }
        };

        fn issueWindowedKey(ptr: *anyopaque, table: []const u8, context: operation.RequestContext) anyerror!WindowedKey {
            const self: *Self = @ptrCast(@alignCast(ptr));
            const config = self.peer.log.config;
            if (!std.mem.eql(u8, self.binding.table, table)) return error.WrongRequestScope;
            const incarnation = config.incarnation orelse return error.IdentifiedBatchUnsupported;
            if (!self.sink.supportsCommandResults()) return error.IdentifiedBatchUnsupported;
            const bounded = try context.platformDeadline();
            const remaining = if (bounded.deadline_ns) |end| end -| @import("antfly_platform").time.monotonicNs() else 5 * std.time.ns_per_s;
            if (remaining == 0) return error.DeadlineExceeded;
            try waitReadSafeControlled(ptr, config.group, table, .{
                .timeout_ms = @intCast(@min(5000, (remaining - 1) / std.time.ns_per_ms + 1)),
                .cancellation = bounded.cancellation,
            });
            const proof = try self.readSafetyBarrier().captureFrozen(config.group);
            try bounded.ensureActive();
            var nonce: u64 = 0;
            while (nonce == 0) try self.peer.io.randomSecure(std.mem.asBytes(&nonce));
            return .{ .group = config.group, .incarnation = incarnation, .request = @TypeOf(self.peer.log.*).windowedRequest(proof.applied_index, nonce) };
        }

        pub fn batchOwned(self: *@This(), a: std.mem.Allocator, fence: metadata.CatalogRouteFence, table: []const u8, incoming: types.BatchRequest, cancellation: types.CancellationToken, token: WorkToken) !void {
            if (incoming.sync_level == .propose) return error.ApplicationResultsUnavailable;
            return self.batchRouted(a, fence, table, incoming, cancellation, .{ .work = .{ .token = token, .mount_generation = null } }, false, null, null, null);
        }

        fn generationControl(ptr: *anyopaque, a: std.mem.Allocator, fence: metadata.CatalogRouteFence, table: []const u8, command: TopologyCommand, cancellation: types.CancellationToken) anyerror!void {
            const self: *Self = @ptrCast(@alignCast(ptr));
            try validateGenerationControl(command);
            return self.batchRouted(a, fence, table, .{ .relational_topology = command }, cancellation, null, true, null, null, null);
        }

        fn validateTransaction(self: *Self, req: types.BatchRequest, fence: metadata.CatalogRouteFence, allow_cleanup: bool) !void {
            const txn = req.transaction orelse return error.UnsupportedTableCommand;
            if (self.binding.native_first or req.restore_staging_scope != null or
                (req.commit_requires == .direct_enrichments and txn != .prepare))
                return error.UnsupportedTableCommand;
            // Phase-two delivery can acknowledge consensus before local
            // application. The coordinator keeps the participant enlisted
            // until recovery confirms application at write level.
            if (req.sync_level == .propose and txn != .resolve) return error.UnsupportedTableCommand;
            switch (txn) {
                .begin => |begin| if (begin.topology_epoch != fence.topology_epoch) return error.TopologyChanged,
                .prepare => |prepare| {
                    if (prepare.topology_epoch != fence.topology_epoch) return error.TopologyChanged;
                    // Only the current upload worker may seal generated effects.
                    if (prepare.dag_publication_upload != null) return error.ShardWorkChanged;
                },
                .resolve, .acknowledge, .acknowledge_many => {},
                .cleanup => if (!allow_cleanup or req.sync_level != .write) return error.ShardWorkChanged,
                .publish_completion => if (req.sync_level != .write or fence.protocol == metadata.CatalogRouteFence.decision_protocol)
                    return error.UnsupportedTableCommand,
            }
        }

        /// Local maintenance and document retirement use the same ordered
        /// statement cut as ordinary writes. A local work lease is additional
        /// authority. Recapture both on a certified prefix rejection only.
        const LocalStatement = union(enum) {
            maintenance: struct {
                req: types.BatchRequest,
                work: BatchWork,
                predecessor: ?*const merge_write.OrderedAdmission,
            },
            control: MountedControl,
            policy: struct { req: types.BatchRequest, mount_generation: u64 },
        };

        fn submitLocalStatement(
            self: *Self,
            a: std.mem.Allocator,
            table: []const u8,
            fence: metadata.CatalogRouteFence,
            input: LocalStatement,
            quorum: ConsensusWait,
            floor: u16,
        ) !void {
            if (comptime !linked_storage) return error.StorageKernelOwnerUnavailable;
            const generation = switch (input) {
                .maintenance => |maintenance| maintenance.work.mount_generation orelse return error.InvalidTimelineOwner,
                .control => |control| control.mount_generation,
                .policy => |policy| policy.mount_generation,
            };
            const commands = @import("statement_entry.zig");
            const admission = @import("statement_close.zig");
            const timeline = fence.statement_timeline orelse return error.MissingTimelineBaseline;
            const owner = self.apply.kernel_owner_source orelse return error.StorageKernelOwnerUnavailable;
            const group = fence.route.group_id;
            const until = owner.catalog.deadlineFrom(quorum.clock) orelse return error.DeadlineExceeded;
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            const random = entropy.interface();
            while (true) {
                _ = try quorum.nextWait();
                const remaining = quorum.clock.deadline_ns.? -| quorum.clock.nowNs();
                if (remaining == 0) return error.DeadlineExceeded;
                const until_ns = @import("antfly_platform").time.monotonicNs() +| remaining;
                var bound = fence;
                const pair = catalog.AdmissionCancellation{ .request = quorum.cancellation, .admission = fence.admission_cancellation };
                var budget = owner.catalog.budget(until);
                budget.cancellation = pair.token();
                const descriptor = try owner.loadDecisionDescriptor(a, table, &bound, .{ .refresh = true }, budget);
                var read = TableHost.StatementRead{
                    .owner = owner,
                    .table = table,
                    .descriptor = descriptor,
                    .fence = bound,
                    .participant = null,
                    .work = if (input == .maintenance) .{
                        .token = input.maintenance.work.token,
                        .receipt = input.maintenance.work.receipt,
                        .predecessor = input.maintenance.predecessor,
                    } else null,
                    .control = if (input == .control) input.control else null,
                    .evidence = if (input == .control and input.control.command == .history and input.control.command.history.permitsMergeDrain()) .history else .decision,
                    .policy_install = input == .policy,
                    .deadline_ns = until_ns,
                    .cancellation = quorum.cancellation,
                };
                defer read.descriptor.deinit(a);
                var prefix: Peer.AppliedPrefix = undefined;
                var cut = try captureMountedStatement(self, &read, &prefix);
                try cut.bindMount(generation);
                if (floor > protocol.statement_version) return error.UnsupportedRaftBatchProtocolVersion;
                const proposal = try self.mountedTarget(a, &read, prefix);
                const now = try admission.Admission.atPrefix(group, timeline, cut.proof);
                if (input == .control) {
                    const observed = cut.observed.progress;
                    if (!try admission.admitsOwnerControl(&bound, cut.proof, observed.binding, observed.progress, now, input.control.command)) return error.ReadUnavailable;
                    const body = try input.control.command.encode(a, table, proposal.mountedDescriptor(), protocol.statement_version);
                    defer a.free(body);
                    const encoded = try commands.encodeOwnerControl(a, proposal, body);
                    defer a.free(encoded);
                    // PrefixChanged proves that the value did not win.
                    // Never choose another slot after a lost acknowledgment.
                    _ = self.chooseStatement(a, &read, null, proposal, quorum, prefix, .{ .slot = random.int(u64) }, encoded, random) catch |err| switch (err) {
                        error.PrefixChanged => continue,
                        else => return err,
                    };
                    return;
                }
                const req = if (input == .policy) input.policy.req else input.maintenance.req;
                const physical: u64 = @intCast(@max(1, std.Io.Clock.real.now(self.peer.io).nanoseconds));
                try forwarding.validateExternalVoteAdmission(req, physical);
                const request = try runtime.DataServer.statementBatchRequest(req, protocol.statement_version, physical);
                const bytes = try commands.proposeMutation(a, proposal, cut.proof, cut.observed.progress, now, prefix.cut.index, .{
                    .lineage = timeline.lineage,
                    .physical = physical,
                }, request, null, null);
                defer a.free(bytes);
                _ = self.chooseStatement(a, &read, &req, proposal, quorum, prefix, .{ .slot = random.int(u64) }, bytes, random) catch |err| switch (err) {
                    error.PrefixChanged => continue,
                    else => return err,
                };
                return;
            }
        }

        fn batchRouted(self: *@This(), a: std.mem.Allocator, fence: metadata.CatalogRouteFence, table: []const u8, incoming: types.BatchRequest, cancellation: types.CancellationToken, mounted: ?MountedBatch, generation_control: bool, identity: ?RequestIdentity, private_control: ?*const merge_write.OrderedAdmission, index_root_generation: ?u64) !void {
            if (!self.publicServing()) return error.UnsupportedTableCommand;
            const assignment = if (mounted != null and mounted.? == .work) mounted.?.work else null;
            const policy_mount = if (mounted != null and mounted.? == .policy) mounted.?.policy else null;
            const work_token = if (assignment) |work| work.token else null;
            const proposal_receipt = if (assignment) |work| work.receipt else null;
            // The proposal carries durable effects. This callback is local to
            // the frontend and cannot be replayed by the applying voters.
            var req = incoming;
            req.seed_report = null;
            if (self.peer.log.config.application != try self.binding.applicationId()) return error.WrongTableApplication;
            const group = self.peer.log.config.group;
            try fence.requireStatementReady();
            const installed = fence.statement_timeline != null;
            if (installed and ((work_token == null and policy_mount == null) or identity != null or generation_control or index_root_generation != null or
                fence.protocol == metadata.CatalogRouteFence.decision_protocol)) return error.TopologyChanged;
            if (policy_mount != null or incoming.row_policy_publication != null or incoming.row_policy_install_bundle.len != 0) {
                if (private_control != null or identity != null or generation_control or index_root_generation != null)
                    return error.UnsupportedTableCommand;
                try validateMountedPolicy(incoming, fence, policy_mount);
            } else if (installed and private_control != null) {
                const private = private_control.?;
                if (private.* != .rewrite) return error.TopologyChanged;
                const donor = private.rewrite.input.rewrite_donor orelse return error.InvalidOnlineMergeCommand;
                try validateGenerationPredecessor(a, incoming, fence, assignment, donor);
            } else if (installed and incoming.transaction != null) {
                try validateOwnedDagSeal(incoming, fence, assignment);
            } else if (installed or req.leann_record != null) try validateMaintenanceRoute(incoming, fence, assignment);
            if (fence.route.execution != .replicated or fence.route.group_id != group or fence.table_id != self.binding.table_id or
                fence.metadata_group_id != self.binding.metadata_group or
                !std.meta.eql(fence.metadata_incarnation, @as(?metadata.MetadataClusterIncarnation, self.binding.metadata_incarnation)) or
                !std.mem.eql(u8, self.binding.table, table)) return error.TopologyChanged;
            if (private_control) |private| {
                if (self.binding.native_first or work_token == null or proposal_receipt != null or identity != null or
                    fence.protocol == metadata.CatalogRouteFence.decision_protocol) return error.UnsupportedTableCommand;
                switch (private.*) {
                    .merge => |merge| {
                        if (self.split_authority == null) return error.UnsupportedTableCommand;
                        try merge_write.validate(req, merge.state, group);
                        if (req.online_source) |command| if (command == .seal_dag_handoff and
                            !std.meta.eql(command.seal_dag_handoff.cuts[0].catalog_incarnation, self.binding.metadata_incarnation))
                            return error.TopologyChanged;
                        if (req.online_source) |command| if (command == .scan_dag_handoff_manifest and
                            !std.meta.eql(command.scan_dag_handoff_manifest.cut.catalog_incarnation, self.binding.metadata_incarnation))
                            return error.TopologyChanged;
                        if (req.dag_source_fence) |command| if (command.handoff_import) |import| {
                            if (!std.meta.eql(import.publication.manifests[0].cut.catalog_incarnation, self.binding.metadata_incarnation))
                                return error.TopologyChanged;
                        };
                    },
                    .rewrite => |rewrite| {
                        const donor = rewrite.input.rewrite_donor orelse return error.InvalidOnlineMergeCommand;
                        const expected = fence.route.identity_namespace;
                        if (rewrite.input.node_id != self.peer.log.config.node or rewrite.input.owner_group != group or
                            !(try donor.fence()).namespace.eql(.{
                                .table_id = expected.table_id,
                                .shard_id = expected.shard_id,
                                .range_id = expected.range_id,
                            })) return error.IdentityNamespaceMismatch;
                    },
                }
            } else if (req.split_transition) |command| {
                if (self.split_authority == null or self.binding.native_first or
                    work_token == null or proposal_receipt != null or identity != null or
                    fence.protocol == metadata.CatalogRouteFence.decision_protocol or
                    !std.meta.eql(req, types.BatchRequest{ .split_transition = command, .sync_level = .write }))
                    return error.UnsupportedTableCommand;
            } else if (req.split_checkpoint) |ack| {
                if (self.split_authority == null or self.binding.native_first or
                    work_token == null or proposal_receipt != null or identity != null or
                    fence.protocol == metadata.CatalogRouteFence.decision_protocol or ack.kind != .source_ack or
                    ack.source_group_id != group or ack.range_start.len != 0 or ack.range_end.len != 0 or ack.history_policy != null or
                    !std.meta.eql(req, types.BatchRequest{ .sync_level = .write, .split_checkpoint = ack })) return error.UnsupportedTableCommand;
            } else if (policy_mount != null) {
                if (self.binding.native_first) return error.UnsupportedTableCommand;
            } else if (req.sql_lock) |command| {
                if (self.binding.native_first or self.sql_lock_authorizer == null or req.sync_level != .write or
                    work_token != null or identity != null or command.native_control != null) return error.UnsupportedTableCommand;
                try sql_locks.validateBatch(req);
                try @import("statement_entry.zig").validateSqlLockRoute(command, table, fence);
            } else if (req.resolver_review) |command| {
                // A curator submits a user decision. Its ordered comparison
                // fences the source hash, policy, revision and prior override.
                if (self.binding.native_first or req.sync_level != .write or work_token != null or
                    identity != null or fence.protocol == metadata.CatalogRouteFence.decision_protocol)
                    return error.UnsupportedTableCommand;
                try types.validateResolverReviewCommand(req);
                const expected = fence.route.identity_namespace;
                if (!local.storage_db_artifact_publication.namespaceFromBytes(command.namespace).eql(.{
                    .table_id = expected.table_id,
                    .shard_id = expected.shard_id,
                    .range_id = expected.range_id,
                })) return error.IdentityNamespaceMismatch;
            } else if (req.context_dependency != null) {
                if (!self.context_activated.load(.acquire) or generation_control or self.binding.native_first or req.sync_level != .write or identity != null or fence.protocol == metadata.CatalogRouteFence.decision_protocol)
                    return error.UnsupportedTableCommand;
                try types.validateContextDependencyCommand(incoming);
                if (work_token == null) return error.ShardWorkChanged;
            } else if (req.group_source) |command| {
                if (self.binding.native_first or req.sync_level != .write or identity != null or
                    fence.protocol == metadata.CatalogRouteFence.decision_protocol) return error.UnsupportedTableCommand;
                if (!installed) {
                    if (command.action != .invalidate and work_token == null) return error.ShardWorkChanged;
                    try local.storage_db_group_source_contract.validateRequest(req);
                    try @import("statement_entry.zig").checkGroupedOwner(&fence, command);
                }
            } else if (req.leann_record != null) {
                if (comptime !linked_storage) return error.UnsupportedTableCommand;
                if (self.binding.native_first or identity != null) return error.UnsupportedTableCommand;
            } else if (req.graph_endpoint_cleanup) {
                if (work_token == null) return error.ShardWorkChanged;
                if (self.binding.native_first or !req.graph_endpoint_cleanup_planned or req.sync_level != .write or
                    identity != null or fence.protocol == metadata.CatalogRouteFence.decision_protocol) return error.UnsupportedTableCommand;
                try types.validateGraphEndpointCleanupCommand(req);
            } else if (req.activate_range_tracking) {
                if (self.binding.native_first or req.sync_level != .write) return error.UnsupportedTableCommand;
                try local.storage_range_protection.validateRequest(req);
            } else if (ownedControlNamespace(req)) |namespace| {
                if (isDagActivationCommand(req) and work_token == null) return error.ShardWorkChanged;
                if (work_token == null or self.binding.native_first or req.sync_level != .write) return error.UnsupportedTableCommand;
                if (isDagActivationCommand(req) and (identity != null or fence.protocol == metadata.CatalogRouteFence.decision_protocol))
                    return error.UnsupportedTableCommand;
                const expected = fence.route.identity_namespace;
                const prune = req.artifact_publication_transport != null and req.artifact_publication_transport.?.action == .prune;
                if (!prune and !local.storage_db_artifact_publication.namespaceFromBytes(namespace).eql(.{
                    .table_id = expected.table_id,
                    .shard_id = expected.shard_id,
                    .range_id = expected.range_id,
                })) return error.IdentityNamespaceMismatch;
                try local.storage_db_dag_activation_contract.authority.SourceIdentity.requireGroup(req, fence.route.group_id);
                try validateOwnedControl(a, req);
            } else if (req.relational_index_owner_control) |command| {
                if (work_token == null) return error.ShardWorkChanged;
                if (self.binding.native_first or identity != null or
                    fence.protocol == metadata.CatalogRouteFence.decision_protocol) return error.UnsupportedTableCommand;
                // A published FK or restore voter retains its bootstrap binding.
                // Require a rooted index owner session in addition to the public
                // route and verify its physical root again before proposal.
                if ((self.binding.fk_reservation != null or self.binding.restore_binding != null) and index_root_generation == null)
                    return error.PrivateIndexRootRecoveryRequired;
                try local.storage_db_relational_index_raft_contract.validateBatchRequest(req);
                const owner = command.fence();
                if (owner.owner_group_id != group or !owner.namespace.eql(.{
                    .table_id = fence.table_id,
                    .shard_id = fence.route.identity_namespace.shard_id,
                    .range_id = fence.route.identity_namespace.range_id,
                })) return error.IdentityNamespaceMismatch;
            } else if (req.logical_publication_control != null or req.logical_publication_gc != null) {
                if (work_token == null) return error.ShardWorkChanged;
                if (self.binding.native_first or identity != null or fence.protocol == metadata.CatalogRouteFence.decision_protocol)
                    return error.UnsupportedTableCommand;
                const namespace = if (req.logical_publication_control) |control| control.binding.namespace else req.logical_publication_gc.?.debt.reference.namespace;
                const owner = if (req.logical_publication_control) |control| control.binding.owner_group_id else req.logical_publication_gc.?.debt.reference.group_id;
                if (owner != group or !namespace.eql(.{
                    .table_id = fence.table_id,
                    .shard_id = fence.route.identity_namespace.shard_id,
                    .range_id = fence.route.identity_namespace.range_id,
                })) return error.IdentityNamespaceMismatch;
                try local.system_catalog_logical_replication_capture.validateControlBatch(req);
                try local.system_catalog_logical_replication_publisher.validateCollectionBatch(req);
            } else if (req.relational_generation_gc) |command| {
                if (work_token == null) return error.ShardWorkChanged;
                if (self.binding.native_first or req.sync_level != .write or identity != null or
                    fence.protocol == metadata.CatalogRouteFence.decision_protocol) return error.UnsupportedTableCommand;
                try merge_write.validateFields(req, &.{ "relational_generation_gc", "sync_level" });
                try command.validate();
                if (command.owner_group_id != group or !command.namespace.eql(.{
                    .table_id = fence.table_id,
                    .shard_id = fence.route.identity_namespace.shard_id,
                    .range_id = fence.route.identity_namespace.range_id,
                })) return error.IdentityNamespaceMismatch;
            } else if (req.relational_topology) |control| {
                if (self.binding.native_first) return error.UnsupportedTableCommand;
                if (TableHost.routedTopology(req)) {
                    if (req.sync_level != .write or work_token != null or identity != null or generation_control)
                        return error.UnsupportedTableCommand;
                    const topology = local.storage_db_relational_integrity_topology_contract;
                    if (control.fence.role == .backup_snapshot)
                        try topology.validateBackupControlBatch(req)
                    else
                        try topology.validateSqlPredecessorBatch(req);
                } else if (control.fence.role == .truncate_parent) {
                    // The private activation handler has independently checked
                    // the recorded parent decision. Never accept a general
                    // topology batch or let a stale assignment publish it.
                    if (work_token == null or identity != null) return error.ShardWorkChanged;
                    try validateParentActivation(req, control);
                } else if (control.fence.role == .split_source) {
                    if (work_token == null or identity != null or fence.protocol == metadata.CatalogRouteFence.decision_protocol) return error.ShardWorkChanged;
                    if (!std.meta.eql(req, types.BatchRequest{ .sync_level = .write, .relational_topology = control }) or
                        !std.meta.eql(control, TopologyCommand{ .action = control.action, .fence = control.fence }))
                        return error.InvalidBatchRequest;
                } else if (!generation_control) try validateRetirementControl(req);
                if (control.fence.role == .document_retirement_source and work_token == null) return error.ShardWorkChanged;
                if (control.fence.owner_group_id != group or !control.fence.namespace.eql(.{
                    .table_id = fence.table_id,
                    .shard_id = fence.route.identity_namespace.shard_id,
                    .range_id = fence.route.identity_namespace.range_id,
                })) return error.IdentityNamespaceMismatch;
            } else if (req.transaction) |txn| {
                if (self.binding.native_first or req.restore_staging_scope != null or
                    (req.commit_requires == .direct_enrichments and txn != .prepare))
                    return error.UnsupportedTableCommand;
                // Phase-two delivery can acknowledge consensus before local
                // application. The coordinator keeps the participant enlisted
                // until recovery confirms application at write level.
                if (req.sync_level == .propose and txn != .resolve) return error.UnsupportedTableCommand;
                switch (txn) {
                    .begin => |begin| if (begin.topology_epoch != fence.topology_epoch) return error.TopologyChanged,
                    .prepare => |prepare| {
                        if (prepare.topology_epoch != fence.topology_epoch) return error.TopologyChanged;
                        if (prepare.dag_publication_upload != null and work_token == null) return error.ShardWorkChanged;
                    },
                    .resolve, .acknowledge, .acknowledge_many => {},
                    .publish_completion => if (req.sync_level != .write or fence.protocol == metadata.CatalogRouteFence.decision_protocol)
                        return error.UnsupportedTableCommand,
                    .cleanup => if (work_token == null or req.sync_level != .write) return error.ShardWorkChanged,
                }
            } else try requireRows(req);
            const requirements = try runtime.DataServer.sharedBatchRequirements(a, req);
            const minimum = requirements.envelopeVersion();
            // Activate the final receipt format while all voters can still
            // accept the merge. Cleanup can then run on a cold majority.
            var required_protocol = if (private_control) |control| blk: {
                const floor = if (control.* == .merge and req.merge_checkpoint != null and req.merge_checkpoint.?.kind == .accept)
                    protocol.batch_merge_cutover_receipt_protocol_version
                else if (control.* == .merge and req.online_source != null and req.online_source.? == .admit)
                    protocol.batch_online_merge_history_protocol_version
                else
                    row_protocol;
                break :blk @max(floor, minimum);
            } else writeProtocol(req, minimum);
            if (required_protocol > decoder_version or minimum > required_protocol)
                return error.UnsupportedRaftBatchProtocolVersion;
            if (req.sync_level != .propose and !self.sink.supportsCommandResults()) return error.ApplicationResultsUnavailable;

            const source = &self.apply.write_source;
            const deadline = source.catalog.routeFenceDeadline(fence) orelse source.catalog.budget(null).nowNs() +| 5 * std.time.ns_per_s;
            var clock = catalog.RoutingBudget.initIo(null, self.peer.io);
            clock.deadline_ns = clock.deadlineFrom(source.catalog.budget(deadline));
            clock.cancellation = fence.admission_cancellation;
            const quorum = ConsensusWait{ .io = self.peer.io, .clock = clock, .cancellation = cancellation };

            const required = requiredWriteCapabilities(req, requirements.artifact_reader);
            if (required != 0) try quorum.run(.admission, Peer.requireAllCapabilities, .{ self.peer, required });
            try self.apply.requireProposalJournalReaders(req);

            if (installed and policy_mount != null) return self.submitLocalStatement(a, table, fence, .{ .policy = .{
                .req = req,
                .mount_generation = policy_mount.?,
            } }, quorum, required_protocol);
            if (installed) return self.submitLocalStatement(a, table, fence, .{ .maintenance = .{
                .req = req,
                .work = assignment.?,
                .predecessor = private_control,
            } }, quorum, required_protocol);

            var prepared: @import("batch_requirements.zig").PreparedRows = .{};
            defer prepared.deinit(a);
            // A seed vote needs the same ordered read barrier and frozen
            // effects as a direct vote. Resolution has only resolved rows.
            if (req.commit_requires == .direct_enrichments or requirements.seed_preparation == .vote) {
                if (identity != null) return error.IdentifiedBatchUnsupported;
                if (self.binding.native_first) return error.CommitRequirementUnavailable;
                if (req.prepared_enrichments_json == null) {
                    if (comptime !linked_storage) return error.CommitRequirementUnavailable;
                    const owner = self.apply.kernel_owner_source orelse return error.CommitRequirementUnavailable;
                    const entropy: std.Random.IoSource = .{ .io = self.peer.io };
                    const random = entropy.interface();
                    {
                        _ = quorum.run(.admission, Peer.readBarrier, .{ self.peer, self.sink, random, self.max_entries, self.max_rounds }) catch |err| switch (err) {
                            error.ConfigurationSealed => return error.TopologyChanged,
                            error.QuorumUnavailable,
                            error.ReadSlotUnavailable,
                            error.RaftApplyWriterUnavailable,
                            error.StorageOwnerAdmissionPending,
                            error.ProposalBudgetExhausted,
                            error.ReadApplyBudgetExhausted,
                            => return error.StorageReadTemporarilyUnavailable,
                            else => return replicaStorageAvailabilityError(err),
                        };
                        try checkActive(source, fence, cancellation, deadline);
                        const remaining = deadline -| source.catalog.budget(null).nowNs();
                        // Prepare outside the write queue. The ordered apply
                        // checks the captured source and producer catalog.
                        try prepared.freeze(a, owner, group, table, &req, @import("antfly_platform").time.monotonicNs() +| remaining, cancellation);
                        // The pinned producer plan can introduce seed effects.
                        // Negotiate the actual packet before queuing the write.
                        required_protocol = @max(required_protocol, try runtime.DataServer.preparedSeedProtocol(req));
                        if (required_protocol > decoder_version) return error.UnsupportedRaftBatchProtocolVersion;
                        try checkActive(source, fence, cancellation, deadline);
                    }
                }
            }

            const waits_for_visibility = req.sync_level != .propose and req.sync_level != .write;
            {
                var waiter: WriteQueue.Waiter = .{ .work = .{ .req = req, .required_protocol = required_protocol, .fence = fence, .deadline = deadline, .quorum = quorum, .work_token = work_token, .proposal_receipt = proposal_receipt, .identity = identity, .control = private_control, .index_root_generation = index_root_generation } };
                if (!try self.write_queue.acquire(&waiter)) return;
                defer self.write_queue.release(self.peer.io);
                try self.write_queue.submit(a, table, waiter.work, self.max_local_batch, self, submitRows);
            }
            if (!waits_for_visibility) return;
            // The mutation is already durable. Share the request budget
            // with projection work so the caller can receive an applied
            // receipt even if local visibility still needs to catch up.
            const visibility = @import("visibility_wait.zig").VisibilityWait.afterApply(clock, cancellation);
            if (comptime linked_storage) {
                const owner = self.apply.kernel_owner_source orelse return error.EnrichmentRetryInProgress;
                owner.waitForCurrentSyncGroupLocalWithContext(group, table, req.sync_level, visibility.requestContext()) catch |err| return visibility.classify(err);
                source.scheduleStorageOwnerRuntimeStatusRefresh(table);
            } else source.syncReplicatedBatchGroupLocalWithCancellation(a, group, table, req.sync_level, visibility.token()) catch |err| return visibility.classify(err);
        }

        fn submitOrderedControl(ptr: *anyopaque, a: std.mem.Allocator, fence: metadata.CatalogRouteFence, table: []const u8, control: MountedControl) anyerror!void {
            const self: *Self = @ptrCast(@alignCast(ptr));
            const command = control.command;
            if (comptime !linked_storage) return error.ChangefeedCapabilityUnsupported;
            if (!self.publicServing() or self.binding.native_first)
                return error.ChangefeedCapabilityUnsupported;
            try fence.validate();
            try fence.requireStatementReady();
            if (fence.statement_timeline != null and command == .legacy_terminal) return error.UnsupportedTimelineEffect;
            if (fence.route.execution != .replicated or fence.protocol == metadata.CatalogRouteFence.decision_protocol or
                fence.route.group_id != self.peer.log.config.group or fence.table_id != self.binding.table_id or
                fence.metadata_group_id != self.binding.metadata_group or
                !std.meta.eql(fence.metadata_incarnation, @as(?metadata.MetadataClusterIncarnation, self.binding.metadata_incarnation)) or
                !std.mem.eql(u8, self.binding.table, table)) return error.TopologyChanged;
            if (command.requiredProtocol() > decoder_version) return error.ChangefeedCapabilityUnsupported;
            const source = &self.apply.write_source;
            const deadline = source.catalog.routeFenceDeadline(fence) orelse source.catalog.budget(null).nowNs() +| 5 * std.time.ns_per_s;
            var clock = catalog.RoutingBudget.initIo(null, self.peer.io);
            clock.deadline_ns = clock.deadlineFrom(source.catalog.budget(deadline));
            const quorum: ConsensusWait = .{ .io = self.peer.io, .clock = clock, .cancellation = fence.admission_cancellation };
            var waiter: WriteQueue.Waiter = .{ .work = .{
                .req = .{},
                .fence = fence,
                .deadline = deadline,
                .quorum = quorum,
                .required_protocol = @max(row_protocol, command.requiredProtocol()),
                .ordered_control = control,
            } };
            if (!try self.write_queue.acquire(&waiter)) return error.ChangefeedCapabilityUnsupported;
            defer self.write_queue.release(self.peer.io);
            if (fence.statement_timeline != null) {
                return self.submitLocalStatement(a, table, fence, .{ .control = control }, quorum, waiter.work.required_protocol);
            }
            try self.submitRows(a, table, waiter.work, null);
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
            const proposal: TableProposal = if (work.identity) |key| key.proposal() else invocation: {
                // Workers, transaction controls and plain document batches
                // have no external retry key. Keep one nonce for this call.
                var nonce: u64 = undefined;
                try self.peer.io.randomSecure(std.mem.asBytes(&nonce));
                break :invocation work.unkeyedProposal(nonce);
            };
            const barrier = try self.binding.activation(a);
            defer a.free(barrier);
            // An identified retry may have committed on another voter. Repair
            // before deciding whether to execute its batch or return its result.
            var repair_prefix = work.identity != null;
            var refused: ?struct { prefix: u64, cause: anyerror } = null;
            while (true) {
                try checkActive(source, fence, cancellation, deadline);
                const candidate = if (repair_prefix or work.work_token != null) null else self.peer.locallyAppliedPredecessor(self.sink) catch |err| switch (@as(anyerror, err)) {
                    error.RaftApplyWriterUnavailable, error.StorageOwnerAdmissionPending => null,
                    else => return rowPreDispatchError(replicaStorageAvailabilityError(err), work),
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
                    error.ProposalBudgetExhausted, error.ReadApplyBudgetExhausted => return rowPreDispatchError(error.StorageReadTemporarilyUnavailable, work),
                    error.ConfigurationSealed => return error.TopologyChanged,
                    else => return rowPreDispatchError(replicaStorageAvailabilityError(err), work),
                };
                // A policy check against a local receipt miss cannot decide
                // a remote winner. Confirm the absence after releasing the
                // routing guard, using this same bounded quorum repair loop.
                if (refused) |pending| {
                    if (pending.prefix == prefix) return pending.cause;
                    refused = null;
                }
                if (@import("builtin").is_test and work.identity != null) try self.beforeClientOrder();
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
                    try @import("statement_entry.zig").validateSqlLockRoute(checked, table, fence);
                    req.sql_lock = checked;
                }
                try ReplicatedTransactionAuthorizer.require(self.replicated_transaction_authorizer, lock_arena.allocator(), group, table, req, .{
                    .setting_admin = true,
                    .deadline_ns = fence.admission_deadline_ns,
                    .deadline_io = fence.admission_deadline_io,
                    .cancellation = cancellation,
                });
                // Hold the local structural admission only through the chosen
                // position. Local application may itself acquire storage gates.
                var encoded: []u8 = undefined;
                var dispatched = false;
                const proposed: anyerror!u64 = blk: {
                    const decision = fence.protocol == metadata.CatalogRouteFence.decision_protocol;
                    var routing: catalog.AuthoritativeTableRoutingSnapshot = undefined;
                    var admission = source.acquireProposalWithRouting(a, table, fence, deadline, cancellation, if (decision) .decision else .ordinary, &routing) catch |err|
                        return rowPreDispatchError(err, work);
                    defer admission.deinit();
                    defer routing.deinit(a);
                    if (work.identity) |identity| {
                        const receipts: LogReceipts = .{ .owner = self, .a = a, .identity = identity, .scope = .{ .routed = .{
                            .routing = &routing,
                            .fence = fence,
                            .rows = req,
                        } } };
                        if (receipts.recover(prefix) catch |err| switch (err) {
                            error.PrefixChanged => continue,
                            else => return err,
                        }) |_| return;
                    }
                    const online_merge = if (work.control) |private| private.* == .merge else false;
                    // admit() restricts these to an exact work-owned
                    // control without rows. Recheck the authoritative
                    // source transition immediately before ordering it.
                    const owned_split_control = req.split_transition != null or req.split_checkpoint != null;
                    const record = try self.checkRouting(table, fence, &routing, req, work.control, work.ordered_control != null or work.identity != null or owned_split_control);
                    if (work.identity) |identity| {
                        const refusal: ?anyerror = policy: {
                            if (!self.binding.native_first) {
                                @import("statement_entry.zig").MutationAttempt.validateFreshClient(a, identity.intent(), .routed(routing, req), record.schema_json, req) catch |err| break :policy err;
                            }
                            // A peer can initialize the log and reserve this
                            // identity after our empty-prefix observation.
                            if (identity.intent() != .rows and prefix == 0) break :policy error.GraphConstraintNotReady;
                            break :policy null;
                        };
                        if (refusal) |err| {
                            if (err == error.OutOfMemory) return err;
                            refused = .{ .prefix = prefix, .cause = err };
                            repair_prefix = true;
                            continue;
                        }
                    }
                    const reserve = work.identity != null and work.identity.?.intent() != .rows;
                    if (req.resolver_review) |command| {
                        const key = try command.ownerDocumentAlloc(a);
                        defer a.free(key);
                        try checkKey(&routing, fence, key);
                    }
                    if (req.group_source) |command| try checkGroupSourceKey(a, &routing, fence, command);
                    if (self.binding.native_first) {
                        if (!plainDocumentProfile(record, true) or !std.mem.eql(u8, record.indexes_json, "{}"))
                            return error.UnsupportedTableCommand;
                    } else if (self.max_local_batch > 1) {
                        const compatible = self.write_queue.supportsCoalescing(a, routing.snapshot.value.catalog_revision, record);
                        if (shared and !compatible) return error.IncompatibleQueuedRows;
                    }
                    if (work.control) |private| switch (private.*) {
                        .merge => |*merge| try self.checkMergeAuthority(fence, &routing, req, merge, deadline, cancellation),
                        .rewrite => |rewrite| try requireRewriteAuthority(a, rewrite, .{
                            .deadline_ns = deadline,
                            .deadline_io = source.catalog.budget(null).io,
                            .cancellation = cancellation,
                        }),
                    };
                    // An isolated FK install is authorized by the ordered
                    // fence. The serving writer it replaces may still be
                    // closed, so use the same preflight rule as Raft.
                    // The ordered index reducer checks its own phase and
                    // source fence, including after ordinary writes close.
                    const preflight_write = !reserve and work.ordered_control == null and
                        ((req.relational_topology == null and req.relational_index_owner_control == null) or runtime.needsDenseRepairWritePreflight(req));
                    var owner = self.preflightRows(a, req, fence, routing.snapshot.value, deadline, cancellation, preflight_write) catch |err|
                        return rowPreDispatchError(replicaStorageAvailabilityError(err), work);
                    defer if (owner) |*value| value.deinit(a);
                    if (work.ordered_control) |control| {
                        const descriptor = if (owner) |*value| value.view() else return error.ChangefeedCapabilityUnsupported;
                        try control.command.requireOwner(a, source.catalog, table, fence, descriptor, .{
                            .deadline_ns = deadline,
                            .deadline_io = source.catalog.budget(null).io,
                            .cancellation = cancellation,
                        });
                    }
                    if (work.index_root_generation) |expected| {
                        const descriptor = owner orelse return error.PrivateIndexRootRecoveryRequired;
                        const actual = try local.storage_db_root_signing_identity.attestedRootGeneration(descriptor.generation);
                        if (actual != expected) return error.PrivateIndexRootRecoveryRequired;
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
                                error.QuorumUnavailable, error.ProposalBudgetExhausted => return rowPreDispatchError(error.StorageReadTemporarilyUnavailable, work),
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
                    var topology_arena = std.heap.ArenaAllocator.init(a);
                    defer topology_arena.deinit();
                    const temp = topology_arena.allocator();
                    const split_integrity = if (req.relational_topology) |control|
                        if (control.fence.role == .split_source) control else null
                    else
                        null;
                    if (split_integrity) |control|
                        try self.requireSplitSourceIntegrityAuthority(temp, fence, control, deadline, cancellation);
                    const check_split = req.split_transition == null and req.split_checkpoint == null and split_integrity == null;
                    const batch_admission = if (check_split and !online_merge)
                        try projection.observeBatchAdmission(temp, group)
                    else
                        null;
                    const active = try projection.legacyBatchProtocolVersionForRequest(group);
                    if (active < row_protocol or !validActivatedWriteProtocol(active)) return error.UnsupportedRaftBatchProtocolVersion;
                    const required = work.required_protocol;
                    // Consult the local projection of the prefix that will
                    // authorize the slot. The receiver may copy into a wider
                    // physical range before metadata publishes it.
                    {
                        if (batch_admission) |state| {
                            if (state.split_active) return error.TopologyChanged;
                            if (state.split_finalized) try self.requirePublishedSourceRange(temp, &routing, null);
                        } else if (check_split) {
                            var split_control = try projection.observeSplitControl(temp, group);
                            defer split_control.deinit(temp);
                            if (split_control.state != null) return error.TopologyChanged;
                            try self.requireFinalizedSourceRange(temp, &routing, split_control);
                        }
                        if (!online_merge) {
                            const receiver_state = if (batch_admission) |state| receiver: {
                                if (state.merge_source_blocked) return error.TopologyChanged;
                                break :receiver state.merge_receiver;
                            } else receiver: {
                                if (try projection.currentMergeSourceState(temp, group)) |donor|
                                    if (donor.phase != .rolled_back) return error.TopologyChanged;
                                break :receiver try projection.currentMergeReceiverState(temp, group);
                            };
                            if (receiver_state) |receiver| {
                                const published = receiver.phase == .finalized and
                                    (receiver.cutover_qualified or mergeReceiverRoutePublished(&routing, fence, receiver));
                                if (req.transaction != null and receiver.phase == .accepting) {
                                    try self.requireOnlineMergeTransaction(temp, table, fence, receiver, req, deadline, cancellation);
                                } else if (!published) try merge_rows.requireRows(receiver, req);
                            }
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
                            if (command.kind == .prepare and observation.range_missing and observation.state == null and observation.terminal == null) {
                                const bounds = (owner orelse return error.TopologyChanged).initial_range orelse return error.TopologyChanged;
                                if (!std.mem.eql(u8, bounds.start, source_range.start_key) or
                                    !std.mem.eql(u8, bounds.end, source_range.end_key orelse "")) return error.TopologyChanged;
                            } else {
                                const projected = try projection.currentRange(temp, group);
                                const original_end = if (observation.state) |state| state.original_range_end else projected.end;
                                if (!std.mem.eql(u8, projected.start, source_range.start_key) or
                                    !std.mem.eql(u8, original_end, source_range.end_key orelse "")) return error.TopologyChanged;
                            }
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
                        // Baseline transaction and retirement controls can
                        // first arrive after a voter stops.
                        const sql_drop = if (req.relational_topology) |control| control.sql_drop_control else false;
                        const baseline_control = (req.transaction != null or req.sql_lock != null or sql_drop) and required <= baseline_decoder_version;
                        const backup_begin = if (req.relational_topology) |control|
                            control.fence.role == .backup_snapshot and control.action == .begin
                        else
                            false;
                        const readiness = if (backup_begin)
                            quorum.requireRecoveryDecoders(self.peer, required, .backup)
                        else if (baseline_control)
                            quorum.run(.admission, Peer.requireDecoderQuorum, .{ self.peer, required })
                        else
                            quorum.run(.admission, Peer.requireDecoderVersion, .{ self.peer, required });
                        readiness catch |err| switch (err) {
                            error.ApplicationDecoderUnavailable => {
                                // Backup preparation retries temporary storage refusals
                                // under the same fence. A missing voter decoder must
                                // instead unwind the cohort before the first freeze.
                                if (backup_begin) return error.ApplicationDecoderUnavailable;
                                return rowPreDispatchError(error.StorageReadTemporarilyUnavailable, work);
                            },
                            else => return err,
                        };
                        const activation = try @import("raft_batch.zig").encodeProtocolBarrier(a, table, required);
                        defer a.free(activation);
                        _ = quorum.run(.admission, Peer.submitSlotBoundAfter, .{ self.peer, prefix, random.int(u64), activation, random, self.max_rounds }) catch |err| switch (err) {
                            error.PrefixChanged => continue,
                            error.QuorumUnavailable, error.ProposalBudgetExhausted => return error.PreDispatchDecisionAdmissionUnavailable,
                            else => return err,
                        };
                        repair_prefix = true;
                        continue;
                    }
                    // Legacy log-only mounts share admission, prefix CAS,
                    // delivery and receipt replay with other queue entries.
                    // Reserve by reasserting the current decoder floor. No
                    // user row may be executed by a reservation.
                    encoded = if (reserve)
                        try @import("raft_batch.zig").encodeProtocolBarrier(a, table, active)
                    else if (work.ordered_control) |control|
                        try control.command.encode(a, table, if (owner) |*value| value.view() else return error.ChangefeedCapabilityUnsupported, active)
                    else
                        try self.encodeRows(a, req, active, if (owner) |*value| value.view() else null);
                    if (work.identity) |identity| {
                        const batch = encoded;
                        defer a.free(batch);
                        encoded = try request_identity.addToBatch(a, identity.intent().admittedDigest(identity.digest()), batch);
                    }
                    if (shared) self.peer.validateProposalSize(encoded.len) catch |err| {
                        a.free(encoded);
                        return err;
                    };
                    checkActive(source, fence, cancellation, deadline) catch |err| {
                        a.free(encoded);
                        return err;
                    };
                    proposal_wait.write_kind = .batch;
                    proposal_wait.write_position = .{ .group = group, .slot = prefix +| 1 };
                    break :blk switch (proposal) {
                        .slot, .anonymous => |nonce| proposal_wait.runTracked(.single_attempt_row, Peer.submitSlotBoundAfterUntil, .{
                            self.peer, prefix, nonce, encoded, random, self.max_rounds, proposal_wait.clock.deadline_ns,
                        }, &dispatched),
                        .windowed => |key| proposal_wait.runTracked(.row, Peer.submitWindowedAfter, .{
                            self.peer, prefix, key, encoded, random, self.max_rounds,
                        }, &dispatched),
                        .identified => |key| proposal_wait.runTracked(.row, Peer.submitAfter, .{
                            self.peer, prefix, key.id, encoded, random, self.max_rounds,
                        }, &dispatched),
                    };
                };
                defer a.free(encoded);
                if (may_have_effects) |flag| flag.* = dispatched;

                // Join the proposal and release structural admission before
                // checking the durable cursor. A late result never authorizes
                // choosing another position for this batch.
                var completed: ?@import("../common/replicated_write.zig").CommandResult = null;
                const index = proposed catch |err| switch (err) {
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
                    error.RequestExpired, error.RequestFromFuture, error.WrongRequestScope => return err,
                    else => interrupted: {
                        const attempted = prefix +| 1;
                        if (dispatched) {
                            if (work.proposal_receipt) |receipt| receipt.* = .{ .term = work.work_token.?.configuration, .index = attempted };
                            if (attempted > prefix) completed = work.completedRows(self.peer, self.sink, attempted, proposal, encoded);
                        }
                        if (completed == null) return unknownWriteOutcome(group, attempted, .submit, err);
                        break :interrupted attempted;
                    },
                };
                if (work.proposal_receipt) |receipt| receipt.* = .{ .term = work.work_token.?.configuration, .index = index };
                if (work.ordered_control) |control| control.receipt.* = .{ .term = self.peer.log.config.epoch, .index = index };
                if (req.sync_level == .propose) return;
                var writer_backoff: WriterBackoff = .{};
                const result = completed orelse receipt: {
                    while (true) {
                        self.peer.applyThrough(index, self.sink, self.max_entries) catch |err| {
                            const failure = switch (err) {
                                error.RaftApplyWriterUnavailable, error.StorageOwnerAdmissionPending => wait: {
                                    if (!shared) checkActive(source, fence, cancellation, deadline) catch |cause| break :wait cause;
                                    proposal_wait.yieldWriter(&writer_backoff) catch |cause| break :wait cause;
                                    continue;
                                },
                                else => err,
                            };
                            break :receipt work.completedRows(self.peer, self.sink, index, proposal, encoded) orelse
                                return unknownWriteOutcome(group, index, .apply, failure);
                        };
                        break;
                    }
                    // The owner retains the typed control outcome, including a
                    // durable rejection, under this exact command and position.
                    if (work.ordered_control != null) return;
                    break :receipt proposal.commandResult(self.peer, self.sink, index, encoded) catch |err| switch (err) {
                        error.RequestExpired => return err,
                        else => return unknownWriteOutcome(group, index, .result, err),
                    };
                };
                if (result.rejection) |rejection| {
                    if (result.primary_effect_absent and (self.binding.native_first or
                        (req.writes.len == 0 and req.deletes.len == 0 and rejection == error.IntentConflict)))
                    {
                        if (may_have_effects) |flag| flag.* = false;
                    }
                }
                _ = try result.requireSuccess();
                if (work.identity) |identity| try identity.receipts().complete(identity.intent().applied());
                return;
            }
        }

        fn rowPreDispatchError(err: anyerror, work: QueuedRows) anyerror {
            // Retrying an identified request may be recovering an earlier
            // outcome. This proof only authorizes replay of a fresh row batch.
            if (work.identity != null or work.work_token != null or !work.req.hasOnlyOrdinaryDocumentEffects()) return err;
            return @import("../replication/write_outcome.zig").preDispatchRoutingError(err, true);
        }

        fn preflightRows(self: *@This(), a: std.mem.Allocator, req: types.BatchRequest, fence: metadata.CatalogRouteFence, snapshot: metadata.CatalogRoutingSnapshot, deadline: u64, cancellation: types.CancellationToken, preflight_write: bool) !?KernelOwner.LoadedDescriptor {
            const table = self.binding.table;
            const source = &self.apply.write_source;
            const capabilities = source.catalog.vtable;
            const has_point = capabilities.linearizable_table_routing_snapshot != null or capabilities.table_routing_snapshot_with_budget != null;
            if (preflight_write and req.context_dependency == null and req.row_policy_publication == null and (!linked_storage or !has_point)) {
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
                const check_plan = req.artifact_publication != null and req.artifact_publication.?.requiresLocalPlan();
                if ((has_point or check_plan) and preflight_write and req.context_dependency == null and req.row_policy_publication == null) try owner_source.preflightReplicatedWrite(a, fence.route.group_id, table, &owner, req, .{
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
                try command.admitOrdered(time);
            } else if (req.split_transition == null and req.row_policy_publication == null and req.context_dependency == null and req.relational_index_owner_control == null and req.resolver_review == null and req.leann_record == null and !req.graph_endpoint_cleanup and ownedControlNamespace(req) == null and
                (req.replicationSourcePermit() == null or req.externalDecisionControlOwner() == null))
            {
                proposal.document_version_scheme = req.admittedDocumentVersionScheme(true);
            }
            return runtime.DataServer.encodeAdmittedTableBatch(a, self.binding.table, proposal, active, time, owner);
        }

        const SplitRead = struct {
            lease: KernelOwner.TransitionLease,
            identity: SplitReadIdentity,

            fn requirePrefix(pin: @This(), actual: Peer.AppliedPrefix) !void {
                const expected = pin.identity.prefix;
                if (actual.cut.index != expected.index or !std.meta.eql(actual.cut.hash, expected.hash) or
                    !std.meta.eql(try Activation.QuePaxaConfig.init(actual.config.epoch, actual.config.application, &actual.config.members), expected.config))
                    return error.PrefixChanged;
            }
        };

        // Bind the existing work snapshot to both native and projection
        // progress. The owner lease survives reconciliation and the copy
        // of this page, never an RPC to the destination. The final quorum
        // capture checks the exact prefix again under the work token.
        fn pinSplitRead(self: *Self, a: std.mem.Allocator, fence: metadata.CatalogRouteFence, quorum: ConsensusWait, record: transition_state.SplitTransitionRecord) !?SplitRead {
            const group = fence.route.group_id;
            const projection = self.apply.topology_apply_store orelse return error.StorageKernelOwnerUnavailable;
            if (fence.statement_timeline == null) {
                if ((try projection.observeMergeMembership(a, group)).installed()) return error.TopologyChanged;
                return null;
            }
            if (try runtime.DataServer.transitionHasCoordinatedConstraints(a, record.table_contract)) return error.UnsupportedTableCommand;
            const owner = self.apply.kernel_owner_source orelse return error.StorageKernelOwnerUnavailable;
            const table = self.binding.table;
            const remaining = quorum.clock.deadline_ns.? -| quorum.clock.nowNs();
            if (remaining == 0) return error.DeadlineExceeded;
            const until = owner.catalog.deadlineFrom(quorum.clock) orelse return error.DeadlineExceeded;
            var read = TableHost.StatementRead{
                .owner = owner,
                .table = table,
                .fence = fence,
                .descriptor = try owner.loadDescriptorWithDeadline(a, group, table, until),
                .participant = null,
                .cancellation = quorum.cancellation,
                .deadline_ns = @import("antfly_platform").time.monotonicNs() +| remaining,
            };
            defer read.descriptor.deinit(a);
            var lease = try owner.leaseStatementTransition(group, table, read.descriptor, read.deadline_ns, read.cancellation);
            errdefer lease.deinit();
            var prefix: Peer.AppliedPrefix = undefined;
            const cut = try captureMountedStatement(self, &read, &prefix);
            const proposal = try self.mountedTarget(a, &read, prefix);
            const digest = try proposal.admissionDigest(a);
            const projected = try projection.observeMergeMembership(a, group);
            const head = projected.statement_head orelse return error.MissingTimelineBaseline;
            const primary = cut.observed.progress;
            if (projected.applied_index != prefix.cut.index or !std.meta.eql(head.position, primary.progress.position)) return error.PrefixChanged;
            if (head.seal != null or primary.progress.seal != null or
                !std.meta.eql(projected.statement_target orelse return error.InvalidTimelineOwner, digest)) return error.InvalidTimelineOwner;
            return .{
                .lease = lease,
                .identity = .{
                    .prefix = .{
                        .config = try Activation.QuePaxaConfig.init(prefix.config.epoch, prefix.config.application, &prefix.config.members),
                        .index = prefix.cut.index,
                        .hash = prefix.cut.hash,
                    },
                    .primary_root = primary.binding.root,
                    .target = digest,
                },
            };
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
            if (self.binding.native_first or !self.publicServing()) return error.UnsupportedTableCommand;
            if (record.source_group_id != group or !std.mem.eql(u8, record.table_contract.table_name, table) or
                fence.route.group_id != group or fence.route.execution != .replicated or fence.table_id != self.binding.table_id or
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
            // This prefix-pinned split read has no graph mutation. The
            // transition, source range and work grant are checked below.
            _ = try self.checkRouting(table, fence, &routing, .{}, null, true);
            const source_range = try self.checkSplitAuthority(a, fence, &routing, command, deadline, context.cancellation, .{ .bootstrap = record.table_contract });
            var pinned = try self.pinSplitRead(a, fence, quorum, record);
            defer if (pinned) |*pin| pin.lease.deinit();
            const identity = if (pinned) |pin| pin.identity else null;
            const prefix = try quorum.run(.admission, ownedPredecessor, .{ self, token, random });
            if (cursor) |after| {
                if (after.index != prefix or !std.meta.eql(after.statement, identity)) return error.PrefixChanged;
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
            var reconciled = if (pinned) |*pin|
                try pin.lease.reconcile(projection, a, watermark, true)
            else
                try owner.reconcileDataRaftProjection(projection, a, group, table, watermark, true, 256, 2 * 1024 * 1024);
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
                pinned: ?*const SplitRead,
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
                    if (capture.pinned) |pin| try pin.requirePrefix(capture.work.prefix);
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
                .pinned = if (pinned) |*pin| pin else null,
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
            return .{ .statement = identity, .index = prefix, .handoff = handoff, .rows = rows };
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
            if (self.binding.native_first or !self.publicServing()) return error.UnsupportedTableCommand;
            if (record.source_group_id != group or fence.route.group_id != group or fence.route.execution != .replicated or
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
            // This prefix-pinned split read has no graph mutation. The
            // transition, source range and work grant are checked below.
            _ = try self.checkRouting(table, fence, &routing, .{}, null, true);
            const range = try self.checkSplitAuthority(a, fence, &routing, command, deadline, context.cancellation, .{ .replay = record.table_contract });
            var pinned = try self.pinSplitRead(a, fence, quorum, record);
            defer if (pinned) |*pin| pin.lease.deinit();
            const Capture = struct {
                work: WorkObservation,
                pinned: ?*const SplitRead,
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
                    if (capture.pinned) |pin| try pin.requirePrefix(capture.work.prefix);
                    if (!capture.token.equals(try mount.requireLocalWork(capture.work))) return error.ShardWorkChanged;
                    var observed = try store.observeSplitControl(capture.alloc, source_group);
                    defer observed.deinit(capture.alloc);
                    try validateSplitPageState(observed, capture.command, capture.range_end);
                    const ack = observed.acknowledgement orelse return error.SplitBootstrapIncomplete;
                    if (ack.transition_id != capture.command.transition_id or ack.attempt_epoch != capture.command.attempt_epoch or
                        ack.destination_group_id != capture.command.destination_group_id) return error.ConflictingSplitTransition;
                    const last = try SplitDeltaPage.upperBound(ack.delta_sequence, observed.delta_sequence, capture.through, index);
                    capture.page = .{
                        .after = ack.delta_sequence,
                        .through = last,
                        .deltas = if (ack.delta_sequence == last) .{ .items = &.{} } else try store.listSplitDeltasPage(capture.alloc, source_group, ack.delta_sequence, last, 64, 2 * 1024 * 1024),
                    };
                }
            };
            var capture: Capture = .{
                .work = .{ .mount = self },
                .pinned = if (pinned) |*pin| pin else null,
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

        fn requireSplitSourceIntegrityAuthority(
            self: *Self,
            a: std.mem.Allocator,
            fence: metadata.CatalogRouteFence,
            control: TopologyCommand,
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
            if (snapshot.peer_view or snapshot.planning_view or snapshot.status.metadata_group_id != fence.metadata_group_id or
                !std.meta.eql(snapshot.status.metadata_incarnation, fence.metadata_incarnation)) return error.TopologyChanged;
            const record = for (snapshot.split_transitions) |split| {
                if (split.transition_id == control.fence.transition_id and split.attempt_epoch == control.fence.attempt and
                    split.source_group_id == control.fence.owner_group_id and split.destination_group_id == control.fence.peer_group_id)
                    break split;
            } else return error.TopologyChanged;
            const contract = record.table_contract;
            const table = catalog.findTableByName(snapshot.tables, self.binding.table) orelse return error.TopologyChanged;
            if (contract.table_id != fence.table_id or table.table_id != fence.table_id or
                !std.mem.eql(u8, contract.table_name, table.name) or !std.mem.eql(u8, contract.schema_json, table.schema_json) or
                !std.mem.eql(u8, contract.read_schema_json, table.read_schema_json) or !std.mem.eql(u8, contract.indexes_json, table.indexes_json) or
                contract.source_identity.shard_id != fence.route.identity_namespace.shard_id or
                contract.source_identity.range_id != fence.route.range_id or
                !try runtime.DataServer.transitionHasCoordinatedConstraints(a, contract)) return error.TopologyChanged;
            const rolling_back = record.rollback_reason != null or record.phase == .rolling_back;
            const allowed = switch (control.action) {
                .begin => !rolling_back and record.phase == .prepare,
                .prune => !rolling_back and record.phase == .finalizing,
                .abort_transition => rolling_back and record.phase != .rolled_back and record.phase != .finalized,
                else => false,
            };
            if (!allowed) return error.TopologyChanged;
        }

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
            if (table.requires_statement_timeline != fence.requires_statement_timeline or !std.meta.eql(table.statement_timeline, fence.statement_timeline)) return error.TopologyChanged;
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
                _ = try runtime.DataServer.transitionHasCoordinatedConstraints(a, contract);
                const rolling_back = record.rollback_reason != null or record.phase == .rolling_back;
                // A timeline source cannot acknowledge new deltas once
                // metadata starts cutover. Stop before sending them.
                const replaying = if (fence.statement_timeline != null)
                    record.phase == .replay_deltas
                else
                    record.phase.allowsSplitReplay();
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

        fn requireOnlineMergeTransaction(
            self: *Self,
            a: std.mem.Allocator,
            table_name: []const u8,
            fence: metadata.CatalogRouteFence,
            receiver: local.storage_db_merge_state.State,
            req: types.BatchRequest,
            deadline: u64,
            cancellation: types.CancellationToken,
        ) !void {
            const authority = self.split_authority orelse return error.TopologyChanged;
            var snapshot = (try authority.linearizableSnapshot(.{
                .deadline_ns = deadline,
                .deadline_io = self.apply.write_source.catalog.budget(null).io,
                .cancellation = cancellation,
            })) orelse return error.CatalogRoutingUnavailable;
            defer authority.freeAdminSnapshot(&snapshot);
            if (snapshot.status.metadata_group_id != fence.metadata_group_id or
                !std.meta.eql(snapshot.status.metadata_incarnation, fence.metadata_incarnation) or
                receiver.receiver_group_id != fence.route.group_id) return error.TopologyChanged;
            const table = catalog.findTableByName(snapshot.tables, table_name) orelse return error.TopologyChanged;
            if (table.table_id != fence.table_id) return error.TopologyChanged;
            const admin = @import("../metadata/admin.zig");
            const ranges = try admin.listTableRanges(a, &snapshot, fence.table_id);
            defer admin.freeRangeRefs(a, ranges);
            if (catalog.sortedTransactionTopologyEpoch(table.*, ranges) != fence.topology_epoch) return error.TopologyChanged;

            const bounds = receiver.receiver_base_range;
            const range = for (ranges) |candidate| {
                if (candidate.group_id == receiver.receiver_group_id) break candidate;
            } else return error.TopologyChanged;
            if (!std.mem.eql(u8, range.start_key, bounds.start) or !std.mem.eql(u8, range.end_key orelse "", bounds.end) or
                table_manager.rangeDocIdentityShardId(range.*) != fence.route.identity_namespace.shard_id or
                table_manager.rangeDocIdentityRangeId(range.*) != fence.route.identity_namespace.range_id) return error.TopologyChanged;

            const record = for (snapshot.merge_transitions) |transition| {
                if (transition.transition_id == receiver.transition_id) break transition;
            } else return error.TopologyChanged;
            const online = record.online orelse return error.TopologyChanged;
            if (record.table_contract.table_id != fence.table_id or
                record.donor_group_id != receiver.donor_group_id or record.receiver_group_id != receiver.receiver_group_id or
                record.rollback_reason != null or online.scope.copy_attempt.order(receiver.copy_attempt) != .eq) return error.TopologyChanged;
            try online.validateRecord(record);
            const txn = req.transaction.?;
            if ((txn == .begin or txn == .prepare) and !catalog.onlineMergeAllowsTransactions(record))
                return error.TopologyChanged;

            for (req.writes) |row| try merge_rows.requireKey(bounds, row.key);
            for (req.transforms) |row| try merge_rows.requireKey(bounds, row.key);
            for (req.deletes) |key| try merge_rows.requireKey(bounds, key);
            for (req.predicates) |predicate| try merge_rows.requireKey(bounds, predicate.key);
        }

        fn mergeReceiverRoutePublished(routing: *const catalog.AuthoritativeTableRoutingSnapshot, fence: metadata.CatalogRouteFence, receiver: local.storage_db_merge_state.State) bool {
            const merged = receiver.merged_range orelse return false;
            if (receiver.receiver_group_id != fence.route.group_id) return false;
            // The committed local finalize and one authoritative catalog view
            // prove cutover. Check both public ranges even after the catalog
            // retires the merge record.
            var receiver_published = false;
            for (routing.ranges) |range| {
                if (range.group_id == receiver.donor_group_id) return false;
                if (range.group_id == receiver.receiver_group_id) {
                    receiver_published = std.meta.eql(routing.routeForRange(range), fence.route) and
                        std.mem.eql(u8, range.start_key, merged.start) and std.mem.eql(u8, range.end_key orelse "", merged.end);
                }
            }
            return receiver_published;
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
            const producer = if (req.dag_source_fence) |command|
                if (command.authority_handoff != null) command else null
            else
                null;
            const record = if (producer) |command|
                try merge_write.catalogProducerRecord(&snapshot, assigned, group, state.scope.fence.transition_id, command.namespace)
            else
                try merge_write.catalogRecord(&snapshot, assigned, group, state.scope.fence.transition_id);
            const actual = record.online orelse return error.OnlineMergeRevisionChanged;
            if (!state.eql(actual) or (record.rollback_reason != null) != merge.cancel)
                return error.OnlineMergeRevisionChanged;
            try actual.validateRecord(record);
            if (merge.cancel and @backingInt(state.phase) < @backingInt(@TypeOf(state.phase).cutover))
                return error.OnlineMergeRevisionChanged;
            try record.table_contract.validateForMerge(record.allow_doc_identity_reassignment);
            if (producer) |command| {
                const publication = command.authority_handoff.?;
                if (merge.cancel or !std.mem.eql(u8, record.table_contract.table_name, self.binding.table) or
                    !std.meta.eql(publication.manifests[0].cut.catalog_incarnation, assigned.metadata_incarnation) or
                    !std.meta.eql(command.namespace, local.storage_db_online_source_contract.namespaceBytes(.{
                        .table_id = fence.table_id,
                        .shard_id = fence.route.identity_namespace.shard_id,
                        .range_id = fence.route.identity_namespace.range_id,
                    }))) return error.TopologyChanged;
                return merge_write.validateProducerHandoff(actual, group, command.namespace, publication);
            }
            const expected = if (group == record.donor_group_id) state.scope.fence.namespace else state.scope.receiver_namespace;
            if (!std.mem.eql(u8, record.table_contract.table_name, self.binding.table) or expected.table_id != fence.table_id or
                expected.shard_id != fence.route.identity_namespace.shard_id or expected.range_id != fence.route.range_id)
                return error.IdentityNamespaceMismatch;
            const owner = for (routing.ranges) |range| {
                if (range.group_id == group and std.meta.eql(routing.routeForRange(range), fence.route)) break range;
            } else return error.TopologyChanged;
            if (group == record.receiver_group_id) {
                if (req.merge_checkpoint) |checkpoint| if (checkpoint.kind == .qualify_cutover) {
                    if (state.phase != .release or merge.cancel or !std.mem.eql(u8, owner.start_key, checkpoint.merged_start) or
                        !std.mem.eql(u8, owner.end_key orelse "", checkpoint.merged_end)) return error.TopologyChanged;
                    for (routing.ranges) |range| if (range.group_id == record.donor_group_id) return error.TopologyChanged;
                    return;
                };
                const donor = for (routing.ranges) |range| {
                    if (range.group_id != record.donor_group_id) continue;
                    if (table_manager.rangeDocIdentityShardId(range.*) != state.scope.fence.namespace.shard_id or
                        table_manager.rangeDocIdentityRangeId(range.*) != state.scope.fence.namespace.range_id) return error.IdentityNamespaceMismatch;
                    break range;
                } else return error.TopologyChanged;
                try merge_write.validateReceiverRange(req, donor, owner);
            }
        }

        fn checkRouting(self: *@This(), table: []const u8, fence: metadata.CatalogRouteFence, routing: *const catalog.AuthoritativeTableRoutingSnapshot, req: types.BatchRequest, control: ?*const merge_write.OrderedAdmission, has_ordered_control: bool) !*const table_manager.TableRecord {
            // A published restore keeps its physical namespace through
            // later routing changes, including splits and merges.
            if (self.binding.restore_binding) |binding| {
                const ns = fence.route.identity_namespace;
                try binding.requireNamespace(fence.route.group_id, fence.table_id, ns.shard_id, ns.range_id);
            }
            const online_merge = if (control) |private| private.* == .merge else false;
            const materialized_refresh = if (control) |private|
                private.* == .rewrite and private.rewrite.input.rewrite_donor.?.replacement_fence != null
            else
                false;
            const group = self.peer.log.config.group;
            const record = catalog.findTableByName(routing.snapshot.value.tables, table) orelse return error.TopologyChanged;
            // Ordered history controls have no graph effects. They still
            // require the current catalog binding and shard below.
            if (routing.has_dag and !has_ordered_control and !isDagActivationCommand(req) and req.leann_record == null and req.relational_generation_gc == null) {
                // New graph effects still require the transaction coordinator
                // or fenced publication. An authenticated merge copies effects
                // whose DAG authority already resides on the surviving shard.
                const enrolled_merge = if (control) |private|
                    private.* == .merge and private.merge.state.dag_enrollment != null
                else
                    false;
                if (!routing.coversKeyspace() or (!enrolled_merge and req.transaction == null and !isDagPublicationCommand(req)))
                    return error.UnsupportedTableCommand;
            }
            if (record.sql_persistence != null or (record.sql_materialized_view_id != null and !materialized_refresh) or
                record.storage.engine != .local or record.storage_migration != null) return error.UnsupportedTableCommand;
            try checkRouteScope(fence, routing);
            if (has_ordered_control or req.context_dependency != null or req.leann_record != null or req.graph_endpoint_cleanup or req.activate_range_tracking or ownedControlNamespace(req) != null or req.transaction != null or req.relational_topology != null or req.relational_generation_gc != null or req.relational_index_owner_control != null or (!online_merge and req.online_source != null) or req.sql_lock != null or req.row_policy_publication != null) {
                for (routing.ranges) |range| {
                    if (range.group_id == group and std.meta.eql(routing.routeForRange(range), fence.route)) break;
                } else return error.TopologyChanged;
            }
            // Cleanup keys address the shard's guarded internal retirement queue.
            if (!online_merge and req.context_dependency == null and !req.graph_endpoint_cleanup) try checkRowKeys(routing, fence, req);
            return record;
        }
    };
}

fn plainDocumentProfile(record: *const table_manager.TableRecord, require_empty_schema: bool) bool {
    const custom_schema = record.schema_json.len != 0 and
        (require_empty_schema or !std.mem.eql(u8, record.schema_json, local.api_local_tables.default_schema_json));
    return !custom_schema and record.read_schema_json.len == 0 and
        std.mem.eql(u8, record.replication_sources_json, "[]") and record.restore_backup_id.len == 0;
}

/// Plain full-text indexes derive per-document effects from the ordered row
/// commit. Unknown options may add work outside that commit and need individual
/// admission.
fn hasOnlyPlainFullText(a: std.mem.Allocator, indexes_json: []const u8) bool {
    if (std.mem.eql(u8, indexes_json, "{}")) return true;
    const Index = struct {
        name: []const u8,
        type: []const u8,
        _index_incarnation: ?u64 = null,
    };
    const parsed = record_reader.parseFromSlice(std.json.ArrayHashMap(Index), a, indexes_json, .{}) catch return false;
    defer parsed.deinit();
    for (parsed.value.map.keys(), parsed.value.map.values()) |name, index| {
        if (!std.mem.eql(u8, name, index.name) or !std.mem.eql(u8, index.type, "full_text") or index._index_incarnation == 0)
            return false;
    }
    return true;
}

// These checks use the catalog contract and queue logic without a physical DB.
const consumer_tests = if (@hasDecl(@import("antfly_source_root"), "implementation_tests_only") and
    @import("antfly_source_root").implementation_tests_only) struct {} else struct {
    test "QuePaxa successor work reasserts only the unsealed close at its exact parent cut" {
        const qp = @import("quepaxa");
        const Config = qp.ReplicaLog(1, @import("../storage/wal_runtime.zig").WAL).Config;
        const Time = local.storage_statement_timeline.Time;
        const realm: [32]u8 = @splat(9);
        const target: [32]u8 = @splat(6);
        const parent = qp.membership.Anchor{ .index = 19, .hash = @splat(12) };
        const prefix = struct { config: Config, cut: qp.membership.Anchor }{ .config = .{
            .group = 7,
            .node = 2,
            .application = 91,
            .members = .{2},
            .ordered_membership = true,
            .incarnation = realm,
            .epoch = 4,
            .parent = parent,
        }, .cut = parent };
        const prior = shard_work.Assignment{ .generation = 14, .configuration = 3, .claim = .{ .node = 1, .previous = 8, .context_ready = true } };
        try std.testing.expect(prior.token(prefix.config, 123) == null);
        const claim = shard_work.Claim{ .node = 2, .previous = prior.generation, .context_ready = prior.contextReady(4) };
        const native = TableHost.CloseObserver.Progress{
            .owner = .{ .lineage = @splat(2), .incarnation = @splat(4) },
            .position = .{ .term = 3, .index = 18 },
            .last = Time.tick(20),
            .closed = Time.tick(11),
        };
        const projected = @import("merge_membership_admission.zig").Observation{
            .applied_index = parent.index,
            .statement_head = .{ .position = native.position, .seal = null },
            .statement_target = target,
        };
        try std.testing.expectEqual(native.closed, try successorClaimClose(prefix, claim, realm, target, projected, native));
        var consecutive = native;
        consecutive.position = .{ .term = 2, .index = 17 };
        var older = projected;
        older.statement_head.?.position = consecutive.position;
        try std.testing.expectEqual(native.closed, try successorClaimClose(prefix, claim, realm, target, older, consecutive));
        consecutive.position.index -= 1;
        older.statement_head.?.position = consecutive.position;
        try std.testing.expectError(error.InvalidTimelinePosition, successorClaimClose(prefix, claim, realm, target, older, consecutive));
        const next = shard_work.Assignment{ .claim = claim, .generation = 20, .configuration = 4 };
        try std.testing.expectEqual(@as(u64, 2), next.token(prefix.config, 456).?.node);
        try std.testing.expectError(error.InvalidTimelineOwner, successorClaimClose(prefix, prior.claim, realm, target, projected, native));
        var stale = claim;
        stale.context_ready = true;
        try std.testing.expectError(error.InvalidTimelineOwner, successorClaimClose(prefix, stale, realm, target, projected, native));
        try std.testing.expectError(error.InvalidTimelineOwner, successorClaimClose(prefix, claim, @splat(8), target, projected, native));
        var changed = prefix;
        changed.cut.hash[0] ^= 1;
        try std.testing.expectError(error.PrefixChanged, successorClaimClose(changed, claim, realm, target, projected, native));
        changed = prefix;
        changed.cut.index += 1;
        try std.testing.expectError(error.PrefixChanged, successorClaimClose(changed, claim, realm, target, projected, native));
        changed = prefix;
        changed.config.epoch += 1;
        try std.testing.expectError(error.InvalidTimelinePosition, successorClaimClose(changed, claim, realm, target, projected, native));
        try std.testing.expectError(error.TopologyChanged, successorClaimClose(prefix, claim, realm, @splat(5), projected, native));
        var raw = projected;
        raw.statement_head.?.position.index -= 1;
        try std.testing.expectError(error.InvalidTimelinePosition, successorClaimClose(prefix, claim, realm, target, raw, native));
        var lag = native;
        lag.position.index -= 1;
        try std.testing.expectError(error.InvalidTimelinePosition, successorClaimClose(prefix, claim, realm, target, raw, lag));
        lag = native;
        lag.seal = .{ .plan = @splat(5), .bounds = @splat(6) };
        try std.testing.expectError(error.TopologyChanged, successorClaimClose(prefix, claim, realm, target, projected, lag));
        raw = projected;
        raw.statement_head.?.seal = lag.seal;
        try std.testing.expectError(error.TopologyChanged, successorClaimClose(prefix, claim, realm, target, raw, native));
    }

    test "QuePaxa accepts replicated initial parent loss only as a private generation control" {
        const admission = local.storage_db_relational_integrity_generation_admission;
        const transition: admission.Transition = .{
            .child_table_id = 7,
            .child_table_name = "private",
            .constraint_name = "fk",
            .expected_generation = null,
            .next_generation = @splat(2),
            .plan_id = @splat(1),
            .decision_digest = @splat(3),
        };
        var command: TopologyCommand = .{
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
        };
        try validateGenerationControl(command);
        try std.testing.expect(!TableHost.routedTopology(.{ .relational_topology = command }));
        try std.testing.expectError(error.InvalidBatchRequest, validateRetirementControl(.{ .relational_topology = command }));
        command.sql_drop_control = true;
        try std.testing.expectError(error.InvalidBatchRequest, validateGenerationControl(command));
    }

    test "QuePaxa slot admission distinguishes guarded vectors from catalog readers" {
        const t = std.testing;
        const Capability = struct {
            fn required(request: types.BatchRequest) u64 {
                const requirements = @import("batch_requirements.zig").BatchRequirements.init(request, 0, .none);
                return requiredWriteCapabilities(request, requirements.artifact_reader);
            }
        };
        try t.expectEqual(5, @popCount(linked_storage_capabilities));
        var statement: types.BatchRequest = .{ .context_dependency = .{ .carries_inherited_audience = true } };
        try t.expectEqual(0, Capability.required(statement));
        statement.context_dependency.?.carries_statement_audience = true;
        try t.expectEqual(context_capability | statement_audience_capability, Capability.required(statement));
        var req: types.BatchRequest = .{ .online_source = .{ .admit = .{ .scope = .{
            .fence = .{ .transition_id = 91, .attempt = 1, .admission_epoch = 1, .owner_group_id = 1, .peer_group_id = 2, .role = .merge_source, .namespace = .{ .table_id = 7, .shard_id = 1, .range_id = 700 }, .catalog_digest = @splat(8) },
            .receiver_namespace = .{ .table_id = 7, .shard_id = 2, .range_id = 701 },
            .consumer_epoch = 4,
            .copy_attempt = .{ .donor_term = 1, .sequence = 1 },
        } } } };
        try t.expectEqual(0, Capability.required(req));
        const admission = &req.online_source.?.admit;
        const inventory = local.storage_db_artifact_inventory;
        admission.ttl_sources = true;
        admission.context_audiences = true;
        admission.artifact_catalog = .{ .epoch = 1, .digest = @splat(2), .semantic_digest = @splat(3), .effect_protocol = inventory.multi_literal_protocol };
        // All three floors are valid guarded cuts, including catalogs that
        // predate rotating models. Only installation probes every voter.
        for ([_]u16{ inventory.multi_literal_protocol, inventory.model_rotation_protocol, inventory.ordered_repair_protocol }, [_]u64{ 0, model_rotation_capability, model_rotation_capability | ordered_repair_capability }) |floor, readers| {
            admission.artifact_catalog.?.effect_protocol = floor;
            admission.guarded_vectors = false;
            try req.online_source.?.validate();
            try t.expectEqual(readers, Capability.required(req));
            admission.guarded_vectors = true;
            try req.online_source.?.validate();
            try t.expectEqual(readers | guarded_vector_capability, Capability.required(req));
            const statements = context_capability | statement_audience_capability;
            try t.expectEqual(readers | guarded_vector_capability | statements, requiredWriteCapabilities(req, .statement_audience));

            const receiver: types.BatchRequest = .{ .merge_checkpoint = .{
                .kind = .begin_copy,
                .transition_id = admission.scope.fence.transition_id,
                .donor_group_id = 1,
                .receiver_group_id = 2,
                .receiver_base_start = "m",
                .receiver_base_end = "z",
                .merged_start = "a",
                .merged_end = "z",
                .page_source = .{
                    .namespace = admission.scope.fence.namespace,
                    .pin_digest = @splat(1),
                    .applied_index = 9,
                    .retention = .{ .epoch = 1, .after_sequence = 1 },
                    .artifact_catalog = admission.artifact_catalog,
                },
            } };
            try t.expectEqual(readers, Capability.required(receiver));
            try t.expectEqual(0, Capability.required(.{ .merge_page = .{
                .source = receiver.merge_checkpoint.?.page_source.?,
                .sequence = 1,
                .phase = .rows,
                .exhausted = false,
                .digest = @splat(0),
            } }));
            const key = local.storage_db_enrichment_context_dependency_store.publication_audience_prefix ++ "summary\x00\x00covered:v1:srv:7";
            try t.expectEqual(readers | statements, Capability.required(.{ .merge_page = .{
                .source = receiver.merge_checkpoint.?.page_source.?,
                .sequence = 2,
                .phase = .artifacts,
                .exhausted = false,
                .next = key,
                .context_audience_keys = &.{key},
                .digest = @splat(0),
            } }));
        }
    }

    test "OCR recovery catalog sets the QuePaxa decoder floor without DAG activation" {
        var req: types.BatchRequest = .{ .artifact_catalog = .{
            .namespace = @splat(1),
            .catalogs = .{},
            .binding = .{ .epoch = 1, .digest = @splat(2), .semantic_digest = @splat(3), .effect_protocol = local.storage_db_artifact_inventory.ocr_recovery_protocol },
        } };
        const a = std.testing.allocator;
        try std.testing.expect(!isDagActivationCommand(req));
        const requirements = runtime.DataServer.sharedBatchRequirements;
        try std.testing.expectEqual(protocol.batch_ocr_recovery_protocol_version, writeProtocol(req, (try requirements(a, req)).envelopeVersion()));
        req.artifact_catalog.?.binding.effect_protocol = local.storage_db_artifact_inventory.visual_description_protocol;
        try std.testing.expectEqual(protocol.batch_visual_description_protocol_version, writeProtocol(req, (try requirements(a, req)).envelopeVersion()));
        req.artifact_catalog.?.binding.effect_protocol = local.storage_db_artifact_inventory.caption_selection_protocol;
        try std.testing.expectEqual(protocol.batch_caption_selection_protocol_version, writeProtocol(req, (try requirements(a, req)).envelopeVersion()));
        req.artifact_catalog.?.binding.effect_protocol = local.storage_db_artifact_inventory.content_aware_ocr_protocol;
        try std.testing.expectEqual(protocol.batch_content_aware_ocr_protocol_version, writeProtocol(req, (try requirements(a, req)).envelopeVersion()));
    }

    test "QuePaxa coalesces document writes with uncustomized full-text indexes" {
        const a = std.testing.allocator;
        try std.testing.expect(hasOnlyPlainFullText(a, "{}"));
        try std.testing.expect(hasOnlyPlainFullText(a, local.api_local_tables.default_indexes_json));
        try std.testing.expect(hasOnlyPlainFullText(a,
            \\{"full_text_index_v0":{"name":"full_text_index_v0","type":"full_text","_index_incarnation":7},"another":{"name":"another","type":"full_text","_index_incarnation":8}}
        ));
        try std.testing.expect(!hasOnlyPlainFullText(a,
            \\{"another":{"name":"another","type":"full_text","field":"label","_index_incarnation":7}}
        ));
        try std.testing.expect(!hasOnlyPlainFullText(a,
            \\{"another":{"name":"another","type":"embeddings","_index_incarnation":7}}
        ));
        try std.testing.expect(!hasOnlyPlainFullText(a,
            \\{"another":{"name":"other","type":"full_text","_index_incarnation":7}}
        ));
    }

    test "QuePaxa rechecks write coalescing after a catalog revision changes" {
        var queue: WriteQueue = .{};
        var table: table_manager.TableRecord = .{ .table_id = 1, .name = "docs" };
        const a = std.testing.allocator;
        try std.testing.expect(queue.supportsCoalescing(a, 7, &table));
        table.indexes_json =
            \\{"another":{"name":"another","type":"full_text","field":"label","_index_incarnation":7}}
        ;
        try std.testing.expect(!queue.supportsCoalescing(a, 8, &table));
        table.indexes_json = "{}";
        try std.testing.expect(queue.supportsCoalescing(a, 9, &table));
    }
};
comptime {
    if (@import("builtin").is_test) _ = consumer_tests;
}

/// Keep competing local callers out of the optimistic predecessor path until
/// the current writer publishes its decision and required local result.
/// Remote proposers and recovery still arbitrate through consensus.
const WriteQueue = struct {
    mutex: std.Io.Mutex = .init,
    pending: std.DoublyLinkedList = .{},
    held: bool = false,
    /// Accessed only by the current queue owner.
    profile: ?struct { revision: u64, compatible: bool } = null,

    fn supportsCoalescing(self: *WriteQueue, a: std.mem.Allocator, revision: u64, record: *const table_manager.TableRecord) bool {
        if (self.profile) |cached| if (revision != 0 and cached.revision == revision) return cached.compatible;
        const compatible = plainDocumentProfile(record, false) and hasOnlyPlainFullText(a, record.indexes_json);
        self.profile = .{ .revision = revision, .compatible = compatible };
        return compatible;
    }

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

    fn submit(self: *WriteQueue, a: std.mem.Allocator, table: []const u8, first: QueuedRows, limit: usize, context: anytype, comptime submitRows: anytype) !void {
        const io = first.quorum.io;
        var batch = RowBatch.init(first);
        self.collect(io, &batch, @min(limit, RowBatch.capacity));
        if (batch.count == 0) return submitRows(context, a, table, first, null);

        // The owner borrowed other callers' work. Their deadlines bound
        // the shared submission even if this owner's task is canceled.
        const protection = io.swapCancelProtection(.blocked);
        defer _ = io.swapCancelProtection(protection);
        var may_have_effects = false;
        const shared = submitRows(context, a, table, batch.combined(), &may_have_effects);
        if (shared) |_| {
            for (batch.followers[0..batch.count]) |waiter| self.complete(io, waiter, null);
        } else |err| {
            if (may_have_effects or @as(anyerror, err) == error.RaftBatchWriteOutcomeUnknown) {
                // The shared failure is flattened for every waiter. Preserve
                // the original cause without logging table names or keys.
                if (admitUnknownWriteLog(.coalesced)) {
                    std.log.warn("QuePaxa write outcome unknown group_id={} phase=coalesced requests={} may_have_effects={} err={s}", .{
                        first.fence.route.group_id, batch.count + 1, may_have_effects, @errorName(err),
                    });
                }
                for (batch.followers[0..batch.count]) |waiter| self.complete(io, waiter, error.RaftBatchWriteOutcomeUnknown);
                return error.RaftBatchWriteOutcomeUnknown;
            }
            if (@as(anyerror, err) == error.HistoryFull) {
                // Only an undispatched batch or a certified refusal can
                // reach here. Splitting under pressure would put up to 32
                // more commands ahead of consumer acknowledgements.
                for (batch.followers[0..batch.count]) |waiter| self.complete(io, waiter, error.HistoryFull);
                return error.HistoryFull;
            }
            // Retry each original route and budget after a known
            // pre-dispatch failure or a durable rejection with no effects.
            const first_result = submitRows(context, a, table, first, null);
            for (batch.followers[0..batch.count]) |waiter| {
                const result = submitRows(context, a, table, waiter.work, null);
                self.complete(io, waiter, if (result) |_| null else |failure| failure);
            }
            return first_result;
        }
    }

    fn collect(self: *WriteQueue, io: std.Io, batch: *RowBatch, limit: usize) void {
        if (limit <= 1 or batch.first.singleKey() == null) return;
        if (self.profile) |cached| if (cached.revision != 0 and cached.revision == batch.first.fence.catalog_revision and !cached.compatible) return;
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

/// Authenticate the transport identity once. The request class selects
/// retention, never the shape or digest of the user's mutation.
pub const RequestKey = union(enum) {
    command: *types.mutation_admission.Submission,
    windowed: WindowedKey,

    pub fn routed(group: u64, identity: operation.ShardWriteIdentity, submission: ?*types.mutation_admission.Submission) !RequestKey {
        if (identity.group != group) return error.TopologyChanged;
        if (identity.id == 0) return error.InvalidRequestIdentity;
        if (identity.windowed_incarnation) |incarnation| {
            if (submission != null) return error.InvalidRequestIdentity;
            return .{ .windowed = .{ .group = group, .incarnation = incarnation, .request = identity.id } };
        }
        const command = submission orelse return error.InvalidRequestIdentity;
        if (command.id != identity.id or command.result != null) return error.InvalidRequestIdentity;
        return .{ .command = command };
    }

    pub fn bind(self: RequestKey, a: std.mem.Allocator, group: u64, table: []const u8, rows: types.BatchRequest) !RequestIdentity {
        const Identified = @import("statement_entry.zig").Identified;
        return switch (self) {
            .command => |command| .{ .command = try Identified.bind(a, group, table, rows, command) },
            .windowed => |key| .{ .windowed = .{ .key = key, .digest = try local.api_internal_batch.identifiedFingerprint(a, table, rows) } },
        };
    }
};

pub const RequestIdentity = union(enum) {
    command: @import("statement_entry.zig").Identified,
    windowed: struct { key: WindowedKey, digest: request_identity.Digest },

    pub fn durable(self: RequestIdentity) ?@import("statement_entry.zig").Identified {
        return if (self == .command) self.command else null;
    }

    fn proposal(self: RequestIdentity) TableProposal {
        return switch (self) {
            .command => |client| .{ .identified = client.submission },
            .windowed => |window| .{ .windowed = window.key },
        };
    }
    fn digest(self: RequestIdentity) request_identity.Digest {
        return if (self == .command) self.command.receipt.digest else self.windowed.digest;
    }

    fn intent(self: RequestIdentity) types.mutation_admission.Intent {
        return if (self == .command) self.command.submission.intent else .rows;
    }

    fn receipts(self: RequestIdentity) types.mutation_admission.ReceiptResolver {
        return switch (self) {
            .command => |client| client.receipts(),
            .windowed => |key| .{ .submission = null, .fingerprint = key.digest },
        };
    }
};

const QueuedRows = struct {
    table: []const u8 = "",
    // Carry admission through retries. A second command classifier here can
    // silently lose a decoder requirement before protocol activation.
    required_protocol: u16,
    req: types.BatchRequest,
    fence: metadata.CatalogRouteFence,
    deadline: u64,
    quorum: ConsensusWait,
    work_token: ?WorkToken = null,
    proposal_receipt: ?*types.OrderedApplyReceipt = null,
    identity: ?RequestIdentity = null,
    control: ?*const merge_write.OrderedAdmission = null,
    index_root_generation: ?u64 = null,
    ordered_control: ?MountedControl = null,

    fn hasPrivateAuthority(self: *const QueuedRows) bool {
        return self.work_token != null or self.proposal_receipt != null or self.control != null or
            self.ordered_control != null or self.index_root_generation != null;
    }

    fn unkeyedProposal(self: *const QueuedRows, nonce: u64) TableProposal {
        std.debug.assert(self.identity == null);
        if (self.hasPrivateAuthority() or !self.req.hasOnlyOrdinaryDocumentEffects()) return .{ .slot = nonce };
        return .{ .anonymous = nonce };
    }

    // Called after dispatch only. Work and ordered controls have
    // separate publication and receipt contracts. An anonymous caller
    // can confirm only the slot-bound document batch it actually sent.
    fn completedRows(
        self: *const QueuedRows,
        peer: anytype,
        sink: anytype,
        index: u64,
        proposal: TableProposal,
        encoded: []const u8,
    ) ?@import("../common/replicated_write.zig").CommandResult {
        if (self.req.sync_level == .propose or self.hasPrivateAuthority()) return null;
        return switch (proposal) {
            .slot => null,
            .anonymous => |nonce| if (self.identity == null) completedSlot(peer, sink, index, nonce, encoded) else null,
            .identified, .windowed => proposal.completedRows(peer, sink, null, index, encoded),
        };
    }

    fn singleKey(self: QueuedRows) ?[]const u8 {
        const req = self.req;
        const fence = self.fence;
        if (self.identity != null or self.work_token != null or self.ordered_control != null or req.sql_lock != null or req.transaction != null or req.relational_topology != null or req.sync_level != .write or req.timestamp_ns != 0 or req.commit_requires != null or
            req.row_policy_principal_proof.len != 0 or req.row_policy_database.len != 0 or req.row_policy_admitted_at_seconds != 0 or
            self.quorum.cancellation.check_fn != null or fence.admission_cancellation.check_fn != null or
            fence.admission_decision != null or fence.admission_delivered_projection or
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

    // Storage resolves each transform against the previous postimage in
    // array order. Keep the full operations (including writer-specific
    // increments and labels), never combine deltas or reorder by field.
    fn chainableCounter(self: QueuedRows) bool {
        if (self.req.transforms.len != 1 or self.control != null or self.proposal_receipt != null or self.index_root_generation != null) return false;
        const transform = self.req.transforms[0];
        if (transform.upsert) return false;
        var increments = false;
        for (transform.operations) |op| {
            // Match the storage transform path syntax. A JSON root prefix
            // does not turn a top-level counter into a nested mutation.
            const path = if (std.mem.startsWith(u8, op.path, "$.")) op.path[2..] else op.path;
            if (op.value_json == null or path.len == 0 or path[0] == '_' or path[0] == '$' or std.mem.indexOfAny(u8, path, ".[]") != null) return false;
            switch (op.op) {
                .inc => increments = true,
                .set => {},
                else => return false,
            }
        }
        return increments;
    }

    fn matches(self: QueuedRows, other: QueuedRows) bool {
        const a = self.fence;
        const b = other.fence;
        return std.mem.eql(u8, self.table, other.table) and
            a.requires_statement_timeline == b.requires_statement_timeline and
            std.meta.eql(a.statement_timeline, b.statement_timeline) and
            self.req.source_producer == other.req.source_producer and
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
        for (self.keys[0 .. self.count + 1], 0..) |existing, i| {
            if (!std.mem.eql(u8, key, existing)) continue;
            // All later occurrences already passed this check against the
            // first. Writes and deletes occupy separate arrays and would
            // otherwise silently reorder requests for the same document.
            const prior = if (i == 0) self.first else self.followers[i - 1].work;
            if (!prior.chainableCounter() or !candidate.work.chainableCounter()) return false;
            break;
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
            work.required_protocol = @max(work.required_protocol, next.required_protocol);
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

test "QuePaxa coalesces ordered counter transforms without crossing a same-key barrier" {
    const io = std.testing.io;
    const first: QueuedRows = .{
        .required_protocol = row_protocol,
        .req = .{ .transforms = &.{.{ .key = "hot", .operations = &.{
            .{ .op = .inc, .path = "count", .value_json = "1" },
            .{ .op = .set, .path = "writer", .value_json = "1" },
        } }}, .sync_level = .write },
        .fence = .{ .metadata_group_id = 1, .catalog_revision = 2, .table_id = 3, .topology_epoch = 4, .route = .{
            .group_id = 5,
            .range_id = 6,
            .identity_namespace = .{ .table_id = 3, .shard_id = 5, .range_id = 6 },
        } },
        .deadline = 100,
        .quorum = .{ .io = io, .clock = catalog.RoutingBudget.initIo(100, io), .cancellation = .none },
    };
    var next: WriteQueue.Waiter = .{ .work = first };
    next.work.req.transforms = &.{.{ .key = "hot", .operations = &.{
        .{ .op = .inc, .path = "$.count", .value_json = "2" },
        .{ .op = .set, .path = "writer", .value_json = "2" },
    } }};
    var batch = RowBatch.init(first);
    try std.testing.expect(batch.tryAppend(&next));
    var third: WriteQueue.Waiter = .{ .work = first };
    try std.testing.expect(batch.tryAppend(&third));
    const ordered = batch.combined().req.transforms;
    try std.testing.expectEqual(@as(usize, 3), ordered.len);
    for (ordered, [_][]const u8{ "1", "2", "1" }) |transform, expected| {
        try std.testing.expectEqualStrings("hot", transform.key);
        try std.testing.expectEqualStrings(expected, transform.operations[0].value_json.?);
        try std.testing.expectEqualStrings(expected, transform.operations[1].value_json.?);
    }
    var blocked: WriteQueue.Waiter = .{ .work = first };
    blocked.work.req.transforms = &.{};
    blocked.work.req.deletes = &.{"hot"};
    try std.testing.expect(!batch.tryAppend(&blocked));
    blocked.work.req = .{ .writes = &.{.{ .key = "hot", .value = "{}" }}, .sync_level = .write };
    try std.testing.expect(!batch.tryAppend(&blocked));
    var reversed = RowBatch.init(blocked.work);
    try std.testing.expect(!reversed.tryAppend(&next));
    blocked.work.req = first.req;
    blocked.work.req.transforms = &.{.{ .key = "hot", .operations = ordered[0].operations, .upsert = true }};
    try std.testing.expect(!batch.tryAppend(&blocked));
    blocked.work.req.transforms = &.{.{ .key = "hot", .operations = &.{.{ .op = .inc, .path = "_edges.x", .value_json = "1" }} }};
    try std.testing.expect(!batch.tryAppend(&blocked));
    for ([_][]const u8{ "$", "$.", "$._private", "$.nested.counter", "$.values[0]" }) |path| {
        blocked.work.req.transforms = &.{.{ .key = "hot", .operations = &.{.{ .op = .inc, .path = path, .value_json = "1" }} }};
        try std.testing.expect(!batch.tryAppend(&blocked));
    }
    blocked.work.req = first.req;
    blocked.work.fence.catalog_revision += 1;
    try std.testing.expect(!batch.tryAppend(&blocked));
}

// Split validation continues the same quorum operation. Translate only
// the remaining time into the catalog clock and keep cancellation active.
fn captureFinalizedSplitRouting(alloc: std.mem.Allocator, source: catalog.CatalogSource, table: []const u8, clock: catalog.RoutingBudget, cancellation: types.CancellationToken) !catalog.AuthoritativeTableRoutingSnapshot {
    const budget = source.requestBudget(.{ .deadline_ns = clock.deadline_ns, .deadline_io = clock.io, .cancellation = cancellation });
    return (try catalog.captureTableRouting(alloc, source, table, budget, true)) orelse error.TopologyChanged;
}

test "QuePaxa mounted split serves only completed deltas from the applied prefix" {
    const bound = SplitDeltaPage.upperBound;
    try std.testing.expectError(error.PrefixChanged, bound(35, 38, null, 37));
    try std.testing.expectError(error.PrefixChanged, bound(35, 38, 38, 37));
    try std.testing.expectEqual(@as(u64, 37), try bound(35, 38, 37, 37));
    try std.testing.expectEqual(@as(u64, 38), try bound(35, 38, null, 38));
    try std.testing.expectError(error.PrefixChanged, bound(35, 38, 39, 39));
    try std.testing.expectError(error.PrefixChanged, bound(35, 38, 34, 38));
}

test "QuePaxa mounted split only lets an alternate voter release an existing grant" {
    const testing = std.testing;
    const route = Activation.Range{
        .group = 8,
        .shard = 4,
        .range = 5,
        .bounds = @splat(6),
        .primary_root = 11,
        .placement = .{ .node = 1, .store = 2, .replica = 1, .version = 3, .root = 7 },
        .quepaxa = try Activation.QuePaxaConfig.init(2, 42, &.{ 1, 2, 3 }),
    };
    var alternate = route;
    alternate.placement = .{ .node = 2, .store = 3, .replica = 2, .version = 3, .root = 8 };
    alternate.primary_root = 12;
    const base: [32]u8 = @splat(7);
    try testing.expect(try splitParentChallenge(route, route, false, null) == null);
    try testing.expectError(error.StatementPlacementChanged, splitParentChallenge(route, alternate, false, null));
    try testing.expectError(error.StatementPlacementChanged, splitParentChallenge(route, alternate, true, base));
    const grant = (try splitParentChallenge(route, alternate, false, base)).?;
    try testing.expect(!std.meta.eql(base, grant));
    try testing.expect(!std.meta.eql(grant, (try splitParentChallenge(route, alternate, false, @as([32]u8, @splat(8)))).?));
    alternate.primary_root = route.primary_root;
    try testing.expectError(error.InvalidTimelineOwner, splitParentChallenge(route, alternate, false, base));
    alternate.primary_root = 12;
    alternate.quepaxa = try Activation.QuePaxaConfig.init(3, 42, &.{ 1, 2, 3 });
    try testing.expectError(error.InvalidTimelineOwner, splitParentChallenge(route, alternate, false, base));
}

test "QuePaxa mounted split cutover separates legacy finalization from the exact statement decision" {
    const testing = std.testing;
    const cut = split_cutover.Cut{ .index = 19, .digest = @splat(13) };
    const decision = "SSD2-authoritative-command";
    const id = Activation.Split.Publication.identity(decision);
    try checkSplitCutoverGrant(.finalizing, null, null, null);
    try checkSplitCutoverGrant(.finalizing, cut, null, null);
    try checkSplitCutoverGrant(.cutover_pending, cut, id, decision);
    try testing.expectError(error.TopologyChanged, checkSplitCutoverGrant(.finalizing, cut, id, decision));
    try testing.expectError(error.TopologyChanged, checkSplitCutoverGrant(.cutover_pending, cut, null, null));
    try testing.expectError(error.TopologyChanged, checkSplitCutoverGrant(.cutover_pending, null, id, decision));
    try testing.expectError(error.TopologyChanged, checkSplitCutoverGrant(.cutover_pending, cut, id, "SSD2-another-command"));
    try testing.expectError(error.TopologyChanged, checkSplitCutoverGrant(.cutover_pending, cut, Activation.Split.Publication.identity("SSD1"), "SSD1"));
    try testing.expectError(error.TopologyChanged, checkSplitCutoverGrant(.rolling_back, cut, id, decision));
    const config = try Activation.QuePaxaConfig.init(2, 42, &.{ 1, 2, 3 });
    var executed = Activation.QuePaxaPrefix{ .config = config, .index = cut.index, .hash = cut.digest };
    try checkExecutedSplitCut(cut, config, executed);
    executed.index += 1;
    try testing.expectError(error.PrefixChanged, checkExecutedSplitCut(cut, config, executed));
    executed.index = cut.index;
    executed.hash[0] ^= 1;
    try testing.expectError(error.PrefixChanged, checkExecutedSplitCut(cut, config, executed));
    executed.hash = cut.digest;
    executed.config = try Activation.QuePaxaConfig.init(2, 42, &.{ 1, 3, 2 });
    try testing.expectError(error.PrefixChanged, checkExecutedSplitCut(cut, config, executed));
}

test "QuePaxa mounted finalized split validation keeps the quorum deadline and cancellation" {
    const Fixture = struct {
        calls: usize = 0,
        stop: std.atomic.Value(bool) = .init(false),
        deadline: u64,

        fn admin(_: *anyopaque) !metadata.AdminSnapshot {
            return error.UnexpectedAdminRead;
        }

        fn freeAdmin(_: *anyopaque, _: *metadata.AdminSnapshot) void {}
        fn freeRouting(_: *anyopaque, _: *metadata.CatalogRoutingSnapshot) void {}

        fn capture(ptr: *anyopaque, table: []const u8, budget: catalog.RoutingBudget, authoritative: bool) !metadata.CatalogRoutingSnapshot {
            const state: *@This() = @ptrCast(@alignCast(ptr));
            state.calls += 1;
            try std.testing.expect(authoritative);
            try std.testing.expectEqualStrings("docs", table);
            try std.testing.expectEqual(@as(?u64, state.deadline), budget.deadline_ns);
            state.stop.store(true, .release);
            try budget.checkpoint();
            return error.TestUnexpectedResult;
        }
    };
    var fixture = Fixture{ .deadline = std.math.maxInt(u64) - 1 };
    const source = catalog.CatalogSource{ .ptr = &fixture, .vtable = &.{
        .admin_snapshot = Fixture.admin,
        .free_admin_snapshot = Fixture.freeAdmin,
        .table_routing_snapshot_with_budget = Fixture.capture,
        .free_routing_snapshot = Fixture.freeRouting,
    } };
    try std.testing.expectError(error.CatalogRoutingSnapshotTimeout, captureFinalizedSplitRouting(std.testing.allocator, source, "docs", .{ .deadline_ns = 0 }, .none));
    try std.testing.expectEqual(0, fixture.calls);
    try std.testing.expectError(error.Canceled, captureFinalizedSplitRouting(std.testing.allocator, source, "docs", .{ .deadline_ns = fixture.deadline }, .fromAtomic(&fixture.stop)));
    try std.testing.expectEqual(1, fixture.calls);
}

test "QuePaxa mounted baseline rechecks the prepared owner on every new cut" {
    const route = Activation.Range{
        .group = 8,
        .shard = 4,
        .range = 5,
        .bounds = @splat(6),
        .primary_root = 11,
        .placement = .{ .node = 1, .store = 2, .replica = 1, .version = 3, .root = 7 },
        .quepaxa = try Activation.QuePaxaConfig.init(2, 42, &.{ 1, 2, 3 }),
    };
    const observed = TableHost.BaselineCut{
        .placement = route.placement,
        .primary_root = route.primary_root,
        .config = route.quepaxa.?,
        .authority = .{ .drain = @splat(8) },
        .enrollment = @splat(9),
        .index = 23,
        .hash = @splat(10),
        .predecessor = 22,
        .batch_protocol = protocol.statement_version,
        .mount_generation = 4,
    };
    try observed.requirePreparedOwner(route);
    for (0..6) |change| {
        var next = observed;
        switch (change) {
            0 => next.primary_root += 1,
            1 => next.placement.root += 1,
            2 => next.placement.version += 1,
            3 => next.config.epoch += 1,
            4 => next.config.application += 1,
            5 => next.config.roster[0] ^= 1,
            else => unreachable,
        }
        try std.testing.expectError(error.InvalidTimelineOwner, next.requirePreparedOwner(route));
    }
    var other = route;
    other.quepaxa = null;
    try std.testing.expectError(error.InvalidTimelineOwner, observed.requirePreparedOwner(other));
}

test "QuePaxa mounted control admission binds a captured prefix to the pinned host generation" {
    const Admission = @import("statement_close.zig").Admission;
    const realm: [32]u8 = @splat('a');
    const timeline = try local.common_topology_records.TableRecord.StatementTimeline.derive(realm, 1, 3);
    var cut = TableHost.StatementCut{
        .proof = .{ .applied_index = 19, .quepaxa = .{ .incarnation = realm, .configuration = 4, .prefix = @splat(12) } },
        .observed = undefined,
    };
    try std.testing.expectError(error.InvalidTimelinePosition, Admission.atPrefix(2, timeline, cut.proof));
    try std.testing.expectError(error.InvalidTimelinePosition, cut.bindMount(0));
    try cut.bindMount(73);
    const admitted = try Admission.atPrefix(2, timeline, cut.proof);
    try std.testing.expectEqual(@as(u64, 73), admitted.mounted.?.mount_generation);
    try std.testing.expectEqual(@as(u64, 4), admitted.mounted.?.configuration);
    try std.testing.expectEqual(@as(u64, 19), admitted.completed);
    try std.testing.expectError(error.PrefixChanged, cut.bindMount(74));
    try std.testing.expectEqualDeep(admitted.mounted, cut.proof.quepaxa);
}

test "QuePaxa mounted delivered projection reuses only the unchanged unsplit quorum cut" {
    const Proof = ReadSafetyBarrier.FrozenProof;
    const Fixture = struct {
        const Raw = @import("merge_membership_admission.zig").Observation;
        projected: Raw = .{
            .applied_index = 19,
            .statement_head = .{ .position = .{ .index = 19, .term = 4 }, .seal = null },
            .statement_target = @as([32]u8, @splat(6)),
        },
        split: enum { pristine, busy, active, finalized } = .pristine,
        current: Proof = .{ .applied_index = 19, .quepaxa = .{
            .incarnation = @splat(9),
            .configuration = 4,
            .mount_generation = 5,
            .prefix = @splat(12),
        } },
        local_checks: u32 = 0,
        quorum_checks: u32 = 0,

        pub fn observeMergeMembership(self: *@This(), _: std.mem.Allocator, _: u64) !Raw {
            return self.projected;
        }
        pub fn observeSplitControl(self: *@This(), a: std.mem.Allocator, _: u64) !projection_wire.SplitControlObservation {
            return switch (self.split) {
                .pristine => .{ .range_missing = true },
                .busy => error.RaftApplyWriterUnavailable,
                .active => .{ .delta_sequence = 17 },
                .finalized => .{ .terminal = .{
                    .transition_id = 1,
                    .attempt_epoch = 1,
                    .destination_group_id = 8,
                    .split_key = try a.dupe(u8, "m"),
                    .outcome = .finalized,
                } },
            };
        }
        fn waitUnused(_: *anyopaque, _: u64, _: []const u8) !void {
            return error.UnexpectedRead;
        }
        fn recapture(ptr: *anyopaque, _: u64) !?Proof {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.local_checks += 1;
            return self.current;
        }
        fn full(ptr: *anyopaque, _: u64, _: Proof, _: ?u64, _: types.CancellationToken) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.quorum_checks += 1;
            return error.TopologyChanged;
        }
    };
    var fixture: Fixture = .{};
    const barrier: ReadSafetyBarrier = .{ .ptr = &fixture, .vtable = &.{
        .wait_read_safe = Fixture.waitUnused,
        .try_capture_frozen = Fixture.recapture,
        .validate_frozen = Fixture.full,
    } };
    const a = std.testing.allocator;
    const proof = fixture.current;
    const deadline = std.math.maxInt(u64);
    const target: [32]u8 = @splat(6);
    const cert = TableHost.DeliveryProof.atCheckpoint(&fixture, a, 7, 42, proof, target).?;
    try std.testing.expectEqual(TableHost.DeliveryValidation.local_prefix, try TableHost.validateDelivery(barrier, 7, proof, 42, cert, deadline, .none));
    try std.testing.expectEqual(1, fixture.local_checks);
    try std.testing.expectEqual(0, fixture.quorum_checks);
    // The original quorum remains valid only for this precise prefix.
    for (0..4) |change| {
        fixture.current = proof;
        switch (change) {
            0 => fixture.current.applied_index += 1,
            1 => fixture.current.quepaxa.?.mount_generation += 1,
            2 => fixture.current.quepaxa.?.configuration += 1,
            else => fixture.current.quepaxa.?.prefix[0] ^= 1,
        }
        try std.testing.expectError(error.TopologyChanged, TableHost.validateDelivery(barrier, 7, proof, 42, cert, deadline, .none));
    }
    fixture.current = proof;
    try std.testing.expectError(error.TopologyChanged, TableHost.validateDelivery(barrier, 7, proof, 43, cert, deadline, .none));
    inline for (.{ .busy, .active, .finalized }) |state| {
        fixture.split = state;
        const absent = TableHost.DeliveryProof.atCheckpoint(&fixture, a, 7, 42, proof, target);
        try std.testing.expect(absent == null);
        try std.testing.expectError(error.TopologyChanged, TableHost.validateDelivery(barrier, 7, proof, 42, absent, deadline, .none));
    }
    fixture.split = .pristine;
    try std.testing.expect(TableHost.DeliveryProof.atCheckpoint(&fixture, a, 7, 42, proof, @splat(5)) == null);
    fixture.projected.applied_index += 1;
    try std.testing.expect(TableHost.DeliveryProof.atCheckpoint(&fixture, a, 7, 42, proof, target) == null);
    fixture.projected = .{};
    try std.testing.expect(TableHost.DeliveryProof.atCheckpoint(&fixture, a, 7, 42, proof, target) == null);
    var cancelled = std.atomic.Value(bool).init(true);
    try std.testing.expectError(error.Canceled, TableHost.validateDelivery(barrier, 7, proof, 42, cert, deadline, .fromAtomic(&cancelled)));
    try std.testing.expectError(error.DeadlineExceeded, TableHost.validateDelivery(barrier, 7, proof, 42, cert, 0, .none));
    try std.testing.expectEqual(5, fixture.local_checks);
    try std.testing.expectEqual(8, fixture.quorum_checks);
}

fn scheduledCloseMayWarm(held: @import("merge_membership_admission.zig").Observation, target: [32]u8) bool {
    return held.installed() and !held.isSealed() and
        std.meta.eql(held.statement_target orelse return false, target);
}

test "QuePaxa statement queue scheduled closes defer warming sealed or superseded mounts" {
    const Observation = @import("merge_membership_admission.zig").Observation;
    const target: [32]u8 = @splat(1);
    var held = Observation{ .applied_index = 17 };
    try std.testing.expect(!scheduledCloseMayWarm(held, target));
    held.statement_head = .{ .position = .{ .term = 2, .index = 15 }, .seal = null };
    try std.testing.expect(!scheduledCloseMayWarm(held, target));
    held.statement_target = target;
    try std.testing.expect(scheduledCloseMayWarm(held, target));
    try std.testing.expect(!scheduledCloseMayWarm(held, @splat(2)));
    held.statement_head.?.seal = .{ .plan = @splat(3), .bounds = @splat(4) };
    try std.testing.expect(!scheduledCloseMayWarm(held, target));
}

test "QuePaxa statement queue allows retry only before a fresh row can have effects" {
    const result = @import("../replication/write_outcome.zig");
    var row: TableHost.RowAttempt = .{ .shared_effects = null };
    const failures = [_]anyerror{ error.Timeout, error.DeadlineExceeded, error.CatalogRoutingSnapshotTimeout, error.StorageReadTemporarilyUnavailable, error.ConnectionResetByPeer };
    for (failures) |err| {
        const refusal = row.failure(err);
        try std.testing.expectEqual(error.PreDispatchDecisionAdmissionUnavailable, refusal);
        try std.testing.expect(result.batchFailure(refusal).mayResubmit());
    }
    try std.testing.expectEqual(error.RaftBatchWriteOutcomeUnknown, row.failure(error.RaftBatchWriteOutcomeUnknown));
    row.noteSubmission();
    for (failures) |err| {
        const lost = row.failure(err);
        try std.testing.expectEqual(error.RaftBatchWriteOutcomeUnknown, lost);
        try std.testing.expect(!result.batchFailure(lost).mayResubmit());
    }
    try std.testing.expectEqual(error.RaftBatchWriteOutcomeUnknown, row.failure(error.Canceled));
    try std.testing.expectEqual(error.VersionConflict, row.failure(error.VersionConflict));
    try std.testing.expectEqual(error.EnrichmentRetryInProgress, row.failure(error.EnrichmentRetryInProgress));
}

test "QuePaxa statement queue resolves an interrupted apply only from its checkpointed row result" {
    const Fixture = struct {
        calls: usize = 0,
        failure: ?anyerror = null,
        receipt: @import("../common/replicated_write.zig").CommandResult = .{ .applied_index = 298 },

        fn trySlotBoundCommandResult(self: *@This(), index: u64, id: u64, bytes: []const u8, _: void) !@TypeOf(self.receipt) {
            self.calls += 1;
            if (self.failure) |err| return err;
            if (index != 298 or id != 73 or !std.mem.eql(u8, bytes, "increments")) return error.WrongApplicationResult;
            return self.receipt;
        }
    };
    var peer: Fixture = .{};
    var effects = false;
    var row: TableHost.RowAttempt = .{ .shared_effects = &effects };
    const proposal: TableProposal = .{ .anonymous = 73 };
    try std.testing.expect(row.completedResult(&peer, {}, 298, proposal, "increments") == null);
    row.noteSubmission();
    try std.testing.expect(row.completedResult(&peer, {}, 298, .{ .slot = 73 }, "increments") == null);
    try std.testing.expectEqual(0, peer.calls);
    const confirmed = row.completedResult(&peer, {}, 298, proposal, "increments").?;
    try std.testing.expectEqual(298, try confirmed.requireSuccess());
    try std.testing.expectEqual(1, peer.calls);
    try std.testing.expect(row.completedResult(&peer, {}, 299, proposal, "increments") == null);
    try std.testing.expect(row.completedResult(&peer, {}, 298, .{ .anonymous = 74 }, "increments") == null);
    try std.testing.expect(row.completedResult(&peer, {}, 298, proposal, "changed") == null);
    peer.receipt.applied_index = 299;
    try std.testing.expect(row.completedResult(&peer, {}, 298, proposal, "increments") == null);
    peer.receipt = .{ .applied_index = 298, .rejection = error.IntentConflict, .primary_effect_absent = true };
    for ([_]anyerror{ error.ReadUnavailable, error.ApplicationResultPending, error.WrongApplicationHistory, error.ApplicationRecoveryRequired }) |err| {
        peer.failure = err;
        try std.testing.expect(row.completedResult(&peer, {}, 298, proposal, "increments") == null);
        try std.testing.expect(effects);
    }
    peer.failure = null;
    const rejected = row.completedResult(&peer, {}, 298, proposal, "increments").?;
    try std.testing.expectError(error.IntentConflict, rejected.requireSuccess());
    row.noteResult(rejected);
    try std.testing.expect(!effects);
}

const LateRowPeer = struct {
    released: std.Io.Event = .unset,
    proposals: usize = 0,
    calls: usize = 0,
    slot_probes: usize = 0,
    failure: ?anyerror = null,
    result: @import("../common/replicated_write.zig").CommandResult = .{ .applied_index = 19 },

    fn propose(self: *@This()) anyerror!u64 {
        self.released.waitUncancelable(std.testing.io);
        self.proposals += 1;
        return error.Canceled;
    }

    fn interrupt(ptr: *const anyopaque) !void {
        const self: *@This() = @ptrCast(@alignCast(@constCast(ptr)));
        self.released.set(std.testing.io);
        return error.DeadlineExceeded;
    }

    fn tryCommandResult(self: *@This(), index: u64, id: u128, bytes: []const u8, _: void) !@TypeOf(self.result) {
        self.calls += 1;
        if (self.failure) |err| return err;
        if (index != 19 or id != 27 or !std.mem.eql(u8, bytes, "increment")) return error.WrongApplicationResult;
        return self.result;
    }

    fn trySlotBoundCommandResult(self: *@This(), index: u64, nonce: u64, bytes: []const u8, sink: void) !@TypeOf(self.result) {
        self.slot_probes += 1;
        return self.tryCommandResult(index, nonce, bytes, sink);
    }

    fn tryWindowedCommandResult(self: *@This(), index: u64, key: WindowedKey, bytes: []const u8, sink: void) !@TypeOf(self.result) {
        try key.requireScope(8, @as([32]u8, @splat(1)));
        return self.tryCommandResult(index, key.request, bytes, sink);
    }
};

test "QuePaxa statement queue confirms a lost proposal reply only after the exact row result" {
    const t = std.testing;
    var peer: LateRowPeer = .{};
    const lost = error.RaftBatchWriteOutcomeUnknown;
    const anonymous: TableProposal = .{ .anonymous = 27 };
    var effects = false;
    var row: TableHost.RowAttempt = .{ .shared_effects = &effects };
    try t.expectError(error.PreDispatchDecisionAdmissionUnavailable, anonymous.afterSubmission(&peer, {}, &row, 18, "increment", false, error.PreDispatchDecisionAdmissionUnavailable));
    try t.expectError(error.PrefixChanged, anonymous.afterSubmission(&peer, {}, &row, 18, "increment", true, error.PrefixChanged));
    try t.expect(!effects);
    try t.expectEqual(.preparing, row.dispatch);
    try t.expectEqual(0, peer.calls);
    // Force cancellation after dispatch and join the actual proposal task.
    const wait: ConsensusWait = .{
        .io = std.testing.io,
        .clock = catalog.RoutingBudget.initIo(std.math.maxInt(u64), std.testing.io),
        .cancellation = .{ .ptr = &peer, .check_fn = LateRowPeer.interrupt },
    };
    var dispatched = false;
    const joined = wait.runTracked(.single_attempt_row, LateRowPeer.propose, .{&peer}, &dispatched);
    try t.expect(dispatched);
    try t.expectError(lost, joined);
    const recovered = try anonymous.afterSubmission(&peer, {}, &row, 18, "increment", dispatched, joined);
    try t.expectEqual(1, peer.proposals);
    try t.expect(recovered == .applied);
    try t.expectEqual(19, try recovered.applied.requireSuccess());
    try t.expect(effects);
    try t.expectEqual(.submitted, row.dispatch);
    try t.expectEqual(1, peer.calls);
    try t.expectEqual(1, peer.slot_probes);

    const receipt: types.mutation_admission.Submission = .{ .id = 27, .intent = .rows };
    const keyed: TableProposal = .{ .identified = &receipt };
    const window: TableProposal = .{ .windowed = .{ .group = 8, .incarnation = @splat(1), .request = 27 } };
    for ([_]TableProposal{ keyed, window }) |proposal| {
        peer.calls = 0;
        try t.expectEqual(19, (try proposal.afterSubmission(&peer, {}, null, 18, "increment", true, 19)).decided);
        try t.expectError(error.PrefixChanged, proposal.afterSubmission(&peer, {}, null, 18, "increment", true, error.RequestConflict));
        try t.expectError(error.RequestExpired, proposal.afterSubmission(&peer, {}, null, 18, "increment", true, error.RequestExpired));
        try t.expectEqual(0, peer.calls);
        const result = try proposal.afterSubmission(&peer, {}, null, 18, "increment", true, lost);
        try t.expect(result == .applied);
        try t.expectEqual(19, try result.applied.requireSuccess());
        try t.expectEqual(1, peer.calls);
        try t.expect((try proposal.afterSubmission(&peer, {}, null, 18, "changed", true, lost)) == .interrupted);
        try t.expect((try proposal.afterSubmission(&peer, {}, null, 19, "increment", true, lost)) == .interrupted);
        peer.result.applied_index = 20;
        try t.expect((try proposal.afterSubmission(&peer, {}, null, 18, "increment", true, lost)) == .interrupted);
        peer.result.applied_index = 19;
        for ([_]anyerror{ error.ReadUnavailable, error.ApplicationResultPending, error.RequestExpired, error.WrongApplicationHistory, error.ApplicationRecoveryRequired }) |err| {
            peer.failure = err;
            const unknown = try proposal.afterSubmission(&peer, {}, null, 18, "increment", true, lost);
            try t.expect(unknown == .interrupted);
            try t.expectEqual(lost, unknown.interrupted);
        }
        peer.failure = null;
    }
    try t.expectEqual(1, peer.slot_probes);
    // The mutation caller owns completion of the public receipt.
    try t.expect(receipt.result == null);
    const complete: types.mutation_admission.Submission = .{ .id = 27, .intent = .rows, .result = .ordinary_applied };
    const reserve: types.mutation_admission.Submission = .{ .id = 27, .intent = .reserve_graph };
    peer.calls = 0;
    for ([_]TableProposal{ anonymous, .{ .slot = 27 }, .{ .identified = &reserve }, .{ .identified = &complete } }) |other| {
        try t.expect((try other.afterSubmission(&peer, {}, null, 18, "increment", true, lost)) == .interrupted);
    }
    try t.expectEqual(0, peer.calls);

    for ([_]anyerror{ error.IntentConflict, error.HistoryFull }) |rejection| {
        peer.result.rejection = rejection;
        peer.result.primary_effect_absent = false;
        const denied = try anonymous.afterSubmission(&peer, {}, &row, 18, "increment", true, lost);
        row.noteResult(denied.applied);
        try t.expectError(rejection, denied.applied.requireSuccess());
        try t.expect(effects);

        peer.result.primary_effect_absent = true;
        const safe = try anonymous.afterSubmission(&peer, {}, &row, 18, "increment", true, lost);
        row.noteResult(safe.applied);
        try t.expectError(rejection, safe.applied.requireSuccess());
        try t.expect(!effects);
    }
    try t.expectEqual(1, peer.proposals);
}

test "QuePaxa statement queue checks exact receipts outside the statement timeline" {
    const t = std.testing;
    var peer: LateRowPeer = .{};
    var work: QueuedRows = .{
        .table = "docs",
        .required_protocol = protocol.statement_version,
        .req = .{ .deletes = &.{"a"}, .sync_level = .write },
        .fence = .{
            .metadata_group_id = 1,
            .catalog_revision = 2,
            .table_id = 3,
            .topology_epoch = 4,
            .route = .{ .group_id = 8, .range_id = 6, .identity_namespace = .{ .table_id = 3, .shard_id = 8, .range_id = 6 } },
        },
        .deadline = 100,
        .quorum = .{ .io = t.io, .clock = catalog.RoutingBudget.initIo(100, t.io), .cancellation = .none },
    };
    const attempt = work.unkeyedProposal(27);
    try t.expect(attempt == .anonymous);
    var owner_receipt: types.OrderedApplyReceipt = undefined;
    work.proposal_receipt = &owner_receipt;
    try t.expect(work.unkeyedProposal(27) == .slot);
    try t.expect(work.completedRows(&peer, {}, 19, attempt, "increment") == null);
    work.proposal_receipt = null;
    work.index_root_generation = 1;
    try t.expect(work.unkeyedProposal(27) == .slot);
    try t.expect(work.completedRows(&peer, {}, 19, attempt, "increment") == null);
    work.index_root_generation = null;
    work.req.sync_level = .propose;
    try t.expect(work.completedRows(&peer, {}, 19, attempt, "increment") == null);
    work.req.sync_level = .write;
    try t.expect(work.completedRows(&peer, {}, 19, .{ .slot = 27 }, "increment") == null);
    try t.expectEqual(0, peer.calls);

    const anonymous = work.completedRows(&peer, {}, 19, attempt, "increment") orelse return error.MissingRow;
    try t.expectEqual(19, try anonymous.requireSuccess());
    try t.expect(work.completedRows(&peer, {}, 19, work.unkeyedProposal(28), "increment") == null);
    try t.expectEqual(2, peer.slot_probes);

    var order: types.mutation_admission.Submission = .{ .intent = .rows, .id = 27 };
    const command: RequestKey = .{ .command = &order };
    const window: RequestKey = .{ .windowed = .{ .group = 8, .incarnation = @splat(1), .request = 27 } };
    for ([_]RequestKey{ command, window }) |key| {
        work.identity = try key.bind(t.allocator, 8, "docs", work.req);
        try t.expect(work.completedRows(&peer, {}, 19, attempt, "increment") == null);
        const proposal = work.identity.?.proposal();
        const exact = work.completedRows(&peer, {}, 19, proposal, "increment") orelse return error.MissingRow;
        try t.expectEqual(19, try exact.requireSuccess());
        try t.expect(work.completedRows(&peer, {}, 18, proposal, "increment") == null);
        try t.expect(work.completedRows(&peer, {}, 19, proposal, "different") == null);
        peer.failure = error.ReadUnavailable;
        try t.expect(work.completedRows(&peer, {}, 19, proposal, "increment") == null);
        peer.failure = null;
    }
    work.identity.?.windowed.key.incarnation[0] ^= 1;
    try t.expect(work.completedRows(&peer, {}, 19, work.identity.?.proposal(), "increment") == null);
    try t.expectEqual(2, peer.slot_probes);
    try t.expect(order.result == null);
    try t.expectEqual(0, peer.proposals);
}

test "QuePaxa statement queue splits only on a witnessed no-effect intent rejection" {
    var effects = false;
    var attempt: TableHost.RowAttempt = .{ .shared_effects = &effects };
    attempt.noteSubmission();
    attempt.noteResult(.{ .applied_index = 17, .rejection = error.IntentConflict });
    try std.testing.expect(effects);
    attempt.noteResult(.{ .applied_index = 17, .primary_effect_absent = true });
    try std.testing.expect(effects);
    attempt.noteResult(.{ .applied_index = 17, .rejection = error.VersionConflict, .primary_effect_absent = true });
    try std.testing.expect(effects);
    attempt.noteResult(.{ .applied_index = 17, .rejection = error.IntentConflict, .primary_effect_absent = true });
    try std.testing.expect(!effects);
    try std.testing.expectEqual(.submitted, attempt.dispatch);
}

test "QuePaxa statement queue separates histories and never replays ambiguous followers" {
    const io = std.testing.io;
    const first: QueuedRows = .{
        .table = "docs",
        .required_protocol = protocol.statement_version,
        .req = .{ .deletes = &.{"a"}, .sync_level = .write },
        .fence = .{
            .metadata_group_id = 1,
            .catalog_revision = 2,
            .table_id = 3,
            .topology_epoch = 4,
            .statement_timeline = .{ .lineage = @splat(1), .activation_epoch = 1 },
            .route = .{ .group_id = 5, .range_id = 6, .identity_namespace = .{ .table_id = 3, .shard_id = 5, .range_id = 6 } },
        },
        .deadline = 100,
        .quorum = .{ .io = io, .clock = catalog.RoutingBudget.initIo(100, io), .cancellation = .none },
    };
    var next = first;
    next.req.deletes = &.{"b"};
    next.fence.statement_timeline.?.activation_epoch += 1;
    try std.testing.expect(!next.matches(first));
    next.fence = first.fence;
    next.table = "other";
    try std.testing.expect(!next.matches(first));
    next.table = first.table;
    const Attempt = struct {
        calls: u8 = 0,
        failure: enum { pre_dispatch, dispatched, unknown, split_deadlines, pressure, unproven_pressure },

        fn submit(self: *@This(), _: std.mem.Allocator, _: []const u8, work: QueuedRows, effects: ?*bool) !void {
            self.calls += 1;
            var attempt: TableHost.RowAttempt = .{ .shared_effects = effects };
            if (effects != null) {
                try std.testing.expectEqual(2, work.req.deletes.len);
                if (self.failure == .unknown) return attempt.failure(error.RaftBatchWriteOutcomeUnknown);
                if (self.failure == .pressure or self.failure == .unproven_pressure) {
                    attempt.noteSubmission();
                    attempt.noteResult(.{
                        .applied_index = 17,
                        .rejection = error.HistoryFull,
                        .primary_effect_absent = self.failure == .pressure,
                    });
                    return attempt.failure(error.HistoryFull);
                }
                if (self.failure == .dispatched) attempt.noteSubmission();
                return attempt.failure(error.StorageReadTemporarilyUnavailable);
            }
            try std.testing.expectEqual(1, work.req.deletes.len);
            if (self.failure == .split_deadlines) {
                // The owner times out loading a descriptor. Its follower gets
                // through dispatch and loses the result at the same deadline.
                if (std.mem.eql(u8, work.req.deletes[0], "b")) attempt.noteSubmission();
                return attempt.failure(error.DeadlineExceeded);
            }
        }
    };
    for (std.enums.values(@FieldType(Attempt, "failure"))) |failure| {
        var queue: WriteQueue = .{ .held = true };
        var follower: WriteQueue.Waiter = .{ .work = next };
        queue.pending.append(&follower.node);
        var ctx: Attempt = .{ .failure = failure };
        const result = queue.submit(std.testing.allocator, first.table, first, 32, &ctx, Attempt.submit);
        try std.testing.expect(follower.ready.isSet() and follower.state == .completed);
        if (failure == .split_deadlines) {
            try std.testing.expectError(error.PreDispatchDecisionAdmissionUnavailable, result);
            try std.testing.expectEqual(error.RaftBatchWriteOutcomeUnknown, follower.failure.?);
            try std.testing.expectEqual(3, ctx.calls);
        } else if (failure == .pressure) {
            try std.testing.expectError(error.HistoryFull, result);
            try std.testing.expectEqual(error.HistoryFull, follower.failure.?);
            try std.testing.expectEqual(1, ctx.calls);
        } else if (failure != .pre_dispatch) {
            try std.testing.expectError(error.RaftBatchWriteOutcomeUnknown, result);
            try std.testing.expectEqual(error.RaftBatchWriteOutcomeUnknown, follower.failure.?);
            try std.testing.expectEqual(1, ctx.calls);
        } else {
            try result;
            try std.testing.expect(follower.failure == null);
            try std.testing.expectEqual(3, ctx.calls);
        }
    }
}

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
        .required_protocol = row_protocol,
        .req = .{ .deletes = &.{"a"}, .sync_level = .write },
        .fence = fence,
        .deadline = 60,
        .quorum = .{ .io = io, .clock = catalog.RoutingBudget.initIo(50, io), .cancellation = .fromAtomic(&first_cancelled) },
    };
    var follower: WriteQueue.Waiter = .{ .work = first };
    follower.work.req.deletes = &.{"b"};
    follower.work.required_protocol = row_protocol + 1;
    follower.work.deadline = 40;
    follower.work.quorum.clock.deadline_ns = 30;
    follower.work.quorum.cancellation = .none;
    follower.work.fence.admission_cancellation = .fromAtomic(&follower_cancelled);
    var batch = RowBatch.init(first);
    try std.testing.expect(batch.tryAppend(&follower));
    const work = batch.combined();
    try std.testing.expectEqual(row_protocol + 1, work.required_protocol);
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

fn restoreReadError(err: anyerror) anyerror {
    return switch (err) {
        error.QuorumUnavailable,
        error.ReadSlotUnavailable,
        error.PayloadUnavailable,
        error.ProposalBudgetExhausted,
        error.ReadApplyBudgetExhausted,
        error.CatalogRoutingSnapshotTimeout,
        => error.GroupLeaderUnavailable,
        else => err,
    };
}

test "QuePaxa restore binding admits only its paired frozen population" {
    const pair = try @import("../storage/frozen_transfer_fixture.zig").paired(.{ .table_id = 42, .shard_id = 13, .range_id = 1 });
    const live = try RestoreBinding.fromScope(pair.live.scope);
    const historical = try RestoreBinding.fromScope(pair.historical.scope);
    try live.requireNamespace(13, 42, 13, 1);
    try std.testing.expectError(error.IdentityNamespaceMismatch, live.requireNamespace(14, 42, 13, 1));
    try std.testing.expectError(error.IdentityNamespaceMismatch, live.requireNamespace(13, 43, 13, 1));
    try std.testing.expectError(error.IdentityNamespaceMismatch, live.requireNamespace(13, 42, 14, 1));
    try std.testing.expectError(error.IdentityNamespaceMismatch, live.requireNamespace(13, 42, 13, 2));
    try std.testing.expectEqualDeep(live, try live.forOwner(pair.live.scope));
    try std.testing.expectEqualDeep(historical, try live.forOwner(pair.historical.scope));
    try std.testing.expectError(error.RestoreStagingScopeChanged, historical.forOwner(pair.live.scope));
    var unrelated = pair.historical.scope;
    unrelated.plan_digest[0] ^= 1;
    try std.testing.expectError(error.RestoreStagingScopeChanged, live.forOwner(unrelated));
    unrelated = pair.historical.scope;
    unrelated.catalog_intent_digest.?[0] ^= 1;
    try std.testing.expectError(error.RestoreStagingScopeChanged, live.forOwner(unrelated));
    var changed = live;
    changed.frozen_base.?.content[0] ^= 1;
    try std.testing.expectError(error.RestoreStagingScopeChanged, changed.forOwner(pair.historical.scope));
}

test "QuePaxa orders scoped restore controls after retryable read barrier failures" {
    try std.testing.expectEqual(error.GroupLeaderUnavailable, restoreReadError(error.QuorumUnavailable));
    try std.testing.expectEqual(error.GroupLeaderUnavailable, restoreReadError(error.CatalogRoutingSnapshotTimeout));
    try std.testing.expectEqual(error.Canceled, restoreReadError(error.Canceled));
    try std.testing.expectEqual(error.RaftBatchWriteOutcomeUnknown, restoreReadError(error.RaftBatchWriteOutcomeUnknown));
}

fn completedSlot(peer: anytype, sink: anytype, index: u64, nonce: u64, encoded: []const u8) ?@import("../common/replicated_write.zig").CommandResult {
    const result = peer.trySlotBoundCommandResult(index, nonce, encoded, sink) catch return null;
    if (result.applied_index != index) return null;
    return result;
}

// ConsensusWait joins the peer task before returning. If the wait raced
// durable application, accept only the exact command's checkpointed result.
// An absent, busy, mismatched or unreadable receipt leaves the outcome unknown.
fn reconcileRestoreResult(peer: anytype, sink: anytype, index: u64, nonce: u64, encoded: []const u8, context: operation.RequestContext) anyerror!u64 {
    context.ensureActive() catch return error.RaftBatchWriteOutcomeUnknown;
    const result = completedSlot(peer, sink, index, nonce, encoded) orelse return error.RaftBatchWriteOutcomeUnknown;
    return result.requireSuccess();
}

test "QuePaxa orders scoped restore controls only with exact late receipts" {
    const Fixture = struct {
        failure: ?anyerror = null,
        result: @import("../common/replicated_write.zig").CommandResult = .{ .applied_index = 17 },

        fn trySlotBoundCommandResult(self: *@This(), index: u64, id: u64, bytes: []const u8, _: void) !@TypeOf(self.result) {
            if (self.failure) |err| return err;
            if (index != 17 or id != 42 or !std.mem.eql(u8, bytes, "page")) return error.WrongApplicationResult;
            return self.result;
        }
    };
    var fixture: Fixture = .{};
    try std.testing.expectEqual(@as(u64, 17), try reconcileRestoreResult(&fixture, {}, 17, 42, "page", .{}));
    try std.testing.expectError(error.RaftBatchWriteOutcomeUnknown, reconcileRestoreResult(&fixture, {}, 17, 43, "page", .{}));
    try std.testing.expectError(error.RaftBatchWriteOutcomeUnknown, reconcileRestoreResult(&fixture, {}, 17, 42, "other", .{}));
    fixture.result.rejection = error.RestoreStagingProgressChanged;
    try std.testing.expectError(error.RestoreStagingProgressChanged, reconcileRestoreResult(&fixture, {}, 17, 42, "page", .{}));
    fixture.result.applied_index = 18;
    try std.testing.expectError(error.RaftBatchWriteOutcomeUnknown, reconcileRestoreResult(&fixture, {}, 17, 42, "page", .{}));
    fixture.result = .{ .applied_index = 17 };
    for ([_]anyerror{ error.ReadUnavailable, error.ApplicationResultPending, error.WrongApplicationHistory }) |failure| {
        fixture.failure = failure;
        try std.testing.expectError(error.RaftBatchWriteOutcomeUnknown, reconcileRestoreResult(&fixture, {}, 17, 42, "page", .{}));
    }
}

fn finishRestoreMutation(peer: anytype, sink: anytype, index: u64, nonce: u64, encoded: []const u8, max_entries: usize) anyerror!u64 {
    while (true) {
        peer.applyThrough(index, sink, max_entries) catch |err| switch (err) {
            error.RaftApplyWriterUnavailable, error.StorageOwnerAdmissionPending => {
                try peer.io.sleep(.fromMilliseconds(1), .awake);
                continue;
            },
            else => return err,
        };
        break;
    }
    const result = try peer.slotBoundCommandResult(index, nonce, encoded, sink);
    _ = try result.requireSuccess();
    return index;
}

test "QuePaxa resumes committed restore pages after writer contention" {
    const Fixture = struct {
        io: std.Io = std.testing.io,
        attempts: usize = 0,
        rejection: ?anyerror = null,

        fn applyThrough(self: *@This(), index: u64, _: void, max_entries: usize) !void {
            try std.testing.expectEqual(@as(u64, 17), index);
            try std.testing.expectEqual(@as(usize, 64), max_entries);
            self.attempts += 1;
            switch (self.attempts) {
                1 => return error.RaftApplyWriterUnavailable,
                2 => return error.StorageOwnerAdmissionPending,
                else => {},
            }
        }

        fn slotBoundCommandResult(self: *@This(), index: u64, nonce: u64, encoded: []const u8, _: void) !@import("../common/replicated_write.zig").CommandResult {
            try std.testing.expectEqual(@as(usize, 3), self.attempts);
            try std.testing.expectEqual(@as(u64, 42), nonce);
            try std.testing.expectEqualStrings("committed page", encoded);
            return .{ .applied_index = index, .rejection = self.rejection };
        }
    };
    var fixture: Fixture = .{};
    try std.testing.expectEqual(@as(u64, 17), try finishRestoreMutation(&fixture, {}, 17, 42, "committed page", 64));
    fixture = .{ .rejection = error.RestoreStagingProgressChanged };
    try std.testing.expectError(error.RestoreStagingProgressChanged, finishRestoreMutation(&fixture, {}, 17, 42, "committed page", 64));
}

test "QuePaxa backup decoder admission retries only unavailable observations before freezing" {
    const Fixture = struct {
        const Support = enum { unavailable, supported, incompatible };
        probes: usize = 0,
        initial_probes: usize = 1,
        blocked: bool = false,
        first: Support = .unavailable,
        subsequent: Support = .supported,

        fn decoderSupport(self: *@This(), required: u16) !Support {
            try std.testing.expectEqual(@as(u16, 71), required);
            self.probes += 1;
            if (self.blocked) {
                var stalled: std.Io.Event = .unset;
                try stalled.wait(std.testing.io);
                unreachable;
            }
            return if (self.probes <= self.initial_probes) self.first else self.subsequent;
        }

        fn cancel(_: *const anyopaque) !void {
            return error.Canceled;
        }
    };
    var wait: ConsensusWait = .{
        .io = std.testing.io,
        .clock = catalog.RoutingBudget.initIo(std.math.maxInt(u64), std.testing.io),
        .cancellation = .{},
    };
    // A quorum can accept the first rows while the third voter is still
    // opening. Five fast negative liveness probes are not a version refusal.
    var opening: Fixture = .{ .initial_probes = 5 };
    try wait.requireRecoveryDecoders(&opening, 71, .backup);
    try std.testing.expectEqual(@as(usize, 6), opening.probes);
    var short = wait;
    short.clock.deadline_ns = short.clock.nowNs() + std.time.ns_per_s;
    var missing: Fixture = .{ .subsequent = .unavailable };
    try std.testing.expectError(error.ApplicationDecoderUnavailable, short.requireRecoveryDecoders(&missing, 71, .backup));
    try std.testing.expect(missing.probes > 0);
    _ = try short.nextWait(); // the caller retains time to unwind
    short.clock.deadline_ns = short.clock.nowNs() + std.time.ns_per_s;
    var stalled: Fixture = .{ .blocked = true };
    try std.testing.expectError(error.ApplicationDecoderUnavailable, short.requireRecoveryDecoders(&stalled, 71, .backup));
    try std.testing.expectEqual(@as(usize, 1), stalled.probes);
    _ = try short.nextWait();
    inline for (.{ .backup, .restore }) |purpose| {
        var older: Fixture = .{ .first = .incompatible };
        try std.testing.expectError(error.ApplicationDecoderUnavailable, wait.requireRecoveryDecoders(&older, 71, purpose));
        try std.testing.expectEqual(@as(usize, 1), older.probes);
        var late_refusal: Fixture = .{ .subsequent = .incompatible };
        try std.testing.expectError(error.ApplicationDecoderUnavailable, wait.requireRecoveryDecoders(&late_refusal, 71, purpose));
        try std.testing.expectEqual(@as(usize, 2), late_refusal.probes);
    }
    var canceled: Fixture = .{};
    wait.cancellation = .{ .ptr = &canceled, .check_fn = Fixture.cancel };
    try std.testing.expectError(error.Canceled, wait.requireRecoveryDecoders(&canceled, 71, .backup));
    try std.testing.expectEqual(@as(usize, 0), canceled.probes);
}

test "QuePaxa slot admission distinguishes a predecessor parent seal from an ordinary retained cut" {
    const predecessor: TableHost.SealedMount = .{
        .generation = 7,
        .epoch = 3,
        .incarnation = @splat(1),
        .floor = 19,
        .parent_seal = 19,
        .seal = .{ .index = 22, .hash = @splat(4) },
    };
    var proof: ReadSafetyBarrier.FrozenProof = .{ .applied_index = 19, .quepaxa = .{
        .configuration = 3,
        .incarnation = @splat(1),
        .prefix = @splat(3),
        .mount_generation = 7,
    } };
    try std.testing.expect(!predecessor.admits(8, proof));
    proof.quepaxa.?.parent_seal = 19;
    try std.testing.expect(predecessor.admits(8, proof));
    try std.testing.expect(!predecessor.admits(9, proof));
    proof.applied_index = 20;
    try std.testing.expect(!predecessor.admits(8, proof));
    proof.quepaxa.?.parent_seal = 20;
    try std.testing.expect(!predecessor.admits(8, proof));
    proof.quepaxa.?.parent_seal = null;
    try std.testing.expect(predecessor.admits(8, proof));
    proof.applied_index = 22;
    try std.testing.expect(!predecessor.admits(8, proof));
}

test "QuePaxa slot admission distinguishes an empty suffix from a lagging statement" {
    const admission = @import("merge_membership_admission.zig");
    const head: admission.StatementHead = .{ .position = .{ .term = 2, .index = 17 }, .seal = null };
    const raw: admission.Observation = .{ .applied_index = 19, .statement_head = head };
    const base: ReadSafetyBarrier.FrozenProof = .{ .applied_index = 19, .quepaxa = .{
        .configuration = 3,
        .incarnation = @splat(1),
        .prefix = @splat(3),
        .parent_seal = 19,
        .mount_generation = 7,
    } };
    try std.testing.expect(!base.matchesStatement(head.position));
    var proof = base;
    try bindStatementCursor(&proof, head, raw);
    try std.testing.expect(proof.matchesStatement(head.position));
    try std.testing.expect(!proof.matchesStatement(.{ .term = 2, .index = 18 }));
    try std.testing.expect(!proof.matchesStatement(.{ .term = 3, .index = 17 }));
    // A subsequent duplicate in the new epoch has its own raw cut.
    proof.applied_index += 1;
    proof.quepaxa.?.parent_seal = null;
    try std.testing.expect(!proof.matchesStatement(head.position));
    try std.testing.expectError(error.InvalidTimelinePosition, bindStatementCursor(&proof, head, raw));
    var newer = raw;
    newer.applied_index += 1;
    try bindStatementCursor(&proof, head, newer);
    try std.testing.expect(proof.matchesStatement(head.position));
    for (0..7) |i| {
        var invalid = raw;
        switch (i) {
            0 => invalid.applied_index -= 1,
            1 => invalid.applied_index += 1,
            2 => invalid.statement_head.?.position.index += 1,
            3 => invalid.statement_head.?.position.term += 1,
            4 => invalid.statement_head = null,
            5 => invalid.statement_drain = @splat(2),
            6 => invalid.statement_head.?.seal = .{ .plan = @splat(3), .bounds = @splat(4) },
            else => unreachable,
        }
        var fresh = base;
        try std.testing.expectError(error.InvalidTimelinePosition, bindStatementCursor(&fresh, head, invalid));
        try std.testing.expectEqualDeep(base, fresh);
    }
}

test "QuePaxa slot admission distinguishes writer contention from cancellation and deadline expiry" {
    const t = std.testing;
    var backoff: WriterBackoff = .{};
    var total: u64 = 0;
    for (0..32) |attempt| {
        const ns = backoff.nextNs(std.math.maxInt(u64));
        const expected_ms: u64 = switch (attempt) {
            0 => 1,
            1 => 2,
            2 => 4,
            else => 8,
        };
        try t.expectEqual(expected_ms * std.time.ns_per_ms, ns);
        total += ns;
    }
    try t.expectEqual(239 * std.time.ns_per_ms, total);
    try t.expectEqual(123, backoff.nextNs(123));

    var stopped = std.atomic.Value(bool).init(true);
    var wait: ConsensusWait = .{
        .io = t.io,
        .clock = catalog.RoutingBudget.initIo(std.math.maxInt(u64), t.io),
        .cancellation = .fromAtomic(&stopped),
    };
    backoff = .{};
    try t.expectError(error.Canceled, wait.yieldWriter(&backoff));
    wait.cancellation = .none;
    wait.clock.cancellation = .fromAtomic(&stopped);
    try t.expectError(error.Canceled, wait.yieldWriter(&backoff));
    stopped.store(false, .release);
    wait.clock.deadline_ns = wait.clock.nowNs();
    try t.expectError(error.CatalogRoutingSnapshotTimeout, wait.yieldWriter(&backoff));
    try t.expectEqual(0, backoff.delay_ms);
}

test "QuePaxa slot admission distinguishes canceled discovery from a completed mutation" {
    const Probe = struct {
        stopped: std.atomic.Value(bool) = .init(true),
        calls: usize = 0,

        fn finish(self: *@This()) !u64 {
            self.calls += 1;
            self.stopped.store(true, .release);
            return 17;
        }
    };
    var probe: Probe = .{};
    var budget = catalog.RoutingBudget.initIo(std.math.maxInt(u64), std.testing.io);
    var wait: ConsensusWait = .{ .io = std.testing.io, .clock = budget, .cancellation = .fromAtomic(&probe.stopped) };
    var dispatched = false;
    try std.testing.expectError(error.Canceled, wait.runTracked(.admission, Probe.finish, .{&probe}, &dispatched));
    try std.testing.expect(!dispatched);
    try std.testing.expectEqual(@as(usize, 0), probe.calls);

    probe.stopped.store(false, .release);
    try std.testing.expectError(error.Canceled, wait.runTracked(.admission, Probe.finish, .{&probe}, &dispatched));
    try std.testing.expect(dispatched);
    try std.testing.expectEqual(@as(usize, 1), probe.calls);

    wait.cancellation = .none;
    budget.cancellation = .fromAtomic(&probe.stopped);
    wait.clock = budget;
    probe.stopped.store(false, .release);
    try std.testing.expectError(error.Canceled, wait.run(.admission, Probe.finish, .{&probe}));
    probe.stopped.store(false, .release);
    try std.testing.expectEqual(@as(u64, 17), try wait.run(.row, Probe.finish, .{&probe}));
    try std.testing.expectEqual(@as(usize, 3), probe.calls);
}

test "QuePaxa slot admission distinguishes canceled lock waits from uncertain votes and completed decisions" {
    const Fixture = struct {
        released: std.Io.Event = .unset,
        reply: anyerror!u64,

        fn propose(self: *@This()) anyerror!u64 {
            self.released.waitUncancelable(std.testing.io);
            return self.reply;
        }

        fn stop(ptr: *const anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(@constCast(ptr)));
            self.released.set(std.testing.io);
            // The caller cannot manufacture a non-dispatch proof.
            return error.ProposalNotStarted;
        }

        fn submit(self: *@This(), comptime phase: ConsensusWait.Phase, dispatched: *bool) !u64 {
            const wait: ConsensusWait = .{
                .io = std.testing.io,
                .clock = catalog.RoutingBudget.initIo(std.math.maxInt(u64), std.testing.io),
                .cancellation = .{ .ptr = self, .check_fn = stop },
                .write_position = .{ .group = 42, .slot = 262 },
                .write_kind = .scheduled_close,
            };
            return wait.runTracked(phase, propose, .{self}, dispatched);
        }
    };
    var dispatched = false;
    var locked: Fixture = .{ .reply = error.ProposalNotStarted };
    try std.testing.expectError(error.PreDispatchDecisionAdmissionUnavailable, locked.submit(.single_attempt_row, &dispatched));
    try std.testing.expect(!dispatched);
    var fresh: Fixture = .{ .reply = error.ProposalNotStarted };
    try std.testing.expectError(error.PreDispatchDecisionAdmissionUnavailable, fresh.submit(TableProposal.phase(.anonymous), &dispatched));
    try std.testing.expect(!dispatched);
    var uncertain: Fixture = .{ .reply = error.Canceled };
    try std.testing.expectError(error.RaftBatchWriteOutcomeUnknown, uncertain.submit(.single_attempt_row, &dispatched));
    try std.testing.expect(dispatched);
    dispatched = false;
    var committed: Fixture = .{ .reply = 262 };
    try std.testing.expectEqual(@as(u64, 262), try committed.submit(.single_attempt_row, &dispatched));
    try std.testing.expect(dispatched);

    // Identified and windowed writes also return a definitive index if the
    // decision won the race. They do not provide the slot-bound lock proof.
    dispatched = false;
    var identified: Fixture = .{ .reply = 263 };
    try std.testing.expectEqual(@as(u64, 263), try identified.submit(.row, &dispatched));
    try std.testing.expect(dispatched);
    dispatched = false;
    var unproven: Fixture = .{ .reply = error.ProposalNotStarted };
    try std.testing.expectError(error.RaftBatchWriteOutcomeUnknown, unproven.submit(TableProposal.phase(.identified), &dispatched));
    try std.testing.expect(dispatched);
    var admission: Fixture = .{ .reply = 264 };
    try std.testing.expectError(error.ProposalNotStarted, admission.submit(.admission, &dispatched));
}

const UnknownWritePhase = enum { wait, submit, apply, result, coalesced };
var next_unknown_write_log: [@typeInfo(UnknownWritePhase).@"enum".field_names.len]std.atomic.Value(u64) =
    @splat(.init(0));

fn admitUnknownWriteLog(phase: UnknownWritePhase) bool {
    const next = &next_unknown_write_log[@backingInt(phase)];
    const now = @import("antfly_platform").time.monotonicNs();
    const previous = next.load(.monotonic);
    return now >= previous and next.cmpxchgStrong(previous, now +| 5 * std.time.ns_per_s, .monotonic, .monotonic) == null;
}

fn unknownWriteOutcome(group: u64, slot: u64, phase: UnknownWritePhase, err: anyerror) error{RaftBatchWriteOutcomeUnknown} {
    if (admitUnknownWriteLog(phase)) {
        std.log.warn("QuePaxa write outcome unknown group_id={} slot={} phase={s} err={s}", .{
            group, slot, @tagName(phase), @errorName(err),
        });
    }
    return error.RaftBatchWriteOutcomeUnknown;
}

// The digest family and the scope of a negative dispatch proof are separate.
// Only a supplied request ID may have been chosen on a previous invocation.
const TableProposal = union(enum) {
    slot: u64,
    // Anonymous mutations and controls both execute at a single slot.
    // Only the former may resolve an interrupted queued row submission.
    anonymous: u64,
    windowed: WindowedKey,
    identified: *const types.mutation_admission.Submission,

    fn commandResult(self: TableProposal, peer: anytype, sink: anytype, index: u64, bytes: []const u8) !@import("../common/replicated_write.zig").CommandResult {
        return switch (self) {
            .slot, .anonymous => |nonce| peer.slotBoundCommandResult(index, nonce, bytes, sink),
            .identified => |key| peer.commandResult(index, key.id, bytes, sink),
            .windowed => |key| peer.commandResultByDigest(index, @import("quepaxa").windowedCommandDigest(key.request, bytes), sink),
        };
    }

    fn clientIntent(self: TableProposal) ?types.mutation_admission.Intent {
        return switch (self) {
            .identified => |key| key.intent,
            .windowed => .rows,
            .slot, .anonymous => null,
        };
    }

    const Choice = union(enum) {
        decided: u64,
        applied: @import("../common/replicated_write.zig").CommandResult,
        interrupted: anyerror,
    };

    fn afterSubmission(
        self: TableProposal,
        peer: anytype,
        sink: anytype,
        row: ?*TableHost.RowAttempt,
        prefix: u64,
        bytes: []const u8,
        dispatched: bool,
        answer: anyerror!u64,
    ) !Choice {
        const index = answer catch |err| switch (err) {
            error.PrefixChanged, error.RequestExpired, error.RequestFromFuture, error.WrongRequestScope => return err,
            else => {
                // A different reservation may own this identity. Resolve it
                // at a fresh applied prefix under the original authority.
                if (err == error.RequestConflict and self.clientIntent() != null) return error.PrefixChanged;
                if (!dispatched) return replicaStorageAvailabilityError(err);
                if (row) |attempt| attempt.noteSubmission();
                // A competing local driver can finish the one position this
                // prefix could have proposed. A chosen value alone cannot
                // settle a write. Require the matching durable apply result.
                if (prefix != std.math.maxInt(u64)) {
                    if (self.completedRows(peer, sink, row, prefix + 1, bytes)) |result| {
                        return .{ .applied = result };
                    }
                }
                return .{ .interrupted = err };
            },
        };
        if (row) |attempt| attempt.noteSubmission();
        return .{ .decided = index };
    }

    /// Probe an already dispatched row command once. Do not drive local
    /// application, wait for a busy replica or search other positions.
    fn completedRows(
        self: TableProposal,
        peer: anytype,
        sink: anytype,
        row: ?*const TableHost.RowAttempt,
        index: u64,
        bytes: []const u8,
    ) ?@import("../common/replicated_write.zig").CommandResult {
        if (row) |attempt| return attempt.completedResult(peer, sink, index, self, bytes);
        const result = switch (self) {
            .identified => |request| blk: {
                if (request.intent != .rows or request.result != null) return null;
                break :blk peer.tryCommandResult(index, request.id, bytes, sink) catch return null;
            },
            .windowed => |key| peer.tryWindowedCommandResult(index, key, bytes, sink) catch return null,
            .anonymous, .slot => return null,
        };
        if (result.applied_index != index) return null;
        return result;
    }

    fn phase(comptime kind: std.meta.Tag(TableProposal)) ConsensusWait.Phase {
        return if (kind == .identified or kind == .windowed) .row else .single_attempt_row;
    }
};

const WriterBackoff = @import("../quepaxa/peer.zig").WriterBackoff;

const ConsensusWait = struct {
    io: std.Io,
    clock: catalog.RoutingBudget,
    cancellation: types.CancellationToken,
    write_position: ?struct { group: u64, slot: u64 } = null,
    // Diagnostic only. The monitored command never determines whether
    // another submission is safe. Only the peer's result can do that.
    write_kind: enum { statement_control, statement_mutation, scheduled_close, requested_close, restore, batch } = .statement_control,

    /// Peer RPC timeouts are independent of the caller's routing budget.
    /// Wait on that budget and join the peer task before releasing its
    /// borrowed command bytes or the structural admission held by routed.
    const Phase = enum { admission, row, single_attempt_row };

    /// A voter route may still be opening after a quorum read succeeds.
    /// Require fresh evidence from every voter in the same attempt. Only
    /// the read-only probe can repeat, never the activation or the freeze.
    fn requireRecoveryDecoders(self: ConsensusWait, peer: anytype, required: u16, purpose: enum { backup, restore }) !void {
        var probes = self;
        if (purpose == .backup) {
            // The first freeze holds a repository reservation. Give a newly
            // placed voter time to open its route, even if it refuses each
            // probe immediately. Cap the entire discovery (including a slow
            // RPC) and leave at least half the remaining time for unwinding.
            const now = self.clock.nowNs();
            const remaining = self.clock.deadline_ns.? -| now;
            probes.clock.deadline_ns = now +| @min(remaining / 2, 2 * std.time.ns_per_s);
        }
        var delay_ms: u64 = 10;
        while (true) {
            const observation = probes.run(.admission, @TypeOf(peer.*).decoderSupport, .{ peer, required }) catch |err| {
                if (purpose != .backup or err != error.CatalogRoutingSnapshotTimeout or
                    probes.clock.nowNs() < probes.clock.deadline_ns.?) return err;
                // Only the private discovery budget expired. Preserve the
                // caller's cancellation or routing timeout if it also fired.
                _ = try self.nextWait();
                return error.ApplicationDecoderUnavailable;
            };
            switch (observation) {
                .supported => return,
                .incompatible => return error.ApplicationDecoderUnavailable,
                .unavailable => {},
            }
            if (probes.clock.deadline_ns.? -| probes.clock.nowNs() <= delay_ms * std.time.ns_per_ms)
                return error.ApplicationDecoderUnavailable;
            try self.io.sleep(.fromMilliseconds(@intCast(delay_ms)), .awake);
            delay_ms = @min(100, delay_ms * 2);
        }
    }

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
        // An already completed task skips the wait loop. Check admission
        // on both sides of discovery, including a peer that never blocks.
        if (phase == .admission) _ = try self.nextWait();
        var done: std.Io.Event = .unset;
        var task = io.concurrent(Task.run, .{ io, args, &done }) catch return error.PreDispatchDecisionAdmissionUnavailable;
        if (dispatched) |flag| flag.* = true;
        const wait_error: ?anyerror = if (self.wait(&done)) null else |err| err;
        // Always join before releasing borrowed bytes. Cancellation may race
        // a positive decision or interrupt a peer still waiting for its lock.
        const cancel_started = if (phase != .admission and wait_error != null and self.write_position != null) self.clock.nowNs() else 0;
        const joined = if (wait_error != null) task.cancel(io) else task.await(io);
        // A successful mutation task proves the exact command's decision
        // even when the waiter timed out. The caller still checks its apply
        // result. Admission reads must honor the caller's cancellation.
        if (phase != .admission) {
            if (joined) |index| return index else |peer_err| {
                if (phase == .single_attempt_row and peer_err == error.ProposalNotStarted) {
                    if (dispatched) |flag| flag.* = false;
                    return error.PreDispatchDecisionAdmissionUnavailable;
                }
            }
        }
        if (wait_error) |err| {
            // A cancellation callback can supply any error, including one
            // that normally indicates a safe retry. Never trust it as proof.
            if (phase == .admission) return err;
            if (self.write_position) |position| {
                // The caller can still resolve an interrupted apply against
                // its exact durable receipt before reporting an outcome.
                if (admitUnknownWriteLog(.wait)) {
                    const peer_error = if (joined) |_| unreachable else |peer_err| @errorName(peer_err);
                    std.log.warn("QuePaxa write wait interrupted group_id={} slot={} err={s} kind={s} peer_err={s} join_ns={}", .{
                        position.group, position.slot, @errorName(err), @tagName(self.write_kind), peer_error, self.clock.nowNs() -| cancel_started,
                    });
                }
            }
            return error.RaftBatchWriteOutcomeUnknown;
        }
        const result = try joined;
        if (phase == .admission) _ = try self.nextWait();
        return result;
    }

    fn wait(self: ConsensusWait, done: *std.Io.Event) !void {
        while (!done.isSet()) {
            done.waitTimeout(self.io, try self.nextWait()) catch |err| switch (err) {
                error.Timeout => continue,
                error.Canceled => return err,
            };
        }
    }

    fn yieldWriter(self: ConsensusWait, backoff: *WriterBackoff) !void {
        // A shared batch carries the earliest admitted deadline. A caller
        // that lost interest after submission cannot restart the command.
        const remaining = (try self.nextWait()).duration.raw.nanoseconds;
        const delay = backoff.nextNs(@intCast(@min(remaining, std.math.maxInt(u64))));
        try self.io.sleep(.fromNanoseconds(delay), .awake);
        _ = try self.nextWait();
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

fn requireCurrentProjection(revision: u64, indexes: []const u8, current_revision: u64, current_indexes: []const u8) !void {
    if (revision == 0 or current_revision < revision or !std.mem.eql(u8, indexes, current_indexes))
        return error.StorageReadTemporarilyUnavailable;
}

test "QuePaxa mounted votes and artifact controls reject stale projections before dispatch" {
    try requireCurrentProjection(7, "old", 7, "old");
    // Unrelated catalog changes do not invalidate an unchanged projection.
    try requireCurrentProjection(7, "old", 8, "old");
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, requireCurrentProjection(7, "old", 8, "new"));
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, requireCurrentProjection(8, "new", 7, "new"));
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, requireCurrentProjection(0, "old", 7, "old"));
}

fn checkActive(source: *writes.ProvisionedTableWriteSource, fence: metadata.CatalogRouteFence, cancellation: types.CancellationToken, deadline: u64) !void {
    try cancellation.check();
    try fence.admission_cancellation.check();
    if (source.catalog.budget(null).nowNs() >= deadline) return error.CatalogRoutingSnapshotTimeout;
}

const checkRouteScope = @import("statement_entry.zig").checkRouteScope;
const checkRowKeys = @import("statement_entry.zig").checkRowKeys;
const checkKey = @import("statement_entry.zig").checkRoutedKey;
const checkGroupSourceKey = @import("statement_entry.zig").checkGroupSourceKey;

fn isDagActivationCommand(req: types.BatchRequest) bool {
    return req.dag_source_fence != null or (if (req.artifact_catalog) |command| command.dag_activations != null else false);
}

fn isDagPublicationCommand(req: types.BatchRequest) bool {
    // Graph effects enter through the durable upload finalizer, which checks
    // the exact upload and the co-located graph authority.
    if (req.artifact_publication) |command|
        return command.mode != .publish or command.producer_kind != .graph;
    return req.artifact_catalog != null or req.artifact_publication_transport != null;
}

fn ownedControlNamespace(req: types.BatchRequest) ?[24]u8 {
    if (req.dag_source_fence) |command| return command.namespace;
    if (req.artifact_catalog) |command| return command.namespace;
    if (req.artifact_publication) |command| return command.namespace;
    if (req.artifact_publication_transport) |command| return command.namespace;
    return null;
}

fn validateOwnedControl(a: std.mem.Allocator, req: types.BatchRequest) !void {
    if (req.dag_source_fence) |command| return @TypeOf(command).validateRequest(req);
    if (req.artifact_catalog != null) {
        if (req.online_source != null or req.merge_checkpoint != null or req.merge_replication != null)
            return error.UnsupportedTableCommand;
        return local.storage_db_artifact_inventory.validateRequest(req);
    }
    if (req.artifact_publication != null) return local.storage_db_artifact_publication.validateRequest(a, req);
    return local.storage_db_artifact_publication_transport.validateBatchRequest(req);
}

// A generated upload is already durable at the source. Its worker can
// attach custody to the matching registry prepare. captureMountedStatement
// checks the complete assignment again on each proposed prefix.
fn validateOwnedDagSeal(req: types.BatchRequest, fence: metadata.CatalogRouteFence, assignment: ?BatchWork) !void {
    try validateMaintenanceAssignment(req, fence, assignment);
    if (fence.statement_timeline == null or fence.route.execution != .replicated) return error.InvalidTimelineOwner;
    const txn = req.transaction orelse return error.TopologyChanged;
    if (txn != .prepare) return error.TopologyChanged;
    const prepare = txn.prepare;
    const seal = prepare.dag_publication_upload orelse return error.TopologyChanged;
    const owner = prepare.external_decision_owner orelse return error.InvalidExternalDecisionOwner;
    try owner.validate();
    const incarnation = fence.metadata_incarnation orelse return error.InvalidTimelineOwner;
    if (!std.meta.eql(assignment.?.token.incarnation, incarnation)) return error.ShardWorkChanged;
    if (!std.meta.eql(owner.metadata_incarnation, incarnation)) return error.InvalidTimelineOwner;
    if (prepare.topology_epoch != fence.topology_epoch or prepare.topology_epoch == 0) return error.TopologyChanged;
    const ns = fence.route.identity_namespace;
    if (!local.storage_db_artifact_publication.namespaceFromBytes(seal.upload.namespace).eql(.{
        .table_id = ns.table_id,
        .shard_id = ns.shard_id,
        .range_id = ns.range_id,
    })) return error.IdentityNamespaceMismatch;
    if ((prepare.dag_source_seal_version orelse 0) == 0 or seal.upload.created_index == 0 or
        std.mem.allEqual(u8, &seal.upload.digest, 0) or std.mem.allEqual(u8, &seal.upload.root, 0) or
        std.mem.allEqual(u8, &seal.source_binding_digest, 0)) return error.InvalidBatchRequest;
    const isolated: types.BatchRequest = .{ .transaction = .{ .prepare = .{
        .txn_id = seal.upload.transactionId(),
        .topology_epoch = fence.topology_epoch,
        .external_decision_owner = owner,
        .dag_publication_upload = seal,
        .dag_source_seal_version = prepare.dag_source_seal_version,
    } } };
    if (!std.meta.eql(req, isolated)) return error.InvalidBatchRequest;
}

test "QuePaxa installed DAG publication seal requires isolated upload custody and mounted work" {
    const realm: metadata.MetadataClusterIncarnation = @splat('a');
    const fence: metadata.CatalogRouteFence = .{
        .metadata_group_id = 1,
        .metadata_incarnation = realm,
        .catalog_revision = 1,
        .table_id = 2,
        .topology_epoch = 1,
        .route = .{ .group_id = 3, .range_id = 4, .identity_namespace = .{ .table_id = 2, .shard_id = 8, .range_id = 4 } },
        .requires_statement_timeline = true,
        .statement_timeline = try local.common_topology_records.TableRecord.StatementTimeline.derive(realm, 2, 1),
    };
    const work: BatchWork = .{
        .token = .{ .group = 3, .application = 42, .incarnation = realm, .configuration = 2, .node = 4, .generation = 7, .decision = 1 },
        .mount_generation = 8,
    };
    const seal: local.storage_db_artifact_publication_transport.DagSeal = .{
        .upload = .{
            .namespace = local.storage_db_online_source_contract.namespaceBytes(.{ .table_id = 2, .shard_id = 8, .range_id = 4 }),
            .digest = @splat(1),
            .root = @splat(2),
            .created_index = 5,
        },
        .source_binding_digest = @splat(3),
    };
    const req: types.BatchRequest = .{ .sync_level = .write, .transaction = .{ .prepare = .{
        .txn_id = seal.upload.transactionId(),
        .topology_epoch = fence.topology_epoch,
        .external_decision_owner = .{ .metadata_incarnation = realm, .operation_id = @splat(4), .admission_digest = @splat(5), .expires_at_unix_ns = 1000 },
        .dag_publication_upload = seal,
        .dag_source_seal_version = 11,
    } } };
    try validateOwnedDagSeal(req, fence, work);
    try forwarding.validateExternalVoteAdmission(req, 999);
    try std.testing.expectError(error.ExternalTransactionAdmissionExpired, forwarding.validateExternalVoteAdmission(req, 1000));
    try std.testing.expectError(error.ShardWorkChanged, validateOwnedDagSeal(req, fence, null));
    var prior = work;
    prior.token.incarnation = @splat('b');
    try std.testing.expectError(error.ShardWorkChanged, validateOwnedDagSeal(req, fence, prior));
    prior = work;
    prior.mount_generation = null;
    try std.testing.expectError(error.InvalidTimelineOwner, validateOwnedDagSeal(req, fence, prior));
    var pending = fence;
    pending.statement_timeline = null;
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, validateOwnedDagSeal(req, pending, work));
    var changed = req;
    changed.transaction.?.prepare.topology_epoch += 1;
    try std.testing.expectError(error.TopologyChanged, validateOwnedDagSeal(changed, fence, work));
    changed = req;
    changed.transaction.?.prepare.external_decision_owner.?.metadata_incarnation = @splat('b');
    try std.testing.expectError(error.InvalidTimelineOwner, validateOwnedDagSeal(changed, fence, work));
    changed = req;
    changed.transaction.?.prepare.dag_publication_upload.?.upload.namespace[8] ^= 1;
    try std.testing.expectError(error.IdentityNamespaceMismatch, validateOwnedDagSeal(changed, fence, work));
    changed = req;
    changed.transaction.?.prepare.dag_publication_upload.?.upload.created_index += 1;
    try std.testing.expectError(error.InvalidBatchRequest, validateOwnedDagSeal(changed, fence, work));
    changed = req;
    changed.transaction.?.prepare.dag_publication_upload = null;
    try std.testing.expectError(error.TopologyChanged, validateOwnedDagSeal(changed, fence, work));
    changed = req;
    changed.transaction.?.prepare.dag_source_seal_version = null;
    try std.testing.expectError(error.InvalidBatchRequest, validateOwnedDagSeal(changed, fence, work));
    changed = req;
    changed.transaction.?.prepare.external_activation = true;
    try std.testing.expectError(error.InvalidBatchRequest, validateOwnedDagSeal(changed, fence, work));
    changed = req;
    changed.deletes = &.{"not-a-seal"};
    try std.testing.expectError(error.InvalidBatchRequest, validateOwnedDagSeal(changed, fence, work));
}

fn validateParentActivation(req: types.BatchRequest, control: TopologyCommand) !void {
    if (control.action != .activate_parent_retirement and control.action != .acknowledge_parent_retirement)
        return error.UnsupportedTableCommand;
    const activation = control.parent_activation orelse return error.InvalidBatchRequest;
    const plan = try @import("../metadata/restore_staging.zig").idForAttempt(control.fence.transition_id, control.fence.attempt);
    const expected = local.storage_db_relational_integrity_generation_retirement.publicationDigest(plan, activation.plan_digest);
    if (!std.mem.eql(u8, &activation.plan_id, &plan) or !std.mem.eql(u8, &expected, &activation.publication_digest) or
        !std.meta.eql(req, types.BatchRequest{ .sync_level = .write, .relational_topology = .{ .fence = control.fence, .action = control.action, .parent_activation = activation } }))
        return error.InvalidBatchRequest;
}

fn validateGenerationControl(command: TopologyCommand) !void {
    if (command.replicated_parent_loss)
        return local.storage_db_relational_integrity_topology_contract.validateReplicatedParentLossBatch(types.BatchRequest{ .relational_topology = command });
    const role = command.fence.role;
    const source = role == .child_generation_source or role == .child_generation_dual;
    const parent = role == .child_generation_parent or role == .child_generation_dual;
    const action = command.action;
    var expected: TopologyCommand = .{ .fence = command.fence, .action = action };
    switch (action) {
        .begin => if (!source and !parent) return error.UnsupportedTableCommand,
        .cancel_child_generation_source => if (!source) return error.UnsupportedTableCommand,
        .install_child_schema => {
            if (!source) return error.UnsupportedTableCommand;
            expected.child_schema_install = command.child_schema_install orelse return error.InvalidBatchRequest;
        },
        .stage_child_generation, .activate_child_generation, .acknowledge_child_generation, .cancel => {
            if (!parent) return error.UnsupportedTableCommand;
            const transitions = command.child_generations orelse return error.InvalidBatchRequest;
            if (transitions.len == 0) return error.InvalidBatchRequest;
            expected.child_generations = transitions;
            expected.child_generation_reference_coverage_required = action == .activate_child_generation and command.child_generation_reference_coverage_required;
            expected.child_reference_coverage_ready = action == .acknowledge_child_generation and command.child_reference_coverage_ready;
        },
        else => return error.UnsupportedTableCommand,
    }
    if (!std.meta.eql(command, expected)) return error.InvalidBatchRequest;
    _ = try command.fence.encode();
}

fn validateRetirementControl(req: types.BatchRequest) !void {
    const control = req.relational_topology orelse return error.InvalidBatchRequest;
    if (req.sync_level != .write) return error.UnsupportedTableCommand;
    if ((control.child_generation_reference_coverage_required and control.action != .activate_child_generation) or
        (control.child_reference_coverage_ready and control.action != .acknowledge_child_generation))
        return error.InvalidBatchRequest;
    try local.storage_db_relational_integrity_topology_contract.validateSqlDropBatch(req);
}

// Other installed writes must use the statement coordinator. Validate
// isolated work before dispatch so a second control cannot select another arm.
fn validateMaintenanceRoute(req: types.BatchRequest, fence: metadata.CatalogRouteFence, assignment: ?BatchWork) !void {
    const retirement = if (req.relational_topology) |control| control.fence.role == .document_retirement_source else false;
    if (!retirement and !req.graph_endpoint_cleanup and req.leann_record == null and req.context_dependency == null and req.dag_source_fence == null and req.group_source == null) {
        if (req.artifact_catalog == null and req.artifact_publication == null and req.artifact_publication_transport == null)
            return error.TopologyChanged;
        return;
    }
    try validateMaintenanceAssignment(req, fence, assignment);
    if (req.group_source) |command| {
        try @import("statement_entry.zig").checkGroupedOwner(&fence, command);
        return local.storage_db_apply_receipts.visibility.ArtifactEffect.requireOrderedGroupSource(req);
    }
    if (retirement) return @import("statement_entry.zig").validateTopology(req, &fence);
    if (req.dag_source_fence) |command| {
        if (command.handoff_import != null or command.authority_handoff != null) return error.UnsupportedTableCommand;
        try @TypeOf(command).validateRequest(req);
        const ns = fence.route.identity_namespace;
        if (!local.storage_db_artifact_publication.namespaceFromBytes(command.namespace).eql(.{
            .table_id = ns.table_id,
            .shard_id = ns.shard_id,
            .range_id = ns.range_id,
        })) return error.IdentityNamespaceMismatch;
        return;
    }
    if (req.graph_endpoint_cleanup) return local.storage_db_apply_receipts.visibility.ArtifactEffect.requireGraphCleanup(req);
    if (req.context_dependency != null) return types.validateContextDependencyCommand(req);
    try types.validateLeannRecordCommand(req);
}

fn validateMaintenanceAssignment(req: types.BatchRequest, fence: metadata.CatalogRouteFence, assignment: ?BatchWork) !void {
    try fence.validate();
    try fence.requireStatementReady();
    const work = assignment orelse return error.ShardWorkChanged;
    if (work.token.group != fence.route.group_id) return error.ShardWorkChanged;
    if (fence.statement_timeline != null and (work.mount_generation orelse 0) == 0) return error.InvalidTimelineOwner;
    if (fence.protocol == metadata.CatalogRouteFence.decision_protocol or req.sync_level != .write or
        (fence.statement_timeline != null and req.timestamp_ns != 0)) return error.UnsupportedTableCommand;
}

const RewriteDonor = @import("../metadata/restore_staging.zig").RewriteDonorAuthority;

fn validateGenerationPredecessor(a: std.mem.Allocator, req: types.BatchRequest, fence: metadata.CatalogRouteFence, assignment: ?BatchWork, donor: RewriteDonor) !void {
    try validateMaintenanceAssignment(req, fence, assignment);
    const command = req.relational_topology orelse return error.InvalidOnlineMergeCommand;
    if (command.fence.role != .rewrite_source or donor.scope != null or
        !(try donor.fence()).eql(command.fence)) return error.InvalidOnlineMergeCommand;
    try @import("statement_entry.zig").validateTopology(req, &fence);
    const digest = donor.replacement_command orelse return error.InvalidOnlineMergeCommand;
    if (!std.meta.eql(digest, try RewriteDonor.controlDigest(a, command))) return error.InvalidOnlineMergeCommand;
}

fn requireRewriteAuthority(a: std.mem.Allocator, rewrite: @FieldType(merge_write.OrderedAdmission, "rewrite"), context: operation.RequestContext) !void {
    var proof = try rewrite.source.getRestoreStagingAuthority(a, rewrite.input, context);
    defer proof.deinit(a);
    try proof.validate(rewrite.input);
}

fn validateMountedPolicy(req: types.BatchRequest, fence: metadata.CatalogRouteFence, generation: ?u64) !void {
    if ((generation orelse 0) == 0) return error.InvalidTimelineOwner;
    try fence.validate();
    try fence.requireStatementReady();
    try validatePolicyControl(req, fence);
}

fn validatePolicyControl(req: types.BatchRequest, fence: metadata.CatalogRouteFence) !void {
    try local.api_internal_batch.validateRowPolicyPublicationRequest(req);
    const command = req.row_policy_publication orelse return error.InvalidBatchRequest;
    if (command.table_id != fence.table_id or command.owner_group_id != fence.route.group_id or
        fence.protocol == metadata.CatalogRouteFence.decision_protocol) return error.TopologyChanged;
}

test "QuePaxa installed maintenance binds grouped work to its receiving range and current topology" {
    const a = std.testing.allocator;
    const realm: metadata.MetadataClusterIncarnation = @splat('a');
    const fence: metadata.CatalogRouteFence = .{
        .metadata_group_id = 1,
        .metadata_incarnation = realm,
        .catalog_revision = 1,
        .table_id = 2,
        .topology_epoch = 1,
        .route = .{ .group_id = 3, .range_id = 4, .identity_namespace = .{ .table_id = 2, .shard_id = 3, .range_id = 4 } },
        .requires_statement_timeline = true,
        .statement_timeline = try local.common_topology_records.TableRecord.StatementTimeline.derive(realm, 2, 1),
    };
    var work: BatchWork = .{
        .token = .{ .group = 3, .application = 42, .incarnation = @splat(1), .configuration = 2, .node = 4, .generation = 7, .decision = 1 },
        .mount_generation = 8,
    };
    const receiver: table_manager.RangeRecord = .{ .table_id = 2, .group_id = 3, .range_id = 4, .start_key = "", .end_key = "m" };
    const sender: table_manager.RangeRecord = .{ .table_id = 2, .group_id = 5, .range_id = 6, .start_key = "m" };
    const routing: catalog.AuthoritativeTableRoutingSnapshot = .{
        .snapshot = undefined, // The key check borrows only the range projection.
        .table_id = 2,
        .has_dag = true,
        .ranges = &.{ &receiver, &sender },
        .topology_epoch = 1,
    };
    const ns = local.storage_db_online_source_contract.namespaceBytes(.{ .table_id = 2, .shard_id = 3, .range_id = 4 });
    const other = local.storage_db_online_source_contract.namespaceBytes(.{ .table_id = 2, .shard_id = 5, .range_id = 6 });
    const definition: local.storage_db_group_source_index.Definition = .{ .table_incarnation = 2, .configuration = @splat(2) };
    const delivery: local.storage_db_group_source_contract.Invalidate = .{
        .owner = .{ .namespace = other, .incarnation = 1 },
        .event = .{
            .definition = definition,
            .partition = .{ .group = "topic", .segment = "posts", .cell = 0 },
            .document = "z-remote",
            .source_revision = 3,
            .ordinal = 1,
        },
    };
    // The anchor starts with a hexadecimal digit. The originating document is in the other range.
    const inbox: types.BatchRequest = .{ .group_source = .{
        .action = .invalidate,
        .artifact = "turns",
        .definition = definition,
        .namespace = ns,
        .invalidate = delivery,
    } };
    try validateMaintenanceRoute(inbox, fence, work);
    try checkGroupSourceKey(a, &routing, fence, inbox.group_source.?);
    try std.testing.expectError(error.ShardWorkChanged, validateMaintenanceRoute(inbox, fence, null));
    var partial = routing;
    partial.ranges = routing.ranges[0..1];
    try std.testing.expectError(error.TopologyChanged, checkGroupSourceKey(a, &partial, fence, inbox.group_source.?));
    var mixed = inbox;
    mixed.deletes = &.{"a"};
    try std.testing.expectError(error.InvalidGroupedSourceCommand, validateMaintenanceRoute(mixed, fence, work));
    var foreign = inbox;
    foreign.group_source.?.namespace = other;
    try std.testing.expectError(error.IdentityNamespaceMismatch, validateMaintenanceRoute(foreign, fence, work));
    var retire: types.BatchRequest = .{ .group_source = .{
        .action = .retire,
        .artifact = "turns",
        .definition = definition,
        .namespace = ns,
        .backfill = .{ .route = .{ .value = "a" }, .page = .{ .generation = 4, .phase = .retire, .cursor = "", .next = "", .done = true, .candidates = &.{} } },
    } };
    try validateMaintenanceRoute(retire, fence, work);
    try checkGroupSourceKey(a, &routing, fence, retire.group_source.?);
    retire.group_source.?.backfill.?.route.value = "z-remote";
    try std.testing.expectError(error.TopologyChanged, checkGroupSourceKey(a, &routing, fence, retire.group_source.?));
    retire.group_source.?.definition.table_incarnation = 7;
    try std.testing.expectError(error.IdentityNamespaceMismatch, validateMaintenanceRoute(retire, fence, work));
    var publish: types.BatchRequest = .{ .group_source = .{
        .action = .publish,
        .artifact = "turns",
        .definition = definition,
        .namespace = ns,
        .publish = .{
            .held = .{
                .group = .{ .definition = definition, .key = "topic" },
                .partition = delivery.event.partition,
                .lease = .{ .owner = @splat(3), .token = 1, .revision = 2, .partition = @splat(4), .expires_ms = 2000 },
                .now_ms = 1000,
            },
            .topology_epoch = 1,
            .sources = &.{.{ .owner = delivery.owner, .revision = 3 }},
            .units = &.{},
            .input_digest = @splat(4),
        },
    } };
    try validateMaintenanceRoute(publish, fence, work);
    try checkGroupSourceKey(a, &routing, fence, publish.group_source.?);
    publish.group_source.?.publish.?.topology_epoch += 1;
    try std.testing.expectError(error.TopologyChanged, validateMaintenanceRoute(publish, fence, work));
    work.token.group = 5;
    try std.testing.expectError(error.ShardWorkChanged, validateMaintenanceRoute(inbox, fence, work));
    work.token.group = 3;
    work.mount_generation = null;
    try std.testing.expectError(error.InvalidTimelineOwner, validateMaintenanceRoute(inbox, fence, work));
}

test "QuePaxa installed maintenance isolates commands under the selected mounted owner" {
    const realm: metadata.MetadataClusterIncarnation = @splat('a');
    var fence: metadata.CatalogRouteFence = .{
        .metadata_group_id = 1,
        .metadata_incarnation = realm,
        .catalog_revision = 1,
        .table_id = 2,
        .topology_epoch = 1,
        .route = .{ .group_id = 3, .range_id = 4, .identity_namespace = .{ .table_id = 2, .shard_id = 3, .range_id = 4 } },
        .requires_statement_timeline = true,
        .statement_timeline = try local.common_topology_records.TableRecord.StatementTimeline.derive(realm, 2, 1),
    };
    var work: BatchWork = .{
        .token = .{ .group = 3, .application = 42, .incarnation = @splat(1), .configuration = 2, .node = 4, .generation = 7, .decision = 1 },
        .mount_generation = 8,
    };
    const req: types.BatchRequest = .{ .leann_record = .{ .index_name = "idx", .record = "chunk" }, .sync_level = .write };
    const dag: types.BatchRequest = .{ .dag_source_fence = .{
        .namespace = local.storage_db_online_source_contract.namespaceBytes(.{ .table_id = 2, .shard_id = 3, .range_id = 4 }),
        .fence = .{ .activation = @splat(1), .snapshot = @splat(2) },
        .action = .acquire,
    } };
    const cleanup = (types.GraphEndpointCleanupStatus{
        .guards = &.{.{ .endpoint = "01", .generation = 4 }},
        .graph_deletes = &.{.{ .index_name = "links", .source = "00", .target = "01", .edge_type = "link" }},
    }).request();
    try validateMaintenanceRoute(cleanup, fence, work);
    try std.testing.expectError(error.ShardWorkChanged, validateMaintenanceRoute(cleanup, fence, null));
    var unbound = work;
    unbound.mount_generation = null;
    try std.testing.expectError(error.InvalidTimelineOwner, validateMaintenanceRoute(cleanup, fence, unbound));
    try validateMaintenanceRoute(dag, fence, work);
    try std.testing.expectError(error.ShardWorkChanged, validateMaintenanceRoute(dag, fence, null));
    var foreign = dag;
    foreign.dag_source_fence.?.namespace[0] ^= 1;
    try std.testing.expectError(error.IdentityNamespaceMismatch, validateMaintenanceRoute(foreign, fence, work));
    foreign = dag;
    foreign.leann_record = req.leann_record;
    try std.testing.expectError(error.InvalidBatchRequest, validateMaintenanceRoute(foreign, fence, work));
    const retirement: types.BatchRequest = .{ .relational_topology = .{
        .fence = .{ .transition_id = 1, .attempt = 1, .owner_group_id = 3, .peer_group_id = 3, .role = .document_retirement_source, .namespace = .{ .table_id = 2, .shard_id = 3, .range_id = 4 }, .catalog_digest = @splat(3) },
        .action = .begin,
        .sql_drop_control = true,
        .document_schema_digest = @splat(4),
    } };
    {
        const a = std.testing.allocator;
        var command = TopologyCommand{
            .action = .begin,
            .fence = retirement.relational_topology.?.fence,
            .generation_handoff = .{ .plan_id = try @import("../metadata/restore_staging.zig").idForAttempt(1, 1), .plan_digest = @splat(2) },
        };
        command.fence.role = .rewrite_source;
        command.fence.peer_group_id = 5;
        const input = types.BatchRequest{ .relational_topology = command };
        var donor = RewriteDonor{
            .worker = .{ .group = 1, .node = 7, .engine = .quepaxa, .incarnation = @splat(1), .generation = 2 },
            .placement_version = 2,
            .action = .begin_generation,
            .replacement_fence = command.fence,
            .replacement_command = try RewriteDonor.controlDigest(a, command),
        };
        try validateGenerationPredecessor(a, input, fence, work, donor);
        try std.testing.expectError(error.TopologyChanged, validateMaintenanceRoute(input, fence, work));
        try std.testing.expectError(error.ShardWorkChanged, validateGenerationPredecessor(a, input, fence, null, donor));
        var altered = input;
        altered.relational_topology.?.generation_handoff.?.plan_digest[0] ^= 1;
        try std.testing.expectError(error.InvalidOnlineMergeCommand, validateGenerationPredecessor(a, altered, fence, work, donor));
        altered = input;
        altered.deletes = &.{"mixed"};
        try std.testing.expectError(error.InvalidBatchRequest, validateGenerationPredecessor(a, altered, fence, work, donor));
        donor.replacement_command = null;
        try std.testing.expectError(error.InvalidOnlineMergeCommand, validateGenerationPredecessor(a, input, fence, work, donor));
    }
    try validateMaintenanceRoute(retirement, fence, work);
    try std.testing.expectError(error.ShardWorkChanged, validateMaintenanceRoute(retirement, fence, null));
    var stale = retirement;
    stale.relational_topology.?.fence.namespace.shard_id += 1;
    try std.testing.expectError(error.InvalidTimelineOwner, validateMaintenanceRoute(stale, fence, work));
    stale = retirement;
    stale.leann_record = req.leann_record;
    try std.testing.expectError(error.InvalidBatchRequest, validateMaintenanceRoute(stale, fence, work));
    try validateMaintenanceRoute(req, fence, work);
    try std.testing.expectEqual(protocol.statement_version, writeProtocol(req, protocol.statement_version));
    const plan: types.BatchRequest = .{ .context_dependency = .{ .reads = &.{.{ .key = "00" }} }, .sync_level = .write };
    try validateMaintenanceRoute(plan, fence, work);
    try std.testing.expectEqual(protocol.statement_version, writeProtocol(plan, protocol.statement_version));
    const inbox: types.BatchRequest = .{ .context_dependency = .{ .inbox = &.{"notice"} }, .sync_level = .write };
    try validateMaintenanceRoute(inbox, fence, work);
    try std.testing.expectError(error.ShardWorkChanged, validateMaintenanceRoute(inbox, fence, null));
    var injected = req;
    injected.context_dependency = plan.context_dependency;
    try std.testing.expectError(error.InvalidBatchRequest, validateMaintenanceRoute(injected, fence, work));
    try std.testing.expectError(error.TopologyChanged, validateMaintenanceRoute(.{ .deletes = &.{"doc"} }, fence, work));
    var mixed = req;
    mixed.deletes = &.{"doc"};
    try std.testing.expectError(error.InvalidBatchRequest, validateMaintenanceRoute(mixed, fence, work));
    try std.testing.expectError(error.ShardWorkChanged, validateMaintenanceRoute(req, fence, null));
    work.token.group = 4;
    try std.testing.expectError(error.ShardWorkChanged, validateMaintenanceRoute(req, fence, work));
    work.token.group = 3;
    work.mount_generation = null;
    try std.testing.expectError(error.InvalidTimelineOwner, validateMaintenanceRoute(retirement, fence, work));
    try std.testing.expectError(error.InvalidTimelineOwner, validateMaintenanceRoute(req, fence, work));
    try std.testing.expectError(error.InvalidTimelineOwner, validateMaintenanceRoute(plan, fence, work));
    work.mount_generation = 9;
    fence.metadata_incarnation = @as([32]u8, @splat('b'));
    try std.testing.expectError(error.InvalidCatalogRouteFence, validateMaintenanceRoute(req, fence, work));
    fence.statement_timeline = null;
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, validateMaintenanceRoute(req, fence, work));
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
    const realm: metadata.MetadataClusterIncarnation = @splat('a');
    var installed = fence;
    installed.metadata_incarnation = realm;
    installed.requires_statement_timeline = true;
    installed.statement_timeline = try local.common_topology_records.TableRecord.StatementTimeline.derive(realm, 2, 1);
    try validateMountedPolicy(req, installed, 1);
    try std.testing.expectError(error.InvalidTimelineOwner, validateMountedPolicy(req, installed, null));
    try std.testing.expectError(error.InvalidTimelineOwner, validateMountedPolicy(req, installed, 0));
    try std.testing.expectError(error.TopologyChanged, validateMaintenanceRoute(req, installed, null));
    try std.testing.expectEqual(protocol.batch_coupled_schema_policy_protocol_version, writeProtocol(req, 0));
    try std.testing.expectEqual(decoder_version, writeProtocol(req, decoder_version));
    var host: TableHost = undefined;
    try std.testing.expectError(error.UnsupportedTableCommand, TableHost.routed(&host, std.testing.allocator, fence, "docs", req, .{}));
    req.row_policy_publication.?.owner_group_id = 4;
    try std.testing.expectError(error.TopologyChanged, validatePolicyControl(req, fence));
    req.row_policy_publication.?.owner_group_id = 3;
    req.deletes = &.{"a"};
    try std.testing.expectError(error.InvalidBatchRequest, validatePolicyControl(req, fence));
}

// An online admission can carry both a guarded vector cut and a producer
// catalog. Require the combined mask on every voter in the same probe.
fn requiredWriteCapabilities(req: types.BatchRequest, reader: ?@import("batch_requirements.zig").ArtifactReader) u64 {
    var required: u64 = 0;
    if (req.online_source) |command| if (command == .admit and command.admit.guarded_vectors) {
        required |= guarded_vector_capability;
    };
    if (reader) |floor| {
        required |= artifactReaderCapabilities(floor);
        // Raft's reader floor is cumulative. QuePaxa negotiates independent
        // bits, including a transferred page's previously admitted catalog.
        if (floor == .statement_audience) {
            if (types.requiresOrderedRepairReader(req)) {
                required |= artifactReaderCapabilities(.ordered_repair);
            } else if (types.requiresModelRotationReader(req)) {
                required |= artifactReaderCapabilities(.model_rotation);
            }
        }
    }
    return required;
}

fn writeProtocol(req: types.BatchRequest, minimum: u16) u16 {
    // Qualify cancellation before preparing a split so losing a voter after
    // preparation does not leave the surviving quorum unable to roll it back.
    if (req.split_transition != null or req.split_checkpoint != null) return protocol.batch_split_cancel_protocol_version;
    if (req.row_policy_publication != null) return @max(protocol.batch_coupled_schema_policy_protocol_version, minimum, forwarding.graphTransactionProtocol(req) orelse 0);
    if (req.resolver_review != null or req.context_dependency != null or req.group_source != null or req.leann_record != null or req.graph_endpoint_cleanup or ownedControlNamespace(req) != null or req.relational_index_owner_control != null) return @max(row_protocol, minimum);
    if (forwarding.retirementControlProtocol(req)) |floor| return floor;
    if (req.relational_topology != null or req.relational_generation_gc != null) return @max(retirement_protocol, minimum);
    if (req.logical_publication_control != null or req.logical_publication_gc != null) return @max(row_protocol, minimum);
    if (local.api_internal_batch.requiresCompletionProtocol(req))
        return @max(transaction_protocol, forwarding.externalTransactionProtocol(req) orelse 0, minimum);
    if (forwarding.externalTransactionProtocol(req)) |floor| return @max(floor, minimum);
    if (req.transaction != null) return @max(transaction_protocol, minimum);
    if (minimum == protocol.batch_seed_preparation_protocol_version or minimum == protocol.batch_seed_effects_protocol_version) return minimum;
    return row_protocol;
}

fn requireRows(req: types.BatchRequest) !void {
    @setEvalBranchQuota(2000);
    if ((req.source_producer != .unlabelled and req.source_producer != .ordinary) or
        (req.prepared_enrichments_json != null and req.commit_requires != .direct_enrichments) or
        (req.writes.len == 0 and req.transforms.len == 0 and req.deletes.len == 0))
    {
        std.log.debug("QuePaxa ordinary command rejected producer={s} prepared={} writes={d} transforms={d} deletes={d}", .{ @tagName(req.source_producer), req.prepared_enrichments_json != null, req.writes.len, req.transforms.len, req.deletes.len });
        return error.UnsupportedTableCommand;
    }
    // Internal row forwarding decodes an unmarked revision scheme as legacy.
    // encodeRows preserves that decision through the shared Raft row encoder.
    const defaults: types.BatchRequest = .{};
    inline for (@typeInfo(types.BatchRequest).@"struct".field_names) |field| {
        if (comptime std.mem.eql(u8, field, "writes") or std.mem.eql(u8, field, "transforms") or std.mem.eql(u8, field, "deletes") or
            std.mem.eql(u8, field, "source_producer") or std.mem.eql(u8, field, "sync_level") or std.mem.eql(u8, field, "timestamp_ns") or
            std.mem.eql(u8, field, "document_version_scheme") or std.mem.eql(u8, field, "commit_requires") or std.mem.eql(u8, field, "prepared_enrichments_json") or
            std.mem.eql(u8, field, "row_policy_principal_proof") or std.mem.eql(u8, field, "row_policy_database") or
            std.mem.eql(u8, field, "row_policy_admitted_at_seconds")) continue;
        const v = @field(req, field);
        if (comptime @typeInfo(@TypeOf(v)) == .pointer and @typeInfo(@TypeOf(v)).pointer.size == .slice) {
            if (v.len != 0) {
                std.log.debug("QuePaxa row command requires separate admission field={s}", .{field});
                return error.UnsupportedTableCommand;
            }
        } else if (!std.meta.eql(v, @field(defaults, field))) {
            std.log.debug("QuePaxa row command requires separate admission field={s}", .{field});
            return error.UnsupportedTableCommand;
        }
    }
}

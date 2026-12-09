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
const writes = @import("../api/table_writes.zig");
const catalog = @import("../api/table_catalog.zig");
const group_ops = @import("../api/internal_group_operations.zig");
const operation = @import("antfly_local_sources").api_operation;
const forwarding = @import("../api/internal_batch_forwarding.zig");
const metadata = @import("../metadata/api.zig");
const ReadSafetyBarrier = @import("../raft/read_gate.zig").ReadSafetyBarrier;
const types = @import("antfly_local_sources").storage_db_types;
const runtime = @import("runtime.zig");
const KernelOwner = @import("../api/kernel_owner_source.zig").ProvisionedKernelOwnerSource;
const OwnerDescriptor = @import("../storage/kernel_owner_descriptor.zig").Descriptor;
const protocol = @import("../common/data_raft_protocol.zig");
const incarnation = @import("antfly_local_sources").metadata_incarnation;
const shard_work = @import("quepaxa_work.zig");
const local = @import("antfly_local_sources");
const TopologyCommand = local.storage_db_relational_integrity_topology_contract.Command;
const InitialChildBootstrap = local.storage_db_relational_initial_child_publication.Bootstrap;
const InitialChildMutation = struct {
    predecessor: u64,
    command: TopologyCommand,
};
pub const WorkToken = shard_work.Token;

pub const Genesis = @import("../quepaxa/mod.zig").Genesis;

const linked_storage = @import("storage_source_options").control_only;
// This profile supports revisioned rows on both physical and linked owners.
pub const row_protocol = protocol.batch_row_producer_protocol_version;
pub const transaction_protocol = protocol.batch_nonhistory_producer_protocol_version;
pub const retirement_protocol = protocol.batch_sql_drop_control_protocol_version;
pub const decoder_version = protocol.batch_document_retirement_protocol_version;

/// Provision this binding independently on each voter, including on restart.
/// The manifest and authenticated peer frames use its application ID. Slot one
/// also binds the complete activation payload in the ordered history.
pub const Binding = struct {
    table: []const u8,
    table_id: u64,
    metadata_group: u64,
    metadata_incarnation: metadata.MetadataClusterIncarnation,
    native_first: bool = false,
    fk_reservation: ?@import("../metadata/fk_generation_publication.zig").InitialPlacementProof = null,

    pub fn applicationId(self: Binding) !u64 {
        if (self.table.len == 0 or self.table_id == 0 or self.metadata_group == 0 or !incarnation.isValid(self.metadata_incarnation))
            return error.InvalidTableBinding;
        var hash = std.crypto.hash.Blake3.init(.{});
        if (linked_storage and self.native_first) return error.StorageKernelOwnerUnavailable;
        hash.update(if (self.fk_reservation != null) "antfly-quepaxa-initial-fk-table-v1" else if (self.native_first) "antfly-quepaxa-native-first-table-v1" else "antfly-quepaxa-routed-table-v1");
        hash.update(&self.metadata_incarnation);
        var fields: [18]u8 = undefined;
        std.mem.writeInt(u16, fields[0..2], row_protocol, .big);
        std.mem.writeInt(u64, fields[2..10], self.metadata_group, .big);
        std.mem.writeInt(u64, fields[10..18], self.table_id, .big);
        hash.update(&fields);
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
        hash.update(self.table);
        var digest: [32]u8 = undefined;
        hash.final(&digest);
        const id = std.mem.readInt(u64, digest[0..8], .big);
        return if (id != 0) id else error.InvalidTableBinding;
    }

    fn activation(self: Binding, a: std.mem.Allocator) ![]u8 {
        if (self.native_first) return std.json.Stringify.valueAlloc(a, .{ .table = self.table, .protocol_barrier = row_protocol, .batch = null, .quepaxa_native_first_v1 = .{
            .metadata_group = self.metadata_group,
            .incarnation = @as([]const u8, &self.metadata_incarnation),
            .table_id = self.table_id,
        } }, .{});
        return std.json.Stringify.valueAlloc(a, .{ .table = self.table, .protocol_barrier = row_protocol, .batch = null, .quepaxa_table_v1 = .{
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
        active: usize = 0,
        retiring: bool = false,
        drained: std.Io.Condition = .init,
    };
    const WorkMode = enum { current, recover };
    const Work = struct {
        ptr: *anyopaque,
        acquire: *const fn (*anyopaque, types.CancellationToken, WorkMode) anyerror!WorkToken,
        claim: *const fn (*anyopaque, u64, types.CancellationToken) anyerror!WorkToken,
        batch: *const fn (*anyopaque, std.mem.Allocator, metadata.CatalogRouteFence, []const u8, types.BatchRequest, types.CancellationToken, WorkToken, ?*types.OrderedApplyReceipt) anyerror!void,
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
        if (!slot.found_existing) slot.value_ptr.* = .{ .application = application, .table_id = binding.table_id };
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
        try entry.work.batch(entry.work.ptr, a, fence, table, req, cancellation, token, receipt);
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
        const context = try request.platformDeadline();
        var fence = switch (authority) {
            .catalog => |route| route,
            else => return error.InvalidBatchRequest,
        };
        if (fence.route.group_id != group or fence.route.execution != .raft or fence.protocol == metadata.CatalogRouteFence.decision_protocol) return error.TopologyChanged;
        if (hop.remaining_ms == 0) return error.DeadlineExceeded;
        const admission = try (operation.RequestContext{ .deadline_ns = fence.admission_deadline_ns, .deadline_io = fence.admission_deadline_io, .cancellation = fence.admission_cancellation }).platformDeadline();
        const hop_deadline = @import("antfly_platform").time.monotonicNs() +| @as(u64, hop.remaining_ms) * std.time.ns_per_ms;
        fence.admission_deadline_ns = @min(hop_deadline, admission.deadline_ns orelse hop_deadline, context.deadline_ns orelse hop_deadline);
        fence.admission_deadline_io = null;
        const batch = if (request.batch_identity) |identity| result: {
            if (identity.group != group) return error.TopologyChanged;
            break :result self.batchIdentified(a, fence, table, req, context.cancellation, identity.id);
        } else self.batcher().batchGroupRoutedWithCancellation(a, fence, table, req, context.cancellation);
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
        if (req.relational_topology != null) return error.UnsupportedTableCommand;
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
        binding: Binding,
        max_rounds: usize = 128,
        max_entries: usize = 128,
        max_local_batch: usize = 1,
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
            return .{ .ptr = self, .acquire = acquireMountedWork, .claim = claimMountedWork, .batch = batchMountedWork };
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

        fn batchMountedWork(ptr: *anyopaque, a: std.mem.Allocator, fence: metadata.CatalogRouteFence, table: []const u8, req: types.BatchRequest, cancellation: types.CancellationToken, token: WorkToken, receipt: ?*types.OrderedApplyReceipt) !void {
            const self: *Self = @ptrCast(@alignCast(ptr));
            if (req.sync_level == .propose) return error.ApplicationResultsUnavailable;
            try self.batchRouted(a, fence, table, req, cancellation, token, receipt, false, null);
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
        }

        fn validateRetained(ptr: *anyopaque, group: u64, proof: ReadSafetyBarrier.FrozenProof, deadline: ?u64, cancellation: types.CancellationToken) !void {
            const self: *Self = @ptrCast(@alignCast(ptr));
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
            var task = try io.concurrent(proveRead, .{ self, group, catalog_deadline, &done });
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
                error.RaftApplyWriterUnavailable, error.StorageOwnerAdmissionPending => return error.StorageReadTemporarilyUnavailable,
                error.ConfigurationSealed => return error.TopologyChanged,
                else => return err,
            };
            var routing = (catalog.authoritativeTableRoutingSnapshot(self.peer.alloc, self.apply.write_source.catalog, self.binding.table, catalog_deadline) catch |err| switch (err) {
                // A metadata leadership change cannot authorize stale shard reads.
                error.NotLeader => return error.CatalogRoutingUnavailable,
                else => return err,
            }) orelse return error.TopologyChanged;
            defer routing.deinit(self.peer.alloc);
            const snapshot = routing.snapshot.value;
            if (routing.table_id != self.binding.table_id or snapshot.metadata_group_id != self.binding.metadata_group or
                !std.meta.eql(snapshot.metadata_incarnation, @as(?metadata.MetadataClusterIncarnation, self.binding.metadata_incarnation))) return error.TopologyChanged;
            for (routing.ranges) |range| if (range.group_id == group and routing.execution == .raft) return;
            return error.TopologyChanged;
        }

        const WorkObservation = struct {
            mount: *Self,
            assignment: ?shard_work.Assignment = null,
            decision: u256 = 0,

            pub fn open(capture: *WorkObservation, index: u64) !void {
                const self = capture.mount;
                const projection = self.apply.topology_apply_store orelse return error.StorageKernelOwnerUnavailable;
                const group = self.peer.log.config.group;
                capture.assignment = null;
                capture.decision = 0;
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
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            const quorum = self.workWait(cancellation);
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
            var prefix = try quorum.run(.admission, observeWork, .{ self, &observation, random });
            if (prefix == 0) {
                if (expected_generation != 0) return error.ShardWorkChanged;
                const barrier = try self.binding.activation(self.peer.alloc);
                defer self.peer.alloc.free(barrier);
                if (quorum.run(.admission, Peer.submitAfter, .{ self.peer, prefix, @as(u128, 0), barrier, random, self.max_rounds })) |_| {} else |err| {
                    if (err != error.PrefixChanged) return err;
                }
                prefix = try quorum.run(.admission, observeWork, .{ self, &observation, random });
            }
            const previous = if (observation.assignment) |assignment| assignment.generation else 0;
            if (observation.assignment) |assignment| {
                if (assignment.claim.previous == expected_generation and assignment.claim.node == config.node)
                    if (assignment.token(config, observation.decision)) |token| return token;
            }
            if (expected_generation != previous) return error.ShardWorkChanged;
            const claim = shard_work.Claim{ .previous = previous, .node = config.node };
            const command = claim.encode();
            const request_id = random.int(u128) | 1;
            const index = quorum.run(.admission, Peer.submitResultAfter, .{
                self.peer, prefix, request_id, &command, random, self.max_rounds, self.sink, self.max_entries,
            }) catch |err| switch (err) {
                error.PrefixChanged => return error.ShardWorkChanged,
                else => return err,
            };
            _ = try quorum.run(.admission, observeWork, .{ self, &observation, random });
            const token = try self.requireLocalWork(observation);
            if (token.generation != index) return error.ShardWorkChanged;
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
            return self.batchRouted(a, fence, table, incoming, cancellation, null, null, false, null);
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
            return self.batchRouted(a, fence, table, req, cancellation, null, null, false, identity);
        }

        pub fn batchOwned(self: *@This(), a: std.mem.Allocator, fence: metadata.CatalogRouteFence, table: []const u8, incoming: types.BatchRequest, cancellation: types.CancellationToken, token: WorkToken) !void {
            if (incoming.sync_level == .propose) return error.ApplicationResultsUnavailable;
            return self.batchRouted(a, fence, table, incoming, cancellation, token, null, false, null);
        }

        fn parentGeneration(ptr: *anyopaque, a: std.mem.Allocator, fence: metadata.CatalogRouteFence, table: []const u8, command: TopologyCommand, cancellation: types.CancellationToken) anyerror!void {
            const self: *Self = @ptrCast(@alignCast(ptr));
            try validateParentGeneration(command);
            return self.batchRouted(a, fence, table, .{ .relational_topology = command }, cancellation, null, null, true, null);
        }

        fn batchRouted(self: *@This(), a: std.mem.Allocator, fence: metadata.CatalogRouteFence, table: []const u8, incoming: types.BatchRequest, cancellation: types.CancellationToken, work_token: ?WorkToken, proposal_receipt: ?*types.OrderedApplyReceipt, parent_generation: bool, identity: ?RequestIdentity) !void {
            // Public ingress attaches this local callback even to an ordinary
            // insert. This profile admits no prepared seed packets to report.
            var req = incoming;
            req.seed_report = null;
            if (self.peer.log.config.application != try self.binding.applicationId()) return error.WrongTableApplication;
            const group = self.peer.log.config.group;
            if (fence.route.execution != .raft or fence.route.group_id != group or fence.table_id != self.binding.table_id or
                fence.metadata_group_id != self.binding.metadata_group or
                !std.meta.eql(fence.metadata_incarnation, @as(?metadata.MetadataClusterIncarnation, self.binding.metadata_incarnation)) or
                !std.mem.eql(u8, self.binding.table, table)) return error.TopologyChanged;
            if (req.activate_range_tracking) {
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
                if (!parent_generation) try validateRetirementControl(req);
                if (control.fence.role == .document_retirement_source and work_token == null) return error.ShardWorkChanged;
                if (control.fence.owner_group_id != group or !control.fence.namespace.eql(.{
                    .table_id = fence.table_id,
                    .shard_id = fence.route.identity_namespace.shard_id,
                    .range_id = fence.route.identity_namespace.range_id,
                })) return error.IdentityNamespaceMismatch;
            } else if (req.transaction) |txn| {
                if (self.binding.native_first or req.sync_level == .propose or req.restore_staging_scope != null or req.commit_requires == .direct_enrichments)
                    return error.UnsupportedTableCommand;
                switch (txn) {
                    .begin => |begin| if (begin.topology_epoch != fence.topology_epoch) return error.TopologyChanged,
                    .prepare => |prepare| if (prepare.topology_epoch != fence.topology_epoch) return error.TopologyChanged,
                    .resolve, .acknowledge, .acknowledge_many => {},
                    else => return error.UnsupportedTableCommand,
                }
            } else try requireRows(req);
            const required_protocol = writeProtocol(req);
            if (try runtime.DataServer.requiredRaftBatchProtocolVersion(a, req) > required_protocol) return error.UnsupportedRaftBatchProtocolVersion;
            if (req.sync_level != .propose and !self.sink.supportsCommandResults()) return error.ApplicationResultsUnavailable;

            const source = &self.apply.write_source;
            const deadline = source.catalog.routeFenceDeadline(fence) orelse source.catalog.budget(null).nowNs() +| 5 * std.time.ns_per_s;
            var clock = catalog.RoutingBudget.initIo(null, self.peer.io);
            clock.deadline_ns = clock.deadlineFrom(source.catalog.budget(deadline));
            clock.cancellation = fence.admission_cancellation;
            const quorum = ConsensusWait{ .io = self.peer.io, .clock = clock, .cancellation = cancellation };

            {
                var waiter: WriteQueue.Waiter = .{ .work = .{ .req = req, .fence = fence, .deadline = deadline, .quorum = quorum, .work_token = work_token, .proposal_receipt = proposal_receipt, .identity = identity } };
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
            const req = work.req;
            const deadline = work.deadline;
            const quorum = work.quorum;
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
                    error.QuorumUnavailable, error.ReadSlotUnavailable, error.PayloadUnavailable => {
                        try self.peer.io.sleep(.fromMilliseconds(25), .awake);
                        continue;
                    },
                    error.ProposalBudgetExhausted, error.ReadApplyBudgetExhausted => return error.StorageReadTemporarilyUnavailable,
                    error.ConfigurationSealed => return error.TopologyChanged,
                    else => return err,
                };
                // Hold the local structural admission only through the chosen
                // position. Local application may itself acquire storage gates.
                var encoded: []u8 = undefined;
                const index = blk: {
                    const decision = fence.protocol == metadata.CatalogRouteFence.decision_protocol;
                    var admission = try source.acquireProposalAdmission(a, table, fence, deadline, cancellation, decision);
                    defer admission.deinit();
                    var routing = (try catalog.authoritativeTableRoutingSnapshot(a, source.catalog, table, deadline)) orelse return error.TopologyChanged;
                    defer routing.deinit(a);
                    try self.checkRouting(table, fence, &routing, req, may_have_effects != null);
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
                    const active = try projection.raftBatchProtocolVersionForRequest(group);
                    if (active < row_protocol or active > decoder_version) return error.UnsupportedRaftBatchProtocolVersion;
                    const required = writeProtocol(req);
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
                    // This row profile cannot forward split deltas or write
                    // through a donor/receiver transition. Consult the local
                    // projection of the prefix that will authorize the slot.
                    {
                        var arena = std.heap.ArenaAllocator.init(a);
                        defer arena.deinit();
                        const temp = arena.allocator();
                        if ((try projection.currentSplitState(temp, group)) != null or
                            (try projection.currentMergeSourceState(temp, group)) != null or
                            (try projection.currentMergeReceiverState(temp, group)) != null) return error.TopologyChanged;
                    }
                    encoded = try self.encodeRows(a, req, required, if (owner) |*value| value.view() else null);
                    if (work.identity) |identity| {
                        const batch = encoded;
                        defer a.free(batch);
                        encoded = try request_identity.addToBatch(a, identity.digest, batch);
                    }
                    checkActive(source, fence, cancellation, deadline) catch |err| {
                        a.free(encoded);
                        return err;
                    };
                    if (may_have_effects != null) self.peer.validateProposalSize(encoded.len) catch |err| {
                        a.free(encoded);
                        return err;
                    };
                    var dispatched = false;
                    const dispatch_flag = if (work.proposal_receipt != null) &dispatched else may_have_effects;
                    break :blk quorum.runTracked(.row, Peer.submitAfter, .{ self.peer, prefix, id, encoded, random, self.max_rounds }, dispatch_flag) catch |err| {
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
                            checkActive(source, fence, cancellation, deadline) catch return error.RaftBatchWriteOutcomeUnknown;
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
            var proposal = try runtime.DataServer.raftBatchRequestForActiveProtocol(req, active, time);
            proposal.document_version_scheme = req.admittedDocumentVersionScheme(true);
            return runtime.DataServer.encodeAdmittedTableBatch(a, self.binding.table, proposal, active, time, owner);
        }

        fn checkRouting(self: *@This(), table: []const u8, fence: metadata.CatalogRouteFence, routing: *const catalog.AuthoritativeTableRoutingSnapshot, req: types.BatchRequest, grouped: bool) !void {
            const group = self.peer.log.config.group;
            const record = catalog.findTableByName(routing.snapshot.value.tables, table) orelse return error.TopologyChanged;
            if (routing.has_dag or record.sql_persistence != null or record.sql_materialized_view_id != null or
                record.storage.engine != .local or record.storage_migration != null) return error.UnsupportedTableCommand;
            if ((grouped or self.binding.native_first) and (record.schema_json.len != 0 or record.read_schema_json.len != 0 or !std.mem.eql(u8, record.indexes_json, "{}") or
                !std.mem.eql(u8, record.replication_sources_json, "[]") or record.restore_backup_id.len != 0))
                return if (grouped) error.IncompatibleQueuedRows else error.UnsupportedTableCommand;
            const current = routing.fenceForRoute(fence.route);
            if (current.table_id != fence.table_id or current.metadata_group_id != fence.metadata_group_id or
                !std.meta.eql(current.metadata_incarnation, fence.metadata_incarnation) or current.topology_epoch != fence.topology_epoch) return error.TopologyChanged;
            if (req.activate_range_tracking or artifactNamespace(req) != null or req.transaction != null or req.relational_topology != null) {
                for (routing.ranges) |range| {
                    if (range.group_id == group and std.meta.eql(routing.routeForRange(range), fence.route)) break;
                } else return error.TopologyChanged;
            }
            for (req.writes) |row| try checkKey(routing, fence, row.key);
            for (req.transforms) |row| try checkKey(routing, fence, row.key);
            for (req.deletes) |key| try checkKey(routing, fence, key);
            for (req.predicates) |predicate| try checkKey(routing, fence, predicate.key);
        }
    };
}

/// Keep competing local callers out of the optimistic predecessor path until
/// the current writer publishes its decision and required local result.
/// Remote proposers and recovery still arbitrate through consensus.
const WriteQueue = struct {
    mutex: std.Io.Mutex = .init,
    pending: std.DoublyLinkedList = .{},
    held: bool = false,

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
        if (limit <= 1 or batch.first.singleKey() == null) return;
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

    fn singleKey(self: QueuedRows) ?[]const u8 {
        const req = self.req;
        const fence = self.fence;
        if (self.identity != null or self.work_token != null or req.transaction != null or req.relational_topology != null or req.sync_level != .write or req.timestamp_ns != 0 or req.commit_requires != null or
            self.quorum.cancellation.ptr != null or fence.admission_cancellation.ptr != null or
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
        }
        work.req.writes = self.rows[0..num_rows];
        work.req.transforms = self.transforms[0..num_transforms];
        work.req.deletes = self.deletes[0..num_deletes];
        return work;
    }
};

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

fn writeProtocol(req: types.BatchRequest) u16 {
    if (forwarding.retirementControlProtocol(req)) |floor| return floor;
    if (req.relational_topology != null) return retirement_protocol;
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

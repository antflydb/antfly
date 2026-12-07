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

//! Receiver for the routed row batches produced by ProvisionedTableWriteSource.
//! The durable group application ID pins the row codec understood by every voter.
const std = @import("std");
const writes = @import("../api/table_writes.zig");
const catalog = @import("../api/table_catalog.zig");
const metadata = @import("../metadata/api.zig");
const ReadSafetyBarrier = @import("../raft/read_gate.zig").ReadSafetyBarrier;
const types = @import("antfly_local_sources").storage_db_types;
const runtime = @import("runtime.zig");
const protocol = @import("../common/data_raft_protocol.zig");
const incarnation = @import("antfly_local_sources").metadata_incarnation;

const linked_storage = @import("storage_source_options").control_only;
// This profile supports revisioned rows on both physical and linked owners.
pub const row_protocol = protocol.batch_row_producer_protocol_version;

/// Provision this binding independently on each voter, including on restart.
/// The manifest and authenticated peer frames use its application ID. Slot one
/// also binds the complete activation payload in the ordered history.
pub const Binding = struct {
    table: []const u8,
    table_id: u64,
    metadata_group: u64,
    metadata_incarnation: metadata.MetadataClusterIncarnation,

    pub fn applicationId(self: Binding) !u64 {
        if (self.table.len == 0 or self.table_id == 0 or self.metadata_group == 0 or !incarnation.isValid(self.metadata_incarnation))
            return error.InvalidTableBinding;
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update("antfly-quepaxa-routed-table-v1");
        hash.update(&self.metadata_incarnation);
        var fields: [18]u8 = undefined;
        std.mem.writeInt(u16, fields[0..2], row_protocol, .big);
        std.mem.writeInt(u64, fields[2..10], self.metadata_group, .big);
        std.mem.writeInt(u64, fields[10..18], self.table_id, .big);
        hash.update(&fields);
        hash.update(self.table);
        var digest: [32]u8 = undefined;
        hash.final(&digest);
        const id = std.mem.readInt(u64, digest[0..8], .big);
        return if (id != 0) id else error.InvalidTableBinding;
    }

    fn activation(self: Binding, a: std.mem.Allocator) ![]u8 {
        return std.json.Stringify.valueAlloc(a, .{ .table = self.table, .protocol_barrier = row_protocol, .batch = null, .quepaxa_table_v1 = .{
            .metadata_group = self.metadata_group,
            .incarnation = @as([]const u8, &self.metadata_incarnation),
            .table_id = self.table_id,
        } }, .{});
    }
};

pub fn Mount(comptime Peer: type, comptime Sink: type) type {
    return struct {
        peer: *Peer,
        sink: *Sink,
        apply: *runtime.RaftTableApplyStateMachine,
        binding: Binding,
        max_rounds: usize = 128,
        max_entries: usize = 128,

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
            return .{ .ptr = self, .vtable = &.{ .wait_read_safe = waitReadSafe, .wait_read_safe_controlled = waitReadSafeControlled } };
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

        fn missingFence(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: types.BatchRequest) anyerror!void {
            return error.CatalogRouteFenceRequired;
        }

        fn routed(ptr: *anyopaque, a: std.mem.Allocator, fence: metadata.CatalogRouteFence, table: []const u8, incoming: types.BatchRequest, cancellation: types.CancellationToken) anyerror!void {
            // Public ingress attaches this local callback even to an ordinary
            // insert. This profile admits no prepared seed packets to report.
            var req = incoming;
            req.seed_report = null;
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.peer.log.config.application != try self.binding.applicationId()) return error.WrongTableApplication;
            const group = self.peer.log.config.group;
            if (fence.route.execution != .raft or fence.route.group_id != group or fence.table_id != self.binding.table_id or
                fence.metadata_group_id != self.binding.metadata_group or
                !std.meta.eql(fence.metadata_incarnation, @as(?metadata.MetadataClusterIncarnation, self.binding.metadata_incarnation)) or
                !std.mem.eql(u8, self.binding.table, table)) return error.TopologyChanged;
            try requireRows(req);
            if (try runtime.DataServer.requiredRaftBatchProtocolVersion(a, req) > row_protocol) return error.UnsupportedRaftBatchProtocolVersion;
            if (req.sync_level != .propose and !self.sink.supportsCommandResults()) return error.ApplicationResultsUnavailable;

            const source = &self.apply.write_source;
            const deadline = source.catalog.routeFenceDeadline(fence) orelse source.catalog.budget(null).nowNs() +| 5 * std.time.ns_per_s;
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            const random = entropy.interface();
            var id: u128 = undefined;
            while (true) {
                try self.peer.io.randomSecure(std.mem.asBytes(&id));
                if (id != 0) break;
            }
            const barrier = try self.binding.activation(a);
            defer a.free(barrier);
            while (true) {
                try checkActive(source, fence, cancellation, deadline);
                const prefix = self.peer.readBarrier(self.sink, random, self.max_entries, self.max_rounds) catch |err| switch (err) {
                    error.RaftApplyWriterUnavailable, error.StorageOwnerAdmissionPending => {
                        try self.peer.io.sleep(.fromMilliseconds(1), .awake);
                        continue;
                    },
                    else => return err,
                };
                // Hold the local structural admission only through the chosen
                // position. Local application may itself acquire storage gates.
                var encoded: []u8 = undefined;
                const index = blk: {
                    var admission = try source.acquireRoutedWriteAdmission(a, table, fence, deadline, cancellation);
                    defer admission.deinit();
                    const catalog_cut = try self.checkRouting(a, table, fence, deadline, req);
                    const projection = self.apply.topology_apply_store orelse return error.StorageKernelOwnerUnavailable;
                    if (prefix == 0) {
                        // Every voter in this application understands this exact row
                        // profile. Persist the shared projection floor first so a
                        // cold follower enforces it before executing a producer row.
                        try checkActive(source, fence, cancellation, deadline);
                        _ = self.peer.submitAfter(0, 0, barrier, random, self.max_rounds) catch |err| {
                            if (err == error.PrefixChanged) continue;
                            return err;
                        };
                        continue;
                    }
                    {
                        try self.peer.mutex.lock(self.peer.io);
                        defer self.peer.mutex.unlock(self.peer.io);
                        const activation = try self.peer.log.receipt(0, @TypeOf(self.peer.log.*).digest(0, barrier));
                        if (activation != 1) return error.WrongTableApplication;
                    }
                    if (try projection.raftBatchProtocolVersionForRequest(group) != row_protocol) return error.UnsupportedRaftBatchProtocolVersion;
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
                    encoded = try self.encodeRows(a, req, fence, catalog_cut, deadline);
                    checkActive(source, fence, cancellation, deadline) catch |err| {
                        a.free(encoded);
                        return err;
                    };
                    break :blk self.peer.submitAfter(prefix, id, encoded, random, self.max_rounds) catch |err| {
                        a.free(encoded);
                        switch (err) {
                            error.PrefixChanged => continue,
                            error.FrameTooLarge, error.ConfigurationSealed => return err,
                            else => return error.RaftBatchWriteOutcomeUnknown,
                        }
                    };
                };
                defer a.free(encoded);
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
                _ = try result.requireSuccess();
                if (req.sync_level != .write) {
                    if (comptime linked_storage) {
                        const owner = self.apply.kernel_owner_source orelse return error.RaftBatchWriteOutcomeUnknown;
                        owner.waitForCurrentSyncGroupLocalWithCancellation(group, table, req.sync_level, cancellation) catch |err| return visibilityError(err);
                        source.publishStorageOwnerRuntimeStatusChange(a, group, table);
                    } else source.syncReplicatedBatchGroupLocalWithCancellation(a, group, table, req.sync_level, cancellation) catch |err| return visibilityError(err);
                }
                return;
            }
        }

        fn encodeRows(self: *@This(), a: std.mem.Allocator, req: types.BatchRequest, fence: metadata.CatalogRouteFence, catalog_cut: metadata.CatalogRoutingChangeToken, deadline: u64) ![]u8 {
            const table = self.binding.table;
            const Owner = @import("../api/kernel_owner_source.zig").ProvisionedKernelOwnerSource;
            var owner: ?Owner.LoadedDescriptor = if (comptime linked_storage)
                try (self.apply.kernel_owner_source orelse return error.StorageKernelOwnerUnavailable).loadDescriptorWithDeadline(a, fence.route.group_id, table, deadline)
            else
                null;
            defer if (owner) |*value| value.deinit(a);
            if (owner) |value| {
                const observed = value.catalog_observation orelse return error.TopologyChanged;
                if (!observed.eql(catalog_cut) or value.identity.table_id != fence.table_id or
                    value.identity.shard_id != fence.route.identity_namespace.shard_id or value.identity.range_id != fence.route.range_id or
                    value.restore != null or value.initial_child_bootstrap_json != null) return error.TopologyChanged;
            }
            const time: u64 = @intCast(@max(1, std.Io.Clock.real.now(self.peer.io).nanoseconds));
            var proposal = try runtime.DataServer.raftBatchRequestForActiveProtocol(req, row_protocol, time);
            proposal.document_version_scheme = req.admittedDocumentVersionScheme(true);
            return runtime.DataServer.encodeAdmittedTableBatch(a, table, proposal, row_protocol, time, if (owner) |*v| v.view() else null);
        }

        fn checkRouting(self: *@This(), a: std.mem.Allocator, table: []const u8, fence: metadata.CatalogRouteFence, deadline: u64, req: types.BatchRequest) !metadata.CatalogRoutingChangeToken {
            const group = self.peer.log.config.group;
            var routing = (try catalog.authoritativeTableRoutingSnapshot(a, self.apply.write_source.catalog, table, deadline)) orelse return error.TopologyChanged;
            defer routing.deinit(a);
            const record = catalog.findTableByName(routing.snapshot.value.tables, table) orelse return error.TopologyChanged;
            if (routing.has_dag or record.sql_persistence != null or record.sql_materialized_view_id != null or
                record.storage.engine != .local or record.storage_migration != null) return error.UnsupportedTableCommand;
            const current = routing.fenceForRoute(fence.route);
            if (current.table_id != fence.table_id or current.metadata_group_id != fence.metadata_group_id or
                !std.meta.eql(current.metadata_incarnation, fence.metadata_incarnation) or current.topology_epoch != fence.topology_epoch) return error.TopologyChanged;
            for (req.writes) |row| try checkKey(&routing, fence, row.key);
            for (req.transforms) |row| try checkKey(&routing, fence, row.key);
            for (req.deletes) |key| try checkKey(&routing, fence, key);
            try self.apply.write_source.preflightDenseRepairWriteAdmission(group, table);
            if (req.writes.len != 0 or req.transforms.len != 0) try self.apply.write_source.preflightGroupedSourceWriteAdmission(a, group, table, req);
            return .fromSnapshot(routing.snapshot.value);
        }
    };
}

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

fn requireRows(req: types.BatchRequest) !void {
    if (req.source_producer != .unlabelled and req.source_producer != .ordinary) return error.UnsupportedTableCommand;
    if (req.commit_requires == .direct_enrichments or (req.writes.len == 0 and req.transforms.len == 0 and req.deletes.len == 0))
        return error.UnsupportedTableCommand;
    const defaults: types.BatchRequest = .{};
    inline for (@typeInfo(types.BatchRequest).@"struct".field_names) |field| {
        if (comptime std.mem.eql(u8, field, "writes") or std.mem.eql(u8, field, "transforms") or std.mem.eql(u8, field, "deletes") or
            std.mem.eql(u8, field, "source_producer") or std.mem.eql(u8, field, "sync_level") or std.mem.eql(u8, field, "timestamp_ns") or std.mem.eql(u8, field, "commit_requires")) continue;
        const v = @field(req, field);
        if (comptime @typeInfo(@TypeOf(v)) == .pointer and @typeInfo(@TypeOf(v)).pointer.size == .slice) {
            if (v.len != 0) return error.UnsupportedTableCommand;
        } else if (!std.meta.eql(v, @field(defaults, field))) return error.UnsupportedTableCommand;
    }
}

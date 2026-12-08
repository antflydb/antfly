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

//! Local lifecycle of a table voter. The data server owns the listener,
//! placement authority, and the shared application and storage owners.
const std = @import("std");
const qp = @import("quepaxa");
const transport = @import("../raft/transport/mod.zig");
const managed_host = @import("../raft/managed_host.zig");
const wal = @import("../storage/wal_runtime.zig");
const state_machine = @import("../raft/state_machine/mod.zig");
const placement = @import("../metadata/initial_placement.zig");
const metadata = @import("../metadata/api.zig");
const table = @import("quepaxa_table.zig");
const TableApply = @import("runtime.zig").RaftTableApplyStateMachine;
const Checkpoint = state_machine.QuePaxaCheckpointedApply;
const committedEntry = @import("../raft/state_machine/quepaxa_apply.zig").committedEntry;
const linked_storage = @import("storage_source_options").control_only;

pub const Router = transport.QuePaxaRouter(qp.wire);

pub const PlacementAuthority = struct {
    catalog: metadata.CatalogIdentity,
    assignment: placement.Admission,
    /// Identity obtained from the local physical replica root.
    local_root: placement.Genesis.Member,

    pub fn requireLocalRoot(self: PlacementAuthority, node: u64) !void {
        const genesis = self.assignment.genesis;
        const intent = self.assignment.intent;
        try genesis.validate();
        if (!genesis.matchesPlacement(intent) or intent.record.local_node_id != node) return error.WrongReplicaPlacement;
        const member = genesis.members[@intCast(intent.record.replica_id - 1)];
        if (!std.meta.eql(member, self.local_root)) return error.WrongReplicaRoot;
    }
};

pub fn Replica(comptime voters: usize) type {
    const Log = qp.ReplicaLog(voters, wal.WAL);
    const Peer = transport.QuePaxaPeer(Log);
    const Genesis = table.Genesis(Log);
    const Mount = table.Mount(Peer, Checkpoint);
    return struct {
        const Self = @This();
        const Follower = transport.QuePaxaFollower(Peer, Checkpoint);

        pub const Options = struct {
            root: []const u8,
            mode: Genesis.Mode,
            /// Data-server root, outside the per-shard directory.
            admission_root: ?[]const u8 = null,
            authority: PlacementAuthority,
            binding: table.Binding,
            executor: transport.RequestExecutor,
            peer: Peer.Config,
            apply: *TableApply,
            projection: *managed_host.DataApplyStore,
            max_local_batch: usize = 32,
        };

        alloc: std.mem.Allocator,
        genesis: Genesis,
        journal: wal.WAL,
        log: Log,
        results: TableApply.QuePaxaResults,
        machine: state_machine.DataStateMachine,
        checkpoint: Checkpoint,
        peer: Peer,
        mount: Mount,
        registration: table.TableHost.ReplicaRegistration(Router),
        follower: Follower,

        /// The parent directory must exist. The application, routers,
        /// transport and live peer resolver must outlive this replica.
        /// The caller supplies the current assignment and its immutable genesis.
        pub fn open(host: *table.TableHost, router: *Router, options: Options) !*Self {
            const a = host.alloc;
            const io = host.io;
            var binding = options.binding;
            const authority = options.authority;
            const genesis = authority.assignment.genesis;
            try authority.requireLocalRoot(host.node);
            if (genesis.members.len != voters or genesis.table_id != binding.table_id or
                !std.meta.eql(genesis.fk_reservation, binding.fk_reservation))
                return error.WrongReplicaPlacement;
            if (authority.assignment.private_initial) |private| {
                try private.requireReservation(genesis.fk_reservation orelse return error.WrongReplicaPlacement);
                if (!std.mem.eql(u8, private.table_name, binding.table)) return error.WrongReplicaPlacement;
            }
            var members: [voters]u64 = undefined;
            for (&members, genesis.members) |*node, peer| node.* = peer.node_id;
            const config: Log.Config = .{
                .group = genesis.group_id,
                .node = host.node,
                .members = members,
                .epoch = 1,
                .ordered_membership = true,
                .incarnation = binding.metadata_incarnation,
                .application = try binding.applicationId(),
            };
            if (binding.metadata_group != host.metadata_group or binding.metadata_group != authority.catalog.metadata_group_id or
                !std.meta.eql(binding.metadata_incarnation, host.metadata_incarnation) or
                !std.meta.eql(binding.metadata_incarnation, authority.catalog.metadata_incarnation))
                return error.WrongTableHost;
            if (options.apply.topology_apply_store != options.projection)
                return error.WrongTableProjection;

            const self = try a.create(Self);
            errdefer a.destroy(self);
            self.alloc = a;
            binding.table = try a.dupe(u8, binding.table);
            errdefer a.free(binding.table);
            var peer_config = options.peer;
            var initialized_endpoints: usize = 0;
            errdefer for (peer_config.endpoints[0..initialized_endpoints]) |endpoint| a.free(endpoint);
            for (&peer_config.endpoints) |*endpoint| {
                endpoint.* = try a.dupe(u8, endpoint.*);
                initialized_endpoints += 1;
            }
            const parent = try std.Io.Dir.cwd().openDir(io, std.fs.path.dirname(options.root) orelse ".", .{});
            defer parent.close(io);
            const fs = @import("antfly_runtime_fs").fs_paths;
            const admission_dir = if (options.admission_root) |root_path|
                try std.Io.Dir.cwd().openDir(io, root_path, .{})
            else
                null;
            defer if (admission_dir) |dir| dir.close(io);
            var marker_buf: [96]u8 = undefined;
            const marker = try std.fmt.bufPrint(&marker_buf, "quepaxa-data-admitted-{d}", .{config.group});
            const admitted = if (admission_dir) |dir| blk: {
                dir.access(io, marker, .{}) catch |err| switch (err) {
                    error.FileNotFound => break :blk false,
                    else => return err,
                };
                break :blk true;
            } else false;
            self.genesis = try Genesis.open(io, parent, std.fs.path.basename(options.root), config, if (admitted) .recover else options.mode);
            errdefer self.genesis.deinit();
            const wal_path = try std.fmt.allocPrintSentinel(a, "{s}/wal", .{options.root}, 0);
            defer a.free(wal_path);
            self.journal = try wal.WAL.open(wal_path.ptr, wal.WalOptions{ .backend = .lsm });
            errdefer self.journal.close();
            self.log = try self.genesis.openLog(a, &self.journal);
            errdefer self.log.deinit();
            self.results = .{ .table = options.apply, .native_first = if (binding.native_first) .{
                .application = config.application,
                .table_name = binding.table,
            } else null };
            errdefer self.results.deinit();
            self.machine = .{
                .alloc = a,
                .applied_sink = state_machine.noopAppliedIndexSink(),
                .snapshot_builder = managed_host.dataApplySnapshotBuilder(options.projection),
                .delegate = options.apply.stateMachine(),
            };
            self.checkpoint = try self.genesis.openApplication(&self.log, self.machine.stateMachine(), self.results.observer());
            errdefer self.checkpoint.deinit();
            try self.validateProjection(options.projection);
            try self.genesis.finish(&self.log, &self.checkpoint);
            if (admission_dir) |dir| {
                const file = try dir.createFile(io, marker, .{ .truncate = false });
                defer file.close(io);
                try file.sync(io);
                try fs.syncDirectoryHandlePortable(io, dir);
            }
            self.peer = .{ .alloc = a, .io = io, .log = &self.log, .transport = options.executor, .config = peer_config };
            self.mount = .{ .peer = &self.peer, .sink = &self.checkpoint, .apply = options.apply, .binding = binding, .max_local_batch = options.max_local_batch };
            self.follower = .{ .peer = &self.peer, .sink = &self.checkpoint, .idle_ms = 25, .entry_budget = self.mount.max_entries };
            self.registration = try host.mountReplica(router, &self.mount);
            return self;
        }

        fn validateProjection(self: *Self, projection: *managed_host.DataApplyStore) !void {
            const group = self.log.config.group;
            const complete = try self.checkpoint.appliedIndex(group);
            const batch = try projection.latestBatch(group);
            const index = if (batch) |value| value.commit_index else 0;
            // A crash can leave the projection one command ahead of the
            // shared checkpoint. The application still replays that slot.
            if (index < complete or index - complete > 1 or index > self.log.committed)
                return error.ProjectionCheckpointMismatch;
            if (index == 0) return;

            const decided = (try self.log.next(self.alloc, index - 1)) orelse return error.ProjectionCheckpointMismatch;
            defer decided.content.deinit(self.alloc);
            const entry = committedEntry(decided);
            const latest = batch.?;
            if (latest.last_entry_index != index or latest.last_entry_term != entry.term)
                return error.ProjectionCheckpointMismatch;
            const max_bytes = @max(entry.data.len, 1);
            if (comptime linked_storage) {
                var stored = try projection.committedNormalEntry(group, entry.term, index, max_bytes);
                defer stored.deinit();
                if (!std.mem.eql(u8, entry.data, stored.bytes())) return error.ProjectionCheckpointMismatch;
            } else {
                const stored = try projection.committedNormalEntry(self.alloc, group, entry.term, index, max_bytes);
                defer self.alloc.free(stored);
                if (!std.mem.eql(u8, entry.data, stored)) return error.ProjectionCheckpointMismatch;
            }
        }

        /// Start catch-up after the serving endpoints are installed.
        pub fn startFollowing(self: *Self) !void {
            try self.follower.start();
        }

        pub fn appliedIndex(self: *Self) !u64 {
            try self.follower.check();
            try self.peer.mutex.lock(self.peer.io);
            defer self.peer.mutex.unlock(self.peer.io);
            return self.checkpoint.appliedIndex(self.log.config.group);
        }

        pub fn deinit(self: *Self) void {
            self.follower.stop();
            self.registration.unmount() catch unreachable;
            self.checkpoint.deinit();
            self.results.deinit();
            self.log.deinit();
            self.journal.close();
            self.genesis.deinit();
            for (self.peer.config.endpoints) |endpoint| self.alloc.free(endpoint);
            self.alloc.free(self.mount.binding.table);
            self.alloc.destroy(self);
        }
    };
}

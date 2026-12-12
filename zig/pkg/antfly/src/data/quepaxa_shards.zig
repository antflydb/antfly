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
const replica = @import("quepaxa_replica.zig");
const table = @import("quepaxa_table.zig");
const transport = @import("../raft/transport/mod.zig");
const resolver = @import("../replication/peer_resolver.zig");
const history = @import("quepaxa_history_archives.zig");
const CatalogIdentity = @import("../metadata/api.zig").CatalogIdentity;

pub fn successorReplicaPath(a: std.mem.Allocator, genesis_path: []const u8, epoch: u64) ![]const u8 {
    return std.fmt.allocPrint(a, "{s}-quepaxa-epoch-{d}", .{ genesis_path, epoch });
}

pub const Host = struct {
    pub const Replica = replica.Replica(3);
    const follower_workers = 4;

    alloc: std.mem.Allocator,
    io: std.Io,
    key: [32]u8,
    router: replica.Router,
    endpoints: resolver.MemoryPeerResolver,
    executor: transport.StdHttpExecutor,
    followers: Replica.FollowerScheduler,
    mutex: std.Io.Mutex = .init,
    table_host: ?*table.TableHost = null,
    // Retain classification after draining a QuePaxa assignment. Native
    // Raft return targets also reserve a route before the listener starts.
    groups: std.AutoHashMapUnmanaged(u64, Mount) = .empty,
    next_mount_generation: u64 = 1,
    history_archives: std.ArrayList(*history.Archive) = .empty,
    history_catalog: ?CatalogIdentity = null,

    const Mount = struct {
        replica: ?*Replica = null,
        generation: u64 = 0,
        missing_log_reported: bool = false,
        retained_merge: ?u64 = null,
    };

    pub fn init(a: std.mem.Allocator, io: std.Io, key: [32]u8) !*Host {
        const host = try a.create(Host);
        errdefer a.destroy(host);
        host.* = .{
            .alloc = a,
            .io = io,
            .key = key,
            .router = .{ .alloc = a, .io = io },
            .endpoints = .init(a),
            .executor = transport.StdHttpExecutor.init(a, .{ .resolve_before_connect = true }),
            .followers = .{ .io = io },
        };
        errdefer host.executor.deinit();
        try host.followers.start(follower_workers);
        return host;
    }

    pub fn bind(self: *Host, node: u64, catalog: CatalogIdentity) !*table.TableHost {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (self.table_host) |host| {
            if (host.node != node or host.metadata_group != catalog.metadata_group_id or
                !std.mem.eql(u8, &host.metadata_incarnation, &catalog.metadata_incarnation))
                return error.CatalogGenerationChanged;
            return host;
        }
        const host = try self.alloc.create(table.TableHost);
        host.* = .{
            .alloc = self.alloc,
            .io = self.io,
            .node = node,
            .metadata_group = catalog.metadata_group_id,
            .metadata_incarnation = catalog.metadata_incarnation,
        };
        self.table_host = host;
        return host;
    }

    pub const Route = union(enum) {
        raft,
        unavailable,
        mounted: *table.TableHost,
    };

    pub fn route(self: *Host, group: u64) Route {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const entry = self.groups.get(group) orelse return .raft;
        const mounted = entry.replica orelse return .unavailable;
        if (entry.retained_merge != null or !mounted.mount.publicServing()) return .unavailable;
        return .{ .mounted = self.table_host.? };
    }

    /// Changes on every mount, including a reopen of the same storage root.
    pub fn localMountGeneration(self: *Host, group: u64) ?u64 {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const mount = self.groups.get(group) orelse return null;
        return if (mount.replica != null) mount.generation else null;
    }

    pub fn mountedPlacementVersion(self: *Host, group: u64) ?u64 {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const entry = self.groups.get(group) orelse return null;
        const mounted = entry.replica orelse return null;
        return mounted.placement_version;
    }

    /// Membership from the mounted manifest at the observed catalog placement.
    /// The report uses only this roster, so ordinary Raft role fields stay empty.
    pub fn publicVoters(self: *Host, group: u64, placement_version: u64) ?[3]u64 {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const entry = self.groups.get(group) orelse return null;
        const mounted = entry.replica orelse return null;
        if (entry.retained_merge != null or mounted.placement_version != placement_version or !mounted.mount.publicServing()) return null;
        return mounted.mount.peer.log.config.members;
    }

    pub fn splitCutoverReady(self: *Host, group: u64, request: @import("../metadata/quepaxa_split_cutover.zig").Readiness) bool {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const entry = self.groups.get(group) orelse return false;
        const mounted = entry.replica orelse return false;
        const binding = mounted.mount.binding;
        const cfg = mounted.mount.peer.log.config;
        return cfg.node == request.node_id and cfg.epoch == request.epoch and
            binding.table_id == request.table_id and binding.metadata_group == request.metadata_group and
            std.meta.eql(binding.metadata_incarnation, request.metadata_incarnation);
    }

    pub fn hasMergeArtifactOwner(self: *Host, group: u64, table_name: []const u8, table_id: u64) bool {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const entry = self.groups.get(group) orelse return false;
        const mounted = entry.replica orelse return false;
        return entry.retained_merge == null and mounted.mount.publicServing() and mounted.mount.binding.table_id == table_id and
            std.mem.eql(u8, mounted.mount.binding.table, table_name);
    }

    pub fn workRoutingMount(self: *Host, group: u64, request: @import("../replication/shard_work_routing.zig").Request, work: ?table.WorkToken) ?*table.TableHost {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const entry = self.groups.get(group) orelse return null;
        const mounted = entry.replica orelse return null;
        const binding = mounted.mount.binding;
        const cfg = mounted.mount.peer.log.config;
        if (entry.retained_merge != request.retained_merge or
            (entry.retained_merge == null and !mounted.mount.publicServing()) or
            mounted.placement_version != request.placement_version or
            cfg.node != request.node or binding.table_id != request.table_id or
            binding.metadata_group != request.metadata_group or !std.meta.eql(binding.metadata_incarnation, request.metadata_incarnation))
            return null;
        if (work) |token| {
            if (token.group != group or token.node != cfg.node or token.application != cfg.application or
                token.configuration != cfg.epoch or !std.meta.eql(@as(?[32]u8, token.incarnation), cfg.incarnation))
                return null;
        }
        return self.table_host;
    }

    pub fn splitDestination(self: *Host, group: u64, table_name: []const u8) !*table.TableHost {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const mounted = (self.groups.get(group) orelse return error.GroupLeaderUnavailable).replica orelse return error.GroupLeaderUnavailable;
        if (mounted.mount.binding.split_binding == null or !std.mem.eql(u8, mounted.mount.binding.table, table_name))
            return error.TopologyChanged;
        return self.table_host.?;
    }

    pub fn mountedSplitReservation(self: *Host, group: u64) ?@import("../metadata/initial_placement.zig").SplitReservation {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const mounted = (self.groups.get(group) orelse return null).replica orelse return null;
        const binding = mounted.mount.binding.split_binding orelse return null;
        return binding.reservation;
    }

    /// Caller holds the data server's reconciliation lock for the borrow.
    pub fn servingReplica(self: *Host, group: u64) ?*Replica {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const entry = self.groups.get(group) orelse return null;
        return entry.replica;
    }

    pub fn peerConfig(self: *Host) @FieldType(Replica.Options, "peer") {
        return .{
            .key = self.key,
            .peer_resolver = self.endpoints.resolver(),
            .max_frame_bytes = 16 * 1024 * 1024,
            .request_timeout_ms = 1000,
            .decoder_version = table.decoder_version,
        };
    }

    pub fn initialChildReplicaId(self: *Host, group: u64, generation: u64) !u64 {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const mount = self.groups.get(group) orelse return error.GenerationAdmissionPending;
        if (mount.generation != generation) return error.GenerationAdmissionPending;
        const opened = mount.replica orelse return error.GenerationAdmissionPending;
        if (opened.mount.binding.fk_reservation == null) return error.InitialChildPublicationChanged;
        return @as(u64, @intCast(opened.log.local)) + 1;
    }

    pub fn remember(self: *Host, group: u64) !void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const entry = try self.groups.getOrPut(self.alloc, group);
        if (!entry.found_existing) entry.value_ptr.* = .{};
    }

    pub fn reportMissingLog(self: *Host, group: u64) bool {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const mount = self.groups.getPtr(group).?;
        if (mount.missing_log_reported) return false;
        mount.missing_log_reported = true;
        return true;
    }

    pub fn retainedMerge(self: *Host, group: u64) ?u64 {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        return (self.groups.get(group) orelse return null).retained_merge;
    }

    pub fn retainMerge(self: *Host, group: u64, transition: u64) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const entry = self.groups.getPtr(group).?;
        std.debug.assert(entry.replica != null);
        entry.retained_merge = transition;
    }

    pub fn publish(self: *Host, group: u64, opened: *Replica, retained_merge: ?u64) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const entry = self.groups.getPtr(group).?;
        std.debug.assert(entry.replica == null);
        entry.* = .{ .replica = opened, .generation = self.next_mount_generation, .retained_merge = retained_merge };
        self.next_mount_generation += 1;
    }

    pub fn mountedGroups(self: *Host, a: std.mem.Allocator) ![]u64 {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        var groups: std.ArrayListUnmanaged(u64) = .empty;
        errdefer groups.deinit(a);
        var entries = self.groups.iterator();
        while (entries.next()) |entry| {
            if (entry.value_ptr.replica != null) try groups.append(a, entry.key_ptr.*);
        }
        return groups.toOwnedSlice(a);
    }

    fn takeReplica(self: *Host, group: u64) ?*Replica {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const entry = self.groups.getPtr(group) orelse return null;
        const opened = entry.replica;
        entry.* = .{};
        return opened;
    }

    pub fn retire(self: *Host, group: u64) void {
        if (self.takeReplica(group)) |opened| opened.deinit();
    }

    /// Called under the data server's reconciliation lock after the catalog
    /// has retired this placement. Old application routes drain before the
    /// read-only history route opens.
    pub fn retireWithHistory(self: *Host, group: u64, root: []const u8, catalog: CatalogIdentity) void {
        const opened = self.takeReplica(group) orelse return;
        var name_buf: [48]u8 = undefined;
        const node = opened.log.config.node;
        const name = history.publish(self.alloc, self.io, root, &opened.peer, catalog, &name_buf) catch |err| blk: {
            std.log.warn("QuePaxa history archive publication failed group_id={d} err={s}", .{ group, @errorName(err) });
            break :blk null;
        };
        opened.deinit();
        if (name) |entry| self.mountHistory(root, entry, node, catalog) catch |err| {
            std.log.warn("QuePaxa history archive mount failed group_id={d} err={s}", .{ group, @errorName(err) });
        };
    }

    pub fn hasHistory(self: *const Host, group: u64, epoch: u64) bool {
        for (self.history_archives.items) |archive|
            if (archive.log.config.group == group and archive.log.config.epoch == epoch) return true;
        return false;
    }

    pub fn recoverRetiredHistory(self: *Host, root: []const u8, source: []const u8, catalog: CatalogIdentity, config: Replica.LogConfig, ready: @import("../metadata/quepaxa_successor_plan.zig").ReadyCut) !void {
        if (self.hasHistory(config.group, config.epoch)) return;
        if (ready.group != config.group or ready.predecessor_epoch != config.epoch) return error.WrongPredecessorHistory;
        var name_buf: [48]u8 = undefined;
        const cut: @import("quepaxa").membership.Anchor = .{ .index = ready.cut.index, .hash = ready.cut.hash };
        const name = (try history.publishRetired(self.alloc, self.io, root, source, catalog, config, cut, ready.plan_digest, self.peerConfig(), self.executor.executor(), &name_buf)) orelse return;
        try self.mountHistory(root, name, config.node, catalog);
    }

    fn mountHistory(self: *Host, root: []const u8, name: []const u8, node: u64, catalog: CatalogIdentity) !void {
        const archive = (try history.open(self.alloc, self.io, root, name, node, catalog, self.peerConfig(), self.executor.executor())) orelse return;
        errdefer archive.deinit(self.alloc);
        try self.history_archives.ensureUnusedCapacity(self.alloc, 1);
        archive.registration = self.router.mount(&archive.peer) catch |err| switch (err) {
            error.PeerAlreadyMounted => {
                archive.deinit(self.alloc);
                return;
            },
            else => return err,
        };
        self.history_archives.appendAssumeCapacity(archive);
        self.reclaimHistorySource(root, archive) catch |err| {
            std.log.warn("QuePaxa retired WAL reclamation failed name={s} err={s}", .{ name, @errorName(err) });
        };
    }

    fn reclaimHistorySource(self: *Host, root: []const u8, archive: *history.Archive) !void {
        const cfg = archive.log.config;
        var layout = try @import("../raft/storage/mod.zig").ReplicaPathLayout.initForLocalNode(self.alloc, root, cfg.group, cfg.node);
        defer layout.deinit(self.alloc);
        if (cfg.epoch == 1) return archive.reclaimOriginalWal(self.alloc, layout.root_dir);
        const source = try successorReplicaPath(self.alloc, layout.root_dir, cfg.epoch);
        defer self.alloc.free(source);
        try archive.reclaimOriginalWal(self.alloc, source);
    }

    pub fn restoreHistory(self: *Host, root: []const u8, node: u64, catalog: CatalogIdentity) !void {
        if (std.meta.eql(self.history_catalog, @as(?CatalogIdentity, catalog))) return;
        for (self.history_archives.items) |archive| archive.deinit(self.alloc);
        self.history_archives.clearRetainingCapacity();
        self.history_catalog = null;
        const path = try history.catalogPath(self.alloc, root, catalog);
        defer self.alloc.free(path);
        const dir = std.Io.Dir.cwd().openDir(self.io, path, .{ .iterate = true, .follow_symlinks = false }) catch |err| switch (err) {
            error.FileNotFound => {
                self.history_catalog = catalog;
                return;
            },
            else => return err,
        };
        defer dir.close(self.io);
        const fs = @import("antfly_runtime_fs").fs_paths;
        // Settle a published directory whose creator lost the rename response.
        try fs.syncDirectoryHandlePortable(self.io, dir);
        var entries = dir.iterate();
        while (try entries.next(self.io)) |entry| {
            if (entry.kind != .directory or std.mem.startsWith(u8, entry.name, ".")) continue;
            self.mountHistory(root, entry.name, node, catalog) catch |err| {
                std.log.warn("QuePaxa history archive recovery failed name={s} err={s}", .{ entry.name, @errorName(err) });
            };
        }
        self.history_catalog = catalog;
    }

    /// Called after the guarded Raft replica has been durably admitted and
    /// published by the data runtime. The previous mount must have drained.
    pub fn publishReturnedRoute(self: *Host, group: u64) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const entry = self.groups.get(group) orelse return;
        if (entry.replica == null) _ = self.groups.remove(group);
    }

    /// Call after stopping reconciliation and draining the listeners.
    pub fn deinit(self: *Host) void {
        var entries = self.groups.iterator();
        while (entries.next()) |entry| {
            if (entry.value_ptr.replica) |mounted| mounted.deinit();
        }
        self.followers.stop();
        for (self.history_archives.items) |archive| archive.deinit(self.alloc);
        self.history_archives.deinit(self.alloc);
        self.groups.deinit(self.alloc);
        if (self.table_host) |host| {
            host.deinit();
            self.alloc.destroy(host);
        }
        self.router.deinit();
        self.executor.deinit();
        self.endpoints.deinit();
        @memset(&self.key, 0);
        self.alloc.destroy(self);
    }
};

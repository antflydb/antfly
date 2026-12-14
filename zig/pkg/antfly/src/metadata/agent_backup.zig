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

//! Consistent checkpoint capture for co-located Raft catalog and QuePaxa job voters.
const std = @import("std");
const checkpoint = @import("replication_checkpoint");
const metadata_snapshot = @import("quepaxa_snapshot.zig");
const Grant = @import("agent_placement_record.zig").Grant;
const RequestContext = @import("antfly_local_sources").api_operation.RequestContext;
const raft_storage = @import("../raft/storage/mod.zig");
const metadata_storage = @import("storage/mod.zig");
const Hmac = std.crypto.auth.hmac.sha2.HmacSha256;
const magic = "AFAGBKP1";
const header_size = 160;
const tag_size = 32;
pub const max_package_bytes = 2 * @as(u64, @import("quepaxa").wire.Protocol(3).max_handoff_snapshot_bytes) + header_size + tag_size;

fn startTag(key: [32]u8) Hmac {
    var mac = Hmac.init(&key);
    mac.update("Antfly paired agent backup v1");
    return mac;
}

pub const CatalogPin = struct {
    grant: Grant,
    index: u64,
    term: u64,
    source: checkpoint.Pin,
};

pub const Cut = struct {
    catalog: CatalogPin,
    jobs: metadata_snapshot.Pinned,

    pub fn deinit(self: Cut) void {
        self.jobs.deinit();
        self.catalog.source.deinit();
    }

    /// Publish both checkpoints together. The package binds their exact cuts,
    /// source grant and payloads before the destination name becomes visible.
    pub fn write(self: Cut, a: std.mem.Allocator, io: std.Io, dir: std.Io.Dir, name: []const u8, key: [32]u8, limit: u64, request: RequestContext) !void {
        if (name.len == 0 or std.mem.indexOfAny(u8, name, "/\\\x00") != null or std.mem.eql(u8, name, ".") or std.mem.eql(u8, name, ".."))
            return error.InvalidAgentBackupName;
        try request.ensureActive();
        var catalog = try self.catalog.source.materialize(a);
        defer catalog.deinit(a);
        var jobs = try self.jobs.source.materialize(a);
        defer jobs.deinit(a);
        const size = try packageSize(catalog.len(), jobs.len());
        if (size > limit) return error.SnapshotTooLarge;

        var header: [header_size]u8 = undefined;
        header[0..8].* = magic.*;
        header[8..88].* = try self.catalog.grant.encode();
        std.mem.writeInt(u64, header[88..96], self.catalog.index, .big);
        std.mem.writeInt(u64, header[96..104], self.catalog.term, .big);
        std.mem.writeInt(u64, header[104..112], self.jobs.index, .big);
        header[112..144].* = self.jobs.prefix;
        std.mem.writeInt(u64, header[144..152], catalog.len(), .big);
        std.mem.writeInt(u64, header[152..160], jobs.len(), .big);

        var destination = try dir.createFileAtomic(io, name, .{ .replace = false, .permissions = .fromMode(0o600) });
        defer destination.deinit(io);
        var file_writer = destination.file.writerStreaming(io, &.{});
        var buffer: [64 * 1024]u8 = undefined;
        var authenticated = std.Io.Writer.Hashed(Hmac).initHasher(&file_writer.interface, startTag(key), &buffer);
        const out = &authenticated.writer;
        out.writeAll(&header) catch |err| return file_writer.err orelse err;
        writeMaterialization(catalog, out) catch |err| return file_writer.err orelse err;
        writeMaterialization(jobs, out) catch |err| return file_writer.err orelse err;
        out.flush() catch |err| return file_writer.err orelse err;
        file_writer.interface.writeAll(&authenticated.hasher.finalResult()) catch |err| return file_writer.err orelse err;
        if (try destination.file.length(io) != size) return error.InvalidAgentBackup;
        try destination.file.sync(io);
        try request.ensureActive();
        try destination.link(io);
        try @import("antfly_runtime_fs").fs_paths.syncDirectoryHandlePortable(io, dir);
    }
};

fn writeMaterialization(image: checkpoint.Materialization, out: *std.Io.Writer) !void {
    switch (image) {
        .bytes => |bytes| try out.writeAll(bytes),
        .artifact => |artifact| try artifact.writeTo(out),
    }
}

fn packageSize(catalog_len: u64, jobs_len: u64) !u64 {
    if (catalog_len == 0 or jobs_len == 0) return error.InvalidAgentBackup;
    return try std.math.add(u64, header_size + tag_size, try std.math.add(u64, catalog_len, jobs_len));
}

pub const Package = struct {
    grant: Grant,
    catalog_index: u64,
    catalog_term: u64,
    catalog_payload: []const u8,
    jobs: metadata_snapshot.Snapshot,

    pub const FileImage = struct {
        io: std.Io,
        mapping: std.Io.File.MemoryMap,
        package: Package,

        pub fn deinit(self: *FileImage) void {
            const file = self.mapping.file;
            self.mapping.destroy(self.io);
            file.close(self.io);
        }
    };

    pub fn openFile(io: std.Io, path: []const u8, expected: Grant, key: [32]u8, limit: u64) !FileImage {
        const file = try std.Io.Dir.cwd().openFile(io, path, .{ .follow_symlinks = false });
        errdefer file.close(io);
        const size = try file.length(io);
        if (size > limit) return error.SnapshotTooLarge;
        if (size <= header_size + tag_size) return error.InvalidAgentBackup;
        var mapping = try file.createMemoryMap(io, .{
            .len = std.math.cast(usize, size) orelse return error.SnapshotTooLarge,
            .protection = .{ .read = true, .write = false },
            .populate = false,
        });
        errdefer mapping.destroy(io);
        return .{ .io = io, .mapping = mapping, .package = try open(mapping.memory, expected, key, limit) };
    }

    /// Borrows the authenticated bytes. Callers must independently verify
    /// each consensus history before installing either projection.
    pub fn open(bytes: []const u8, expected: Grant, key: [32]u8, limit: u64) !Package {
        if (bytes.len > limit) return error.SnapshotTooLarge;
        if (bytes.len <= header_size + tag_size or !std.mem.eql(u8, bytes[0..8], magic)) return error.InvalidAgentBackup;
        const catalog_len = std.mem.readInt(u64, bytes[144..152], .big);
        const jobs_len = std.mem.readInt(u64, bytes[152..160], .big);
        if ((packageSize(catalog_len, jobs_len) catch return error.InvalidAgentBackup) != bytes.len) return error.InvalidAgentBackup;
        const payload_end = bytes.len - tag_size;
        var mac = startTag(key);
        mac.update(bytes[0..payload_end]);
        const tag = mac.finalResult();
        if (!std.crypto.timing_safe.eql([tag_size]u8, tag, bytes[payload_end..][0..tag_size].*)) return error.InvalidAgentBackup;

        const grant = try Grant.decode(bytes[8..88]);
        if (!std.meta.eql(grant, expected)) return error.AgentPlacementMismatch;
        const catalog_index = std.mem.readInt(u64, bytes[88..96], .big);
        const catalog_term = std.mem.readInt(u64, bytes[96..104], .big);
        const jobs_index = std.mem.readInt(u64, bytes[104..112], .big);
        if (catalog_index == 0 or catalog_term == 0 or jobs_index == 0) return error.InvalidAgentBackup;
        const jobs_offset = header_size + @as(usize, @intCast(catalog_len));
        return .{
            .grant = grant,
            .catalog_index = catalog_index,
            .catalog_term = catalog_term,
            .catalog_payload = bytes[header_size..jobs_offset],
            .jobs = .{ .index = jobs_index, .prefix = bytes[112..144].*, .payload = bytes[jobs_offset..payload_end] },
        };
    }
};

pub const CatalogRecoveryTarget = struct {
    root: []const u8,
    group: u64,
    node: u64,
    storage_context: ?*anyopaque,

    /// Use the retained Raft WAL under its ordinary exclusive owner lock.
    /// Restore a missing projection at the package cut, then replay the local
    /// committed suffix before republishing an applied watermark.
    pub fn restore(self: CatalogRecoveryTarget, a: std.mem.Allocator, io: std.Io, package: Package) !void {
        const grant = package.grant;
        if (grant.metadata_group != self.group) return error.AgentPlacementMismatch;
        try @import("agent_placement.zig").open(a, io, .{ .root = self.root, .catalog = null, .snapshots = self.root }, self.group, .{
            .group = grant.agent_group,
            .incarnation = grant.agent_incarnation,
        }, .recover);
        var layout = try raft_storage.ReplicaPathLayout.initForLocalNode(a, self.root, self.group, self.node);
        defer layout.deinit(a);
        const wal_path = try std.fs.path.join(a, &.{ layout.log_dir, "state-wal" });
        defer a.free(wal_path);
        try std.Io.Dir.cwd().access(io, wal_path, .{});
        var wal = try raft_storage.WalReplicaState.init(a, layout, .{});
        defer wal.deinit();
        const log = wal.storage();
        const retained_base = (try log.firstIndex()) -| 1;

        var cfg: metadata_storage.ApplyStoreConfig = .{ .root_dir = self.root };
        if (@hasField(metadata_storage.ApplyStoreConfig, "context")) cfg.context = self.storage_context;
        var projection = try metadata_storage.ApplyStore.init(a, cfg);
        defer projection.deinit();
        const builder = projection.snapshotBuilder();
        const checkpoint_cursor = try projection.latestCheckpoint(self.group);
        const local_commit = wal.store.hard_state.commit_index;
        const commit = @max(local_commit, package.catalog_index);
        if (checkpoint_cursor == null or local_commit < package.catalog_index) {
            // The authenticated backup was captured at an applied, quorum
            // certified index. A crash can lose a commit-only Ready while
            // retaining the entries it acknowledged. Bind that proof to this
            // WAL before advancing the local commit cursor.
            if (package.catalog_index < retained_base or package.catalog_index > try log.lastIndex() or
                try log.term(package.catalog_index) != package.catalog_term)
            {
                std.log.err("paired backup catalog cut does not match retained Raft entries group={d} backup_index={d} backup_term={d} retained_base={d} commit={d}", .{ self.group, package.catalog_index, package.catalog_term, retained_base, local_commit });
                return error.WrongApplicationHistory;
            }
            try verifyCatalogIdentity(a, log, grant, package.catalog_index);
        }
        var cursor = if (checkpoint_cursor) |existing| blk: {
            if (existing.quepaxa_prefix != null or existing.commit_index < retained_base or existing.commit_index > commit) {
                std.log.err("paired backup catalog cursor outside retained Raft history group={d} cursor={d} retained_base={d} commit={d}", .{ self.group, existing.commit_index, retained_base, commit });
                return error.WrongApplicationHistory;
            }
            if (existing.commit_index < package.catalog_index) return error.ExistingApplicationSnapshot;
            // Compaction can retire the backup cut after a successful restore.
            // Validate the live projection at its own retained cursor.
            try verifyCatalogIdentity(a, log, grant, existing.commit_index);
            const identity = try projection.getMetadataIncarnation(self.group) orelse return error.MissingMetadataIncarnation;
            if (!std.meta.eql(identity, grant.metadata_incarnation)) return error.AgentPlacementMismatch;
            const placement = (try projection.getJobState(a, self.group, Grant.key)) orelse return error.MissingAgentPlacement;
            defer a.free(placement);
            if (!std.meta.eql(try Grant.decode(placement), grant)) return error.AgentPlacementMismatch;
            break :blk existing.commit_index;
        } else blk: {
            const binding = try metadata_storage.apply_store.agentBackupSnapshotBinding(a, self.group, package.catalog_payload);
            const identity = binding.incarnation orelse return error.MissingMetadataIncarnation;
            const placement = binding.grant orelse return error.MissingAgentPlacement;
            if (!std.meta.eql(identity, grant.metadata_incarnation) or !std.meta.eql(placement, grant)) return error.AgentPlacementMismatch;
            if (!try builder.installSnapshot(a, self.group, package.catalog_index, package.catalog_payload)) return error.SnapshotInstallUnsupported;
            break :blk package.catalog_index;
        };
        while (cursor < commit) {
            var scratch = std.heap.ArenaAllocator.init(a);
            defer scratch.deinit();
            const s = scratch.allocator();
            const batch = try log.entries(s, cursor + 1, @min(commit, cursor +| 16) + 1, 4 * 1024 * 1024);
            if (batch.len == 0 or batch[0].index != cursor + 1) return error.WrongApplicationHistory;
            cursor = batch[batch.len - 1].index;
            const payload = try @import("../raft/state_machine/mod.zig").encodeCommittedEntries(s, batch);
            try builder.applyBatch(.{ .group_id = self.group, .commit_index = cursor, .entries_bytes = payload });
        }
        if (local_commit < commit) {
            var hard_state = wal.store.hard_state;
            hard_state.commit_index = commit;
            try wal.groupStorage().persistReady(self.group, .{ .hard_state = hard_state });
        }
        try wal.setAppliedIndex(cursor);
        try wal.flushForShutdown();
    }
};

fn verifyCatalogIdentity(a: std.mem.Allocator, log: @import("raft_engine").core.Storage, grant: Grant, through: u64) !void {
    var index = try log.firstIndex();
    if (index > 1) {
        var retained = try log.snapshot(a);
        defer retained.deinit(a);
        if (retained.metadata.index == 0 or retained.metadata.index > through) return error.WrongApplicationHistory;
        const binding = try metadata_storage.apply_store.agentBackupSnapshotBinding(a, grant.metadata_group, retained.data);
        if (binding.incarnation) |identity| {
            if (!std.meta.eql(identity, grant.metadata_incarnation)) return error.AgentPlacementMismatch;
            return;
        }
        if (retained.metadata.index + 1 != index) return error.WrongApplicationHistory;
    }
    while (index <= through) {
        var scratch = std.heap.ArenaAllocator.init(a);
        defer scratch.deinit();
        const s = scratch.allocator();
        const batch = try log.entries(s, index, @min(through, index +| 15) + 1, 4 * 1024 * 1024);
        if (batch.len == 0 or batch[0].index != index) return error.WrongApplicationHistory;
        for (batch) |entry| {
            if (entry.entry_type != .normal or entry.data.len == 0) continue;
            const command = (try metadata_storage.apply_store.decodeTransitionCommand(s, entry.data)) orelse continue;
            if (command == .initialize_metadata_incarnation) {
                if (!std.meta.eql(command.initialize_metadata_incarnation, grant.metadata_incarnation)) return error.AgentPlacementMismatch;
                return;
            }
        }
        index = batch[batch.len - 1].index + 1;
    }
    return error.MissingMetadataIncarnation;
}

/// The second catalog ReadIndex confirms the catalog had the same durable
/// prefix when the job group pinned its quorum-certified projection. Neither
/// group's consensus lock is held during an operation on the other group.
pub fn capture(source: anytype, jobs: anytype, request: RequestContext) !Cut {
    const catalog = try source.pinAgentBackupCatalog(request);
    errdefer catalog.source.deinit();
    try request.ensureActive();
    const job_pin = try jobs.pinBackup(catalog.grant);
    errdefer job_pin.deinit();
    try source.verifyAgentBackupCatalog(catalog, request);
    return .{ .catalog = catalog, .jobs = job_pin };
}

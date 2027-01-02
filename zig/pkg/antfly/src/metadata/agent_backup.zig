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
const catalog_protection = @import("raft_protection.zig");
const qp = @import("quepaxa");
const Hmac = std.crypto.auth.hmac.sha2.HmacSha256;
const local = @import("antfly_local_sources");
const archive = local.storage_encrypted_backup;
pub const Registration = local.common_secret_record.KeyDependency.Registration;
const Keyring = local.common_secret_keyring.Keyring;
const manifest = "antfly/paired-agent-backup/v1";

// Only the latest streaming layout is serialized inside ANTFLYE. The
// original unauthenticated-by-envelope layouts never shipped in a release.
const streamed_history_magic = "AFAGBKP4";
const streamed_common_roster_magic = "AFAGBKP5";
const prefix_size = 144;
const lengths_size = 16;
const header_size = prefix_size + lengths_size;
const tag_size = 32;
const job_voter_count = 3;
const roster_size = job_voter_count * @sizeOf(u64);
// The paired backup has its own aggregate payload budget, independent
// of the per-snapshot stream limit used by the replica transport.
pub const max_package_bytes = 3 * @as(u64, 1 << 30) + header_size + roster_size + tag_size;

pub const TestKeys = if (@import("builtin").is_test) struct {
    pub threadlocal var path: ?[]const u8 = null;
} else void;

fn backupKeys(a: std.mem.Allocator, io: std.Io) !Keyring {
    if (comptime @import("builtin").is_test) {
        if (TestKeys.path) |path| return .{ .alloc = a, .io = io, .path = path };
    }
    const path = try wal_runtime.keyringPath("ANTFLY_AGENT_BACKUP_KEYRING") orelse return error.MissingAgentBackupKeyring;
    return .{ .alloc = a, .io = io, .path = path };
}

fn startTag(key: [32]u8) Hmac {
    var mac = Hmac.init(&key);
    mac.update("Antfly paired agent backup v1");
    return mac;
}

pub const CatalogPin = struct {
    grant: Grant,
    index: u64,
    term: u64,
    members: ?[job_voter_count]u64,
    source: checkpoint.Pin,
};

pub const JobPin = struct {
    projection: metadata_snapshot.Pinned,
    history: HistoryPin,

    pub fn deinit(self: JobPin) void {
        self.history.deinit(self.history.ptr, self.history.alloc);
        self.projection.deinit();
    }
};

pub const HistoryPin = struct {
    alloc: std.mem.Allocator,
    ptr: *anyopaque,
    members: [job_voter_count]u64,
    write: *const fn (*anyopaque, std.mem.Allocator, *std.Io.Writer, u64, *const RequestContext) anyerror!u64,
    deinit: *const fn (*anyopaque, std.mem.Allocator) void,

    pub fn init(a: std.mem.Allocator, pin: anytype) !HistoryPin {
        const Pin = @TypeOf(pin);
        const Adapter = struct {
            fn write(raw: *anyopaque, alloc: std.mem.Allocator, writer: *std.Io.Writer, limit: u64, request: *const RequestContext) !u64 {
                const self: *const Pin = @ptrCast(@alignCast(raw));
                // isCancelled falls back to check_fn when there is no
                // transport probe. Never renew a lease under a WAL scan lock.
                var probe = request.*;
                probe.cancellation.check_fn = null;
                return self.writeCommittedCommandsCancelable(alloc, writer, limit, probe.deadlineCancellation()) catch |err| {
                    // Resolve a deadline or scoped expiry outside the WAL lock.
                    if (err == error.Canceled) try request.ensureActive();
                    return err;
                };
            }

            fn destroy(raw: *anyopaque, alloc: std.mem.Allocator) void {
                const self: *Pin = @ptrCast(@alignCast(raw));
                alloc.destroy(self);
            }
        };
        const owned = try a.create(Pin);
        owned.* = pin;
        return .{ .alloc = a, .ptr = owned, .members = pin.config.members, .write = Adapter.write, .deinit = Adapter.destroy };
    }
};

pub const Cut = struct {
    catalog: CatalogPin,
    jobs: metadata_snapshot.Pinned,
    job_history: HistoryPin,

    pub fn deinit(self: Cut) void {
        (JobPin{ .projection = self.jobs, .history = self.job_history }).deinit();
        self.catalog.source.deinit();
    }

    /// Publish both checkpoints together. The package binds their exact cuts,
    /// source grant and payloads before the destination name becomes visible.
    pub fn write(self: Cut, a: std.mem.Allocator, io: std.Io, dir: std.Io.Dir, name: []const u8, key: [32]u8, limit: u64, request: RequestContext) !Registration {
        if (name.len == 0 or std.mem.indexOfAny(u8, name, "/\\\x00") != null or std.mem.eql(u8, name, ".") or std.mem.eql(u8, name, ".."))
            return error.InvalidAgentBackupName;
        try request.ensureActive();
        const overhead = header_size + tag_size + roster_size;
        if (limit <= overhead) return error.SnapshotTooLarge;
        const budget = @min(limit, max_package_bytes) - overhead;

        var header: [prefix_size]u8 = undefined;
        const shared_members = std.meta.eql(self.catalog.members, @as(?[job_voter_count]u64, self.job_history.members));
        header[0..8].* = if (shared_members) streamed_common_roster_magic.* else streamed_history_magic.*;
        header[8..88].* = try self.catalog.grant.encode();
        std.mem.writeInt(u64, header[88..96], self.catalog.index, .big);
        std.mem.writeInt(u64, header[96..104], self.catalog.term, .big);
        std.mem.writeInt(u64, header[104..112], self.jobs.index, .big);
        header[112..144].* = self.jobs.prefix;

        var keys = try backupKeys(a, io);
        var destination = try dir.createFileAtomic(io, name, .{ .replace = false, .permissions = .fromMode(0o600) });
        defer destination.deinit(io);
        var file_writer = destination.file.writerStreaming(io, &.{});
        var sealed = try archive.Sealer.init(a, io, keys.provider(), manifest, &file_writer.interface);
        defer sealed.deinit(a);
        var buffer: [64 * 1024]u8 = undefined;
        defer std.crypto.secureZero(u8, &buffer);
        var authenticated = std.Io.Writer.Hashed(Hmac).initHasher(&sealed.interface, startTag(key), &buffer);
        const out = &authenticated.writer;
        out.writeAll(&header) catch |err| return file_writer.err orelse err;
        const catalog_len = self.catalog.source.writeTo(a, out, budget) catch |err| return file_writer.err orelse err;
        if (catalog_len >= budget) return error.SnapshotTooLarge;
        try request.ensureActive();
        const jobs_len = self.jobs.source.writeTo(a, out, budget - catalog_len) catch |err| return file_writer.err orelse err;
        const size = try std.math.add(u64, try packageSize(catalog_len, jobs_len), roster_size);
        if (size >= limit) return error.SnapshotTooLarge;
        try request.ensureActive();
        var roster: [roster_size]u8 = undefined;
        for (self.job_history.members, 0..) |node, index|
            std.mem.writeInt(u64, roster[index * 8 ..][0..8], node, .big);
        out.writeAll(&roster) catch |err| return file_writer.err orelse err;
        const history_len = self.job_history.write(self.job_history.ptr, a, out, limit - size, &request) catch |err| return file_writer.err orelse err;
        if (history_len > limit - size) return error.SnapshotTooLarge;
        try request.ensureActive();
        var lengths: [lengths_size]u8 = undefined;
        std.mem.writeInt(u64, lengths[0..8], catalog_len, .big);
        std.mem.writeInt(u64, lengths[8..16], jobs_len, .big);
        out.writeAll(&lengths) catch |err| return file_writer.err orelse err;
        out.flush() catch |err| return file_writer.err orelse err;
        sealed.interface.writeAll(&authenticated.hasher.finalResult()) catch |err| return file_writer.err orelse err;
        if (sealed.plaintextSize() != size + history_len) return error.InvalidAgentBackup;
        sealed.finish() catch |err| return file_writer.err orelse err;
        try file_writer.interface.flush();
        if (try destination.file.length(io) > @min(limit, max_package_bytes)) return error.SnapshotTooLarge;
        try destination.file.sync(io);
        // Allocate the receipt before publication. Only hand it to the
        // runtime once the file and its directory entry are durable.
        var registration = try (try sealed.completedDependency()).register(a);
        errdefer registration.deinit();
        try request.ensureActive();
        try destination.link(io);
        try @import("antfly_runtime_fs").fs_paths.syncDirectoryHandlePortable(io, dir);
        return registration;
    }
};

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
    job_history: ?JobHistory,
    catalog_members: ?[job_voter_count]u64,

    pub const JobHistory = struct {
        members: [job_voter_count]u64,
        commands: []const u8,

        pub fn next(bytes: *[]const u8) !?qp.BackupCommand {
            return qp.BackupCommand.next(bytes) catch return error.InvalidAgentBackup;
        }

        fn open(bytes: []const u8, index: u64, prefix: [32]u8) !JobHistory {
            if (bytes.len <= roster_size) return error.InvalidAgentBackup;
            var members: [job_voter_count]u64 = undefined;
            var previous: u64 = 0;
            for (&members, 0..) |*member, i| {
                member.* = std.mem.readInt(u64, bytes[i * 8 ..][0..8], .big);
                if (member.* <= previous) return error.InvalidAgentBackup;
                previous = member.*;
            }
            const commands = bytes[roster_size..];
            var remaining = commands;
            var hash: [32]u8 = @splat(0);
            for (0..index) |_| {
                const command = (try next(&remaining)) orelse return error.InvalidAgentBackup;
                hash = qp.membership.extend(hash, 1, command.digest());
            }
            if (remaining.len != 0 or !std.meta.eql(hash, prefix)) return error.InvalidAgentBackup;
            return .{ .members = members, .commands = commands };
        }
    };

    pub const FileImage = struct {
        bytes: OpenedBackup,
        package: Package,

        pub fn dependency(self: *const FileImage) local.common_secret_record.KeyDependency {
            return self.bytes.registration.value;
        }

        pub fn deinit(self: *FileImage) void {
            self.bytes.deinit();
            self.* = undefined;
        }
    };

    pub fn openFile(a: std.mem.Allocator, io: std.Io, path: []const u8, expected: Grant, key: [32]u8, limit: u64) !FileImage {
        var bytes = try OpenedBackup.open(a, io, path, limit);
        errdefer bytes.deinit();
        return .{ .bytes = bytes, .package = try open(bytes.payload, expected, key, limit) };
    }

    /// Borrows the authenticated bytes. Callers must independently verify
    /// each consensus history before installing either projection.
    fn open(bytes: []const u8, expected: Grant, key: [32]u8, limit: u64) !Package {
        if (bytes.len > limit) return error.SnapshotTooLarge;
        if (bytes.len <= header_size + tag_size) return error.InvalidAgentBackup;
        const magic = bytes[0..8];
        const shared_members = std.mem.eql(u8, magic, streamed_common_roster_magic);
        if (!shared_members and !std.mem.eql(u8, magic, streamed_history_magic)) return error.InvalidAgentBackup;
        const payload_end = bytes.len - tag_size;
        const lengths_offset = payload_end - lengths_size;
        const lengths = bytes[lengths_offset..][0..lengths_size];
        const catalog_len = std.mem.readInt(u64, lengths[0..8], .big);
        const jobs_len = std.mem.readInt(u64, lengths[8..16], .big);
        const projection_len = packageSize(catalog_len, jobs_len) catch return error.InvalidAgentBackup;
        if (projection_len > bytes.len) return error.InvalidAgentBackup;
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
        const payload_start: usize = prefix_size;
        const history_end = lengths_offset;
        const jobs_offset = payload_start + @as(usize, @intCast(catalog_len));
        const history_offset = jobs_offset + @as(usize, @intCast(jobs_len));
        const prefix = bytes[112..144].*;
        const history = try JobHistory.open(bytes[history_offset..history_end], jobs_index, prefix);
        return .{
            .grant = grant,
            .catalog_index = catalog_index,
            .catalog_term = catalog_term,
            .catalog_payload = bytes[payload_start..jobs_offset],
            .jobs = .{ .index = jobs_index, .prefix = prefix, .payload = bytes[jobs_offset..history_offset] },
            .job_history = history,
            .catalog_members = if (shared_members) history.members else null,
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
        var owner: catalog_protection.Owner = undefined;
        const state = try catalog_protection.journal(&owner, self.group, self.node, false);
        var wal = try raft_storage.WalReplicaState.init(a, layout, state);
        defer wal.deinit();
        const log = wal.storage();
        const retained_base = (try log.firstIndex()) -| 1;

        var cfg: metadata_storage.ApplyStoreConfig = .{ .root_dir = self.root };
        if (@hasField(metadata_storage.ApplyStoreConfig, "context")) cfg.context = self.storage_context;
        var projection = try catalog_protection.openProjection(a, cfg, state);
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

const wal_runtime = @import("../storage/wal_runtime.zig");
const Wal = wal_runtime.WAL;
const JobLog = qp.ReplicaLog(job_voter_count, Wal);
const placement_store = @import("agent_placement.zig");
const replica_root = @import("../replication/replica_root.zig");
const fs = @import("antfly_runtime_fs").fs_paths;
pub const AdmissionChallenge = placement_store.StageChallenge;
pub const AdmissionAuthority = placement_store.AdmissionAuthority;
pub const AdmissionSignature = placement_store.AdmissionSignature;

/// Projection installers borrow contiguous slices for the lifetime of one
/// recovery operation. Authenticate the stream into one bounded allocation,
/// never a plaintext staging file. Zero only bytes actually decrypted.
const OpenedBackup = struct {
    storage: []u8,
    payload: []u8,
    registration: Registration,

    fn open(a: std.mem.Allocator, io: std.Io, path: []const u8, limit: u64) !OpenedBackup {
        const file = try std.Io.Dir.cwd().openFile(io, path, .{ .follow_symlinks = false });
        defer file.close(io);
        const size = try file.length(io);
        if (size > @min(limit, max_package_bytes)) return error.SnapshotTooLarge;
        if (size <= header_size + tag_size) return error.InvalidAgentBackup;
        var keys = try backupKeys(a, io);
        var buffer: [64 * 1024]u8 = undefined;
        var reader = file.readerStreaming(io, &buffer);
        var opener = try archive.Opener.init(a, keys.provider(), &reader.interface, size);
        defer opener.deinit(a);
        if (!std.mem.eql(u8, opener.manifest.bytes, manifest)) return error.InvalidAgentBackup;
        const storage = try std.heap.page_allocator.alloc(u8, std.math.cast(usize, size) orelse return error.SnapshotTooLarge);
        var payload: []u8 = storage[0..0];
        errdefer {
            std.crypto.secureZero(u8, payload);
            std.heap.page_allocator.free(storage);
        }
        while (try opener.nextFrame()) |frame| {
            const offset = payload.len;
            if (frame.len > storage.len - offset) return error.SnapshotTooLarge;
            @memcpy(storage[offset..][0..frame.len], frame);
            payload = storage[0 .. offset + frame.len];
        }
        return .{
            .storage = storage,
            .payload = payload,
            .registration = try (try opener.completedDependency()).register(a),
        };
    }

    fn deinit(self: *OpenedBackup) void {
        std.crypto.secureZero(u8, self.payload);
        std.heap.page_allocator.free(self.storage);
        self.registration.deinit();
        self.* = undefined;
    }
};

fn jobConfig(grant: Grant, members: [job_voter_count]u64, node: u64) JobLog.Config {
    return .{
        .node = node,
        .group = grant.agent_group,
        .members = members,
        .epoch = 1,
        .ordered_membership = true,
        .incarnation = grant.agent_incarnation,
        .application = @import("quepaxa_jobs.zig").bound_application_id,
    };
}

/// Build replica storage at the certified cut in a private directory. A
/// startup guard prevents these WALs from serving before explicit admission.
pub fn stageFreshVoter(a: std.mem.Allocator, io: std.Io, image: *const Package.FileImage, root: []const u8, node: u64, authority_pin: [32]u8) !void {
    const package = image.package;
    const expected = package.grant;
    var members = package.catalog_members orelse return error.MissingAgentBackupCatalogRoster;
    const history = package.job_history orelse return error.MissingAgentBackupHistory;
    if (std.mem.indexOfScalar(u64, &members, node) == null) return error.AgentPlacementMismatch;
    const catalog = try metadata_storage.apply_store.agentBackupSnapshotBinding(a, expected.metadata_group, package.catalog_payload);
    const job_snapshot = try metadata_storage.apply_store.agentBackupSnapshotBinding(a, expected.agent_group, package.jobs.payload);
    const catalog_id = catalog.incarnation orelse return error.MissingMetadataIncarnation;
    const job_id = job_snapshot.incarnation orelse return error.MissingMetadataIncarnation;
    const placement = catalog.grant orelse return error.MissingAgentPlacement;
    var commands = history.commands;
    const first = (try Package.JobHistory.next(&commands)) orelse return error.MissingAgentSource;
    const source = try @import("quepaxa_jobs.zig").decodeBoundSource(first.bytes);
    if (!std.meta.eql(catalog_id, expected.metadata_incarnation) or !std.meta.eql(job_id, expected.agent_incarnation) or
        !std.meta.eql(placement, expected) or !std.meta.eql(source, expected)) return error.AgentPlacementMismatch;

    const cwd = std.Io.Dir.cwd();
    try cwd.createDir(io, root, .fromMode(0o700));
    errdefer cwd.deleteTree(io, root) catch {};
    const stage = try cwd.openDir(io, root, .{ .follow_symlinks = false });
    defer stage.close(io);
    const lock = try replica_root.lockReplica(io, stage);
    defer lock.close(io);
    const catalog_root = try std.fs.path.join(a, &.{ root, "catalog" });
    defer a.free(catalog_root);
    const jobs_root = try std.fs.path.join(a, &.{ root, "catalog.quepaxa-agents" });
    defer a.free(jobs_root);
    try fs.createDirPathPortable(io, catalog_root);
    try fs.createDirPathPortable(io, jobs_root);
    {
        const catalog_dir = try cwd.openDir(io, catalog_root, .{});
        defer catalog_dir.close(io);
        const marker = try catalog_dir.createFile(io, @import("agent_placement.zig").staged_backup_marker, .{ .exclusive = true });
        defer marker.close(io);
        try marker.sync(io);
        try fs.syncDirectoryHandlePortable(io, catalog_dir);
        try fs.syncDirPortable(io, root);
        try fs.syncDirPortable(io, std.fs.path.dirname(root) orelse ".");
    }

    var layout = try raft_storage.ReplicaPathLayout.initForLocalNode(a, catalog_root, expected.metadata_group, node);
    defer layout.deinit(a);
    var owner: catalog_protection.Owner = undefined;
    const state = try catalog_protection.journal(&owner, expected.metadata_group, node, true);
    var raft_wal = try raft_storage.WalReplicaState.init(a, layout, state);
    defer raft_wal.deinit();
    try raft_wal.groupStorage().persistReady(expected.metadata_group, .{
        .snapshot = .{
            .metadata = .{ .index = package.catalog_index, .term = package.catalog_term, .conf_state = .{ .voters = &members } },
            .data = @constCast(package.catalog_payload),
        },
        .hard_state = .{ .current_term = package.catalog_term, .commit_index = package.catalog_index },
    });
    var catalog_store = try catalog_protection.openProjection(a, .{ .root_dir = catalog_root }, state);
    defer catalog_store.deinit();
    if (!try catalog_store.snapshotBuilder().installSnapshot(a, expected.metadata_group, package.catalog_index, package.catalog_payload))
        return error.SnapshotInstallUnsupported;
    try raft_wal.setAppliedIndex(package.catalog_index);
    try raft_wal.flushForShutdown();

    const wal_path = try std.fmt.allocPrintSentinel(a, "{s}/wal", .{jobs_root}, 0);
    defer a.free(wal_path);
    var job_wal = try @import("../quepaxa/replica_wal.zig").open(io, wal_path.ptr, jobConfig(expected, history.members, node), true);
    defer job_wal.close();
    var jobs_log = try JobLog.create(a, &job_wal, jobConfig(expected, history.members, node));
    defer jobs_log.deinit();
    commands = history.commands;
    while (try Package.JobHistory.next(&commands)) |command| {
        try jobs_log.catchUp(node, try jobs_log.slot(jobs_log.committed + 1), command.digest(), command.request, command.bytes);
    }
    if (jobs_log.committed != package.jobs.index or !std.meta.eql(try jobs_log.prefixHash(jobs_log.committed), package.jobs.prefix))
        return error.WrongApplicationHistory;
    try job_wal.sync(true);
    const jobs_projection = try std.fs.path.join(a, &.{ jobs_root, "metadata" });
    defer a.free(jobs_projection);
    var job_store = try @import("quepaxa_replica_host.zig").openProjection(a, jobs_projection, jobConfig(expected, history.members, node), null, true);
    defer job_store.deinit();
    try job_store.enrollQuePaxaGroup(expected.agent_group);
    try job_store.installQuePaxaSnapshot(a, expected.agent_group, package.jobs.index, package.jobs.payload, null, package.jobs.prefix);
    try fs.syncDirPortable(io, jobs_root);
    try fs.syncDirPortable(io, catalog_root);
    var challenge: AdmissionChallenge = undefined;
    challenge[0..8].* = "AFAGADM2".*;
    std.crypto.hash.Blake3.hash(image.bytes.payload, challenge[8..40], .{});
    std.mem.writeInt(u64, challenge[40..48], node, .big);
    try io.randomSecure(challenge[48..80]);
    challenge[80..112].* = authority_pin;
    const dir = try cwd.openDir(io, catalog_root, .{ .follow_symlinks = false });
    defer dir.close(io);
    try publishFile(io, dir, placement_store.staged_backup_receipt, &challenge);
    try fs.syncDirPortable(io, std.fs.path.dirname(root) orelse ".");
}

fn publishFile(io: std.Io, dir: std.Io.Dir, name: []const u8, bytes: []const u8) !void {
    var file = try dir.createFileAtomic(io, name, .{ .replace = false, .permissions = .fromMode(0o600) });
    defer file.deinit(io);
    try file.file.writeStreamingAll(io, bytes);
    try file.file.sync(io);
    try file.link(io);
    try fs.syncDirectoryHandlePortable(io, dir);
}

pub fn admissionChallenge(io: std.Io, root: []const u8) !AdmissionChallenge {
    const dir = try std.Io.Dir.cwd().openDir(io, root, .{ .follow_symlinks = false });
    defer dir.close(io);
    const catalog = try dir.openDir(io, "catalog", .{ .follow_symlinks = false });
    defer catalog.close(io);
    return placement_store.readStageChallenge(io, catalog);
}

/// The configured authority signs only after fencing the previous deployment.
/// A signature binds one staged root, its voter ID and the exact backup bytes.
/// Publish both enrollment proofs before releasing the catalog startup guard.
pub fn admitFreshVoter(a: std.mem.Allocator, io: std.Io, image: *const Package.FileImage, root: []const u8, node: u64, authority: AdmissionAuthority, signature: AdmissionSignature) !void {
    const cwd = std.Io.Dir.cwd();
    const stage = try cwd.openDir(io, root, .{ .follow_symlinks = false });
    defer stage.close(io);
    const lock = try replica_root.lockReplica(io, stage);
    defer lock.close(io);
    const catalog = try stage.openDir(io, "catalog", .{ .follow_symlinks = false });
    defer catalog.close(io);
    const challenge = try placement_store.readStageChallenge(io, catalog);
    var digest: [32]u8 = undefined;
    std.crypto.hash.Blake3.hash(image.bytes.payload, &digest, .{});
    if (!std.mem.eql(u8, &digest, challenge[8..40]) or std.mem.readInt(u64, challenge[40..48], .big) != node)
        return error.InvalidAgentBackupAdmission;
    const admission = authority ++ signature;
    try placement_store.verifyStagedAdmission(challenge, admission);

    const package = image.package;
    const expected = package.grant;
    const members = package.catalog_members orelse return error.MissingAgentBackupCatalogRoster;
    const history = package.job_history orelse return error.MissingAgentBackupHistory;
    if (std.mem.indexOfScalar(u64, &members, node) == null) return error.AgentPlacementMismatch;
    var proof: [@sizeOf(placement_store.StagedAdmission) + 1]u8 = undefined;
    if (catalog.readFile(io, placement_store.staged_backup_admission, &proof)) |accepted| {
        if (!std.mem.eql(u8, accepted, &admission)) return error.InvalidAgentBackupAdmission;
        try fs.syncDirectoryHandlePortable(io, catalog);
        return;
    } else |err| if (err != error.FileNotFound) return err;

    const catalog_root = try std.fs.path.join(a, &.{ root, "catalog" });
    defer a.free(catalog_root);
    var layout = try raft_storage.ReplicaPathLayout.initForLocalNode(a, catalog_root, expected.metadata_group, node);
    defer layout.deinit(a);
    var owner: catalog_protection.Owner = undefined;
    const state = try catalog_protection.journal(&owner, expected.metadata_group, node, false);
    var raft_wal = try raft_storage.WalReplicaState.init(a, layout, state);
    defer raft_wal.deinit();
    const receipt = try raft_wal.publishedSnapshotReceipt(.{ .index = package.catalog_index, .term = package.catalog_term });
    var initial = try raft_wal.storage().initialState(a);
    defer initial.deinit(a);
    if (!receipt.matchesInline(package.catalog_payload) or initial.hard_state.commit_index != package.catalog_index or
        raft_wal.completedAppliedIndex() != package.catalog_index or !std.mem.eql(u64, initial.conf_state.voters, &members)) return error.WrongApplicationHistory;
    var catalog_store = try catalog_protection.openProjection(a, .{ .root_dir = catalog_root, .read_only = true }, state);
    defer catalog_store.deinit();
    const catalog_cursor = (try catalog_store.latestCheckpoint(expected.metadata_group)) orelse return error.MissingMetadataCheckpoint;
    const catalog_id = (try catalog_store.getMetadataIncarnation(expected.metadata_group)) orelse return error.MissingMetadataIncarnation;
    const placement = (try catalog_store.getJobState(a, expected.metadata_group, Grant.key)) orelse return error.MissingAgentPlacement;
    defer a.free(placement);
    if (catalog_cursor.commit_index != package.catalog_index or catalog_cursor.quepaxa_prefix != null or
        !std.meta.eql(catalog_id, expected.metadata_incarnation) or !std.meta.eql(try Grant.decode(placement), expected)) return error.WrongApplicationHistory;

    const jobs = try stage.openDir(io, "catalog.quepaxa-agents", .{ .follow_symlinks = false });
    defer jobs.close(io);
    const job_lock = try replica_root.lockReplica(io, jobs);
    defer job_lock.close(io);
    try jobs.access(io, "wal", .{});
    const path = try std.fmt.allocPrintSentinel(a, "{s}/catalog.quepaxa-agents/wal", .{root}, 0);
    defer a.free(path);
    var wal = try @import("../quepaxa/replica_wal.zig").open(io, path.ptr, jobConfig(expected, history.members, node), false);
    defer wal.close();
    const config = jobConfig(expected, history.members, node);
    var log = try JobLog.recover(a, &wal, config);
    defer log.deinit();
    if (log.committed != package.jobs.index or !std.meta.eql(try log.prefixHash(log.committed), package.jobs.prefix)) return error.WrongApplicationHistory;
    const jobs_projection = try std.fs.path.join(a, &.{ root, "catalog.quepaxa-agents", "metadata" });
    defer a.free(jobs_projection);
    var job_store = try @import("quepaxa_replica_host.zig").openProjectionMode(a, jobs_projection, config, null, false, true);
    defer job_store.deinit();
    const job_cursor = (try job_store.latestCheckpoint(expected.agent_group)) orelse return error.MissingMetadataCheckpoint;
    const job_prefix = job_cursor.quepaxa_prefix orelse return error.WrongApplicationHistory;
    const job_id = (try job_store.getMetadataIncarnation(expected.agent_group)) orelse return error.MissingMetadataIncarnation;
    if (job_cursor.commit_index != package.jobs.index or !std.meta.eql(job_prefix, package.jobs.prefix) or
        !std.meta.eql(job_id, expected.agent_incarnation)) return error.WrongApplicationHistory;

    const claim = replica_root.claim_prefix ++ std.fmt.bytesToHex(try config.genesisIdentity(), .lower);
    try ensureEmptyMarker(io, jobs, claim);
    try ensureEmptyMarker(io, jobs, replica_root.ready_name);
    try placement_store.publishStagedPlacement(io, catalog, expected.metadata_group, .{ .group = expected.agent_group, .incarnation = expected.agent_incarnation });
    try publishFile(io, catalog, placement_store.staged_backup_admission, &admission);
}

fn ensureEmptyMarker(io: std.Io, dir: std.Io.Dir, name: []const u8) !void {
    publishFile(io, dir, name, "") catch |err| switch (err) {
        error.PathAlreadyExists => {
            const entry = try dir.statFile(io, name, .{ .follow_symlinks = false });
            if (entry.kind != .file or entry.size != 0) return error.InvalidAgentBackupAdmission;
            try fs.syncDirectoryHandlePortable(io, dir);
        },
        else => return err,
    };
}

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
    try request.ensureActive();
    try source.verifyAgentBackupCatalog(catalog, request);
    return .{ .catalog = catalog, .jobs = job_pin.projection, .job_history = job_pin.history };
}

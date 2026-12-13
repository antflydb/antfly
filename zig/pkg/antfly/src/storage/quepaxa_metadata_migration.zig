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

//! Offline enrollment for an existing QuePaxa metadata voter.
const std = @import("std");
const local = @import("antfly_local_sources");
const lsm = local.storage_lsm_backend;
const lifecycle = local.storage_db_generation_lifecycle;
const fs = @import("antfly_runtime_fs").fs_paths;
const roots = @import("../replication/replica_root.zig");
const replica_wal = @import("../quepaxa/replica_wal.zig");
const Wal = local.storage_wal.WAL;

pub const Kind = enum {
    catalog,
    agent,

    fn application(self: Kind) u64 {
        return switch (self) {
            .catalog => @import("../metadata/quepaxa_catalog.zig").application_id,
            .agent => @import("../metadata/quepaxa_jobs.zig").bound_application_id,
        };
    }
};

pub const Request = struct {
    path: []const u8,
    kind: Kind,
    node: u64,
    group: u64,
    incarnation: local.metadata_incarnation.MetadataClusterIncarnation,
    members: []u64,
    wal_keyring: []const u8,
    metadata_keyring: []const u8,
};

pub const Report = struct {
    group: u64,
    node: u64,
    kind: Kind,
    last_lsn: u64,
    journal_migrated: bool,
    projection_migrated: bool,
};

pub fn migrate(a: std.mem.Allocator, io: std.Io, request: Request) !Report {
    if (!local.metadata_incarnation.isValid(request.incarnation)) return error.InvalidConfiguration;
    std.mem.sort(u64, request.members, {}, comptime std.sort.asc(u64));
    return switch (request.members.len) {
        3 => migrateVoter(3, a, io, request),
        5 => if (request.kind == .catalog) migrateVoter(5, a, io, request) else error.InvalidConfiguration,
        else => error.InvalidConfiguration,
    };
}

fn migrateVoter(comptime voters: usize, a: std.mem.Allocator, io: std.Io, request: Request) !Report {
    const Log = @import("quepaxa").ReplicaLog(voters, Wal);
    const Genesis = @import("../quepaxa/genesis.zig").Genesis(Log);
    const config: Log.Config = .{
        .node = request.node,
        .group = request.group,
        .epoch = 1,
        .members = request.members[0..voters].*,
        .application = request.kind.application(),
        .ordered_membership = true,
        .incarnation = request.incarnation,
    };
    const root = try std.Io.Dir.cwd().realPathFileAlloc(io, request.path, a);
    defer a.free(root);
    const parent = try std.Io.Dir.cwd().openDir(io, std.fs.path.dirname(root) orelse ".", .{});
    defer parent.close(io);
    var genesis = try Genesis.open(io, parent, std.fs.path.basename(root), config, .recover);
    defer genesis.deinit();
    if (genesis.pending) return error.MissingReplicaEnrollment;

    const journal = try std.fmt.allocPrintSentinel(a, "{s}/wal", .{root}, 0);
    defer a.free(journal);
    const projection = try std.fs.path.join(a, &.{ root, "metadata", "metadata-apply-store" });
    defer a.free(projection);
    var wal_transition = try lifecycle.beginProcessExclusiveWithIo(journal, io);
    defer wal_transition.deinit();
    var projection_transition = try lifecycle.beginProcessExclusiveWithIo(projection, io);
    defer projection_transition.deinit();
    try wal_transition.reconcilePublished();
    try projection_transition.reconcilePublished();

    var wal_owner: [192]u8 = undefined;
    var projection_owner: [192]u8 = undefined;
    const journal_owner = try replica_wal.directoryOwner(&wal_owner, "quepaxa-wal", config);
    const metadata_owner = try replica_wal.directoryOwner(&projection_owner, "quepaxa-metadata", config);
    var wal_ring: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = request.wal_keyring };
    var metadata_ring: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = request.metadata_keyring };
    const wal_key: lsm.DirectoryKey = .{ .io = io, .provider = wal_ring.provider(), .owner = journal_owner };
    const projection_key: lsm.DirectoryKey = .{ .io = io, .provider = metadata_ring.provider(), .owner = metadata_owner };
    const wal_protected = try hasEnvelope(io, journal);
    const projection_protected = try hasEnvelope(io, projection);
    const last = try verifyJournal(Log, a, journal, config, if (wal_protected) .{
        .owner = journal_owner,
        .keyring_path = request.wal_keyring,
        .create_if_missing = false,
    } else null);

    // Validate an already enrolled projection even on a no-op retry.
    if (projection_protected) {
        var existing = try lsm.Backend.open(a, projection, .{
            .backend = .{ .read_only = true, .create_if_missing = false },
            .directory_key = projection_key,
        });
        existing.close();
    }
    // Resolve both destination wrapping keys before fencing the voter.
    a.free(try wal_ring.activeIdAlloc(a));
    a.free(try metadata_ring.activeIdAlloc(a));
    const marker = roots.metadata_migration_pending;
    if (!wal_protected or !projection_protected) {
        const file = try genesis.dir.createFile(io, marker, .{ .truncate = false });
        defer file.close(io);
        try file.sync(io);
        try fs.syncDirectoryHandlePortable(io, genesis.dir);
    }
    if (!wal_protected) try enroll(a, io, journal, &wal_transition, wal_key);
    if (!projection_protected) try enroll(a, io, projection, &projection_transition, projection_key);
    if (try verifyJournal(Log, a, journal, config, .{
        .owner = journal_owner,
        .keyring_path = request.wal_keyring,
        .create_if_missing = false,
    }) != last) return error.MetadataMigrationStateChanged;
    genesis.dir.deleteFile(io, marker) catch |err| switch (err) {
        error.FileNotFound => {},
        else => return err,
    };
    try fs.syncDirectoryHandlePortable(io, genesis.dir);
    return .{
        .node = request.node,
        .group = request.group,
        .kind = request.kind,
        .last_lsn = last,
        .journal_migrated = !wal_protected,
        .projection_migrated = !projection_protected,
    };
}

fn hasEnvelope(io: std.Io, path: []const u8) !bool {
    const dir = try std.Io.Dir.cwd().openDir(io, path, .{ .follow_symlinks = false });
    defer dir.close(io);
    const stat = dir.statFile(io, "directory.key", .{ .follow_symlinks = false }) catch |err| switch (err) {
        error.FileNotFound => return false,
        else => return err,
    };
    if (stat.kind != .file) return error.InvalidNativeCheckpoint;
    return true;
}

fn verifyJournal(comptime Log: type, a: std.mem.Allocator, path: [:0]const u8, config: Log.Config, keys: ?local.storage_wal.DirectoryKeyringOptions) !u64 {
    var wal = try Wal.open(path.ptr, .{ .backend = .lsm, .read_only = true, .directory_keyring = keys });
    defer wal.close();
    var log = try Log.recover(a, &wal, config);
    defer log.deinit();
    return wal.lastLsn();
}

fn enroll(a: std.mem.Allocator, io: std.Io, path: []const u8, transition: *lifecycle.ExclusiveTransition, key: lsm.DirectoryKey) !void {
    var stage = try transition.beginStaging();
    defer stage.deinit();
    {
        var source = try lsm.Backend.open(a, path, .{ .backend = .{ .create_if_missing = false } });
        defer source.close();
        var pin = try source.pinNativeCheckpoint();
        defer pin.deinit();
        const dir = try std.Io.Dir.cwd().openDir(io, stage.path(), .{ .iterate = true, .follow_symlinks = false });
        defer dir.close(io);
        try local.storage_db_native_backup.enrollPinnedPrimary(a, io, &pin, dir, key, .none);
        // The authenticated checkpoint admits initialization of the empty
        // protected WAL. Recover both logical views before exchanging roots.
        var target = try lsm.Backend.open(a, stage.path(), .{ .directory_key = key });
        defer target.close();
        try verifyRecords(a, &source, &target);
    }
    if (try stage.publish() != .durable) return error.DurabilityOutcomeUnknown;
    try transition.reconcilePublished();
}

fn verifyRecords(a: std.mem.Allocator, source: *lsm.Backend, target: *lsm.Backend) !void {
    var source_store = try source.runtimeStore(a, .{});
    defer source_store.deinit();
    var target_store = try target.runtimeStore(a, .{});
    defer target_store.deinit();
    var source_txn = try source_store.beginRead();
    defer source_txn.abort();
    var target_txn = try target_store.beginRead();
    defer target_txn.abort();
    var left = try source_txn.openCursor();
    defer left.close();
    var right = try target_txn.openCursor();
    defer right.close();
    var from = try left.first();
    var to = try right.first();
    while (from) |record| {
        const candidate = to orelse return error.MetadataMigrationStateChanged;
        if (!std.mem.eql(u8, record.key, candidate.key) or !std.mem.eql(u8, record.value, candidate.value))
            return error.MetadataMigrationStateChanged;
        from = try left.next();
        to = try right.next();
    }
    if (to != null) return error.MetadataMigrationStateChanged;
}

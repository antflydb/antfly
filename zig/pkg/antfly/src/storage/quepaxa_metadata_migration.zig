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
const stable_sort = @import("antfly_local_sources").common_stable_sort;
const local = @import("antfly_local_sources");
const lsm = local.storage_lsm_backend;
const enrollment = @import("directory_enrollment.zig");
const lifecycle = local.storage_db_generation_lifecycle;
const fs = @import("antfly_runtime_fs").fs_paths;
const roots = @import("../replication/replica_root.zig");
const replica_wal = @import("../quepaxa/replica_wal.zig");
const Wal = local.storage_wal.WAL;
const WalOptions = local.storage_wal.WalOptions;
const protection = @import("replica_protection.zig");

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
    stable_sort.sort(u64, request.members, {}, comptime std.sort.asc(u64));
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

    var wal_owner: protection.OwnerBuffer = undefined;
    var projection_owner: protection.OwnerBuffer = undefined;
    // Both verification passes must use the live journal identity without
    // permitting recovery to create a missing WAL.
    const plaintext: WalOptions = .{ .backend = .lsm, .read_only = true };
    var retained = plaintext;
    try replica_wal.bindJournal(&retained, &wal_owner, config, .wal, request.wal_keyring, .retained);
    const metadata_owner = try replica_wal.directoryOwner(&projection_owner, .metadata, config);
    var wal_ring: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = request.wal_keyring };
    var metadata_ring: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = request.metadata_keyring };
    const wal_key: lsm.DirectoryKey = .{ .io = io, .provider = wal_ring.provider(), .owner = retained.directory_keyring.?.owner };
    const projection_key: lsm.DirectoryKey = .{ .io = io, .provider = metadata_ring.provider(), .owner = metadata_owner };
    const wal_protected = try protection.Journal.isEnrolled(io, journal, .retained);
    const projection_protected = try enrollment.hasEnvelope(io, projection);
    const last = try verifyJournal(Log, a, journal, config, if (wal_protected) retained else plaintext);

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
    if (!wal_protected) try enrollment.enroll(a, io, journal, &wal_transition, wal_key, &.{null});
    if (!projection_protected) try enrollment.enroll(a, io, projection, &projection_transition, projection_key, &.{null});
    if (try verifyJournal(Log, a, journal, config, retained) != last) return error.MetadataMigrationStateChanged;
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

fn verifyJournal(comptime Log: type, a: std.mem.Allocator, path: [:0]const u8, config: Log.Config, options: WalOptions) !u64 {
    var wal = try Wal.open(path.ptr, options);
    defer wal.close();
    var log = try Log.recover(a, &wal, config);
    defer log.deinit();
    return wal.lastLsn();
}

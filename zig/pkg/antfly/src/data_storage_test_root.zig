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

const std = @import("std");

pub const storage = @import("data/storage/mod.zig");
pub const db_split_handoff = @import("data/storage/db_split_handoff.zig");

const data_store = @import("data/storage/apply_store.zig");
const doc_identity = @import("antfly_local_sources").storage_db_doc_identity;
const range_transition = @import("data/storage/range_transition.zig");
const raft_state_machine = @import("raft/state_machine/mod.zig");
const raft_storage = @import("raft/storage/mod.zig");
const snapshot_payload_store = @import("raft/storage/snapshot_payload_store.zig");
const persistent_replica_state = @import("raft/storage/replica_state.zig");
const wal_replica_state = @import("raft/storage/wal_replica_state.zig");

test {
    _ = @import("storage/data_raft_projection_wire.zig");
    _ = @import("data/storage/shard_state_store.zig");
    _ = @import("data/storage/merge_page_projection_test.zig");
    _ = @import("data/merge_membership_admission.zig");
    _ = @import("data/fk_retirement_worker.zig");
    _ = @import("quepaxa/application_snapshot.zig");
    _ = @import("replication/file_snapshot_artifact.zig");
}

test "data storage module tests are reachable" {
    std.testing.refAllDecls(storage.shard_state_store);
    std.testing.refAllDecls(storage.raft_apply_store);
    std.testing.refAllDecls(db_split_handoff);
    std.testing.refAllDecls(raft_state_machine.data);
    std.testing.refAllDecls(raft_storage.catalog);
    std.testing.refAllDecls(raft_storage.snapshot_payload_store);
    std.testing.refAllDecls(raft_storage.replica_state);
    std.testing.refAllDecls(raft_storage.wal_replica_state);
    std.testing.refAllDecls(raft_storage.wal_provider);
}

test "raft snapshot durability tests are reachable" {
    std.testing.refAllDecls(snapshot_payload_store);
    std.testing.refAllDecls(persistent_replica_state);
    std.testing.refAllDecls(wal_replica_state);
}

test "FK retirement worker cold proof distinguishes missing directories from links and files" {
    const TablePath = @import("storage/replica_protection.zig").TablePath;
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const path = try std.fs.path.join(a, &.{ root, "table-db" });
    defer a.free(path);

    try std.testing.expect(!try TablePath.coldDirectoryPresent(io, path, false));
    try std.testing.expect(!try TablePath.coldDirectoryPresent(io, path, true));
    try std.testing.expect(!try TablePath.coldRestoreDirectoryPresent(io, path, true));
    try tmp.dir.writeFile(io, .{ .sub_path = "table-db", .data = "not a directory" });
    try std.testing.expectError(error.InitialChildPublicationChanged, TablePath.coldDirectoryPresent(io, path, false));
    try std.testing.expectError(error.RestoreStagingScopeChanged, TablePath.coldRestoreDirectoryPresent(io, path, false));
    try tmp.dir.deleteFile(io, "table-db");
    try tmp.dir.symLink(io, "other", "table-db", .{ .is_directory = true });
    try std.testing.expectError(error.InitialChildPublicationChanged, TablePath.coldDirectoryPresent(io, path, false));
    try tmp.dir.createDir(io, "other", .default_dir);
    try std.testing.expectError(error.InitialChildPublicationChanged, TablePath.coldDirectoryPresent(io, path, false));
    try std.testing.expectError(error.RestoreStagingScopeChanged, TablePath.coldRestoreDirectoryPresent(io, path, false));
    try tmp.dir.deleteFile(io, "table-db");
    try tmp.dir.createDir(io, "table-db", .default_dir);
    try std.testing.expect(try TablePath.coldDirectoryPresent(io, path, false));
    try std.testing.expectError(error.LsmDirectoryKeyMissing, TablePath.coldDirectoryPresent(io, path, true));
    try tmp.dir.symLink(io, "missing", "table-db/directory.key", .{});
    try std.testing.expectError(error.InvalidReplicaEnrollment, TablePath.coldRestoreDirectoryPresent(io, path, true));
    try tmp.dir.deleteFile(io, "table-db/directory.key");
    try tmp.dir.writeFile(io, .{ .sub_path = "table-db/directory.key", .data = "placeholder" });
    try std.testing.expectError(error.LsmDirectoryKeyRequired, TablePath.coldDirectoryPresent(io, path, false));
    try std.testing.expectError(error.LsmDirectoryKeyRequired, TablePath.coldRestoreDirectoryPresent(io, path, false));
    try std.testing.expect(try TablePath.coldRestoreDirectoryPresent(io, path, true));
    try std.testing.expect(!try TablePath.isEnrolled(io, path));
    for ([_][]const u8{ "missing", "table-db/directory.key" }) |target| {
        try tmp.dir.symLink(io, target, "table-directory-key.enrolled", .{});
        try std.testing.expectError(error.InvalidReplicaEnrollment, TablePath.isEnrolled(io, path));
        try std.testing.expectError(error.InvalidReplicaEnrollment, TablePath.coldRestoreDirectoryPresent(io, path, true));
        try tmp.dir.deleteFile(io, "table-directory-key.enrolled");
    }
    try tmp.dir.writeFile(io, .{ .sub_path = "table-directory-key.enrolled", .data = "" });
    try std.testing.expect(try TablePath.isEnrolled(io, path));
    try tmp.dir.deleteTree(io, "table-db");
    try std.testing.expectError(error.LsmDirectoryKeyRequired, TablePath.coldDirectoryPresent(io, path, false));
    try std.testing.expectError(error.LsmDirectoryKeyMissing, TablePath.coldDirectoryPresent(io, path, true));
    try std.testing.expectError(error.LsmDirectoryKeyMissing, TablePath.coldRestoreDirectoryPresent(io, path, true));
}

test "FK retirement worker cold proof refuses schema, user data and mismatched identity" {
    const local = @import("antfly_local_sources");
    const publication = local.storage_db_relational_initial_child_publication;
    const keys = local.storage_internal_keys;
    const alloc = std.testing.allocator;
    var backend = local.storage_mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    var store = try local.storage_docstore.DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();
    var txn = try store.beginWriteTxn();
    defer txn.abort();
    const expected: doc_identity.Namespace = .{ .table_id = 3, .shard_id = 5, .range_id = 7 };
    const user_key = try keys.documentKeyAlloc(alloc, "row");
    defer alloc.free(user_key);

    try std.testing.expect((try publication.inspectColdRetirement(&txn, expected)) == .unprovisioned);
    try txn.put(keys.public_schema_json_key, "{}");
    try std.testing.expectError(error.InitialChildPublicationChanged, publication.inspectColdRetirement(&txn, expected));
    try txn.delete(keys.public_schema_json_key);
    try txn.put(user_key, "{}");
    try std.testing.expectError(error.InitialChildPublicationChanged, publication.inspectColdRetirement(&txn, expected));
    try txn.delete(user_key);
    try doc_identity.writeNamespaceTxn(&txn, expected);
    try std.testing.expect((try publication.inspectColdRetirement(&txn, expected)) == .unprovisioned);
    var replacement = expected;
    replacement.range_id += 1;
    try std.testing.expectError(error.InitialChildPublicationChanged, publication.inspectColdRetirement(&txn, replacement));
}

test "db merge coordinator reapplies target namespace for persisted reassignment opt-in" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const donor_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/db-merge-reassign-recover-donor", .{tmp.sub_path});
    defer std.testing.allocator.free(donor_root);
    const receiver_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/db-merge-reassign-recover-receiver", .{tmp.sub_path});
    defer std.testing.allocator.free(receiver_root);

    const old_namespace = doc_identity.Namespace{
        .table_id = 8,
        .shard_id = 391,
        .range_id = 9201,
    };
    const target_namespace = doc_identity.Namespace{
        .table_id = 8,
        .shard_id = 391,
        .range_id = 9202,
    };

    {
        var receiver = try db_split_handoff.Destination.init(std.testing.allocator, .{
            .root_dir = receiver_root,
            .db = .{ .identity_namespace = old_namespace },
        });
        defer receiver.deinit();
        try receiver.db.batch(.{
            .writes = &.{
                .{ .key = "doc:b", .value = "{\"v\":\"receiver\"}" },
            },
        });
    }

    {
        var coord = try db_split_handoff.MergeCoordinator.init(std.testing.allocator, .{
            .donor_root_dir = donor_root,
            .receiver_root_dir = receiver_root,
            .donor_group_id = 390,
            .receiver_group_id = 391,
            .receiver = .{
                .root_dir = receiver_root,
                .db = .{ .identity_namespace = old_namespace },
            },
        });
        defer coord.deinit();
        try coord.recordDocIdentityReassignmentOptIn();
        try coord.acceptDonorRange();
    }

    var reopened = try db_split_handoff.MergeCoordinator.init(std.testing.allocator, .{
        .donor_root_dir = donor_root,
        .receiver_root_dir = receiver_root,
        .donor_group_id = 390,
        .receiver_group_id = 391,
        .receiver = .{
            .root_dir = receiver_root,
            .db = .{
                .identity_namespace = target_namespace,
                .prefer_existing_identity_namespace = true,
            },
        },
        .receiver_identity_reassignment_namespace = target_namespace,
    });
    defer reopened.deinit();
    try std.testing.expect(reopened.allow_doc_identity_reassignment);

    const before = try reopened.receiver.db.runtimeStatusStatsConsistent(std.testing.allocator);
    try std.testing.expectEqual(old_namespace.range_id, before.doc_identity.namespace_range_id);

    try reopened.acceptDonorRange();
    const after = try reopened.receiver.db.runtimeStatusStatsConsistent(std.testing.allocator);
    try std.testing.expectEqual(target_namespace.table_id, after.doc_identity.namespace_table_id);
    try std.testing.expectEqual(target_namespace.shard_id, after.doc_identity.namespace_shard_id);
    try std.testing.expectEqual(target_namespace.range_id, after.doc_identity.namespace_range_id);
}

/// Implementation source choices for this compilation root.
pub const antfly_sources = @import("source_owner_physical.zig");

/// Server fixtures retain this compilation root's source and type identity.
pub const local_test_sources = if (@import("builtin").is_test) @import("local_test_sources.zig") else struct {};

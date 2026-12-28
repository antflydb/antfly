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
pub const catalog = @import("catalog.zig");
pub const ReplicaBootstrapMode = catalog.ReplicaBootstrapMode;
pub const ReplicaRecord = catalog.ReplicaRecord;
pub const ReplicaCatalog = catalog.ReplicaCatalog;
pub const MemoryReplicaCatalog = catalog.MemoryReplicaCatalog;
pub const FileReplicaCatalog = catalog.FileReplicaCatalog;
pub const file_snapshot_store = @import("file_snapshot_store.zig");
pub const FileSnapshotStore = file_snapshot_store.FileSnapshotStore;
pub const FileSnapshotStoreConfig = file_snapshot_store.FileSnapshotStoreConfig;
pub const SnapshotArtifactPolicy = file_snapshot_store.SnapshotArtifactPolicy;
pub const QuePaxaGenesis = @import("../../quepaxa/mod.zig").Genesis;
pub const quepaxa_handoff = @import("../../replication/handoff.zig");
pub const wal_replica_state = @import("wal_replica_state.zig");
pub const snapshot_payload_store = @import("snapshot_payload_store.zig");
pub const snapshot_metadata = @import("snapshot_metadata.zig");
pub const file_snapshot_artifact = @import("../../replication/file_snapshot_artifact.zig");
pub const backup_restore = @import("backup_restore.zig");
pub const WalReplicaState = wal_replica_state.WalReplicaState;
pub const WalReplicaStateConfig = wal_replica_state.WalReplicaStateConfig;
pub const replica_state = @import("replica_state.zig");
pub const PersistentReplicaState = replica_state.PersistentReplicaState;
pub const persistent_provider = @import("persistent_provider.zig");
pub const PersistentReplicaProvider = persistent_provider.PersistentReplicaProvider;
pub const PersistentReplicaProviderConfig = persistent_provider.PersistentReplicaProviderConfig;
pub const wal_provider = @import("wal_provider.zig");
pub const WalReplicaProvider = wal_provider.WalReplicaProvider;
pub const WalReplicaProviderConfig = wal_provider.WalReplicaProviderConfig;

pub const BootstrapSource = union(enum) {
    empty,
    local_catalog,
    snapshot_fetch: struct {
        from_node_id: u64,
        snapshot_id: []const u8,
        uri: []const u8,
    },
};

pub const ReplicaStateBackend = enum { file_image, wal };

pub const ReplicaPathLayout = struct {
    root_dir: []const u8,
    log_dir: []const u8,
    snapshot_dir: []const u8,

    /// Both backends share the snapshot directory and collect orphans from
    /// their own durable cursor. Under the root lock, reject a foreign cursor
    /// before an empty recovery could collect the other owner's snapshots.
    pub fn requireBackend(self: ReplicaPathLayout, io: std.Io, backend: ReplicaStateBackend) !void {
        const log = std.Io.Dir.cwd().openDir(io, self.log_dir, .{ .follow_symlinks = false }) catch |err| switch (err) {
            error.FileNotFound => return,
            else => return err,
        };
        defer log.close(io);
        const foreign: []const u8 = switch (backend) {
            .file_image => "state-wal",
            .wal => "state.bin",
        };
        _ = log.statFile(io, foreign, .{ .follow_symlinks = false }) catch |err| switch (err) {
            error.FileNotFound => return,
            else => return err,
        };
        return error.ReplicaStateBackendMismatch;
    }

    pub fn initForReplica(alloc: std.mem.Allocator, base_dir: []const u8, group_id: u64, replica_id: u64) !ReplicaPathLayout {
        const root_dir = try std.fmt.allocPrint(alloc, "{s}/group-{d}/replica-{d}", .{ base_dir, group_id, replica_id });
        errdefer alloc.free(root_dir);
        const log_dir = try std.fmt.allocPrint(alloc, "{s}/raft-log", .{root_dir});
        errdefer alloc.free(log_dir);
        const snapshot_dir = try std.fmt.allocPrint(alloc, "{s}/snapshots", .{root_dir});
        errdefer alloc.free(snapshot_dir);
        return .{
            .root_dir = root_dir,
            .log_dir = log_dir,
            .snapshot_dir = snapshot_dir,
        };
    }

    /// Derives the durable owner path for a Raft peer. Placement replica IDs
    /// are ordinals and may change when membership is reordered; the local
    /// Raft node ID is the stable storage identity.
    pub fn initForLocalNode(alloc: std.mem.Allocator, base_dir: []const u8, group_id: u64, local_node_id: u64) !ReplicaPathLayout {
        const root_dir = try std.fmt.allocPrint(alloc, "{s}/group-{d}/node-{d}", .{ base_dir, group_id, local_node_id });
        errdefer alloc.free(root_dir);
        const log_dir = try std.fmt.allocPrint(alloc, "{s}/raft-log", .{root_dir});
        errdefer alloc.free(log_dir);
        const snapshot_dir = try std.fmt.allocPrint(alloc, "{s}/snapshots", .{root_dir});
        errdefer alloc.free(snapshot_dir);
        return .{
            .root_dir = root_dir,
            .log_dir = log_dir,
            .snapshot_dir = snapshot_dir,
        };
    }

    pub fn deinit(self: *ReplicaPathLayout, alloc: std.mem.Allocator) void {
        alloc.free(self.root_dir);
        alloc.free(self.log_dir);
        alloc.free(self.snapshot_dir);
        self.* = undefined;
    }
};

test "raft storage module compiles" {
    _ = BootstrapSource;
    _ = ReplicaPathLayout;
    _ = ReplicaBootstrapMode;
    _ = ReplicaRecord;
    _ = ReplicaCatalog;
    _ = MemoryReplicaCatalog;
    _ = FileReplicaCatalog;
    _ = FileSnapshotStore;
    _ = FileSnapshotStoreConfig;
    _ = SnapshotArtifactPolicy;
    _ = WalReplicaState;
    _ = WalReplicaStateConfig;
    _ = PersistentReplicaState;
    _ = PersistentReplicaProvider;
    _ = PersistentReplicaProviderConfig;
    _ = WalReplicaProvider;
    _ = WalReplicaProviderConfig;
}

test "replica path layout derives stable directories" {
    var layout = try ReplicaPathLayout.initForReplica(std.testing.allocator, "/tmp/antfly-raft", 42, 7);
    defer layout.deinit(std.testing.allocator);

    try std.testing.expectEqualStrings("/tmp/antfly-raft/group-42/replica-7", layout.root_dir);
    try std.testing.expectEqualStrings("/tmp/antfly-raft/group-42/replica-7/raft-log", layout.log_dir);
    try std.testing.expectEqualStrings("/tmp/antfly-raft/group-42/replica-7/snapshots", layout.snapshot_dir);
}

test "raft peer path layout is stable across placement ordinals" {
    var layout = try ReplicaPathLayout.initForLocalNode(std.testing.allocator, "/tmp/antfly-raft", 42, 101);
    defer layout.deinit(std.testing.allocator);

    try std.testing.expectEqualStrings("/tmp/antfly-raft/group-42/node-101", layout.root_dir);
    try std.testing.expectEqualStrings("/tmp/antfly-raft/group-42/node-101/raft-log", layout.log_dir);
    try std.testing.expectEqualStrings("/tmp/antfly-raft/group-42/node-101/snapshots", layout.snapshot_dir);
}

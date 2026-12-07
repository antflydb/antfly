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

//! Storage-only bootstrap for a single local voting data replica. The caller
//! supplies an authenticated full catalog cut and pins its metadata authority.
//! No peer transport, native table writer, or retained snapshot is admitted.
const std = @import("std");
const local = @import("antfly_local_sources");
const metadata = @import("../metadata/api.zig");
const storage = @import("../raft/storage/mod.zig");
const linked = @import("storage_source_options").control_only;
const apply = if (linked) @import("../storage/data_raft_apply_client.zig") else @import("storage/raft_apply_store.zig");
const policy = local.common_config.primary_key_policy;

pub const Authority = struct {
    metadata_group_id: u64,
    metadata_incarnation: metadata.MetadataClusterIncarnation,
};

pub const Node = struct {
    node_id: u64,
    store_id: u64,
    replica_root_dir: []const u8,
    registry: policy.Registry,
    storage_context: ?*anyopaque = null,
};

pub const Replica = struct {
    group_id: u64,
    wal: storage.WalReplicaState,
    projection: apply.RaftApplyStore,

    pub fn open(a: std.mem.Allocator, io: std.Io, node: Node, authority: Authority, catalog: *const metadata.AdminSnapshot, group: u64) !Replica {
        if (!local.common_group_ids.isDataGroupId(group) or group == authority.metadata_group_id or authority.metadata_group_id == 0 or
            node.node_id == 0 or node.store_id == 0 or catalog.peer_view or catalog.planning_view or
            catalog.status.metadata_group_id != authority.metadata_group_id or catalog.status.metadata_epoch == 0 or
            !local.metadata_incarnation.isValid(authority.metadata_incarnation) or catalog.status.metadata_incarnation == null or
            !std.mem.eql(u8, &authority.metadata_incarnation, &catalog.status.metadata_incarnation.?))
            return error.InvalidPrimaryKeyPolicyBinding;
        var bootstrap: ?storage.ReplicaBootstrapMode = null;
        for (catalog.placement_intents) |intent| {
            const r = intent.record;
            if (r.group_id != group) {
                // This apply root has one policy and a single writer lease.
                if (r.local_node_id == node.node_id or intent.store_id == node.store_id) return error.InvalidPrimaryKeyPolicyBinding;
                continue;
            }
            if (bootstrap != null or r.replica_id == 0 or r.local_node_id != node.node_id or intent.store_id != node.store_id or
                r.snapshot_bootstrap != null or r.backup_restore_bootstrap != null or r.bootstrap_mode == .fetch_snapshot or
                r.initial_fk_root_generation != 0 or intent.learner_node_ids.len != 0 or intent.peer_node_ids.len != 1 or
                intent.peer_node_ids[0] != node.node_id or intent.relocation_generation != 0 or
                intent.serving_state == .retiring or intent.serving_state == .draining)
                return error.InvalidPrimaryKeyPolicyBinding;
            bootstrap = r.bootstrap_mode;
        }
        const mode = bootstrap orelse return error.InvalidPrimaryKeyPolicyBinding;
        var registered: ?u128 = null;
        for (catalog.stores) |store| {
            if (store.store_id != node.store_id and store.node_id != node.node_id) continue;
            if (registered != null or store.store_id != node.store_id or store.node_id != node.node_id or
                store.replica_root_incarnation == 0 or !store.live or store.drain_requested or !std.mem.eql(u8, store.role, "data"))
                return error.InvalidPrimaryKeyPolicyBinding;
            registered = store.replica_root_incarnation;
        }
        var physical_namespace: ?policy.Namespace = null;
        for (catalog.ranges) |r| {
            if (r.group_id != group) continue;
            if (physical_namespace != null or r.table_id == 0 or r.range_id == 0 or r.doc_identity_shard_id == 0 or
                r.doc_identity_range_id == 0 or r.restore_backup_id.len != 0 or r.restore_location.len != 0 or
                r.restore_snapshot_path.len != 0) return error.InvalidPrimaryKeyPolicyBinding;
            physical_namespace = .{ .table_id = r.table_id, .shard_id = r.doc_identity_shard_id, .range_id = r.doc_identity_range_id };
        }
        const ns = physical_namespace orelse return error.InvalidPrimaryKeyPolicyBinding;
        var selected: ?policy.PolicyId = null;
        for (catalog.tables) |t| {
            if (t.table_id != ns.table_id) continue;
            if (selected != null or t.desired_replica_count != 1 or t.storage.engine != .local or
                t.storage.dense_embeddings != .primary_lsm or t.storage_migration != null or
                t.routing_storage_binding != null or t.restore_backup_id.len != 0 or t.restore_location.len != 0) return error.InvalidPrimaryKeyPolicyBinding;
            selected = t.storage.primary_key_policy_id orelse return error.ManagedPrimaryKeyPolicyUnavailable;
        }
        const policy_id = selected orelse return error.ManagedPrimaryKeyPolicyUnavailable;
        const expected_root = registered orelse return error.InvalidPrimaryKeyPolicyBinding;
        const root = try local.storage_db_root_identity.load(a, io, node.replica_root_dir);
        if (root.incarnation != expected_root) return error.InvalidPrimaryKeyPolicyBinding;
        var binding: policy.Binding = .{
            .metadata_incarnation = authority.metadata_incarnation,
            .replica_root_incarnation = root.incarnation,
            .group_id = group,
            .role = .{ .consensus_wal = .{ .raft_node_id = node.node_id, .namespace = ns } },
        };
        var keys = try node.registry.resolve(a, io, policy_id, binding);
        defer keys.deinit(a);
        binding.role = .{ .data_apply = .{ .raft_node_id = node.node_id, .namespace = ns } };
        const apply_owner = try binding.owner(policy_id);
        var scope: [16]u8 = undefined;
        _ = try std.fmt.hexToBytes(&scope, apply_owner[0..32]);
        var layout = try storage.ReplicaPathLayout.initForLocalNode(a, node.replica_root_dir, group, node.node_id);
        defer layout.deinit(a);
        const group_dir = try std.fmt.allocPrint(a, "data-apply-groups/group-{d}", .{group});
        defer a.free(group_dir);
        // A persisted placement cannot replace either half with an empty store.
        // A partial enrollment also needs recovery before admitting Raft writes.
        const sentinel_exists = try hasEnvelope(a, io, node.replica_root_dir, "data-apply-store");
        const projection_exists = try hasEnvelope(a, io, node.replica_root_dir, group_dir);
        const wal_exists = try hasEnvelope(a, io, layout.log_dir, "state-wal");
        if (sentinel_exists != projection_exists or sentinel_exists != wal_exists or (mode == .persisted and !wal_exists))
            return error.InvalidReplicaState;
        // The apply sentinel authenticates the policy for this entire physical
        // node before a previously unseen group can enroll a new WAL.
        const cfg: apply.RaftApplyStoreConfig = if (linked)
            .{ .root_dir = node.replica_root_dir, .create_if_missing = !sentinel_exists, .context = node.storage_context }
        else
            .{ .root_dir = node.replica_root_dir, .create_if_missing = !sentinel_exists, .io = io };
        var projection = try apply.RaftApplyStore.initManagedKeyring(a, cfg, group, scope, keys.keyring_path);
        errdefer projection.deinit();
        const wal = try storage.WalReplicaState.init(a, layout, .{
            .wal = .{ .backend = .lsm, .directory_keyring = .{ .owner = &keys.owner, .keyring_path = keys.keyring_path, .create_if_missing = !wal_exists } },
        });
        return .{ .group_id = group, .wal = wal, .projection = projection };
    }

    fn hasEnvelope(a: std.mem.Allocator, io: std.Io, root: []const u8, directory: []const u8) !bool {
        const path = try std.fs.path.join(a, &.{ root, directory, "directory.key" });
        defer a.free(path);
        const stat = std.Io.Dir.cwd().statFile(io, path, .{}) catch |err| switch (err) {
            error.FileNotFound => return false,
            else => return err,
        };
        if (stat.kind != .file) return error.InvalidReplicaState;
        return true;
    }

    pub fn deinit(self: *Replica) void {
        self.wal.deinit();
        self.projection.deinit();
        self.* = undefined;
    }
};

test "controlled data replica requires catalog and physical authority for both durable stores" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const config: @import("runtime.zig").DataServerConfig = .{
        .replica_root_dir = root,
        .store_registration = .{ .store_id = 19, .node_id = 4 },
        .primary_key_registry = .{ .directory = root },
    };
    const authority: Authority = .{ .metadata_group_id = 1, .metadata_incarnation = @splat('a') };
    const id = try policy.PolicyId.parse("00112233445566778899aabbccddeeff");
    const tm = @import("../metadata/table_manager.zig");
    var tables = [_]tm.TableRecord{.{ .name = "accounts", .table_id = 7, .storage = .{ .primary_key_policy_id = id }, .desired_replica_count = 1 }};
    var ranges = [_]tm.RangeRecord{.{ .group_id = 31, .range_id = 9, .table_id = 7, .start_key = "", .doc_identity_shard_id = 31, .doc_identity_range_id = 9 }};
    var stores = [_]tm.StoreRecord{.{ .store_id = 19, .node_id = 4, .replica_root_incarnation = 1 }};
    var intents = [_]@import("../raft/reconciler.zig").PlacementIntent{.{ .record = .{ .group_id = 31, .replica_id = 2, .local_node_id = 4 }, .store_id = 19, .peer_node_ids = &.{4} }};
    var cut: metadata.AdminSnapshot = .{
        .status = .{ .metadata_group_id = 1, .metadata_incarnation = authority.metadata_incarnation, .metadata_epoch = 3, .metrics = .{} },
        .tables = &tables,
        .ranges = &ranges,
        .stores = &stores,
        .placement_intents = &intents,
        .split_transitions = &.{},
        .merge_transitions = &.{},
    };
    try std.testing.expectError(error.FileNotFound, config.openControlledReplica(a, io, authority, &cut, 31));
    const physical = try local.storage_db_root_identity.loadOrCreate(a, io, root);
    try std.testing.expectError(error.InvalidPrimaryKeyPolicyBinding, config.openControlledReplica(a, io, authority, &cut, 31));
    stores[0].replica_root_incarnation = physical.incarnation;
    cut.peer_view = true;
    try std.testing.expectError(error.InvalidPrimaryKeyPolicyBinding, config.openControlledReplica(a, io, authority, &cut, 31));
    cut.peer_view = false;
    try std.testing.expectError(error.InvalidPrimaryKeyPolicyBinding, config.openControlledReplica(a, io, .{ .metadata_group_id = 1, .metadata_incarnation = @splat('b') }, &cut, 31));
    intents[0].record.local_node_id = 8;
    try std.testing.expectError(error.InvalidPrimaryKeyPolicyBinding, config.openControlledReplica(a, io, authority, &cut, 31));
    intents[0].record.local_node_id = 4;
    intents[0].peer_node_ids = &.{ 4, 8 };
    try std.testing.expectError(error.InvalidPrimaryKeyPolicyBinding, config.openControlledReplica(a, io, authority, &cut, 31));
    intents[0].peer_node_ids = &.{4};
    tables[0].storage.primary_key_policy_id = null;
    try std.testing.expectError(error.ManagedPrimaryKeyPolicyUnavailable, config.openControlledReplica(a, io, authority, &cut, 31));
    tables[0].storage.primary_key_policy_id = id;
    try std.testing.expectError(error.ManagedPrimaryKeyPolicyUnavailable, config.openControlledReplica(a, io, authority, &cut, 31));
    try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, "data-apply-store", .{}));
    try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, "group-31", .{}));
    const filename = "00112233445566778899aabbccddeeff.json";
    try tmp.dir.writeFile(io, .{ .sub_path = filename, .data =
        \\{"active":"k","keys":[{"id":"k","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    try std.testing.expectError(error.InvalidReplicaState, config.openControlledReplica(a, io, authority, &cut, 31));
    intents[0].record.bootstrap_mode = .empty;
    const marker = "put:account=private-controlled-projection-32880";
    const entries = [_]@import("raft_engine").core.types.Entry{.{ .term = 2, .index = 1, .entry_type = .normal, .data = @constCast(marker) }};
    {
        var replica = try config.openControlledReplica(a, io, authority, &cut, 31);
        defer replica.deinit();
        try replica.wal.groupStorage().persistReady(31, .{ .hard_state = .{ .current_term = 2, .voted_for = 4, .commit_index = 1 }, .entries = &entries });
        const encoded = try @import("../raft/state_machine/mod.zig").encodeCommittedEntries(a, &entries);
        defer a.free(encoded);
        if (linked) {
            try replica.projection.applyBatch(31, 1, encoded);
            try std.testing.expectError(error.InvalidManagedApplyIdentity, replica.projection.applyBatch(32, 1, encoded));
        } else {
            try replica.projection.snapshotBuilder().applyBatch(.{ .group_id = 31, .commit_index = 1, .entries_bytes = encoded });
            try std.testing.expectError(error.InvalidManagedApplyIdentity, replica.projection.snapshotBuilder().applyBatch(.{ .group_id = 32, .commit_index = 1, .entries_bytes = encoded }));
        }
        try replica.wal.setAppliedIndex(1);
    }
    var files = try tmp.dir.walk(a);
    defer files.deinit();
    var envelopes: usize = 0;
    while (try files.next(io)) |f| {
        if (f.kind != .file or std.mem.eql(u8, f.basename, filename)) continue;
        if (std.mem.eql(u8, f.basename, "directory.key")) envelopes += 1;
        const bytes = try tmp.dir.readFileAlloc(io, f.path, a, .limited(8 << 20));
        defer a.free(bytes);
        try std.testing.expect(std.mem.indexOf(u8, bytes, marker) == null);
    }
    try std.testing.expectEqual(@as(usize, 3), envelopes);
    intents[0].record.bootstrap_mode = .persisted;
    ranges[0].doc_identity_range_id = 10;
    try std.testing.expectError(error.CorruptInput, config.openControlledReplica(a, io, authority, &cut, 31));
    ranges[0].doc_identity_range_id = 9;
    const key = "group-31/node-4/raft-log/state-wal/directory.key";
    try tmp.dir.rename(key, tmp.dir, "removed-key", io);
    try std.testing.expectError(error.InvalidReplicaState, config.openControlledReplica(a, io, authority, &cut, 31));
    try tmp.dir.rename("removed-key", tmp.dir, key, io);
    // Simulate a replacement between inventory and the storage owner's open.
    // Use the real lower-level owners with the catalog's already-resolved keys.
    const ns: policy.Namespace = .{ .table_id = 7, .shard_id = 31, .range_id = 9 };
    var binding: policy.Binding = .{ .metadata_incarnation = authority.metadata_incarnation, .replica_root_incarnation = physical.incarnation, .group_id = 31, .role = .{ .consensus_wal = .{ .raft_node_id = 4, .namespace = ns } } };
    var resolved = try config.primary_key_registry.resolve(a, io, id, binding);
    defer resolved.deinit(a);
    const wal_path = "group-31/node-4/raft-log/state-wal";
    const wal_abs = try std.fmt.allocPrintSentinel(a, "{s}/{s}", .{ root, wal_path }, 0);
    defer a.free(wal_abs);
    try tmp.dir.rename(wal_path, tmp.dir, "preserved-wal", io);
    try tmp.dir.createDirPath(io, wal_path);
    const wal_mod = @import("../storage/wal_runtime.zig");
    try std.testing.expectError(error.LsmDirectoryKeyMissing, wal_mod.WAL.open(wal_abs.ptr, wal_mod.WalOptions{
        .backend = .lsm,
        .directory_keyring = .{ .owner = &resolved.owner, .keyring_path = resolved.keyring_path, .create_if_missing = false },
    }));
    try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, key, .{}));
    try tmp.dir.rename(wal_path, tmp.dir, "rejected-wal", io);
    try tmp.dir.rename("preserved-wal", tmp.dir, wal_path, io);
    binding.role = .{ .data_apply = .{ .raft_node_id = 4, .namespace = ns } };
    const apply_owner = try binding.owner(id);
    var node_scope: [16]u8 = undefined;
    _ = try std.fmt.hexToBytes(&node_scope, apply_owner[0..32]);
    const group_dir = "data-apply-groups/group-31";
    try tmp.dir.rename(group_dir, tmp.dir, "preserved-projection", io);
    try tmp.dir.createDirPath(io, group_dir);
    const existing: apply.RaftApplyStoreConfig = if (linked) .{ .root_dir = root, .create_if_missing = false } else .{ .root_dir = root, .io = io, .create_if_missing = false };
    try std.testing.expectError(error.LsmDirectoryKeyMissing, apply.RaftApplyStore.initManagedKeyring(a, existing, 31, node_scope, resolved.keyring_path));
    try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, group_dir ++ "/directory.key", .{}));
    try tmp.dir.rename(group_dir, tmp.dir, "rejected-projection", io);
    try tmp.dir.rename("preserved-projection", tmp.dir, group_dir, io);
    const spool_entry = "snapshot-spool/unclassified";
    try tmp.dir.writeFile(io, .{ .sub_path = spool_entry, .data = "pending-transfer" });
    try std.testing.expectError(error.ManagedApplySnapshotProtectionRequired, config.openControlledReplica(a, io, authority, &cut, 31));
    const retained = try tmp.dir.readFileAlloc(io, spool_entry, a, .limited(64));
    defer a.free(retained);
    try std.testing.expectEqualStrings("pending-transfer", retained);
    try tmp.dir.rename(spool_entry, tmp.dir, "preserved-transfer", io);
    var reopened = try config.openControlledReplica(a, io, authority, &cut, 31);
    defer reopened.deinit();
    try std.testing.expectEqual(@as(u64, 1), try reopened.wal.storage().lastIndex());
    try std.testing.expectEqual(@as(u64, 1), reopened.wal.completedAppliedIndex());
    try std.testing.expectEqual(@as(u64, 1), (try reopened.projection.latestBatch(31)).?.commit_index);
}

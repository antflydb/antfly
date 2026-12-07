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

//! Validated, node-local authority for dedicated managed replica storage.
//! Never serialized or accepted as a peer capability.
const std = @import("std");
const local = @import("antfly_local_sources");
const policy = local.common_config.primary_key_policy;
const metadata = @import("api.zig");
const reconciler = @import("../raft/reconciler.zig");
const storage = @import("../raft/storage/mod.zig");

pub const Authority = struct {
    metadata_group_id: u64,
    metadata_incarnation: metadata.MetadataClusterIncarnation,
};

/// Resolve the format before a newly assigned voter's WAL is available. Only
/// an authoritative, unambiguous table identity can select the plain decoder.
pub fn requiresManagedSnapshot(catalog: *const metadata.AdminSnapshot, group: u64) !bool {
    if (catalog.peer_view or catalog.planning_view or catalog.status.metadata_epoch == 0) return error.ReadUnavailable;
    var table_id: ?u64 = null;
    for (catalog.ranges) |range| {
        if (range.group_id != group) continue;
        if (table_id != null or range.table_id == 0) return error.InvalidPrimaryKeyPolicyBinding;
        table_id = range.table_id;
    }
    const id = table_id orelse return error.UnknownGroup;
    var managed: ?bool = null;
    for (catalog.tables) |table| {
        if (table.table_id != id) continue;
        if (managed != null) return error.InvalidPrimaryKeyPolicyBinding;
        managed = table.storage.primary_key_policy_id != null;
    }
    return managed orelse error.UnknownGroup;
}

pub const StoragePlacement = struct {
    authority: Authority,
    metadata_epoch: u64,
    store_id: u64,
    root_incarnation: u128,
    record: storage.ReplicaRecord,
    serving_state: reconciler.PlacementServingState,
    namespace: policy.Namespace,
    policy_id: policy.PolicyId,

    pub fn fromCatalog(authority: Authority, catalog: *const metadata.AdminSnapshot, group: u64, node_id: u64, store_id: u64) !StoragePlacement {
        if (!local.common_group_ids.isDataGroupId(group) or group == authority.metadata_group_id or authority.metadata_group_id == 0 or
            node_id == 0 or store_id == 0 or catalog.peer_view or catalog.planning_view or
            catalog.status.metadata_group_id != authority.metadata_group_id or catalog.status.metadata_epoch == 0 or
            !local.metadata_incarnation.isValid(authority.metadata_incarnation) or catalog.status.metadata_incarnation == null or
            !std.mem.eql(u8, &authority.metadata_incarnation, &catalog.status.metadata_incarnation.?))
            return error.InvalidPrimaryKeyPolicyBinding;
        if (catalog.reallocation_request != null) return error.InvalidPrimaryKeyPolicyBinding;
        for (catalog.split_transitions) |split|
            if (split.source_group_id == group or split.destination_group_id == group) return error.InvalidPrimaryKeyPolicyBinding;
        for (catalog.merge_transitions) |merge|
            if (merge.donor_group_id == group or merge.receiver_group_id == group) return error.InvalidPrimaryKeyPolicyBinding;
        var desired: ?reconciler.PlacementIntent = null;
        for (catalog.placement_intents) |intent| {
            const r = intent.record;
            if (r.group_id != group) {
                // This apply root has one policy and a single writer lease.
                if (r.local_node_id == node_id or intent.store_id == store_id) return error.InvalidPrimaryKeyPolicyBinding;
                continue;
            }
            if (desired != null or r.replica_id == 0 or r.local_node_id != node_id or intent.store_id != store_id or
                r.snapshot_bootstrap != null or r.backup_restore_bootstrap != null or r.bootstrap_mode == .fetch_snapshot or
                r.initial_fk_root_generation != 0 or intent.learner_node_ids.len != 0 or intent.peer_node_ids.len != 1 or
                intent.peer_node_ids[0] != node_id or intent.relocation_generation != 0 or
                intent.relocation_source_node_id != 0 or intent.relocation_source_store_id != 0 or
                intent.relocation_target_sequence != 0 or intent.relocation_applied_sequence != 0 or
                intent.relocation_doc_count_watermark != 0 or intent.relocation_disk_bytes_watermark != 0 or
                intent.serving_state == .retiring or intent.serving_state == .draining)
                return error.InvalidPrimaryKeyPolicyBinding;
            desired = intent;
        }
        const granted = desired orelse return error.InvalidPrimaryKeyPolicyBinding;
        var registered: ?u128 = null;
        for (catalog.stores) |store| {
            if (store.store_id != store_id and store.node_id != node_id) continue;
            if (registered != null or store.store_id != store_id or store.node_id != node_id or
                store.replica_root_incarnation == 0 or !store.live or store.drain_requested or !std.mem.eql(u8, store.role, "data"))
                return error.InvalidPrimaryKeyPolicyBinding;
            registered = store.replica_root_incarnation;
        }
        var physical_namespace: ?policy.Namespace = null;
        for (catalog.ranges) |r| {
            if (r.group_id != group) continue;
            if (physical_namespace != null or r.table_id == 0 or r.range_id == 0 or r.doc_identity_shard_id == 0 or
                r.doc_identity_range_id == 0 or r.restore_backup_id.len != 0 or r.restore_location.len != 0 or
                r.restore_snapshot_path.len != 0 or r.restore_connection.len != 0 or r.restore_artifact_backup_id.len != 0) return error.InvalidPrimaryKeyPolicyBinding;
            physical_namespace = .{ .table_id = r.table_id, .shard_id = r.doc_identity_shard_id, .range_id = r.doc_identity_range_id };
        }
        const ns = physical_namespace orelse return error.InvalidPrimaryKeyPolicyBinding;
        var selected: ?policy.PolicyId = null;
        for (catalog.tables) |t| {
            if (t.table_id != ns.table_id) continue;
            if (selected != null or t.desired_replica_count != 1 or t.storage.engine != .local or
                t.storage.dense_embeddings != .primary_lsm or t.storage_migration != null or
                t.routing_storage_binding != null or t.sql_persistence != null or t.restore_backup_id.len != 0 or t.restore_location.len != 0) return error.InvalidPrimaryKeyPolicyBinding;
            selected = t.storage.primary_key_policy_id orelse return error.ManagedPrimaryKeyPolicyUnavailable;
        }
        const policy_id = selected orelse return error.ManagedPrimaryKeyPolicyUnavailable;
        const expected_root = registered orelse return error.InvalidPrimaryKeyPolicyBinding;
        return .{
            .authority = authority,
            .metadata_epoch = catalog.status.metadata_epoch,
            .store_id = store_id,
            .root_incarnation = expected_root,
            .record = granted.record,
            .serving_state = granted.serving_state,
            .namespace = ns,
            .policy_id = policy_id,
        };
    }

    pub fn requireStorageOnly(self: StoragePlacement) !void {
        switch (self.serving_state) {
            .planned, .bootstrapping => {},
            else => return error.ManagedPrimaryKeyPolicyUnavailable,
        }
    }
};

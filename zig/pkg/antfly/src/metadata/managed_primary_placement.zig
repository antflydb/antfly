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

/// The table definition used by native encrypted preparation and its proof.
pub const NativePlacement = struct {
    storage: StoragePlacement,
    catalog_range_id: u64,
    range: local.storage_byte_range.ByteRange,
    schema_json: []const u8,

    pub fn fromCatalog(authority: Authority, catalog: *const metadata.AdminSnapshot, group: u64, node_id: u64, store_id: u64) !NativePlacement {
        const placement = try StoragePlacement.fromNativeCatalog(authority, catalog, group, node_id, store_id);
        const table = for (catalog.tables) |table| {
            if (table.table_id == placement.namespace.table_id) break table;
        } else unreachable;
        const range = for (catalog.ranges) |range| {
            if (range.group_id == group) break range;
        } else unreachable;
        return .{
            .storage = placement,
            .catalog_range_id = range.range_id,
            .range = .{ .start = range.start_key, .end = range.end_key orelse "" },
            .schema_json = local.api_local_tables.effectiveSchemaJson(table.schema_json),
        };
    }
};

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
        return fromCatalogMode(authority, catalog, group, node_id, store_id, .storage_only);
    }

    pub fn fromNativeCatalog(authority: Authority, catalog: *const metadata.AdminSnapshot, group: u64, node_id: u64, store_id: u64) !StoragePlacement {
        return fromCatalogMode(authority, catalog, group, node_id, store_id, .native_prepare);
    }

    const Mode = enum { storage_only, native_prepare };

    fn fromCatalogMode(authority: Authority, catalog: *const metadata.AdminSnapshot, group: u64, node_id: u64, store_id: u64, mode: Mode) !StoragePlacement {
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
            if (r.group_id != group or (mode == .native_prepare and r.local_node_id != node_id)) continue;
            if (desired != null or r.local_node_id != node_id or intent.store_id != store_id or !unmovedStorageIntent(intent))
                return error.InvalidPrimaryKeyPolicyBinding;
            if (mode == .storage_only and (intent.peer_node_ids.len != 1 or intent.peer_node_ids[0] != node_id))
                return error.InvalidPrimaryKeyPolicyBinding;
            desired = intent;
        }
        const granted = desired orelse return error.InvalidPrimaryKeyPolicyBinding;
        const registered = try dataRoot(catalog.stores, node_id, store_id);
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
        var replica_count: u16 = 0;
        for (catalog.tables) |t| {
            if (t.table_id != ns.table_id) continue;
            if (selected != null or (mode == .storage_only and t.desired_replica_count != 1) or t.storage.engine != .local or
                t.storage.dense_embeddings != .primary_lsm or t.storage_migration != null or
                t.routing_storage_binding != null or t.sql_persistence != null or t.restore_backup_id.len != 0 or t.restore_location.len != 0) return error.InvalidPrimaryKeyPolicyBinding;
            selected = t.storage.primary_key_policy_id orelse return error.ManagedPrimaryKeyPolicyUnavailable;
            replica_count = t.desired_replica_count;
        }
        const policy_id = selected orelse return error.ManagedPrimaryKeyPolicyUnavailable;
        const local_root = registered orelse return error.InvalidPrimaryKeyPolicyBinding;
        if (mode == .native_prepare) try requireNativeVoters(catalog, granted, replica_count);
        return .{
            .authority = authority,
            .metadata_epoch = catalog.status.metadata_epoch,
            .store_id = store_id,
            .root_incarnation = local_root,
            .record = granted.record,
            .serving_state = granted.serving_state,
            .namespace = ns,
            .policy_id = policy_id,
        };
    }

    fn unmovedStorageIntent(intent: reconciler.PlacementIntent) bool {
        const r = intent.record;
        return r.replica_id != 0 and r.snapshot_bootstrap == null and r.backup_restore_bootstrap == null and
            r.bootstrap_mode != .fetch_snapshot and r.initial_fk_root_generation == 0 and
            intent.learner_node_ids.len == 0 and intent.relocation_generation == 0 and
            intent.relocation_source_node_id == 0 and intent.relocation_source_store_id == 0 and
            intent.relocation_target_sequence == 0 and intent.relocation_applied_sequence == 0 and
            intent.relocation_doc_count_watermark == 0 and intent.relocation_disk_bytes_watermark == 0 and
            intent.serving_state != .retiring and intent.serving_state != .draining;
    }

    fn dataRoot(stores: []const @import("table_manager.zig").StoreRecord, node_id: u64, store_id: u64) !?u128 {
        var root: ?u128 = null;
        for (stores) |store| {
            if (store.store_id != store_id and store.node_id != node_id) continue;
            if (root != null or store_id == 0 or store.store_id != store_id or store.node_id != node_id or
                store.replica_root_incarnation == 0 or !store.live or store.drain_requested or !std.mem.eql(u8, store.role, "data"))
                return error.InvalidPrimaryKeyPolicyBinding;
            root = store.replica_root_incarnation;
        }
        return root;
    }

    fn requireNativeVoters(catalog: *const metadata.AdminSnapshot, local_intent: reconciler.PlacementIntent, replica_count: u16) !void {
        const voters = local_intent.peer_node_ids;
        try local_intent.desiredMembership().validate();
        if (voters.len == 0 or voters.len != replica_count or
            std.mem.indexOfScalar(u64, voters, local_intent.record.local_node_id) == null)
            return error.InvalidPrimaryKeyPolicyBinding;
        var count: usize = 0;
        for (catalog.placement_intents, 0..) |intent, index| {
            const r = intent.record;
            if (r.group_id != local_intent.record.group_id) continue;
            if (!unmovedStorageIntent(intent) or (intent.serving_state != .planned and intent.serving_state != .bootstrapping) or
                intent.peer_node_ids.len != voters.len or std.mem.indexOfScalar(u64, voters, r.local_node_id) == null)
                return error.InvalidPrimaryKeyPolicyBinding;
            for (voters) |expected| {
                if (std.mem.indexOfScalar(u64, intent.peer_node_ids, expected) == null)
                    return error.InvalidPrimaryKeyPolicyBinding;
            }
            for (catalog.placement_intents[0..index]) |prior| {
                if (prior.record.group_id == r.group_id and
                    (prior.record.local_node_id == r.local_node_id or prior.record.replica_id == r.replica_id))
                    return error.InvalidPrimaryKeyPolicyBinding;
            }
            _ = (try dataRoot(catalog.stores, r.local_node_id, intent.store_id)) orelse return error.InvalidPrimaryKeyPolicyBinding;
            count += 1;
        }
        if (count != voters.len) return error.InvalidPrimaryKeyPolicyBinding;
    }

    pub fn requireStorageOnly(self: StoragePlacement) !void {
        switch (self.serving_state) {
            .planned, .bootstrapping => {},
            else => return error.ManagedPrimaryKeyPolicyUnavailable,
        }
    }
};

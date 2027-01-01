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

//! Owned wire projections. Producers capture every row in one metadata read
//! transaction (or under the standalone metadata mutex).
const std = @import("std");
const stable_sort = @import("antfly_local_sources").common_stable_sort;
const domain = @import("antfly_local_sources").system_catalog_domain;
const metadata = @import("../metadata/table_manager.zig");
const api = @import("../metadata/api.zig");
const extensions = @import("../extensions/mod.zig");
const raft = @import("../raft/reconciler.zig");

/// One immutable metadata read: the table schema and all applicable extension
/// constraints. No placement, runtime, or unrelated-table inventory is copied.
pub const WriteValidation = struct {
    sql_persistence: ?@import("antfly_local_sources").common_topology_records.RelationPersistence.Descriptor = null,
    schema_json: []const u8,
    data_shapes: []const []const u8 = &.{},
    pub fn requireOwner(self: @This(), owner: ?@import("antfly_local_sources").common_topology_records.RelationPersistence.Owner) !void {
        if (self.sql_persistence) |descriptor| try descriptor.requireConnectionOwner(owner);
    }
    pub fn jsonStringify(self: @This(), stream: anytype) @TypeOf(stream.*).Error!void {
        if (self.sql_persistence) |descriptor| return stream.write(.{ .schema_json = self.schema_json, .data_shapes = self.data_shapes, .sql_persistence = descriptor });
        return stream.write(.{ .schema_json = self.schema_json, .data_shapes = self.data_shapes });
    }
};

pub const TableEntry = struct { name: []const u8, table: metadata.TableRecord };
pub const TableListing = struct {
    revision: u64,
    next_after: ?[]const u8 = null,
    next_table_id: ?u64 = null,
    legacy_membership: [32]u8 = @splat(0),
    entries: []const TableEntry,
    ranges: []metadata.RangeRecord = &.{},
    stores: []metadata.StoreRecord = &.{},
    placement_intents: []raft.PlacementIntent = &.{},
    replication_source_statuses: []metadata.ReplicationSourceStatusRecord = &.{},

    pub fn jsonStringify(self: @This(), writer: anytype) !void {
        try writer.beginObject();
        inline for (@typeInfo(@This()).@"struct".field_names) |field| {
            try writer.objectField(field);
            if (comptime std.mem.eql(u8, field, "stores")) {
                try writer.beginArray();
                for (self.stores) |store| try store.writeTableListing(writer);
                try writer.endArray();
            } else try writer.write(@field(self, field));
        }
        try writer.endObject();
    }

    /// Borrow projection storage and allocate only the table reference array.
    pub fn adminSnapshot(self: @This(), alloc: std.mem.Allocator) !api.AdminSnapshot {
        const tables = try alloc.alloc(metadata.TableRecord, self.entries.len);
        for (self.entries, tables) |entry, *table| table.* = entry.table;
        return .{ .status = .{ .metadata_group_id = 1, .metadata_epoch = self.revision, .metrics = .{} }, .tables = tables, .ranges = self.ranges, .stores = self.stores, .placement_intents = self.placement_intents, .replication_source_statuses = self.replication_source_statuses, .replication_source_action_hints = try api.deriveReplicationSourceActionHints(alloc, tables, self.replication_source_statuses), .split_transitions = &.{}, .merge_transitions = &.{} };
    }
};

test "table listing omits control-only store and runtime capabilities for released workers" {
    const a = std.testing.allocator;
    var runtime = [_]metadata.RuntimeGroupStatusReport{.{ .doc_count = 17, .source_authority = .{ .kind = .native, .namespace = @splat(1) } }};
    var stores = [_]metadata.StoreRecord{.{ .store_id = 2, .node_id = 2, .schema_reader = metadata.SchemaReaderCapabilities.current, .runtime_statuses = &runtime }};
    const bytes = try std.json.Stringify.valueAlloc(a, TableListing{ .revision = 3, .entries = &.{}, .stores = &stores }, .{});
    defer a.free(bytes);
    try std.testing.expect(std.mem.indexOf(u8, bytes, "\"source_authority\"") == null);
    try std.testing.expect(std.mem.indexOf(u8, bytes, "\"schema_reader\"") == null);
    var listing = try std.json.parseFromSlice(TableListing, a, bytes, .{});
    defer listing.deinit();
    try std.testing.expectEqual(@as(u64, 17), listing.value.stores[0].runtime_statuses[0].doc_count);
    const report = metadata.StoreStatusReport{ .store_id = 2, .runtime_statuses = &runtime };
    const current = try std.json.Stringify.valueAlloc(a, report, .{});
    defer a.free(current);
    try std.testing.expect(std.mem.indexOf(u8, current, "\"source_authority\"") != null);
    runtime[0].source_authority = null;
    const released = try std.json.Stringify.valueAlloc(a, report, .{});
    defer a.free(released);
    try std.testing.expect(std.mem.indexOf(u8, released, "\"source_authority\"") == null);
}

/// Portable primary state, with logical identities and physical topology
/// observed together. Derived indexes are reconstructed by the destination.
pub const Export = struct {
    pub const NativeCheckpoint = @import("../storage/hot_standby/metadata_effects.zig").CheckpointArtifact;
    epoch: u64,
    /// Local hydration also carries the append CAS sequence from the same cut.
    standalone_durable_revision: ?u64 = null,
    /// This projection is not a definition-only restore envelope. The exact
    /// native checkpoint owns counters, stable attributes and retry history.
    native_checkpoint: ?NativeCheckpoint = null,
    tables: []metadata.TableRecord,
    ranges: []metadata.RangeRecord,
    system_catalog: domain.State = .{},
    /// Immutable programs for active row-policy generations. Draft policy
    /// definitions may already differ, so they cannot reconstruct these
    /// programs during restore. An in-flight publication is not exportable.
    policy_install_snapshots: []const @import("antfly_local_sources").system_catalog_policies.InstallSnapshot = &.{},
    extension_packages: []extensions.PackageManifest = &.{},
    sql_extension_controls: []extensions.sql_package.PackageControl = &.{},
    installed_extensions: []extensions.InstalledExtension = &.{},
    extension_members: []extensions.ExtensionMember = &.{},
    extension_dependencies: []extensions.ExtensionDependency = &.{},
};

pub const CatalogCheckpoint = struct {
    checkpoint: @import("../storage/hot_standby/metadata_effects.zig").CheckpointArtifact,
    catalog_json: []u8,

    pub fn deinit(self: CatalogCheckpoint, alloc: std.mem.Allocator) void {
        alloc.free(self.catalog_json);
    }
};

/// Validate the portable policy manifest before staging any owner. Draft
/// records are intentionally not used here: an active generation is defined
/// by its immutable compiled install snapshot, not the current draft.
pub const validatePolicyPrograms = @import("portable_policy_contract.zig").validatePolicyPrograms;

/// Keyset pagination concerns logical membership, not changing runtime counters.
pub fn selectPage(entries: []TableEntry, request: domain.TableList, revision: u64) !struct { entries: []TableEntry, next: ?[]const u8 } {
    if (request.revision) |expected| if (expected != revision) return error.CatalogGenerationChanged;
    if (request.limit) |limit| if (limit == 0 or limit > 1000) return error.InvalidCatalogName;
    stable_sort.sort(TableEntry, entries, {}, struct {
        fn less(_: void, left: TableEntry, right: TableEntry) bool {
            return std.mem.lessThan(u8, left.name, right.name);
        }
    }.less);
    var start: usize = 0;
    if (request.after) |after| while (start < entries.len and !std.mem.lessThan(u8, after, entries[start].name)) : (start += 1) {};
    const count = @min(entries.len - start, request.limit orelse std.math.maxInt(u32));
    const page = entries[start..][0..count];
    return .{ .entries = page, .next = if (start + count < entries.len and count != 0) page[count - 1].name else null };
}

/// Order-independent fingerprint of unbound physical table identities. Unlike
/// runtime epochs this survives heartbeats and can be rebuilt after restore.
pub fn legacyIdentity(id: u64, name: []const u8) [32]u8 {
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    var bytes: [8]u8 = undefined;
    std.mem.writeInt(u64, &bytes, id, .little);
    hash.update(&bytes);
    hash.update(name);
    return hash.finalResult();
}
pub fn checkMembership(request: domain.TableList, current: [32]u8) !void {
    if (request.legacy_membership) |expected| if (!std.mem.eql(u8, &expected, &current)) return error.CatalogGenerationChanged;
}

test "system catalog pages sort literal names and fence membership independently of runtime" {
    var entries = [_]TableEntry{
        .{ .name = "z", .table = .{ .table_id = 1, .name = "one" } },
        .{ .name = "a/b", .table = .{ .table_id = 2, .name = "two" } },
        .{ .name = "a*", .table = .{ .table_id = 3, .name = "three" } },
    };
    const first = try selectPage(&entries, .{ .limit = 2 }, 7);
    try std.testing.expectEqualStrings("a*", first.entries[0].name);
    try std.testing.expectEqualStrings("a/b", first.next.?);
    const last = try selectPage(&entries, .{ .limit = 2, .after = first.next, .revision = 7 }, 7);
    try std.testing.expectEqualStrings("z", last.entries[0].name);
    try std.testing.expect(last.next == null);
    try std.testing.expectError(error.CatalogGenerationChanged, selectPage(&entries, .{ .revision = 6 }, 7));
    try std.testing.expectError(error.InvalidCatalogName, selectPage(&entries, .{ .limit = 0 }, 7));
    try std.testing.expectError(error.CatalogGenerationChanged, checkMembership(.{ .legacy_membership = legacyIdentity(1, "old") }, legacyIdentity(1, "new")));
}

test "SQL relation lifetime cached write validation requires current authenticated connection owner" {
    const persistence = @import("antfly_local_sources").common_topology_records.RelationPersistence;
    const owner: persistence.Owner = .{ .issuer_node_id = 1, .connection_id = @splat('a'), .wire_epoch = @splat(2), .execution_instance = @splat(3), .connection_generation = 4, .principal_digest = @splat(5) };
    const validation: WriteValidation = .{ .schema_json = "{}", .sql_persistence = .{ .kind = .temporary, .owner_node_id = 7, .owner_store_id = 8, .generation_instance = @splat(9), .data_generation = 1, .owner = owner } };
    try validation.requireOwner(owner);
    try std.testing.expectError(error.SqlTemporaryRelationNotOwned, validation.requireOwner(null));
    var recycled = owner;
    recycled.connection_generation += 1;
    try std.testing.expectError(error.SqlTemporaryRelationNotOwned, validation.requireOwner(recycled));
    const ordinary: WriteValidation = .{ .schema_json = "{}" };
    try ordinary.requireOwner(null);
    const bytes = try std.json.Stringify.valueAlloc(std.testing.allocator, ordinary, .{});
    defer std.testing.allocator.free(bytes);
    try std.testing.expect(std.mem.indexOf(u8, bytes, "sql_persistence") == null);
}

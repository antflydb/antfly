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

//! Private metadata-owned native resolver authority contract. Ingress supplies
//! fenced component edits; public SQL and table/index bodies never decode it.
const std = @import("std");
const local = @import("antfly_local_sources");
pub const records = local.storage_db_resolver_authority;
const c = @import("antfly_resolver").curation;
const metadata = @import("table_manager.zig");
const A = std.mem.Allocator;
pub const marker = "_resolver_record_store";
pub const owners_key = "_resolver_record_owners";
pub const AliasProfile = records.AliasProfile;
/// Private proof captured atomically with the physical table definition.
/// It is never accepted from public table/index JSON or client actors.
pub const Admission = struct { table_id: u64, name: []const u8, native: bool, schema: [32]u8, query_schema: ?[32]u8 = null };
pub const QueryProfileReference = struct { target: []const u8, id: []const u8 };
pub const Read = struct {
    mode: enum { entity, membership, proposal, proposals, receipt, policy } = .entity,
    key_template: []const u8 = "",
    texts: []const []const u8 = &.{},
    aliases: []const @import("antfly_resolver").KeyAlias = &.{},
    query_profile: ?QueryProfileReference = null,
    distinct: bool = false,
    complete_aliases: bool = false,
    project_suppression: bool = false,
    expected_head: ?records.Stamp = null,
    key: []const u8 = "",
    into: ?[]const u8 = null,
    seeds: []const []const u8 = &.{},
    profiles: []const AliasProfile = &.{},
    static_profiles: bool = false,
    include_proposals: bool = true,
    headers_only: bool = false,
    heads_only: bool = false,
    key_templates: []const []const u8 = &.{},
    id: []const u8 = "",
    state: ?c.ProposalState = null,
    action: ?c.EntityAction = null,
    cursor: ?[]const u8 = null,
    limit: u32 = 64,
    pub fn jsonStringify(self: @This(), writer: anytype) !void {
        try writer.beginObject();
        inline for (@typeInfo(@This()).@"struct".field_names) |field| {
            const include = if (comptime std.mem.eql(u8, field, "project_suppression")) self.project_suppression else if (comptime std.mem.eql(u8, field, "complete_aliases")) self.complete_aliases else if (comptime std.mem.eql(u8, field, "static_profiles")) self.static_profiles else if (comptime std.mem.eql(u8, field, "heads_only")) self.heads_only else if (comptime std.mem.eql(u8, field, "query_profile")) self.query_profile != null else if (comptime std.mem.eql(u8, field, "aliases")) self.query_profile == null else true;
            if (include) {
                try writer.objectField(field);
                try writer.write(@field(self, field));
            }
        }
        try writer.endObject();
    }
};
pub const View = struct {
    version: u8 = 1,
    native: bool,
    table_id: u64,
    namespaces: []const records.Snapshot = &.{},
    profiles_indexed: bool = false,
    sparse_profiles: bool = false,
    /// Certified by the same v7 namespace routing directory as sparse profiles.
    has_consumers: ?bool = null,
    profiles: []const AliasProfile = &.{},
    queue_revision: u64 = 0,
    headers_only: bool = false,
    proposals: c.State = .{},
    next_cursor: ?[]const u8 = null,
    receipt: bool = false,
    /// null denotes a legacy receipt; callers conservatively refresh metadata.
    definition_changed: ?bool = null,
    stamp: ?@import("api.zig").CatalogMutationStamp = null,
};
/// Bounded internal replay contract. The job digest fences cursor rotation,
/// source enrollment and coalesced invalidations across an owner/Raft turn.
pub const ReplayAdvance = struct { table_id: u64, catalog_revision: u64, standalone: bool, job_digest: [32]u8 };
pub const ReplayWork = struct {
    advance: ReplayAdvance,
    binding_only: bool,
    refresh_sources: []const u64 = &.{},
};
pub const Bootstrap = struct { expected_indexes: [32]u8 };
pub const Write = struct {
    version: u8 = 1,
    table_id: u64,
    catalog_revision: ?u64 = null,
    standalone: bool = false,
    schema: [32]u8,
    /// Used only to adopt existing authority; native edits never carry it.
    bootstrap: ?Bootstrap = null,
    patches: []const records.Patch = &.{},
    queue: ?records.QueuePatch = null,
    owned_templates: []const []const u8 = &.{},
    pub fn receipt(self: Write, a: A) ![]const u8 {
        const digest = try @import("antfly_resolver").fingerprint(a, self);
        return a.dupe(u8, &std.fmt.bytesToHex(digest, .lower));
    }
    pub fn validate(self: Write) !void {
        if (self.version != 1 or self.catalog_revision == null or self.table_id == 0 or self.patches.len > 4096 or self.owned_templates.len > 4096) return error.InvalidResolverCurationRequest;
        for (self.patches) |patch| if (patch.next.key_template.len == 0 or patch.edits.len > 16384) return error.InvalidResolverCurationRequest;
    }
};
pub fn isNative(root: std.json.Value) bool {
    return root == .object and if (root.object.get(marker)) |value| value == .integer and value.integer == 1 else false;
}
/// Curation head updates cannot race independent namespace edits through an
/// unrelated table-definition CAS. Schema/identity changes remain a live fence.
pub fn schemaFingerprint(a: A, table: metadata.TableRecord) ![32]u8 {
    var copy = table;
    var root = try std.json.parseFromSliceLeaky(std.json.Value, a, if (table.indexes_json.len == 0) "{}" else table.indexes_json, .{});
    if (root != .object) return error.InvalidResolverCurationRequest;
    inline for (.{ marker, owners_key, "_resolver_namespaces", "_curation_proposals" }) |key| _ = root.object.swapRemove(key);
    local.privacy_catalog.removeProgress(&root);
    const keys = try a.dupe([]const u8, root.object.keys());
    std.mem.sort([]const u8, keys, {}, struct {
        fn less(_: void, l: []const u8, r: []const u8) bool {
            return std.mem.lessThan(u8, l, r);
        }
    }.less);
    var sorted: std.json.ObjectMap = .empty;
    for (keys) |key| try sorted.put(a, key, root.object.get(key).?);
    copy.indexes_json = try std.json.Stringify.valueAlloc(a, std.json.Value{ .object = sorted }, .{});
    return @import("antfly_resolver").fingerprint(a, copy);
}
pub fn queryDefinitionFingerprint(a: A, table: metadata.TableRecord) ![32]u8 {
    var copy = table;
    copy.indexes_json = "{}";
    return @import("antfly_resolver").fingerprint(a, .{ try schemaFingerprint(a, copy), try sourceDefinitionFingerprint(a, table.indexes_json) });
}
/// Stable source declarations exclude destination discovery and derived
/// projection clocks. Private head publication cannot invalidate other scopes.
pub fn sourceDefinitionFingerprint(a: A, indexes: []const u8) ![32]u8 {
    var root = try std.json.parseFromSliceLeaky(std.json.Value, a, if (indexes.len == 0) "{}" else indexes, .{});
    inline for (.{ marker, owners_key, "_resolver_namespaces", "_curation_proposals", "_resolver_curation" }) |key| _ = root.object.swapRemove(key);
    local.privacy_catalog.removeProgress(&root);
    const keys = try a.dupe([]const u8, root.object.keys());
    std.mem.sort([]const u8, keys, {}, struct {
        fn less(_: void, x: []const u8, y: []const u8) bool {
            return std.mem.lessThan(u8, x, y);
        }
    }.less);
    var sorted: std.json.ObjectMap = .empty;
    for (keys) |key| try sorted.put(a, key, root.object.get(key).?);
    var buffer: [1024]u8 = undefined;
    var writer: std.Io.Writer.Hashing(@import("antfly_hash").Sha256) = .init(&buffer);
    try std.json.Stringify.value(std.json.Value{ .object = sorted }, .{}, &writer.writer);
    try writer.writer.flush();
    var hash: [32]u8 = undefined;
    writer.hasher.final(&hash);
    return hash;
}
pub fn mutateOnService(svc: anytype, a: A, write: Write, caller: local.api_operation.RequestContext) ![]u8 {
    const context = try caller.platformDeadline();
    try write.validate();
    try svc.ensureLinearizableReadWithContext(context);
    const body = try std.json.Stringify.valueAlloc(a, write, .{});
    defer a.free(body);
    const receipt = try @import("service.zig").proposeCatalogWithContext(svc, context, .{ .apply_resolver_authority = body });
    svc.waitForTransitionAppliedWithContext(receipt, context) catch |err| {
        std.log.warn("resolver authority apply pending group={} table={} err={s}", .{ svc.metadata_group_id, write.table_id, @errorName(err) });
        return error.MetadataMutationOutcomeUnknown;
    };
    return observeMutation(svc, a, write, receipt, context.catalog_compare_rejected) catch |err| switch (err) {
        error.CatalogGenerationChanged, error.ResolverCurationConflict => |conflict| return conflict,
        else => {
            std.log.warn("resolver authority receipt unavailable group={} table={} err={s}", .{ svc.metadata_group_id, write.table_id, @errorName(err) });
            return error.MetadataMutationOutcomeUnknown;
        },
    };
}

fn observeMutation(svc: anytype, a: A, write: Write, receipt: anytype, rejected: ?*bool) ![]u8 {
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    const receipt_id = try write.receipt(a);
    defer a.free(receipt_id);
    const bytes = try store.resolverCatalogRead(a, svc.metadata_group_id, .{ .table_name = "native", .table_id = write.table_id, .mode = .authority, .authority = .{ .mode = .receipt, .id = receipt_id } });
    errdefer a.free(bytes);
    const result = try std.json.parseFromSlice(View, a, bytes, .{});
    defer result.deinit();
    if (!result.value.receipt) {
        // The edit and its content-bound receipt share one transaction.
        // A missing authority projection cannot prove a rejected comparison.
        if (result.value.table_id != write.table_id or (!result.value.native and write.bootstrap == null))
            return error.MetadataMutationOutcomeUnknown;
        const revision = try store.writeValidationRevision(svc.metadata_group_id);
        if (rejected) |proof| proof.* = true;
        if (revision != write.catalog_revision.?) return error.CatalogGenerationChanged;
        return error.ResolverCurationConflict;
    }
    var response = result.value;
    const incarnation = (try svc.metadataIncarnation()) orelse return error.MissingMetadataIncarnation;
    const position = if (comptime @hasDecl(@TypeOf(svc.*), "tableDefinitionApplyPosition")) svc.tableDefinitionApplyPosition(receipt) else receipt;
    response.stamp = .{ .metadata_group_id = svc.metadata_group_id, .metadata_incarnation = incarnation, .term = position.term, .index = position.index };
    const owned = try std.json.Stringify.valueAlloc(a, response, .{});
    a.free(bytes);
    return owned;
}

test "privacy progress preserves resolver authority fingerprints while authored changes fence them" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var table: metadata.TableRecord = .{ .table_id = 7, .name = "entities", .indexes_json =
        \\{"full_text_index_v0":{},"_privacy":{"resource_version":1,"policy_version":"v1","generation":1,"policy":{"mode":"monitor"},"coverage":{"cursor":"before"},"scans":[],"scan_id":"old","scan_sequence":0,"checkpoint_encoding":0}}
    };
    const schema = try schemaFingerprint(a, table);
    const query = try queryDefinitionFingerprint(a, table);
    const source = try sourceDefinitionFingerprint(a, table.indexes_json);
    var root = try std.json.parseFromSliceLeaky(std.json.Value, a, table.indexes_json, .{});
    const privacy = root.object.getPtr("_privacy").?;
    try privacy.object.put(a, "coverage", .{ .string = "next coverage page" });
    try privacy.object.put(a, "scans", .{ .string = "next scan page" });
    try privacy.object.put(a, "scan_id", .{ .string = "new scan" });
    try privacy.object.put(a, "scan_sequence", .{ .integer = 10 });
    try privacy.object.put(a, "checkpoint_encoding", .{ .integer = 1 });
    table.indexes_json = try std.json.Stringify.valueAlloc(a, root, .{});
    try std.testing.expectEqual(schema, try schemaFingerprint(a, table));
    try std.testing.expectEqual(query, try queryDefinitionFingerprint(a, table));
    try std.testing.expectEqual(source, try sourceDefinitionFingerprint(a, table.indexes_json));
    try privacy.object.put(a, "resource_version", .{ .integer = 2 });
    table.indexes_json = try std.json.Stringify.valueAlloc(a, root, .{});
    try std.testing.expect(!std.mem.eql(u8, &schema, &try schemaFingerprint(a, table)));
    try std.testing.expect(!std.mem.eql(u8, &query, &try queryDefinitionFingerprint(a, table)));
    try std.testing.expect(!std.mem.eql(u8, &source, &try sourceDefinitionFingerprint(a, table.indexes_json)));
}

test "resolver comparison requires an authoritative negative receipt after apply" {
    const Owner = struct {
        metadata_group_id: u64 = 1,
        revision: u64 = 9,
        view: View = .{ .native = true, .table_id = 42 },
        unavailable: bool = false,

        fn projectedStore(self: *@This()) ?*@This() {
            return self;
        }
        fn resolverCatalogRead(self: *@This(), a: A, _: u64, read: @import("resolver_catalog_read.zig").Request) ![]u8 {
            try std.testing.expect(read.authority.?.mode == .receipt);
            if (self.unavailable) return error.MetadataSnapshotUnavailable;
            return std.json.Stringify.valueAlloc(a, self.view, .{});
        }
        fn writeValidationRevision(self: *@This(), _: u64) !u64 {
            return self.revision;
        }
        fn metadataIncarnation(_: *@This()) !?@FieldType(@import("api.zig").CatalogMutationStamp, "metadata_incarnation") {
            return @splat(1);
        }
    };
    const a = std.testing.allocator;
    const edit: Write = .{ .table_id = 42, .catalog_revision = 8, .schema = @splat(2) };
    const position = .{ .term = 3, .index = 5 };
    var owner = Owner{};
    var rejected = false;
    try std.testing.expectError(error.CatalogGenerationChanged, observeMutation(&owner, a, edit, position, &rejected));
    try std.testing.expect(rejected);
    rejected = false;
    owner.revision = 8;
    try std.testing.expectError(error.ResolverCurationConflict, observeMutation(&owner, a, edit, position, &rejected));
    try std.testing.expect(rejected);
    rejected = false;
    owner.view.native = false;
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, observeMutation(&owner, a, edit, position, &rejected));
    try std.testing.expect(!rejected);
    owner.view.native = true;
    owner.unavailable = true;
    try std.testing.expectError(error.MetadataSnapshotUnavailable, observeMutation(&owner, a, edit, position, &rejected));
    try std.testing.expect(!rejected);
    owner.unavailable = false;
    owner.view.receipt = true;
    owner.revision += 1;
    const response = try observeMutation(&owner, a, edit, position, &rejected);
    defer a.free(response);
    try std.testing.expect(!rejected);
}

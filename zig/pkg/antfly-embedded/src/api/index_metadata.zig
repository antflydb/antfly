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

//! Facade for the shared native index metadata and storage-name contract.
const std = @import("std");
const shared = @import("../system_catalog/index_metadata.zig");
pub const isReservedEntry = shared.isReservedEntry;
pub const isOpaqueEntry = shared.isOpaqueEntry;
pub const isValidIndexName = shared.isValidIndexName;
pub const aliases = @import("index_aliases.zig");

/// Used by routing and by runtimes that cannot coordinate domain votes.
pub fn declaresDag(index: std.json.Value) bool {
    if (index != .object) return false;
    const kind = index.object.get("type") orelse return false;
    if (kind != .string or !std.mem.eql(u8, kind.string, "graph")) return false;
    const edges = index.object.get("edge_types") orelse return false;
    return hasDagEdgeType(edges);
}

/// A pure graph-to-DAG promotion retains all relationship producers, physical
/// edge keys and their incarnation. Compare the complete lowered definitions.
pub fn isDagPromotion(alloc: std.mem.Allocator, current: []const u8, requested: []const u8) !bool {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const old = try std.json.parseFromSliceLeaky(std.json.Value, a, current, .{});
    const next = try std.json.parseFromSliceLeaky(std.json.Value, a, requested, .{});
    if (old != .object or next != .object) return false;
    const prior = old.object.get("edge_types") orelse return false;
    const after = next.object.get("edge_types") orelse return false;
    if (prior != .array or after != .array or prior.array.items.len != after.array.items.len or hasDagEdgeType(prior)) return false;
    var promoted = false;
    for (prior.array.items, after.array.items) |before, *edge| {
        if (before != .object or edge.* != .object) return false;
        const policy = edge.object.get("topology") orelse continue;
        if (policy != .string or !std.mem.eql(u8, policy.string, "dag")) continue;
        if (before.object.get("topology")) |previous| {
            if (previous != .string or !std.mem.eql(u8, previous.string, "graph")) return false;
            edge.object.getPtr("topology").?.* = previous;
        } else _ = edge.object.swapRemove("topology");
        promoted = true;
    }
    return promoted and @import("json_helpers.zig").jsonValuesEqual(old, next);
}

pub fn hasDagEdgeType(edges: std.json.Value) bool {
    if (edges != .array) return false;
    for (edges.array.items) |edge| {
        if (edge != .object) continue;
        const topology = edge.object.get("topology") orelse continue;
        if (topology == .string and std.mem.eql(u8, topology.string, "dag")) return true;
    }
    return false;
}

test "privacy index API facade delegates opacity and naming to catalog owner" {
    const testing = @import("std").testing;
    inline for (.{ "_privacy", "_resolver_record_store", "_curation_proposals", "_index_aliases", "_index_alias_receipts", "_index_alias_epoch", "indexes", "status_fts" }) |name| {
        try testing.expectEqual(shared.isOpaqueEntry(name), isOpaqueEntry(name));
        try testing.expectEqual(shared.isReservedEntry(name), isReservedEntry(name));
        try testing.expectEqual(shared.isValidIndexName(name), isValidIndexName(name));
    }
    try testing.expect(isOpaqueEntry("_privacy"));
}

test "privacy progress cannot replace physical owners or query catalog cuts" {
    const V = std.json.Value;
    const privacy = @import("../privacy/catalog.zig");
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var resource = try privacy.next(a, null, .{ .mode = .monitor, .fields = &.{"body"} }, null);
    const before = try privacy.install(a, "{}", resource);
    resource.coverage.retry_after_millis = 200;
    _ = try privacy.startScan(a, &resource, "a", "z", 50);
    resource.checkpoint_encoding = 1;
    const progress = try privacy.replaceResource(a, before, resource);
    const physical = try aliases.physicalProjection(a, before);
    const query = try aliases.queryProjection(a, before);
    try std.testing.expectEqualStrings(physical, try aliases.physicalProjection(a, progress));
    try std.testing.expectEqualStrings(query, try aliases.queryProjection(a, progress));
    // The authoritative job state remains intact; projections never mutate it.
    const durable = try std.json.parseFromSliceLeaky(V, a, progress, .{});
    try std.testing.expect(durable.object.get("_privacy").?.object.contains("coverage"));
    try std.testing.expect(durable.object.get("_privacy").?.object.contains("scans"));
    const stripped = try std.json.parseFromSliceLeaky(V, a, physical, .{});
    const configuration = (try privacy.ownerExecution(a, physical)).?;
    try std.testing.expectEqualDeep(resource.policy_version, configuration.policy_version);
    try std.testing.expectEqualDeep(resource.policy.execution, configuration.execution);
    try std.testing.expectError(error.MissingField, privacy.current(a, stripped));
    try std.testing.expect(!stripped.object.get("_privacy").?.object.contains("coverage"));
    try std.testing.expect(!stripped.object.get("_privacy").?.object.contains("scans"));
    var invalid = try std.json.parseFromSliceLeaky(V, a, physical, .{});
    try invalid.object.getPtr("_privacy").?.object.put(a, "generation", .{ .integer = 0 });
    try std.testing.expectError(error.InvalidPrivacyCatalog, privacy.ownerExecution(a, try std.json.Stringify.valueAlloc(a, invalid, .{})));
    var future = try std.json.parseFromSliceLeaky(V, a, physical, .{});
    try future.object.getPtr("_privacy").?.object.put(a, "future_fence", .{ .integer = 1 });
    try std.testing.expectError(error.UnknownField, privacy.ownerExecution(a, try std.json.Stringify.valueAlloc(a, future, .{})));
    // Every semantic or future field is still an owner invalidation fence.
    inline for (.{ "resource_version", "generation", "policy_version", "artifact_name", "policy", "unprotected_indexes_json", "future_fence" }) |field| {
        var changed = try std.json.parseFromSliceLeaky(V, a, progress, .{});
        try changed.object.getPtr("_privacy").?.object.put(a, field, .{ .string = "changed" });
        const encoded = try std.json.Stringify.valueAlloc(a, changed, .{});
        try std.testing.expect(!std.mem.eql(u8, physical, try aliases.physicalProjection(a, encoded)));
        try std.testing.expect(!std.mem.eql(u8, query, try aliases.queryProjection(a, encoded)));
    }
}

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

//! Physical graph transfer, including the deletion/precedence state needed by
//! future mutations. A graph generation is never copied between owners merely
//! because their index names match. Callers authenticate both catalog bindings
//! and fence publication before applying the returned afterimage.
const std = @import("std");
const keys = @import("../internal_keys.zig");
const codec = @import("enrichment/artifact_codec.zig");
const states = @import("graph_asset_state.zig");
const contenders = @import("graph_edge_contender.zig");
const catalogs = @import("artifact_inventory.zig");
const view = @import("artifact_catalog_view.zig");
const Allocator = std.mem.Allocator;

pub const Effect = struct {
    key: []u8,
    value: ?[]u8,
    pub fn deinit(self: Effect, alloc: Allocator) void {
        alloc.free(self.key);
        if (self.value) |value| alloc.free(value);
    }
};

pub fn isKey(key: []const u8) bool {
    return keys.isGraphEdgeArtifactKey(key) or keys.isGraphAssetStateKey(key) or
        keys.isGraphEdgeContenderKey(key) or keys.isGraphGlobalEdgeContenderKey(key);
}

pub fn matchesIndex(key: []const u8, name: []const u8) bool {
    return keys.matchesGraphEdgeIndexName(key, name) or keys.matchesGraphAssetStateIndexName(key, name) or
        keys.matchesGraphEdgeContenderIndexName(key, name) or keys.matchesGraphGlobalEdgeContenderIndexName(key, name);
}

const Binding = struct { name: []const u8, source: u64, receiver: u64 };

/// Prepare once for a certified source/receiver catalog pair, then use O(1)
/// lookups for all records in a page. Arena ownership pins names and encoded
/// lookup keys; no caller catalog buffer survives by accident.
pub const Plan = struct {
    arena: std.heap.ArenaAllocator,
    bindings: std.StringHashMapUnmanaged(Binding),

    pub fn init(alloc: Allocator, source: catalogs.Catalogs, source_binding: catalogs.Binding, receiver: catalogs.Catalogs, receiver_binding: catalogs.Binding) !Plan {
        if (!source_binding.valid() or !receiver_binding.valid() or source_binding.effect_protocol != receiver_binding.effect_protocol or
            !std.mem.eql(u8, &source.digest(), &source_binding.digest) or
            !std.mem.eql(u8, &receiver.digest(), &receiver_binding.digest) or
            !(try source.matchesSemanticDigest(alloc, source_binding.semantic_digest)) or
            !(try receiver.matchesSemanticDigest(alloc, receiver_binding.semantic_digest)) or
            !std.meta.eql(try source.semanticDigest(alloc), try receiver.semanticDigest(alloc))) return error.ArtifactCatalogDrift;
        return fromIndexes(alloc, source.indexes, receiver.indexes);
    }

    fn fromIndexes(alloc: Allocator, source: []const u8, receiver: []const u8) !Plan {
        var arena = std.heap.ArenaAllocator.init(alloc);
        errdefer arena.deinit();
        const owned = arena.allocator();
        var target: std.StringHashMapUnmanaged(view.Entry) = .empty;
        var receiver_view = try view.Iterator.init(receiver);
        while (try receiver_view.next()) |entry| {
            const inserted = try target.getOrPut(owned, entry.name);
            if (inserted.found_existing) return error.InvalidArtifactCatalogCommand;
            inserted.value_ptr.* = entry;
        }
        var bindings: std.StringHashMapUnmanaged(Binding) = .empty;
        var source_view = try view.Iterator.init(source);
        while (try source_view.next()) |entry| {
            if (entry.kind != 3) continue;
            const destination = target.get(entry.name) orelse return error.ArtifactCatalogDrift;
            if (destination.kind != 3 or entry.generation == 0 or destination.generation == 0) return error.ArtifactCatalogDrift;
            var encoded: std.ArrayListUnmanaged(u8) = .empty;
            try keys.appendEncodedComponent(&encoded, owned, entry.name);
            const inserted = try bindings.getOrPut(owned, encoded.items);
            if (inserted.found_existing) return error.InvalidArtifactCatalogCommand;
            inserted.value_ptr.* = .{ .name = try owned.dupe(u8, entry.name), .source = entry.generation, .receiver = destination.generation };
        }
        return .{ .arena = arena, .bindings = bindings };
    }

    pub fn deinit(self: *Plan) void {
        self.arena.deinit();
        self.* = undefined;
    }

    fn bindingFor(self: *const Plan, key: []const u8) !Binding {
        if (!isKey(key)) return error.InvalidGraphTransfer;
        const doc_end = (keys.findComponentTerminator(key, 1) orelse return error.InvalidGraphTransfer) + 2;
        var index_start = doc_end + 1;
        if (keys.isGraphEdgeArtifactKey(key)) index_start = (keys.findComponentTerminator(key, index_start) orelse return error.InvalidGraphTransfer) + 2;
        const index_end = (keys.findComponentTerminator(key, index_start) orelse return error.InvalidGraphTransfer) + 2;
        return self.bindings.get(key[index_start..index_end]) orelse error.ArtifactCatalogDrift;
    }

    pub fn rebind(self: *const Plan, alloc: Allocator, key: []const u8, value: ?[]const u8) !Effect {
        return rebindWithBinding(alloc, key, value, try self.bindingFor(key));
    }

    /// Validate the pinned source without allocating a second copy of a value.
    pub fn validateSource(self: *const Plan, alloc: Allocator, key: []const u8, value: ?[]const u8) !void {
        const binding = try self.bindingFor(key);
        if (value) |raw| {
            _ = try valueGenerationOffsets(alloc, key, raw, binding.name, binding.source);
        } else if (keys.isGraphGlobalEdgeContenderKey(key)) {
            _ = try keys.requireGraphGlobalEdgeContenderGeneration(key, binding.source);
        }
    }

    /// Compare a receiver postimage to a digest from the immutable donor
    /// proof. Reversing the same transfer preserves every byte except the
    /// authenticated generation, including generations inside contenders.
    pub fn donorPostimage(self: *const Plan, alloc: Allocator, key: []const u8, raw: []const u8) ![]u8 {
        const binding = try self.bindingFor(key);
        return rebindValue(alloc, key, raw, binding.name, binding.receiver, binding.source);
    }
};

/// Statement merges certify the same logical image on every voter. The
/// ordered catalogs can use different local generations, including inside
/// contender keys and nested edge payloads. Normalize only that component
/// for the signed image, then bind it to the receiving catalog on apply.
pub const Timeline = struct {
    plan: ?Plan = null,
    digest: ?[32]u8 = null,
    const canonical_generation = 1;

    // The map and all its entries have the lifetime of the page/read arena.
    pub fn capture(arena: Allocator, txn: anytype, namespace: [24]u8) !Timeline {
        const ordered = (try catalogs.load(arena, txn)) orelse
            return fromInitialCatalog(arena, try catalogs.catalogs(txn));
        defer ordered.deinit();
        const command = ordered.value.command;
        if (!try command.catalogs.hasGraph()) return .{};
        if (!std.meta.eql(command.namespace, namespace)) return error.ArtifactCatalogDrift;
        return fromCatalog(arena, command.catalogs, command.binding);
    }

    // Synchronous graphs declared at table creation can have a durable
    // index catalog without an ordered publication catalog. Bind their
    // exact local generations and compare semantics at the sealed cut.
    // Use a distinct digest domain so an ordered producer can never be
    // paired with this form. A DAG requires its ordered enrollment.
    fn fromInitialCatalog(arena: Allocator, catalog: catalogs.Catalogs) !Timeline {
        if (!try catalog.hasGraph()) return .{};
        var indexes = try view.Iterator.init(catalog.indexes);
        while (try indexes.next()) |entry| {
            if (entry.kind != 3) continue;
            const config = try std.json.parseFromSliceLeaky(std.json.Value, arena, entry.config, .{});
            if (config != .object) return error.InvalidArtifactCatalogCommand;
            if (config.object.get("edge_types")) |edges| {
                if (edges != .array) return error.InvalidArtifactCatalogCommand;
                if (@import("../../api/index_metadata.zig").hasDagEdgeType(edges)) return error.UnsupportedTimelineEffect;
            }
        }
        const plan = try Plan.fromIndexes(arena, catalog.indexes, catalog.indexes);
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update("antfly/statement-merge/initial-graph-catalog/v1");
        hash.update(&try catalog.semanticDigest(arena));
        var digest: [32]u8 = undefined;
        hash.final(&digest);
        return .{ .plan = plan, .digest = digest };
    }

    fn fromCatalog(arena: Allocator, catalog: catalogs.Catalogs, binding: catalogs.Binding) !Timeline {
        if (!binding.supportsProducerWitnesses()) return error.UnsupportedTimelineEffect;
        const plan = try Plan.init(arena, catalog, binding, catalog, binding);
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update("antfly/statement-merge/graph-catalog/v1");
        hash.update(&binding.semantic_digest);
        var protocol: [2]u8 = undefined;
        std.mem.writeInt(u16, &protocol, binding.effect_protocol, .big);
        hash.update(&protocol);
        var digest: [32]u8 = undefined;
        hash.final(&digest);
        return .{ .plan = plan, .digest = digest };
    }

    fn localBinding(self: *const Timeline, key: []const u8) !Binding {
        const plan = if (self.plan) |*p| p else return error.UnsupportedTimelineEffect;
        return plan.bindingFor(key);
    }

    pub fn exportArtifact(self: *const Timeline, a: Allocator, key: []const u8, raw: []const u8) !Effect {
        var selected = try self.localBinding(key);
        selected.receiver = canonical_generation;
        return rebindWithBinding(a, key, raw, selected);
    }

    pub fn importArtifact(self: *const Timeline, a: Allocator, key: []const u8, raw: []const u8) !Effect {
        var selected = try self.localBinding(key);
        selected.source = canonical_generation;
        return rebindWithBinding(a, key, raw, selected);
    }

    pub fn validateDocument(a: Allocator, document: []const u8, key: []const u8, value: []const u8) !void {
        const owner = (try keys.decodeDocumentComponentAlloc(a, key)) orelse return error.InvalidMergePage;
        defer a.free(owner);
        if (!std.mem.eql(u8, owner, document)) return error.InvalidMergePage;
        try validate(key, value);
        const generation = if (keys.isGraphEdgeArtifactKey(key))
            try edgeGeneration(value)
        else
            std.mem.readInt(u64, value[4..12], .big);
        if (generation != canonical_generation) return error.InvalidMergePage;
    }
};

fn edgeGeneration(raw: []const u8) !u64 {
    const header = try codec.decodeHeader(raw);
    if (header.kind != .graph_edge or header.version != codec.graph_edge_codec_version or
        !header.flags.has_graph_generation or header.flags.portable_unbound_graph_generation or
        header.flags.seeded or header.payload_len < 36) return error.InvalidGraphTransfer;
    const payload = raw[codec.header_len..];
    const generation = std.mem.readInt(u64, payload[0..8], .little);
    if (generation == 0 or std.mem.readInt(u32, payload[32..36], .little) != payload.len - 36)
        return error.InvalidGraphTransfer;
    try @import("../../graph/edge_weight.zig").validateStored(@bitCast(std.mem.readInt(u64, payload[8..16], .little)));
    return generation;
}

fn stateGeneration(raw: []const u8, segment: bool) !u64 {
    if (!segment) return states.coverageGeneration(raw);
    if (raw.len < 16 or raw.len > states.hard_max_manifest_bytes or !std.mem.eql(u8, raw[0..4], "AGB1"))
        return error.InvalidGraphAssetState;
    const count = std.mem.readInt(u32, raw[12..16], .big);
    if (count == 0 or count > states.hard_max_edges_per_document or count > (raw.len - 16) / 4)
        return error.InvalidGraphAssetState;
    var offset: usize = 16;
    for (0..count) |_| {
        if (raw.len - offset < 4) return error.InvalidGraphAssetState;
        const len = std.mem.readInt(u32, raw[offset..][0..4], .big);
        offset += 4;
        if (len > raw.len - offset) return error.InvalidGraphAssetState;
        offset += len;
    }
    if (offset != raw.len) return error.InvalidGraphAssetState;
    return std.mem.readInt(u64, raw[4..12], .big);
}

/// Allocation-free structural check used by retained frame readers. Exact
/// catalog generation and embedded ownership checks follow at receiver apply.
pub fn validate(key: []const u8, value: ?[]const u8) !void {
    if (!isKey(key)) return error.InvalidGraphTransfer;
    const raw = value orelse return;
    if (raw.len > states.hard_max_manifest_bytes) return error.ResourceLimitExceeded;
    if (keys.isGraphEdgeArtifactKey(key)) {
        _ = try edgeGeneration(raw);
    } else if (keys.isGraphAssetStateKey(key)) {
        if (try stateGeneration(raw, !keys.isGraphAssetStateRootKey(key)) == 0) return error.InvalidGraphTransfer;
    } else {
        if (raw.len < 12) return error.InvalidGraphEdgeContender;
        const generation = std.mem.readInt(u64, raw[4..12], .big);
        if (generation == 0) return error.InvalidGraphTransfer;
        // Visible counts have no embedded key or payload and a fixed length.
        if (keys.isGraphEdgeContenderKey(key) and raw.len == 20) {
            _ = try contenders.decodeVisibleCount(raw, generation);
        } else {
            const entry = (try contenders.decode(raw, generation)) orelse return error.InvalidGraphTransfer;
            if (!keys.isGraphEdgeArtifactKey(entry.edge_key) or !keys.isGraphAssetStateRootKey(entry.state_key))
                return error.InvalidGraphTransfer;
            if (entry.payload.len != 0 and try edgeGeneration(entry.payload) != generation) return error.GraphGenerationMismatch;
            if (keys.isGraphGlobalEdgeContenderKey(key) != (entry.payload.len != 0)) return error.InvalidGraphTransfer;
        }
    }
}

fn sameOwner(a: []const u8, b: []const u8) bool {
    if (!keys.isInternalUserKey(a) or !keys.isInternalUserKey(b)) return false;
    const left_end = keys.findComponentTerminator(a, 1) orelse return false;
    const right_end = keys.findComponentTerminator(b, 1) orelse return false;
    // Encoded components are canonical even for embedded NULs. Comparing the
    // borrowed prefixes avoids two allocations per edge in a large manifest.
    return std.mem.eql(u8, a[1..left_end], b[1..right_end]);
}

const GenerationOffsets = struct {
    primary: usize,
    endian: std.builtin.Endian = .big,
    nested_edge: ?usize = null,
};

fn valueGenerationOffsets(alloc: Allocator, key: []const u8, raw: []const u8, name: []const u8, source_generation: u64) !GenerationOffsets {
    try validate(key, raw);
    if (keys.isGraphEdgeArtifactKey(key)) {
        if (try edgeGeneration(raw) != source_generation) return error.GraphGenerationMismatch;
        return .{ .primary = codec.header_len, .endian = .little };
    }
    if (keys.isGraphAssetStateKey(key)) {
        const segment = !keys.isGraphAssetStateRootKey(key);
        if (try stateGeneration(raw, segment) != source_generation) return error.GraphGenerationMismatch;
        // Check embedded identities without allocating a per-edge key array.
        if (segment or try states.format(raw) == .v4) {
            var offset: usize = 16;
            const count = std.mem.readInt(u32, raw[12..16], .big);
            for (0..count) |_| {
                const len = std.mem.readInt(u32, raw[offset..][0..4], .big);
                offset += 4;
                const edge = raw[offset..][0..len];
                if (!keys.matchesGraphEdgeIndexName(edge, name) or !sameOwner(key, edge)) return error.InvalidGraphTransfer;
                offset += len;
            }
        }
        return .{ .primary = 4 };
    }
    if (std.mem.readInt(u64, raw[4..12], .big) != source_generation) return error.GraphGenerationMismatch;
    if (raw.len == 20 and keys.isGraphEdgeContenderKey(key)) {
        const document = (try keys.decodeDocumentComponentAlloc(alloc, key)) orelse return error.InvalidGraphTransfer;
        defer alloc.free(document);
        const expected = try keys.graphEdgeContenderCountKeyAlloc(alloc, document, name);
        defer alloc.free(expected);
        if (!std.mem.eql(u8, expected, key)) return error.InvalidGraphTransfer;
        return .{ .primary = 4 };
    }
    const entry = (try contenders.decode(raw, source_generation)) orelse return error.GraphGenerationMismatch;
    if (!keys.matchesGraphEdgeIndexName(entry.edge_key, name) or !keys.matchesGraphAssetStateIndexName(entry.state_key, name) or
        !sameOwner(key, entry.edge_key) or !sameOwner(key, entry.state_key)) return error.InvalidGraphTransfer;
    const document = (try keys.decodeDocumentComponentAlloc(alloc, key)) orelse return error.InvalidGraphTransfer;
    defer alloc.free(document);
    const expected = if (keys.isGraphGlobalEdgeContenderKey(key))
        try keys.graphGlobalEdgeContenderKeyAlloc(alloc, name, source_generation, entry.edge_key, @intCast(entry.source_priority), entry.state_key)
    else
        try keys.graphEdgeContenderKeyAlloc(alloc, document, name, entry.edge_key, entry.state_key);
    defer alloc.free(expected);
    if (!std.mem.eql(u8, expected, key)) return error.InvalidGraphTransfer;
    return .{ .primary = 4, .nested_edge = if (entry.payload.len != 0) raw.len - entry.payload.len + codec.header_len else null };
}

fn rebindValue(alloc: Allocator, key: []const u8, raw: []const u8, name: []const u8, source_generation: u64, receiver_generation: u64) ![]u8 {
    const offsets = try valueGenerationOffsets(alloc, key, raw, name, source_generation);
    const result = try alloc.dupe(u8, raw);
    std.mem.writeInt(u64, result[offsets.primary..][0..8], receiver_generation, offsets.endian);
    if (offsets.nested_edge) |offset| std.mem.writeInt(u64, result[offset..][0..8], receiver_generation, .little);
    return result;
}

/// Both catalogs must be exact, previously certified bindings. Compatibility
/// is checked once per batch by the caller; names alone are not authority.
pub fn rebindAlloc(alloc: Allocator, key: []const u8, value: ?[]const u8, source_catalogs: catalogs.Catalogs, receiver_catalogs: catalogs.Catalogs) !Effect {
    try validate(key, value);
    var source = try view.Iterator.init(source_catalogs.indexes);
    var found: ?view.Entry = null;
    while (try source.next()) |entry| if (matchesIndex(key, entry.name)) {
        if (found != null or entry.kind != 3 or entry.generation == 0) return error.InvalidGraphTransfer;
        found = entry;
    };
    const original = found orelse return error.ArtifactCatalogDrift;
    var receiver = try view.Iterator.init(receiver_catalogs.indexes);
    var generation: ?u64 = null;
    while (try receiver.next()) |entry| if (std.mem.eql(u8, entry.name, original.name)) {
        if (generation != null or entry.kind != 3 or entry.generation == 0) return error.InvalidGraphTransfer;
        generation = entry.generation;
    };
    const target = generation orelse return error.ArtifactCatalogDrift;
    return rebindWithBinding(alloc, key, value, .{ .name = original.name, .source = original.generation, .receiver = target });
}

fn rebindWithBinding(alloc: Allocator, key: []const u8, value: ?[]const u8, binding: Binding) !Effect {
    const rebound_key = if (keys.isGraphGlobalEdgeContenderKey(key))
        try keys.rebindGraphGlobalEdgeContenderKeyAlloc(alloc, key, binding.source, binding.receiver)
    else
        try alloc.dupe(u8, key);
    errdefer alloc.free(rebound_key);
    return .{ .key = rebound_key, .value = if (value) |raw| try rebindValue(alloc, key, raw, binding.name, binding.source, binding.receiver) else null };
}

const test_source: catalogs.Catalogs = .{ .indexes = "AIDX\x02\x00\x00\x00\x01\x00\x00\x00" ++
    "\x01\x00\x00\x00g\x03\x02\x00\x00\x00{}\x07\x00\x00\x00\x00\x00\x00\x00" };
const test_receiver: catalogs.Catalogs = .{ .indexes = "AIDX\x02\x00\x00\x00\x01\x00\x00\x00" ++
    "\x01\x00\x00\x00g\x03\x02\x00\x00\x00{}\x09\x00\x00\x00\x00\x00\x00\x00" };

test "online graph transfer rebinds edge bytes and rejects stale incarnations" {
    const alloc = std.testing.allocator;
    const key = try keys.graphEdgeArtifactKeyAlloc(alloc, "doc", "g", "links", "target");
    defer alloc.free(key);
    const raw = try codec.encodeGraphEdgeAlloc(alloc, 123, 7, 0.5, 10, 11, "{}");
    defer alloc.free(raw);
    const rebound = try rebindAlloc(alloc, key, raw, test_source, test_receiver);
    defer rebound.deinit(alloc);
    try std.testing.expectEqual(@as(u64, 9), try edgeGeneration(rebound.value.?));
    try std.testing.expectEqualSlices(u8, raw[codec.header_len + 8 ..], rebound.value.?[codec.header_len + 8 ..]);
    try std.testing.expectEqualSlices(u8, raw[0..codec.header_len], rebound.value.?[0..codec.header_len]);
    try std.testing.expectError(error.GraphGenerationMismatch, rebindAlloc(alloc, key, raw, test_receiver, test_source));
    const portable = try codec.encodePortableUnboundGraphEdgeAlloc(alloc, 0.5, 10, 11, "{}");
    defer alloc.free(portable);
    try std.testing.expectError(error.InvalidGraphTransfer, validate(key, portable));
}

test "online graph transfer preserves manifests contenders counts and tombstones" {
    const alloc = std.testing.allocator;
    const edge = try keys.graphEdgeArtifactKeyAlloc(alloc, "doc", "g", "links", "target");
    defer alloc.free(edge);
    const state_prefix = try keys.graphAssetStateIndexPrefixAlloc(alloc, "doc", "g");
    defer alloc.free(state_prefix);
    const state = try std.mem.concat(alloc, u8, &.{ state_prefix, "field\x00\x00" });
    defer alloc.free(state);
    const Pair = struct { key: []const u8 };
    const writes = [_]Pair{.{ .key = edge }};
    const state_raw = try states.encodeAlloc(alloc, 7, &writes);
    defer alloc.free(state_raw);
    const root = try rebindAlloc(alloc, state, state_raw, test_source, test_receiver);
    defer root.deinit(alloc);
    try std.testing.expectEqual(@as(u64, 9), try states.coverageGeneration(root.value.?));
    const segment_key = try keys.graphAssetStateSegmentKeyAlloc(alloc, state, 0);
    defer alloc.free(segment_key);
    const segment_raw = try states.encodeSegmentAlloc(alloc, 7, &writes);
    defer alloc.free(segment_raw);
    const segment = try rebindAlloc(alloc, segment_key, segment_raw, test_source, test_receiver);
    defer segment.deinit(alloc);
    try std.testing.expectEqual(@as(u64, 9), try stateGeneration(segment.value.?, true));
    const edge_raw = try codec.encodeGraphEdgeAlloc(alloc, null, 7, 1, 0, 0, "");
    defer alloc.free(edge_raw);
    const contender_key = try keys.graphGlobalEdgeContenderKeyAlloc(alloc, "g", 7, edge, 2, state);
    defer alloc.free(contender_key);
    const contender_raw = try contenders.encodeAlloc(alloc, 7, 2, edge, state, edge_raw);
    defer alloc.free(contender_raw);
    const contender = try rebindAlloc(alloc, contender_key, contender_raw, test_source, test_receiver);
    defer contender.deinit(alloc);
    const expected_key = try keys.graphGlobalEdgeContenderKeyAlloc(alloc, "g", 9, edge, 2, state);
    defer alloc.free(expected_key);
    try std.testing.expectEqualSlices(u8, expected_key, contender.key);
    const decoded = (try contenders.decode(contender.value.?, 9)).?;
    try std.testing.expectEqual(@as(u64, 9), try edgeGeneration(decoded.payload));
    const tombstone = try rebindAlloc(alloc, contender_key, null, test_source, test_receiver);
    defer tombstone.deinit(alloc);
    try std.testing.expectEqualSlices(u8, expected_key, tombstone.key);
    try std.testing.expect(tombstone.value == null);
    const count_key = try keys.graphEdgeContenderCountKeyAlloc(alloc, "doc", "g");
    defer alloc.free(count_key);
    const count_raw = try contenders.encodeVisibleCount(7, 13);
    const count = try rebindAlloc(alloc, count_key, &count_raw, test_source, test_receiver);
    defer count.deinit(alloc);
    try std.testing.expectEqual(@as(?usize, 13), try contenders.decodeVisibleCount(count.value.?, 9));
}

test "online graph transfer rejects foreign ownership hidden in a manifest" {
    const alloc = std.testing.allocator;
    const edge = try keys.graphEdgeArtifactKeyAlloc(alloc, "other", "g", "links", "target");
    defer alloc.free(edge);
    const prefix = try keys.graphAssetStateIndexPrefixAlloc(alloc, "doc", "g");
    defer alloc.free(prefix);
    const key = try std.mem.concat(alloc, u8, &.{ prefix, "field\x00\x00" });
    defer alloc.free(key);
    const writes = [_]struct { key: []const u8 }{.{ .key = edge }};
    const raw = try states.encodeAlloc(alloc, 7, &writes);
    defer alloc.free(raw);
    try std.testing.expectError(error.InvalidGraphTransfer, rebindAlloc(alloc, key, raw, test_source, test_receiver));
}

test "online graph transfer pinned plan preserves distinct logical endpoints" {
    const alloc = std.testing.allocator;
    const source_binding: catalogs.Binding = .{ .epoch = 1, .digest = test_source.digest(), .semantic_digest = try test_source.semanticDigest(alloc) };
    const receiver_binding: catalogs.Binding = .{ .epoch = 2, .digest = test_receiver.digest(), .semantic_digest = try test_receiver.semanticDigest(alloc) };
    var plan = try Plan.init(alloc, test_source, source_binding, test_receiver, receiver_binding);
    defer plan.deinit();
    const edge = try keys.graphEdgeArtifactKeyWithSourceAlloc(alloc, "owner\x00doc", "g", "links", "person/target", "person/source");
    defer alloc.free(edge);
    const raw = try codec.encodeGraphEdgeAlloc(alloc, null, 7, 1, 0, 0, "");
    defer alloc.free(raw);
    const result = try plan.rebind(alloc, edge, raw);
    defer result.deinit(alloc);
    try std.testing.expectEqualSlices(u8, edge, result.key);
    try std.testing.expectEqual(@as(u64, 9), try edgeGeneration(result.value.?));
    const restored = try plan.donorPostimage(alloc, result.key, result.value.?);
    defer alloc.free(restored);
    try std.testing.expectEqualSlices(u8, raw, restored);
    try std.testing.expectError(error.GraphGenerationMismatch, plan.donorPostimage(alloc, edge, raw));
    const prefix = try keys.graphAssetStateIndexPrefixAlloc(alloc, "owner\x00doc", "g");
    defer alloc.free(prefix);
    const state = try std.mem.concat(alloc, u8, &.{ prefix, "source\x00\x00" });
    defer alloc.free(state);
    const global = try keys.graphGlobalEdgeContenderKeyAlloc(alloc, "g", 7, edge, 2, state);
    defer alloc.free(global);
    const witness = try contenders.encodeAlloc(alloc, 7, 2, edge, state, raw);
    defer alloc.free(witness);
    const rebound = try plan.rebind(alloc, global, witness);
    defer rebound.deinit(alloc);
    const restored_witness = try plan.donorPostimage(alloc, rebound.key, rebound.value.?);
    defer alloc.free(restored_witness);
    try std.testing.expectEqualSlices(u8, witness, restored_witness);
    try std.testing.expectError(error.InvalidGraphTransfer, plan.donorPostimage(alloc, global, rebound.value.?));
    var wrong = source_binding;
    wrong.digest[0] ^= 1;
    try std.testing.expectError(error.ArtifactCatalogDrift, Plan.init(alloc, test_source, wrong, test_receiver, receiver_binding));
}

test "db ordered timeline merge normalizes only graph generations under one signed image" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const source = try Timeline.fromCatalog(a, test_source, .{ .epoch = 1, .digest = test_source.digest(), .semantic_digest = try test_source.semanticDigest(a), .effect_protocol = 16 });
    const receiver = try Timeline.fromCatalog(a, test_receiver, .{ .epoch = 2, .digest = test_receiver.digest(), .semantic_digest = try test_receiver.semanticDigest(a), .effect_protocol = 16 });
    try std.testing.expectEqual(source.digest, receiver.digest);
    const initial = try Timeline.fromInitialCatalog(a, test_source);
    const other = try Timeline.fromInitialCatalog(a, test_receiver);
    try std.testing.expect(initial.digest != null);
    try std.testing.expectEqual(initial.digest, other.digest);
    try std.testing.expect(!std.meta.eql(initial.digest, source.digest));
    var declaration: std.ArrayList(u8) = .empty;
    const dag = "{\"edge_types\":[{\"topology\":\"dag\"}]}";
    try declaration.appendSlice(a, test_source.indexes[0..18]);
    var length: [4]u8 = undefined;
    std.mem.writeInt(u32, &length, dag.len, .little);
    try declaration.appendSlice(a, &length);
    try declaration.appendSlice(a, dag);
    try declaration.appendSlice(a, test_source.indexes[test_source.indexes.len - 8 ..]);
    try std.testing.expectError(error.UnsupportedTimelineEffect, Timeline.fromInitialCatalog(a, .{ .indexes = declaration.items }));
    const doc = "mine\x00doc";
    const edge = try keys.graphEdgeArtifactKeyWithSourceAlloc(a, doc, "g", "links", "target", "source");
    const raw = try codec.encodeGraphEdgeAlloc(a, null, 7, 1, 0, 0, "");
    const wire = try source.exportArtifact(a, edge, raw);
    try Timeline.validateDocument(a, doc, wire.key, wire.value.?);
    try std.testing.expectError(error.InvalidMergePage, Timeline.validateDocument(a, "other", wire.key, wire.value.?));
    try std.testing.expectError(error.InvalidMergePage, Timeline.validateDocument(a, doc, edge, raw));
    try std.testing.expectError(error.GraphGenerationMismatch, receiver.importArtifact(a, edge, raw));
    try std.testing.expectError(error.GraphGenerationMismatch, receiver.exportArtifact(a, edge, raw));
    try std.testing.expectError(error.UnsupportedTimelineEffect, (Timeline{}).importArtifact(a, wire.key, wire.value.?));
    const stored = try receiver.importArtifact(a, wire.key, wire.value.?);
    try std.testing.expectEqual(@as(u64, 9), try edgeGeneration(stored.value.?));
    try std.testing.expectEqualDeep(wire, try receiver.exportArtifact(a, stored.key, stored.value.?));
    const prefix = try keys.graphAssetStateIndexPrefixAlloc(a, doc, "g");
    const state = try std.mem.concat(a, u8, &.{ prefix, "source\x00\x00" });
    const contender = try keys.graphGlobalEdgeContenderKeyAlloc(a, "g", 7, edge, 2, state);
    const witness = try contenders.encodeAlloc(a, 7, 2, edge, state, raw);
    const normalized = try source.exportArtifact(a, contender, witness);
    try Timeline.validateDocument(a, doc, normalized.key, normalized.value.?);
    const imported = try receiver.importArtifact(a, normalized.key, normalized.value.?);
    try std.testing.expectEqualSlices(u8, try keys.graphGlobalEdgeContenderKeyAlloc(a, "g", 9, edge, 2, state), imported.key);
    try std.testing.expectEqualDeep(normalized, try receiver.exportArtifact(a, imported.key, imported.value.?));
}

test "online graph transfer requires explicit source effect protocol for values and tombstones" {
    const alloc = std.testing.allocator;
    const pages = @import("merge_page_contract.zig");
    const edge = try keys.graphEdgeArtifactKeyAlloc(alloc, "doc", "g", "links", "target");
    defer alloc.free(edge);
    const raw = try codec.encodeGraphEdgeAlloc(alloc, null, 7, 1, 0, 0, "");
    defer alloc.free(raw);
    var source: pages.Source = .{
        .namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 2 },
        .pin_digest = @splat(1),
        .applied_index = 1,
        .retention = .{ .epoch = 1, .after_sequence = 0 },
        .artifact_catalog = .{ .epoch = 1, .digest = test_source.digest(), .semantic_digest = try test_source.semanticDigest(alloc) },
    };
    try std.testing.expectError(error.InvalidMergePage, pages.validateArtifactEffect(source, edge, raw));
    try std.testing.expectError(error.InvalidMergePage, pages.validateArtifactEffect(source, edge, null));
    source.artifact_catalog.?.effect_protocol = 15;
    try pages.validateArtifactEffect(source, edge, raw);
    try pages.validateArtifactEffect(source, edge, null);
    try std.testing.expectError(error.InvalidMergePage, pages.validateArtifactEffect(source, catalogs.ordered_key, "foreign authority"));
    for ([_]u16{ 16, 17, 18 }) |protocol| {
        source.artifact_catalog.?.effect_protocol = protocol;
        try pages.validateArtifactEffect(source, edge, raw);
        try pages.validateArtifactEffect(source, edge, null);
    }
    source.artifact_catalog.?.effect_protocol = std.math.maxInt(u16);
    try std.testing.expectError(error.InvalidMergePage, pages.validateArtifactEffect(source, edge, raw));
}

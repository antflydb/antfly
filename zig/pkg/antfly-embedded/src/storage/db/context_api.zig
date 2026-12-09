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

//! Dependency reports shared by the embedded C ABI and the distributed
//! server's group-local reads: one document artifact's freshness and
//! retained lineage, and one shard's reverse lineage (impact) rows.

const std = @import("std");
const store = @import("enrichment/context_dependency_store.zig");
const ctx = @import("enrichment/context_sources.zig");

pub fn dependenciesJsonAlloc(alloc: std.mem.Allocator, db: anytype, doc_key: []const u8, artifact: []const u8, max_versions: usize) ![]u8 {
    return (try dependencyReportAlloc(alloc, db, doc_key, artifact, max_versions, .public)).json;
}

pub const DependencyReportView = enum { public, internal_evidence };

pub const DependencyReport = struct {
    json: []u8,
    has_row_evidence: bool,
};

pub fn dependencyReportAlloc(alloc: std.mem.Allocator, db: anytype, doc_key: []const u8, artifact: []const u8, max_versions: usize, view: DependencyReportView) !DependencyReport {
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    try out.appendSlice(alloc, "{\"freshness\":");
    var snapshot = try db.core.store.beginReadTxnWithBlockCacheAdmission(.transient);
    defer snapshot.abort();
    var txn_reader: store.TxnReader(@TypeOf(snapshot)) = .{ .txn = &snapshot };
    const reader = txn_reader.reader();
    var state = try store.loadState(alloc, reader, null, doc_key, artifact);
    defer if (state) |*value| value.deinit(alloc);
    if (state) |value| {
        const fresh = try store.freshnessJsonAlloc(alloc, value);
        defer alloc.free(fresh);
        try out.appendSlice(alloc, fresh);
        try out.print(alloc, ",\"subscriptions\":{d}", .{value.tuples.len});
    } else try out.appendSlice(alloc, "null");
    try out.appendSlice(alloc, ",\"versions\":[");
    var first = true;
    var has_row_evidence = false;
    if (state) |value| {
        var version = value.published_version;
        var emitted: usize = 0;
        while (version > 0 and emitted < max_versions) : (version -= 1) {
            const key = try store.historyKeyAlloc(alloc, doc_key, artifact, version);
            defer alloc.free(key);
            const manifest = (try reader.get(alloc, key)) orelse break;
            defer alloc.free(manifest);
            if (!first) try out.append(alloc, ',');
            first = false;
            if (std.mem.indexOf(u8, manifest, "\"row_digest\":") != null) {
                var decoded = try store.decodeManifestAlloc(alloc, manifest);
                defer decoded.deinit();
                has_row_evidence = true;
                if (view == .public) {
                    if (!try redactManifestRowDigests(alloc, &decoded.parsed.value)) return error.InvalidDependencyState;
                    const public = try std.json.Stringify.valueAlloc(alloc, decoded.value(), .{});
                    defer alloc.free(public);
                    try out.appendSlice(alloc, public);
                } else {
                    const fields = decoded.value().object;
                    const evidence = try store.manifestEvidence(alloc, fields);
                    if (!evidence.hasRows()) return error.InvalidDependencyState;
                    if (evidence.inherited_rows and
                        !try store.manifestAudienceQualified(alloc, reader, artifact, fields, evidence))
                        return error.NotFound;
                    try out.appendSlice(alloc, manifest);
                }
            } else try out.appendSlice(alloc, manifest);
            emitted += 1;
        }
    }
    try out.appendSlice(alloc, "],\"sources\":[");
    try appendSourcesTracking(alloc, &out, db, artifact);
    try out.appendSlice(alloc, "]}");
    return .{ .json = try out.toOwnedSlice(alloc), .has_row_evidence = has_row_evidence };
}

fn redactManifestRowDigests(a: std.mem.Allocator, manifest: *std.json.Value) !bool {
    if (manifest.* != .object) return error.InvalidDependencyState;
    const obj = &manifest.object;
    const format = obj.getPtr("format") orelse return error.InvalidDependencyState;
    if (format.* != .integer) return error.InvalidDependencyState;
    const evidence = try store.manifestEvidence(a, obj.*);
    if (!evidence.hasRows()) return false;
    if (evidence.direct_rows) {
        for (obj.get("inputs").?.array.items) |*input| _ = input.object.orderedRemove("row_digest");
    }
    if (evidence.inherited_rows) _ = obj.orderedRemove("inherited_rows");
    format.* = .{ .integer = if (obj.contains("inherited_source_table_ids")) store.manifest_format_with_inherited_audience else store.manifest_format };
    return true;
}

/// Keep the public report compatible with readers of manifests without
/// private row-image evidence.
pub fn redactDependencyReportRowDigests(a: std.mem.Allocator, report: std.json.Value) !void {
    if (report != .object) return error.InvalidDependencyState;
    const versions = report.object.get("versions") orelse return error.InvalidDependencyState;
    if (versions != .array) return error.InvalidDependencyState;
    for (versions.array.items) |*manifest| _ = try redactManifestRowDigests(a, manifest);
}

/// Each declared source of `artifact` with its effective tracking: ranked
/// queries (and sources declared `snapshot`) never make the artifact
/// `current`, which is why its freshness reads `unverified`.
fn appendSourcesTracking(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), db: anytype, artifact: []const u8) !void {
    const entry = db.core.index_manager.getEnrichment(.asset, artifact) orelse return;
    if (entry.context_sources_json.len == 0) return;
    var config = ctx.parseStoredJson(alloc, entry.context_sources_json) catch return;
    defer config.deinit();
    for (config.sources, 0..) |source, i| {
        if (i != 0) try out.append(alloc, ',');
        try out.appendSlice(alloc, "{\"name\":");
        try ctx.appendJsonString(alloc, out, source.name);
        // Ranked retrieval and traversals are declared as a `query`.
        const kind: []const u8 = switch (source.kind) {
            .search, .graph => "query",
            else => @tagName(source.kind),
        };
        try out.print(alloc, ",\"kind\":\"{s}\",\"tracking\":\"{s}\",\"ranked\":{},\"traversal\":{}}}", .{ kind, @tagName(source.tracking), source.kind == .search, source.kind == .graph });
    }
}

/// One shard's impact rows for an input key: direct dependents confirmed
/// against retained manifests and, with `transitive`, the same-document
/// artifacts that consume them. The private view references each exact
/// source manifest once even when a producer has many descendant paths.
pub fn groupImpactJsonAlloc(alloc: std.mem.Allocator, db: anytype, own_identity: []const u8, input_identity: []const u8, key: []const u8, revision: ?store.Digest, limit: usize, transitive: bool, max_depth: u32, include_evidence: bool) ![]u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    try out.appendSlice(alloc, "{\"rows\":[");
    var emitted: usize = 0;
    const max_impact_manifest_bytes = 2 * 1024 * 1024;
    var page = if (include_evidence)
        try db.contextImpactEvidence(alloc, input_identity, key, revision, limit, max_impact_manifest_bytes)
    else
        try db.contextImpact(alloc, input_identity, key, revision, "", limit);
    defer page.deinit(alloc);
    var complete = page.resume_after == null and !page.evidence_truncated;
    var direct_rows: usize = 0;
    for (page.rows.items) |r| {
        if (emitted >= limit) {
            complete = false;
            break;
        }
        const evidence = if (include_evidence) direct_rows else null;
        try appendImpactRowWithEvidence(alloc, &out, &emitted, own_identity, r.doc_key, r.artifact, r.version, r.current_version, @tagName(r.freshness), &.{r.artifact}, evidence);
        direct_rows += 1;
        if (!transitive) continue;
        if (!try appendDownstreamImpact(alloc, &out, &emitted, db.core.index_manager.enrichments.items, own_identity, r.doc_key, r.artifact, max_depth, limit, evidence)) complete = false;
    }
    try out.print(alloc, "],\"complete\":{}", .{complete});
    if (include_evidence) {
        try out.appendSlice(alloc, ",\"evidence\":[");
        for (page.rows.items[0..direct_rows], 0..) |r, index| {
            if (index != 0) try out.append(alloc, ',');
            try out.appendSlice(alloc, "{\"key\":");
            try ctx.appendJsonString(alloc, &out, r.doc_key);
            try out.appendSlice(alloc, ",\"artifact\":");
            try ctx.appendJsonString(alloc, &out, r.artifact);
            try out.appendSlice(alloc, ",\"manifest\":");
            try out.appendSlice(alloc, r.manifest orelse return error.InvalidDependencyState);
            try out.append(alloc, '}');
        }
        try out.append(alloc, ']');
    }
    try out.append(alloc, '}');
    return out.toOwnedSlice(alloc);
}

/// Emit every same-document artifact that transitively consumes `root`, each
/// with its path. Returns false when the depth or row budget cut a branch
/// short (an existing consumer was left out).
fn appendDownstreamImpact(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), emitted: *usize, consumers: anytype, table_id: []const u8, doc_key: []const u8, root: []const u8, max_depth: u32, limit: usize, evidence: ?usize) !bool {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const budget = if (emitted.* >= limit) 0 else limit - emitted.*;
    const walk = try downstreamImpactPaths(arena.allocator(), consumers, root, max_depth, budget);
    for (walk.paths) |path| try appendImpactRowWithEvidence(alloc, out, emitted, table_id, doc_key, path[path.len - 1], 0, true, "candidate", path, evidence);
    return walk.complete;
}

const DownstreamWalk = struct { paths: []const []const []const u8, complete: bool };

/// Breadth-first over every consumer: `consumers` items expose `.name` and
/// `.source_artifact_name`. Each path starts at `root`. `complete` is false
/// when an existing consumer lies beyond `max_depth` artifacts or past
/// `budget` paths. Allocates in `a` (an arena).
pub fn downstreamImpactPaths(a: std.mem.Allocator, consumers: anytype, root: []const u8, max_depth: u32, budget: usize) !DownstreamWalk {
    var paths = std.ArrayListUnmanaged([]const []const u8).empty;
    var queue = std.ArrayListUnmanaged([]const []const u8).empty;
    var visited = std.StringHashMapUnmanaged(void).empty;
    try visited.put(a, root, {});
    try queue.append(a, try a.dupe([]const u8, &.{root}));
    var head: usize = 0;
    while (head < queue.items.len) : (head += 1) {
        const node = queue.items[head];
        const frontier = node[node.len - 1];
        for (consumers) |entry| {
            if (!std.mem.eql(u8, entry.source_artifact_name, frontier)) continue;
            if (visited.contains(entry.name)) continue;
            if (node.len >= max_depth or paths.items.len >= budget) return .{ .paths = paths.items, .complete = false };
            try visited.put(a, entry.name, {});
            const path = try std.mem.concat(a, []const u8, &.{ node, &.{entry.name} });
            try paths.append(a, path);
            try queue.append(a, path);
        }
    }
    return .{ .paths = paths.items, .complete = true };
}

test "transitive impact follows every consumer of an artifact" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const Consumer = struct { name: []const u8, source_artifact_name: []const u8 };
    // summary feeds both `tags` and `title`; `title` feeds `slug`.
    const consumers = [_]Consumer{
        .{ .name = "tags", .source_artifact_name = "summary" },
        .{ .name = "title", .source_artifact_name = "summary" },
        .{ .name = "slug", .source_artifact_name = "title" },
        .{ .name = "other", .source_artifact_name = "unrelated" },
    };
    const all = try downstreamImpactPaths(a, &consumers, "summary", 8, 100);
    try std.testing.expect(all.complete);
    try std.testing.expectEqual(@as(usize, 3), all.paths.len);
    try std.testing.expectEqualStrings("tags", all.paths[0][1]);
    try std.testing.expectEqualStrings("title", all.paths[1][1]);
    try std.testing.expectEqual(@as(usize, 3), all.paths[2].len);
    try std.testing.expectEqualStrings("slug", all.paths[2][2]);
    // Depth 2 reaches both direct consumers; `slug` is cut, so incomplete.
    const shallow = try downstreamImpactPaths(a, &consumers, "summary", 2, 100);
    try std.testing.expect(!shallow.complete);
    try std.testing.expectEqual(@as(usize, 2), shallow.paths.len);
    // A depth that covers everything is complete even at the boundary.
    try std.testing.expect((try downstreamImpactPaths(a, &consumers, "summary", 3, 100)).complete);
    // The row budget also reports incompleteness.
    try std.testing.expect(!(try downstreamImpactPaths(a, &consumers, "summary", 8, 2)).complete);
}

pub fn appendImpactRow(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), emitted: *usize, table_id: []const u8, doc_key: []const u8, artifact: []const u8, version: u64, current: bool, freshness: []const u8, path: []const []const u8) !void {
    return appendImpactRowWithEvidence(alloc, out, emitted, table_id, doc_key, artifact, version, current, freshness, path, null);
}

fn appendImpactRowWithEvidence(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), emitted: *usize, table_id: []const u8, doc_key: []const u8, artifact: []const u8, version: u64, current: bool, freshness: []const u8, path: []const []const u8, evidence: ?usize) !void {
    if (emitted.* != 0) try out.append(alloc, ',');
    emitted.* += 1;
    try out.appendSlice(alloc, "{\"table_id\":");
    try ctx.appendJsonString(alloc, out, table_id);
    try out.appendSlice(alloc, ",\"key\":");
    try ctx.appendJsonString(alloc, out, doc_key);
    try out.appendSlice(alloc, ",\"artifact\":");
    try ctx.appendJsonString(alloc, out, artifact);
    if (version != 0) {
        try out.print(alloc, ",\"version\":{d},\"historical\":{}", .{ version, !current });
    } else try out.appendSlice(alloc, ",\"live_candidate\":true");
    try out.appendSlice(alloc, ",\"freshness\":");
    try ctx.appendJsonString(alloc, out, freshness);
    try out.appendSlice(alloc, ",\"path\":[");
    for (path, 0..) |p, i| {
        if (i != 0) try out.append(alloc, ',');
        try ctx.appendJsonString(alloc, out, p);
    }
    try out.append(alloc, ']');
    if (evidence) |index| try out.print(alloc, ",\"evidence_ref\":{d}", .{index});
    try out.append(alloc, '}');
}

test "dependency report redacts historical row evidence without changing revisions" {
    const alloc = std.testing.allocator;
    const digest = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    var report = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"versions":[
        \\  {"format":3,"inputs":[{"key":"source:1","revision":"projection","row_digest":"
    ++ digest ++
        \\"}],"absent":[]},
        \\  {"format":3,"inputs":[{"key":"source:2","row_digest":"
    ++ digest ++
        \\"}],"absent":[],"inherited_source_table_ids":["srv:2"]}
        \\]}
    , .{});
    defer report.deinit();

    try redactDependencyReportRowDigests(alloc, report.value);
    const versions = report.value.object.get("versions").?.array.items;
    try std.testing.expectEqual(@as(i64, store.manifest_format), versions[0].object.get("format").?.integer);
    try std.testing.expectEqual(@as(i64, store.manifest_format_with_inherited_audience), versions[1].object.get("format").?.integer);
    try std.testing.expectEqualStrings("projection", versions[0].object.get("inputs").?.array.items[0].object.get("revision").?.string);
    const public = try std.json.Stringify.valueAlloc(alloc, report.value, .{});
    defer alloc.free(public);
    try std.testing.expect(std.mem.indexOf(u8, public, "row_digest") == null);
    try redactDependencyReportRowDigests(alloc, report.value);
}

test "dependency report strips inherited row keys and digests before returning public lineage" {
    const a = std.testing.allocator;
    const raw = try store.encodeManifestAlloc(a, .{
        .version = 1,
        .generation = 1,
        .input_fingerprint = @splat(0),
        .config_digest = @splat(0),
        .output_digest = @splat(3),
        .inherited_source_table_ids = &.{"srv:1"},
        .inherited_rows = &.{.{ .table_id = "srv:1", .key = "private-key", .row_digest = @splat(2) }},
    });
    defer a.free(raw);
    var manifest = try store.decodeManifestAlloc(a, raw);
    defer manifest.deinit();
    try std.testing.expect(try redactManifestRowDigests(a, &manifest.parsed.value));
    const fields = manifest.value().object;
    try std.testing.expectEqual(@as(i64, store.manifest_format_with_inherited_audience), fields.get("format").?.integer);
    try std.testing.expectEqualStrings("srv:1", fields.get("inherited_source_table_ids").?.array.items[0].string);
    try std.testing.expect(!fields.contains("inherited_rows"));
    try std.testing.expect(!try redactManifestRowDigests(a, &manifest.parsed.value));
}

test "private reverse lineage shares its evidence across descendant rows" {
    const Producer = struct { name: []const u8, source_artifact_name: []const u8 };
    const Fixture = struct {
        core: struct {
            index_manager: struct {
                enrichments: struct { items: []const Producer },
            },
        } = .{ .index_manager = .{ .enrichments = .{ .items = &.{
            .{ .name = "derived", .source_artifact_name = "root" },
        } } } },

        fn page(a: std.mem.Allocator, include_evidence: bool) !store.ImpactPage {
            const artifact = try a.dupe(u8, "root");
            errdefer a.free(artifact);
            const key = try a.dupe(u8, "dependent");
            errdefer a.free(key);
            const manifest = if (include_evidence) try a.dupe(u8, "{\"version\":1}") else null;
            errdefer if (manifest) |raw| a.free(raw);
            var out: store.ImpactPage = .{};
            errdefer out.deinit(a);
            try out.rows.append(a, .{ .artifact = artifact, .doc_key = key, .version = 1, .revision = @splat(0), .current_version = true, .freshness = .current, .manifest = manifest });
            return out;
        }

        pub fn contextImpact(_: @This(), a: std.mem.Allocator, _: []const u8, _: []const u8, _: ?store.Digest, _: []const u8, _: usize) !store.ImpactPage {
            return page(a, false);
        }

        pub fn contextImpactEvidence(_: @This(), a: std.mem.Allocator, _: []const u8, _: []const u8, _: ?store.Digest, _: usize, _: usize) !store.ImpactPage {
            return page(a, true);
        }
    };
    const a = std.testing.allocator;
    for ([_]bool{ false, true }) |private| {
        const raw = try groupImpactJsonAlloc(a, Fixture{}, "srv:1", "srv:2", "source", null, 8, true, 3, private);
        defer a.free(raw);
        const parsed = try std.json.parseFromSlice(std.json.Value, a, raw, .{});
        defer parsed.deinit();
        const report = parsed.value.object;
        const rows = report.get("rows").?.array.items;
        try std.testing.expectEqual(@as(usize, 2), rows.len);
        if (private) {
            const witnesses = report.get("evidence").?.array.items;
            try std.testing.expectEqual(@as(usize, 1), witnesses.len);
            try std.testing.expectEqualStrings("root", witnesses[0].object.get("artifact").?.string);
            for (rows) |row| try std.testing.expectEqual(@as(i64, 0), row.object.get("evidence_ref").?.integer);
        } else {
            try std.testing.expect(report.get("evidence") == null);
            for (rows) |row| try std.testing.expect(row.object.get("evidence_ref") == null);
        }
    }
}

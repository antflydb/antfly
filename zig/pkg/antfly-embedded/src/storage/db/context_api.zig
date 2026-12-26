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
    // The catalog owns the stored declaration. Parsing produces an
    // independent config, so rendering needs no catalog lock.
    const manager = db.core.index_manager;
    var config = blk: {
        manager.catalog_mutex.lockShared();
        defer manager.catalog_mutex.unlockShared();
        const entry = manager.getEnrichment(.asset, artifact) orelse return;
        if (entry.context_sources_json.len == 0) return;
        break :blk ctx.parseStoredJson(alloc, entry.context_sources_json) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return,
        };
    };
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

/// Per-request reverse edges for transitive impact. Table indices refer
/// to the caller's snapshot. Rows from each table must be added together.
/// Keep only the names needed for traversal, never the parsed declarations.
pub const ImpactIndex = struct {
    pub const Dependent = struct {
        table: usize,
        consumers: std.StringHashMapUnmanaged(std.ArrayListUnmanaged([]const u8)) = .empty,

        pub fn reads(self: *const Dependent, upstream: []const u8, consumer: []const u8) bool {
            const matches = self.consumers.get(upstream) orelse return false;
            for (matches.items) |name| if (std.mem.eql(u8, name, consumer)) return true;
            return false;
        }
    };

    by_input: std.StringHashMapUnmanaged(std.ArrayListUnmanaged(Dependent)) = .empty,

    pub fn readers(self: *const ImpactIndex, identity: []const u8) []const Dependent {
        return (self.by_input.get(identity) orelse return &.{}).items;
    }

    pub fn add(self: *ImpactIndex, arena: std.mem.Allocator, scratch: std.mem.Allocator, table: usize, identity: []const u8, name: []const u8, stored: []const u8, transitive: bool) !void {
        if (stored.len == 0) return;
        var config = ctx.parseStoredJson(scratch, stored) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return,
        };
        defer config.deinit();
        var owned: ?[]const u8 = null;
        for (config.sources) |source| {
            const target = if (source.table_id.len == 0) identity else source.table_id;
            const slot = try self.by_input.getOrPut(arena, target);
            if (!slot.found_existing) {
                slot.key_ptr.* = try arena.dupe(u8, target);
                slot.value_ptr.* = .empty;
            }
            const list = slot.value_ptr;
            if (list.items.len == 0 or list.getLast().table != table) try list.append(arena, .{ .table = table });
            if (!transitive) continue;
            const dep = &list.items[list.items.len - 1];
            for (source.artifact_names) |artifact| {
                const row = try dep.consumers.getOrPut(arena, artifact);
                if (!row.found_existing) {
                    row.key_ptr.* = try arena.dupe(u8, artifact);
                    row.value_ptr.* = .empty;
                }
                if (row.value_ptr.last()) |last| if (std.mem.eql(u8, last, name)) continue;
                if (owned == null) owned = try arena.dupe(u8, name);
                try row.value_ptr.append(arena, owned.?);
            }
        }
    }
};

test "transitive impact indexes own and foreign readers once and retains only matching names" {
    const Check = struct {
        fn run(alloc: std.mem.Allocator) !void {
            var arena = std.heap.ArenaAllocator.init(alloc);
            defer arena.deinit();
            const a = arena.allocator();
            var graph = ImpactIndex{};
            const declaration =
                \\{"sources":{"self":{"document":{"key_from":"/self"},"fields":["body"]},
                \\ "a":{"document":{"table_id":"srv:1","key_from":"/a"},"fields":["_artifacts.brief"]},
                \\ "b":{"document":{"table_id":"srv:1","key_from":"/b"},"fields":["_artifacts.brief"]}}}
            ;
            var name = [_]u8{ 'o', 'n', 'e' };
            try graph.add(a, alloc, 0, "srv:2", &name, declaration, true);
            @memset(&name, 'x');
            try graph.add(a, alloc, 0, "srv:2", "two", declaration, true);
            try graph.add(a, alloc, 1, "srv:3", "three", declaration, true);
            const readers = graph.readers("srv:1");
            try std.testing.expectEqual(2, readers.len);
            try std.testing.expectEqual(2, readers[0].consumers.get("brief").?.items.len);
            try std.testing.expect(readers[0].reads("brief", "one"));
            try std.testing.expect(!readers[0].reads("brief", "three"));
            try std.testing.expect(readers[1].reads("brief", "three"));
            try std.testing.expectEqual(1, graph.readers("srv:2").len);
            try std.testing.expect(!graph.readers("srv:2")[0].reads("brief", "one"));
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Check.run, .{});
}

/// A retained version is a result in its own right. Traversal, however,
/// follows the live output only once. Copy the names on the first visit
/// so readers can release the page that contained them immediately.
pub const ImpactVisits = struct {
    const Context = struct {
        pub fn hash(_: @This(), node: *ImpactWalk.Node) u64 {
            return node.hash;
        }
        pub fn eql(_: @This(), l: *ImpactWalk.Node, r: *ImpactWalk.Node) bool {
            return l.table == r.table and std.mem.eql(u8, l.key, r.key) and std.mem.eql(u8, l.artifact.?, r.artifact.?);
        }
    };
    const Version = struct { output: *ImpactWalk.Node, version: u64 };
    const Visit = struct { key: []const u8, artifact: []const u8, emit: bool, expand: bool };
    outputs: std.HashMapUnmanaged(*ImpactWalk.Node, void, Context, 80) = .empty,
    additional: std.AutoHashMapUnmanaged(Version, void) = .empty,

    /// Table indices belong to one snapshot. Version zero is a live
    /// candidate, suppressed when a retained output has already been seen.
    pub fn record(self: *ImpactVisits, arena: std.mem.Allocator, table: usize, key: []const u8, artifact: []const u8, version: u64) !?Visit {
        const visit, _ = try self.observe(arena, table, key, artifact, version);
        return if (visit.emit) visit else null;
    }

    // Keep one stable copy of each output. Hash table growth moves only
    // pointers and never invalidates queue links, parents or page keys.
    fn observe(self: *ImpactVisits, arena: std.mem.Allocator, table: usize, key: []const u8, artifact: []const u8, version: u64) !struct { Visit, *ImpactWalk.Node } {
        var probe = ImpactWalk.Node{
            .table = table,
            .key = key,
            .artifact = artifact,
            .first_version = version,
            .hash = std.hash.Wyhash.hash(std.hash.Wyhash.hash(table, key), artifact),
        };
        const slot = try self.outputs.getOrPut(arena, &probe);
        if (!slot.found_existing) {
            errdefer self.outputs.removeByPtr(slot.key_ptr);
            const node = try arena.create(ImpactWalk.Node);
            const names = try std.mem.concat(arena, u8, &.{ key, artifact });
            node.* = probe;
            node.key = names[0..key.len];
            node.artifact = names[key.len..];
            slot.key_ptr.* = node;
        }
        const node = slot.key_ptr.*;
        var emit = !slot.found_existing;
        if (!emit and version != 0 and version != node.first_version) {
            const extra = try self.additional.getOrPut(arena, .{ .output = node, .version = version });
            emit = !extra.found_existing;
        }
        return .{ .{ .key = node.key, .artifact = node.artifact.?, .emit = emit, .expand = !slot.found_existing }, node };
    }
};

/// A group can return a whole same-document chain in one page. Its last
/// output may also be reached later by a shorter path. Expand in hop order
/// so a long path cannot spend a shorter one's remaining depth budget.
/// Each live output has one movable queue entry, regardless of versions.
pub const ImpactWalk = struct {
    pub const depth_limit = 64;
    pub const Node = struct {
        parent: ?*const Node = null,
        table: ?usize = null,
        key: []const u8,
        artifact: ?[]const u8 = null,
        first_version: u64 = 0,
        hash: u64 = 0,
        depth: u32 = 0,
        link: std.DoublyLinkedList.Node = .{},

        /// Reconstruct only the current cross-table path. Each group
        /// supplies the local artifact path on its own rows.
        pub fn via(self: *const Node, names: []const []const u8, buffer: *[depth_limit]ImpactRow.Hop) []const ImpactRow.Hop {
            var cursor = self;
            var start = buffer.len;
            while (cursor.parent) |parent| {
                start -= 1;
                buffer[start] = .{ .table = names[cursor.table.?], .key = cursor.key, .artifact = cursor.artifact.? };
                cursor = parent;
            }
            return buffer[start..];
        }
    };

    root: Node,
    max_depth: u32,
    depth: u32 = 0,
    levels: [depth_limit]std.DoublyLinkedList = @splat(.{}),
    visited: ImpactVisits = .{},

    /// A zero depth selects direct results without a traversal queue.
    pub fn init(key: []const u8, max_depth: u32) ImpactWalk {
        std.debug.assert(max_depth <= depth_limit);
        return .{ .root = .{ .key = key }, .max_depth = max_depth };
    }

    pub fn next(self: *ImpactWalk) ?*const Node {
        if (self.depth == 0) {
            self.depth = 1;
            return &self.root;
        }
        while (self.depth <= self.max_depth) : (self.depth += 1) {
            const link = self.levels[self.depth - 1].popFirst() orelse continue;
            return @fieldParentPtr("link", link);
        }
        return null;
    }

    pub fn record(self: *ImpactWalk, arena: std.mem.Allocator, parent: *const Node, table: usize, key: []const u8, artifact: []const u8, version: u64, hops: usize) !?ImpactVisits.Visit {
        const observed, const node = try self.visited.observe(arena, table, key, artifact, version);
        var visit = observed;
        visit.expand = false;
        if (self.max_depth != 0) {
            std.debug.assert(hops > 0 and hops <= self.max_depth - parent.depth);
            const depth = parent.depth + @as(u32, @intCast(hops));
            if (node.depth != 0) {
                if (node.depth <= depth) return if (visit.emit) visit else null;
                // All edges cost at least one hop. A shorter route can
                // therefore only replace a node that is still pending.
                self.levels[node.depth - 1].remove(&node.link);
            }
            node.depth = depth;
            node.parent = parent;
            self.levels[depth - 1].append(&node.link);
            visit.expand = depth < self.max_depth;
        }
        return if (visit.emit or visit.expand) visit else null;
    }
};

test "transitive impact follows the shortest route through converging local and remote paths" {
    const Fixture = struct {
        fn run(alloc: std.mem.Allocator) !void {
            var arena = std.heap.ArenaAllocator.init(alloc);
            defer arena.deinit();
            const a = arena.allocator();
            var walk = ImpactWalk.init("input", 3);
            const root = walk.next().?;
            // The first group reports A and its local consumer B together,
            // before a direct edge X. B and X both feed the same output D.
            _ = try walk.record(a, root, 0, "row", "A", 1, 1);
            _ = try walk.record(a, root, 0, "row", "B", 0, 2);
            _ = try walk.record(a, root, 0, "row", "X", 1, 1);
            const first = walk.next().?;
            try std.testing.expectEqualStrings("A", first.artifact.?);
            // Another three-hop path to D arrives before the shorter route.
            const long = (try walk.record(a, first, 1, "doc", "D", 7, 2)).?;
            try std.testing.expect(long.emit and !long.expand);
            const x = walk.next().?;
            try std.testing.expectEqualStrings("X", x.artifact.?);
            const shorter = (try walk.record(a, x, 1, "doc", "D", 7, 1)).?;
            try std.testing.expect(!shorter.emit and shorter.expand);
            const b = walk.next().?;
            try std.testing.expectEqualStrings("B", b.artifact.?);
            try std.testing.expect(try walk.record(a, b, 1, "doc", "D", 7, 1) == null);
            const older = (try walk.record(a, b, 1, "doc", "D", 6, 1)).?;
            try std.testing.expect(older.emit and !older.expand);
            const d = walk.next().?;
            try std.testing.expectEqualStrings("D", d.artifact.?);
            try std.testing.expectEqual(2, d.depth);
            var hops: [ImpactWalk.depth_limit]ImpactRow.Hop = undefined;
            const via = d.via(&.{ "people", "teams" }, &hops);
            try std.testing.expectEqual(2, via.len);
            try std.testing.expectEqualStrings("X", via[0].artifact);
            try std.testing.expectEqualStrings("teams", via[1].table);
            try std.testing.expect((try walk.record(a, d, 2, "end", "E", 1, 1)).?.emit);
            try std.testing.expectEqualStrings("E", walk.next().?.artifact.?);
            try std.testing.expect(walk.next() == null);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{});
}

test "transitive impact reports each version once and follows each output once" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var seen = ImpactVisits{};
    var input = [_]u8{ 'k', 0, 'v' };
    const first = (try seen.record(a, 1, &input, "a", 2)).?;
    @memset(&input, 'x');
    try std.testing.expectEqualStrings("k\x00v", first.key);
    try std.testing.expect(first.expand);
    try std.testing.expect(!(try seen.record(a, 1, first.key, "a", 1)).?.expand);
    for ([_]u64{ 2, 1, 0 }) |v| try std.testing.expect(try seen.record(a, 1, first.key, "a", v) == null);
    try std.testing.expect((try seen.record(a, 2, first.key, "a", 2)).?.expand);
    // Component boundaries survive embedded zero bytes.
    try std.testing.expect((try seen.record(a, 1, "k", "v\x00a", 0)).?.expand);
    try std.testing.expect(!(try seen.record(a, 1, "k", "v\x00a", 3)).?.expand);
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
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    var visited = ImpactVisits{};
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
        direct_rows += 1;
        const visit = (try visited.record(arena.allocator(), 0, r.doc_key, r.artifact, r.version)) orelse continue;
        const evidence = if (include_evidence) direct_rows - 1 else null;
        try appendImpactRowWithEvidence(alloc, &out, &emitted, own_identity, r.doc_key, r.artifact, r.version, r.current_version, @tagName(r.freshness), &.{r.artifact}, evidence);
        if (!transitive or !visit.expand) continue;
        const manager = db.core.index_manager;
        manager.catalog_mutex.lockShared();
        defer manager.catalog_mutex.unlockShared();
        if (!try appendDownstreamImpact(alloc, &out, &emitted, manager.enrichments.items, own_identity, r.doc_key, r.artifact, max_depth, limit, evidence)) complete = false;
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
    var visited = std.StringHashMapUnmanaged(void).empty;
    try visited.put(a, root, {});
    // The emitted paths already form a breadth-first queue.
    var head: usize = 0;
    while (head <= paths.items.len) : (head += 1) {
        const node: []const []const u8 = if (head == 0) &.{root} else paths.items[head - 1];
        const frontier = node[node.len - 1];
        for (consumers) |entry| {
            if (!std.mem.eql(u8, entry.source_artifact_name, frontier)) continue;
            if (visited.contains(entry.name)) continue;
            if (node.len >= max_depth or paths.items.len >= budget) return .{ .paths = paths.items, .complete = false };
            try visited.put(a, entry.name, {});
            const path = try std.mem.concat(a, []const u8, &.{ node, &.{entry.name} });
            try paths.append(a, path);
        }
    }
    return .{ .paths = paths.items, .complete = true };
}

test "transitive impact pins only the catalog view and emits a shared downstream path once" {
    const Fixture = struct {
        const Lock = struct {
            held: bool = false,
            acquisitions: usize = 0,

            fn lockShared(self: *@This()) void {
                std.debug.assert(!self.held);
                self.held = true;
                self.acquisitions += 1;
            }

            fn unlockShared(self: *@This()) void {
                self.held = false;
            }
        };
        const Entry = struct { name: []const u8, source_artifact_name: []const u8, context_sources_json: []const u8 = "" };
        const Manager = struct {
            catalog_mutex: Lock = .{},
            enrichments: struct { items: []const Entry = &.{.{ .name = "tags", .source_artifact_name = "summary" }} } = .{},

            fn getEnrichment(self: *@This(), _: enum { asset }, _: []const u8) ?Entry {
                std.debug.assert(self.catalog_mutex.held);
                return .{ .name = "summary", .source_artifact_name = "", .context_sources_json =
                \\{"sources":{"org":{"document":{"key_from":"/org"},"fields":["name"]}}}
                };
            }
        };
        core: struct { index_manager: *Manager },

        fn contextImpactEvidence(_: *@This(), _: std.mem.Allocator, _: []const u8, _: []const u8, _: ?store.Digest, _: usize, _: usize) !store.ImpactPage {
            unreachable;
        }

        fn contextImpact(self: *@This(), a: std.mem.Allocator, _: []const u8, _: []const u8, _: ?store.Digest, _: []const u8, _: usize) !store.ImpactPage {
            try std.testing.expect(!self.core.index_manager.catalog_mutex.held);
            var page = store.ImpactPage{};
            errdefer page.deinit(a);
            try page.rows.ensureUnusedCapacity(a, 2);
            for (1..3) |v| {
                const name = try a.dupe(u8, "summary");
                errdefer a.free(name);
                page.rows.appendAssumeCapacity(.{ .artifact = name, .doc_key = try a.dupe(u8, "doc"), .version = v, .revision = @splat(0), .current_version = v == 2, .freshness = .current });
            }
            return page;
        }

        fn run(a: std.mem.Allocator) !void {
            var manager = Manager{};
            var db = @This(){ .core = .{ .index_manager = &manager } };
            defer std.debug.assert(!manager.catalog_mutex.held);
            const rows = try groupImpactJsonAlloc(a, &db, "t", "src", "org", null, 3, true, 2, false);
            defer a.free(rows);
            try std.testing.expect(manager.catalog_mutex.acquisitions != 0);
            try std.testing.expectEqual(1, std.mem.count(u8, rows, "\"path\":[\"summary\",\"tags\"]"));
            try std.testing.expectEqual(2, std.mem.count(u8, rows, "\"version\":"));
            try std.testing.expect(std.mem.indexOf(u8, rows, "\"complete\":true") != null);
            var tracking = std.ArrayListUnmanaged(u8).empty;
            defer tracking.deinit(a);
            try appendSourcesTracking(a, &tracking, &db, "summary");
            try std.testing.expect(std.mem.indexOf(u8, tracking.items, "\"name\":\"org\"") != null);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{});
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

/// Group-local rows and the HTTP response use the same wire format.
/// The coordinator adds the public table name and cross-table hops.
/// Optional fields are absent for versions or candidates as appropriate.
pub const ImpactRow = struct {
    pub const Hop = struct { table: []const u8, key: []const u8, artifact: []const u8 };

    table_id: []const u8,
    key: []const u8,
    artifact: []const u8,
    version: ?u64 = null,
    historical: ?bool = null,
    live_candidate: ?bool = null,
    freshness: []const u8,
    path: []const []const u8,
    table: ?[]const u8 = null,
    evidence_ref: ?usize = null,
    via: ?[]const Hop = null,

    pub fn appendJson(row: ImpactRow, alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), emitted: *usize) !void {
        if (emitted.* != 0) try out.append(alloc, ',');
        try out.print(alloc, "{f}", .{std.json.fmt(row, .{ .emit_null_optional_fields = false })});
        emitted.* += 1;
    }
};

pub const ImpactPage = struct {
    rows: []ImpactRow,
    evidence: []const @import("context_host_wire.zig").ImpactWitness = &.{},
    complete: bool,

    pub fn parse(a: std.mem.Allocator, raw: []const u8) !ImpactPage {
        return @import("antfly-json").parseFromSliceLeaky(ImpactPage, a, raw, .{ .ignore_unknown_fields = true });
    }
};

pub fn appendImpactRow(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), emitted: *usize, table_id: []const u8, doc_key: []const u8, artifact: []const u8, version: u64, current: bool, freshness: []const u8, path: []const []const u8) !void {
    return appendImpactRowWithEvidence(alloc, out, emitted, table_id, doc_key, artifact, version, current, freshness, path, null);
}

fn appendImpactRowWithEvidence(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), emitted: *usize, table_id: []const u8, doc_key: []const u8, artifact: []const u8, version: u64, current: bool, freshness: []const u8, path: []const []const u8, evidence: ?usize) !void {
    const row = ImpactRow{
        .table_id = table_id,
        .key = doc_key,
        .artifact = artifact,
        .version = if (version == 0) null else version,
        .historical = if (version == 0) null else !current,
        .live_candidate = if (version == 0) true else null,
        .freshness = freshness,
        .path = path,
        .evidence_ref = evidence,
    };
    try row.appendJson(alloc, out, emitted);
}

test "impact page preserves escaped keys, full versions and candidate fields across hops" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const key = "people:\x00\"abc\\";
    var out = std.ArrayListUnmanaged(u8).empty;
    var n: usize = 0;
    try out.appendSlice(a, "{\"rows\":[");
    try appendImpactRow(a, &out, &n, "srv:1", key, "summary", std.math.maxInt(u64), false, "current", &.{"summary"});
    try appendImpactRow(a, &out, &n, "srv:1", key, "tags", 0, true, "candidate", &.{ "summary", "tags" });
    try out.appendSlice(a, "],\"new_field\":{},\"complete\":true}");
    const page = try ImpactPage.parse(a, out.items);
    try std.testing.expect(page.complete);
    try std.testing.expectEqual(2, page.rows.len);
    const first = page.rows[0];
    try std.testing.expectEqualStrings(key, first.key);
    try std.testing.expectEqual(std.math.maxInt(u64), first.version.?);
    try std.testing.expect(first.historical.? and first.live_candidate == null and first.via == null);
    var candidate = page.rows[1];
    try std.testing.expect(candidate.version == null and candidate.historical == null and candidate.live_candidate.?);
    candidate.table = "people";
    candidate.via = &.{.{ .table = "teams", .key = "t:1", .artifact = "name" }};
    var response = std.ArrayListUnmanaged(u8).empty;
    n = 0;
    try candidate.appendJson(a, &response, &n);
    try std.testing.expectEqualStrings(
        \\{"table_id":"srv:1","key":"people:\u0000\"abc\\","artifact":"tags","live_candidate":true,"freshness":"candidate","path":["summary","tags"],"table":"people","via":[{"table":"teams","key":"t:1","artifact":"name"}]}
    , response.items);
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
                catalog_mutex: struct {
                    fn lockShared(_: @This()) void {}
                    fn unlockShared(_: @This()) void {}
                } = .{},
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

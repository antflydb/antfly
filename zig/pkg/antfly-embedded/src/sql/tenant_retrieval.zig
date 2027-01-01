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

//! A bounded, snapshot-local index over *authorized* primary evidence.
//! No index, edge, label or document survives a request. There is no
//! catch-up window for deleted evidence or an audience change.
const std = @import("std");
const stable_sort = @import("../common/stable_sort.zig");
const record_reader = @import("antfly-json").records;
const coverage = @import("exact_search.zig").coverage;
const A = std.mem.Allocator;
const Json = std.json.Value;
const String = []const u8;
pub const statement = "SEARCH TENANT $1 ON $2";
pub const index_statement = "SEARCH TENANT INDEX $1 ON $2";
pub const index_limit = 65536;
pub const Publication = struct {
    table_id: u64,
    collection: String,
    generation: u64,
    digest: String,
    tenant_pages: bool = false,
    pub fn validate(self: Publication) !void {
        if (self.table_id == 0 or self.generation == 0 or self.digest.len != 64) return error.Forbidden;
        for (self.digest) |c| if (!std.ascii.isDigit(c) and (c < 'a' or c > 'f')) return error.Forbidden;
        try validKey(self.collection);
    }
    pub fn same(self: Publication, other: Publication) bool {
        return self.tenant_pages == other.tenant_pages and self.table_id == other.table_id and self.generation == other.generation and std.mem.eql(u8, self.collection, other.collection) and std.mem.eql(u8, self.digest, other.digest);
    }
};
pub const row_limit = 4096; // A full extra row is a refusal, never a partial index.
pub const Request = struct {
    vector: []const f64,
    k: u8 = 10,
    text: ?String = null,
    anchor: ?String = null,
    max_depth: u8 = 0,
    exact: bool = false,

    pub fn validate(self: Request) !void {
        if (self.k == 0 or self.k > 100 or self.max_depth > 8 or
            (self.anchor == null) != (self.max_depth == 0)) return error.InvalidSqlParameters;
        if (self.anchor) |key| try validKey(key);
        if (self.text) |text| {
            if (text.len > 4096) return error.InvalidSqlParameters;
            _ = try coverage("", text);
        }
        _ = try norm(self.vector);
    }
};
pub const document_search = @import("tenant_documents.zig");
pub const resolution = @import("tenant_resolution.zig");
pub const Hit = struct {
    aliases: ?[]const String = null,
    entity_id: String,
    label: String,
    score: f64,
    depth: u8,
    evidence: []const String,
    fn before(_: void, x: Hit, y: Hit) bool {
        if (x.score != y.score) return x.score > y.score;
        return std.mem.lessThan(u8, x.entity_id, y.entity_id);
    }
};
pub const Response = struct { hits: []const Hit, candidates: usize, eligible: usize, exact: bool };
const Evidence = struct {
    entity: usize,
    id: String,
    label: String,
    vector: []const f64,
    length: f64,
    lexical: f64 = 0,
    candidate: bool = false,
    ordinal: usize = 0,
    upper: f64 = 0,
};
const Entity = struct {
    winner: bool = false,
    evidence: std.ArrayList(String) = .empty,
    edges: std.ArrayList(String) = .empty,
    depth: ?u8 = null,
    best: ?usize = null,
    score: f64 = -2,
};
fn validKey(key: String) !void {
    if (key.len == 0 or key.len > 256 or std.mem.indexOfScalar(u8, key, 0) != null) return error.InvalidSqlParameters;
}
fn norm(vector: []const f64) !f64 {
    if (vector.len == 0 or vector.len > 1024) return error.InvalidSqlParameters;
    var sum: f64 = 0;
    for (vector) |x| {
        if (!std.math.isFinite(x) or @abs(x) > std.math.floatMax(f32) or (x != 0 and @abs(x) < 1e-45)) return error.InvalidSqlParameters;
        sum += x * x;
    }
    if (sum == 0) return error.InvalidSqlParameters;
    return @sqrt(sum);
}

pub fn angularBuckets(a: A, vector: []const f64) ![4]u8 {
    _ = try norm(vector);
    const index = try Index.init(a, vector.len);
    defer a.free(index.planes);
    return index.hash(vector);
}

// Four independent 8-bit angular LSH tables. Random signed projections
// are deterministic across executions and never depend on hidden rows.
const Index = struct {
    planes: []const u32,
    lists: [4][256]std.ArrayList(usize) = @splat(@splat(.empty)),
    fn init(a: A, dimensions: usize) !Index {
        const planes = try a.alloc(u32, dimensions);
        var rng = std.Random.DefaultPrng.init(0xc32adf2883cb012a);
        for (planes) |*bits| bits.* = rng.random().int(u32);
        return .{ .planes = planes };
    }
    fn hash(self: *const Index, vector: []const f64) [4]u8 {
        var projection: [32]f64 = @splat(0);
        for (vector, self.planes) |x, bits| {
            for (&projection, 0..) |*sum, i| sum.* += if ((bits >> @intCast(i)) & 1 == 1) x else -x;
        }
        var result: [4]u8 = @splat(0);
        for (projection, 0..) |sum, i| {
            if (sum >= 0) result[i / 8] |= @as(u8, 1) << @intCast(i % 8);
        }
        return result;
    }
    fn insert(self: *Index, a: A, vector: []const f64, id: usize) !void {
        for (self.hash(vector), 0..) |bucket, i| try self.lists[i][bucket].append(a, id);
    }
    fn probe(self: *const Index, vector: []const f64, selected: []bool) void {
        for (self.hash(vector), 0..) |bucket, i| {
            // Multi-probe within Hamming radius two. Each posting list
            // is visited at most once per table, regardless of collisions.
            for (0..256) |mask| {
                if (@popCount(@as(u8, @intCast(mask))) > 2) continue;
                for (self.lists[i][bucket ^ mask].items) |id| selected[id] = true;
            }
        }
    }
};

fn less(_: void, x: String, y: String) bool {
    return std.mem.lessThan(u8, x, y);
}

pub fn search(a: A, req: Request, tenant: String, audience: String, rows: []const []const Json, context: anytype) !Response {
    return searchActive(a, req, tenant, audience, &.{}, rows, context);
}

pub fn searchActive(a: A, req: Request, tenant: String, audience: String, withdrawn: []const String, rows: []const []const Json, context: anytype) !Response {
    if (rows.len >= row_limit) return error.SqlProgramLimitExceeded;
    return run(a, req, tenant, audience, withdrawn, rows, null, context);
}

pub const Match = struct { angular: bool = false, text: bool = false };

pub fn run(a: A, req: Request, tenant: String, audience: String, withdrawn: []const String, rows: []const []const Json, matches: ?[]const Match, context: anytype) !Response {
    return runPaged(a, req, tenant, audience, withdrawn, rows, matches, null, context);
}

/// The returned vector need only survive until the next call. Ordinals are
/// increasing even when the caller withdraws evidence in the middle of a page.
pub const Vectors = struct {
    ptr: *anyopaque,
    load: *const fn (*anyopaque, usize) anyerror![]const f64,
};

fn lowerFirst(_: void, a: f64, b: f64) bool {
    return a > b;
}

// Keep the worst retained value at the root. Both the pruning bound
// and the final ranking need only k winners, even for an exact scan.
fn retainBest(comptime T: type, comptime better: fn (void, T, T) bool, heap: []T, used: *usize, item: T) void {
    if (heap.len == 0) return;
    if (used.* < heap.len) {
        var i = used.*;
        used.* += 1;
        while (i > 0) {
            const parent = (i - 1) / 2;
            if (!better({}, heap[parent], item)) break;
            heap[i] = heap[parent];
            i = parent;
        }
        heap[i] = item;
        return;
    }
    if (!better({}, item, heap[0])) return;
    var i: usize = 0;
    while (i * 2 + 1 < heap.len) {
        var child = i * 2 + 1;
        if (child + 1 < heap.len and better({}, heap[child], heap[child + 1])) child += 1;
        if (!better({}, item, heap[child])) break;
        heap[i] = heap[child];
        i = child;
    }
    heap[i] = item;
}

// For each entity keep its greatest lower bound. A contribution can be
// skipped only if its upper bound is strictly below the kth such bound.
// At equality, stable entity and evidence ordering still matter.
fn prune(a: A, rows: []const []const Json, docs: []Evidence, selected: []bool, count: usize, req: Request, length: f64, needed: usize, context: anytype) !?usize {
    if (needed == 0) return 0;
    const lower = try a.alloc(f64, count);
    @memset(lower, -std.math.inf(f64));
    var absolute: f64 = 0;
    for (req.vector) |x| absolute += @abs(x);
    // Unit-vector coordinates are rounded to nearest multiples of 1/127.
    // Include slack for the floating-point sums and normalization.
    const radius = absolute / length / 254 + 1e-9;
    const decoder = std.base64.standard.Decoder;
    var codes: [1024]u8 = undefined;
    var candidates: usize = 0;
    for (docs, selected) |*doc, take| {
        if (!take) continue;
        try context.ensureActive();
        const encoded = rows[doc.ordinal][5].string;
        const n = decoder.calcSizeForSlice(encoded) catch return error.Forbidden;
        if (n != req.vector.len) return error.Forbidden;
        decoder.decode(codes[0..n], encoded) catch return error.Forbidden;
        var dot: f64 = 0;
        for (codes[0..n], req.vector) |code, x| {
            if (code == 0) return error.Forbidden;
            dot += (@as(f64, @floatFromInt(code)) - 128) * x;
        }
        const estimate = dot / (127 * length) + doc.lexical;
        doc.upper = estimate + radius;
        const best = &lower[doc.entity];
        if (best.* == -std.math.inf(f64)) candidates += 1;
        best.* = @max(best.*, estimate - radius);
    }
    if (candidates < needed) return null;
    const bounds = try a.alloc(f64, needed);
    var used: usize = 0;
    for (lower) |bound| retainBest(f64, lowerFirst, bounds, &used, bound);
    const cutoff = bounds[0];
    for (docs, selected) |doc, *take| if (doc.upper < cutoff) {
        take.* = false;
    };
    return candidates;
}

pub fn runPaged(a: A, req: Request, tenant: String, audience: String, withdrawn: []const String, rows: []const []const Json, matches: ?[]const Match, vectors: ?Vectors, context: anytype) !Response {
    try req.validate();
    if (vectors != null and matches == null) return error.InvalidSqlParameters;
    if (matches) |mask| {
        if (mask.len != rows.len or rows.len > index_limit) return error.SqlProgramLimitExceeded;
    } else if (rows.len >= row_limit) return error.SqlProgramLimitExceeded;
    if (tenant.len == 0 or audience.len == 0) return error.Forbidden;
    var names: std.StringHashMapUnmanaged(usize) = .empty;
    var evidence_ids: std.StringHashMapUnmanaged(void) = .empty;
    const nodes = try a.alloc(Entity, rows.len);
    @memset(nodes, .{});
    const keys = try a.alloc(String, rows.len);
    const storage = try a.alloc(Evidence, rows.len);
    var n: usize = 0;
    var revoked: std.StringHashMapUnmanaged(void) = .empty;
    for (withdrawn) |id| try revoked.put(a, id, {});
    var edge_count: usize = 0;
    for (rows, 0..) |row, ordinal| {
        try context.ensureActive();
        if (row.len != 7) return error.InvalidSqlBackendResponse;
        for (row) |v| if (v != .string) return error.InvalidSqlParameters;
        if (!std.mem.eql(u8, row[0].string, tenant) or !std.mem.eql(u8, row[1].string, audience)) return error.Forbidden;
        const id = row[2].string;
        if (revoked.contains(id)) continue;
        const doc = &storage[n];
        n += 1;
        const key = row[3].string;
        try validKey(id);
        try validKey(key);
        if ((try evidence_ids.getOrPut(a, id)).found_existing) return error.InvalidSqlParameters;
        const entry = try names.getOrPut(a, key);
        if (!entry.found_existing) {
            entry.value_ptr.* = names.count() - 1;
            keys[entry.value_ptr.*] = key;
        }
        const entity = entry.value_ptr.*;
        if (row[4].string.len > 4096 or row[5].string.len > 32768 or row[6].string.len > 32768) return error.SqlProgramLimitExceeded;
        const vector: []const f64 = if (vectors != null) &.{} else record_reader.parseFromSliceLeaky([]const f64, a, row[5].string, .{}) catch return error.InvalidSqlParameters;
        if (vectors == null and vector.len != req.vector.len) return error.InvalidSqlParameters;
        const neighbors = record_reader.parseFromSliceLeaky([]const String, a, row[6].string, .{}) catch return error.InvalidSqlParameters;
        edge_count += neighbors.len;
        if (neighbors.len > 128 or edge_count > @as(usize, if (matches != null) 262144 else 32768)) return error.SqlProgramLimitExceeded;
        for (neighbors) |target| try validKey(target);
        if (req.anchor != null) try nodes[entity].edges.appendSlice(a, neighbors);
        doc.* = .{ .entity = entity, .id = id, .label = row[4].string, .ordinal = ordinal, .vector = vector, .length = if (vectors == null) try norm(vector) else 0 };
        if (matches) |mask| {
            doc.candidate = mask[ordinal].angular or mask[ordinal].text;
            if (req.text) |text| {
                if (req.exact or mask[ordinal].text) doc.lexical = try coverage(doc.label, text);
            }
        }
    }
    const documents = storage[0..n];
    const count = names.count();
    if (req.anchor) |anchor| {
        const queue = try a.alloc(usize, count);
        var end: usize = 0;
        if (names.get(anchor)) |root| {
            nodes[root].depth = 0;
            queue[0] = root;
            end = 1;
        }
        var i: usize = 0;
        while (i < end) : (i += 1) {
            try context.ensureActive();
            const node = nodes[queue[i]];
            if (node.depth.? == req.max_depth) continue;
            for (node.edges.items) |target| {
                // A hidden node is indistinguishable from an absent one.
                const next = names.get(target) orelse continue;
                if (nodes[next].depth != null) continue;
                nodes[next].depth = node.depth.? + 1;
                queue[end] = next;
                end += 1;
            }
        }
    } else {
        for (nodes[0..count]) |*node| node.depth = 0;
    }
    var eligible: usize = 0;
    for (nodes[0..count]) |node| {
        if (node.depth != null and (req.anchor == null or node.depth.? != 0)) eligible += 1;
    }
    const selected = try a.alloc(bool, documents.len);
    @memset(selected, req.exact);
    var index = if (!req.exact and matches == null) try Index.init(a, req.vector.len) else null;
    for (documents, 0..) |*doc, i| {
        try context.ensureActive();
        const depth = nodes[doc.entity].depth orelse continue;
        if (req.anchor != null and depth == 0) continue;
        if (matches != null) {
            selected[i] = req.exact or doc.candidate;
            continue;
        }
        if (req.text) |text| {
            // Union every lexical match with the angular candidates. As in
            // SQL term_coverage, no hidden document affects these weights.
            doc.lexical = try coverage(doc.label, text);
            if (doc.lexical > 0) selected[i] = true;
        }
        if (index) |*postings| try postings.insert(a, doc.vector, i);
    }
    if (index) |*postings| postings.probe(req.vector, selected);
    const length = try norm(req.vector);
    var exact = req.exact;
    var potential: ?usize = null;
    if (vectors != null and !exact) {
        potential = try prune(a, rows, documents, selected, count, req, length, @min(eligible, req.k), context);
        if (potential == null) exact = true;
    }
    var candidates: usize = 0;
    while (true) {
        candidates = 0;
        for (documents, 0..) |doc, i| {
            if (!exact and !selected[i]) continue;
            try context.ensureActive();
            const node = &nodes[doc.entity];
            const depth = node.depth orelse continue;
            if (req.anchor != null and depth == 0) continue;
            const vector = if (vectors) |reader| try reader.load(reader.ptr, doc.ordinal) else doc.vector;
            if (vector.len != req.vector.len) return error.InvalidSqlParameters;
            const magnitude = if (vectors != null) try norm(vector) else doc.length;
            var dot: f64 = 0;
            for (req.vector, vector) |x, y| dot += x * y;
            const score = std.math.clamp(dot / (length * magnitude), -1, 1) + doc.lexical;
            if (node.best == null) candidates += 1;
            if (node.best == null or score > node.score or (score == node.score and less({}, doc.id, documents[node.best.?].id))) {
                node.score = score;
                node.best = i;
            }
        }
        if (exact or candidates >= @min(eligible, req.k)) break;
        // A paged reader cannot rewind. A valid set of bounds guarantees
        // at least k survivors or selects the full scan before the first load.
        if (vectors != null) return error.Forbidden;
        exact = true;
        for (nodes[0..count]) |*node| node.best = null;
    }
    const heap = try a.alloc(Hit, @min(eligible, req.k));
    var used: usize = 0;
    for (nodes[0..count], keys[0..count]) |node, key| {
        const best = node.best orelse continue;
        retainBest(Hit, Hit.before, heap, &used, .{ .entity_id = key, .label = documents[best].label, .score = node.score, .depth = node.depth.?, .evidence = &.{} });
    }
    // Retain all visible support for each winner, including non-candidates.
    // Avoid allocating and sorting provenance for every losing entity.
    const hits = heap[0..used];
    for (hits) |hit| nodes[names.get(hit.entity_id).?].winner = true;
    for (documents) |doc| {
        const node = &nodes[doc.entity];
        if (node.winner) try node.evidence.append(a, doc.id);
    }
    for (hits) |*hit| {
        const ids = nodes[names.get(hit.entity_id).?].evidence.items;
        stable_sort.sort(String, ids, {}, less);
        hit.evidence = ids;
    }
    stable_sort.sort(Hit, hits, {}, Hit.before);
    return .{ .hits = hits, .eligible = eligible, .candidates = potential orelse candidates, .exact = exact };
}

const TestContext = struct {
    fn ensureActive(_: @This()) !void {}
};
test "search builds angular postings only for visible reachable entities and retracts evidence independently" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const rows = try std.json.parseFromSliceLeaky([]const []const Json, a,
        \\[["a","red","r","root","Root","[1,0]","[\"hidden\",\"x\"]"],
        \\ ["a","red","x2","x","Support","[0,1]","[\"root\"]"],
        \\ ["a","red","x1","x","John Smith","[1,0]","[]"],
        \\ ["a","red","y1","y","Unreachable","[1,0]","[]"]]
    , .{});
    const req: Request = .{ .vector = &.{ 1, 0 }, .k = 1, .anchor = "root", .max_depth = 4 };
    const ctx = TestContext{};
    const found = try search(a, req, "a", "red", rows, ctx);
    try std.testing.expect(!found.exact);
    try std.testing.expectEqual(@as(usize, 1), found.eligible);
    try std.testing.expectEqualStrings("John Smith", found.hits[0].label);
    try std.testing.expectEqual(@as(usize, 2), found.hits[0].evidence.len);
    try std.testing.expectEqualStrings("x1", found.hits[0].evidence[0]);
    var hybrid = req;
    hybrid.text = "smith";
    const ranked = try search(a, hybrid, "a", "red", rows, ctx);
    try std.testing.expectEqual(@as(f64, 2), ranked.hits[0].score);
    hybrid.text = " ";
    try std.testing.expectError(error.InvalidSqlParameters, hybrid.validate());
    const after = try searchActive(a, req, "a", "red", &.{"x1"}, rows, ctx);
    const detached = try searchActive(a, req, "a", "red", &.{"r"}, rows, ctx);
    try std.testing.expectEqual(@as(usize, 0), detached.eligible);
    try std.testing.expectEqual(@as(usize, 0), detached.hits.len);
    try std.testing.expectEqualStrings("Support", after.hits[0].label);
    try std.testing.expectEqual(@as(usize, 1), after.hits[0].evidence.len);
    try std.testing.expectError(error.Forbidden, search(a, req, "b", "red", rows, ctx));
    try std.testing.expectError(error.Forbidden, search(a, req, "a", "blue", rows, ctx));
    var missing = req;
    missing.anchor = "hidden";
    try std.testing.expectEqual(@as(usize, 0), (try search(a, missing, "a", "red", rows, ctx)).hits.len);
    var invalid = req;
    invalid.vector = &.{ 0, 0 };
    try std.testing.expectError(error.InvalidSqlParameters, invalid.validate());
}

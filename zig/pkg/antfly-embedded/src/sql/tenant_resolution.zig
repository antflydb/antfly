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

//! Resolve only admitted mentions. A denied spelling cannot supply a
//! grouping key, an alias, a relationship endpoint or a tie breaker.
const std = @import("std");
const stable_sort = @import("../common/stable_sort.zig");
const record_reader = @import("antfly-json").records;
const A = std.mem.Allocator;
const S = []const u8;
const Json = std.json.Value;
pub const Permission = struct {
    mode: S = "",
    public: bool = false,
    readers: ?[]const S = null,

    pub fn permits(self: Permission, principal: S) bool {
        if (self.mode.len != 0) return false;
        if (self.public) return true;
        for (self.readers orelse return false) |r| if (std.mem.eql(u8, r, principal)) return true;
        return false;
    }
};

const Record = struct {
    source_id: S,
    source: struct { id: S, revision: S },
    permissions: Permission,
    knowledge_permissions: Json = .{ .number_string = "" },
};
/// A primary record can contain many mentions. Decode it once for the
/// authenticated credential, retaining only its permitted local IDs.
pub const RecordAccess = struct {
    version: u64 = 0,
    revision: S = "",
    explicit: bool = false,
    mentions: std.StringHashMapUnmanaged(void) = .empty,

    pub fn parse(a: A, tmp: A, raw: S, version: u64, id: S, principal: S) !RecordAccess {
        const r = record_reader.parseFromSliceLeaky(Record, tmp, raw, .{ .ignore_unknown_fields = true }) catch return error.Forbidden;
        if (!std.mem.eql(u8, r.source_id, id) or !std.mem.eql(u8, r.source.id, id) or !r.permissions.permits(principal)) return .{};
        var check: RecordAccess = .{ .version = version, .revision = try a.dupe(u8, r.source.revision) };
        switch (r.knowledge_permissions) {
            .number_string => |v| if (v.len != 0) return error.Forbidden,
            .null => check.explicit = true,
            .object => |map| {
                check.explicit = true;
                var it = map.iterator();
                while (it.next()) |entry| {
                    const permission = record_reader.parseFromValueLeaky(Permission, tmp, entry.value_ptr.*, .{}) catch return error.Forbidden;
                    if (permission.permits(principal)) try check.mentions.put(a, try a.dupe(u8, entry.key_ptr.*), {});
                }
            },
            else => return error.Forbidden,
        }
        return check;
    }

    pub fn allows(self: *const RecordAccess, revision: S, local_id: S, explicit: bool) bool {
        if (self.version == 0 or !std.mem.eql(u8, self.revision, revision)) return false;
        return if (self.explicit) self.mentions.contains(local_id) else !explicit;
    }
};

pub fn recheckVersion(observed: u64, current: u64) !void {
    if (observed == 0 or observed != current) return error.Forbidden;
}

const Name = struct {
    key: S,
    label: S,
    support: usize = 1,
    canonical: ?usize = null,
    fn preferred(_: void, l: Name, r: Name) bool {
        if (l.support != r.support) return l.support > r.support;
        return std.mem.lessThan(u8, l.key, r.key);
    }
};

const Code = struct { hash: u64, at: u8 };
fn code(value: S, at: u8) Code {
    return .{ .hash = std.hash.Wyhash.hash(0, value), .at = at };
}

fn stem(key: S) usize {
    return (std.mem.lastIndexOfScalar(u8, key, '/') orelse return key.len) + 1;
}

// Collision checks also guard against dropping a character from the
// namespace or type and against joining transitive spelling chains.
fn near(left: S, right: S) bool {
    const p = stem(left);
    if (p == 0 or p != stem(right) or !std.mem.eql(u8, left[0..p], right[0..p])) return false;
    const a = if (left.len <= right.len) left[p..] else right[p..];
    const b = if (left.len <= right.len) right[p..] else left[p..];
    if (a.len < 5 or b.len > a.len + 1 or b.len > 64) return false;
    var i: usize = 0;
    while (i < a.len and a[i] == b[i]) i += 1;
    if (i == a.len) return true;
    return std.mem.eql(u8, a[i + @as(usize, @intFromBool(a.len == b.len)) ..], b[i + 1 ..]);
}
fn consider(names: []Name, idx: usize, best: *usize, maybe: ?usize) void {
    const other = maybe orelse return;
    if (other >= best.* or names[other].canonical != other) return;
    if (near(names[idx].key, names[other].key)) best.* = other;
}

pub fn queryBits(vector: []const f64) u32 {
    var sums: [32]f64 = @splat(0);
    for (vector, 1..) |x, n| {
        var v: u32 = @as(u32, @intCast(n)) *% 0x9e3779b9;
        v = (v ^ (v >> 16)) *% 0x85ebca6b;
        v = (v ^ (v >> 13)) *% 0xc2b2ae35;
        v ^= v >> 16;
        for (&sums, 0..) |*sum, bit| sum.* += if ((v >> @intCast(bit)) & 1 == 1) x else -x;
    }
    var bits: u32 = 0;
    for (sums, 0..) |s, i| if (s >= 0) {
        bits |= @as(u32, 1) << @intCast(i);
    };
    return bits;
}

// Stack program over four dimensionless features. Compile a published
// program once per request. No lookup, jump, allocation or host callbacks
// can be requested by an instruction.
pub const ScoreProgram = struct {
    const Op = enum { cosine, prefix, length, support, literal, add, sub, mul, min, max, ge, choose };
    const Instruction = struct { op: Op, value: u16 = 0 };
    code: [64]Instruction = undefined,
    len: usize = 0,

    pub fn compile(source: S) !ScoreProgram {
        if (source.len > 256) return error.Forbidden;
        var result: ScoreProgram = .{};
        if (source.len == 0) return result;
        var stack: usize = 0;
        var parts = std.mem.splitScalar(u8, source, ' ');
        while (parts.next()) |part| {
            if (part.len == 0 or result.len == result.code.len) return error.Forbidden;
            var inst: Instruction = undefined;
            if (std.ascii.isDigit(part[0])) {
                if (part.len > 4 or (part.len > 1 and part[0] == '0')) return error.Forbidden;
                for (part) |digit| if (!std.ascii.isDigit(digit)) return error.Forbidden;
                inst = .{ .op = .literal, .value = std.fmt.parseInt(u16, part, 10) catch return error.Forbidden };
                if (inst.value > 1000) return error.Forbidden;
            } else {
                const op = std.meta.stringToEnum(Op, part) orelse return error.Forbidden;
                if (op == .literal) return error.Forbidden;
                inst = .{ .op = op };
            }
            const arity: usize = switch (inst.op) {
                .cosine, .prefix, .length, .support, .literal => 0,
                .choose => 3,
                else => 2,
            };
            if (stack < arity) return error.Forbidden;
            stack = stack - arity + 1;
            if (stack > 16) return error.Forbidden;
            result.code[result.len] = inst;
            result.len += 1;
        }
        if (stack != 1) return error.Forbidden;
        return result;
    }

    fn ratio(x: usize, y: usize) f64 {
        return @as(f64, @floatFromInt(@min(x, y))) / @as(f64, @floatFromInt(@max(x, y)));
    }

    fn run(self: *const ScoreProgram, cosine: f64, prefix: f64, length: f64, support: f64) f64 {
        var values: [16]f64 = undefined;
        var n: usize = 0;
        for (self.code[0..self.len]) |inst| {
            const value: f64 = switch (inst.op) {
                .cosine => cosine,
                .prefix => prefix,
                .length => length,
                .support => support,
                .literal => @as(f64, @floatFromInt(inst.value)) / 1000,
                .choose => blk: {
                    n -= 3;
                    break :blk if (values[n] > 0) values[n + 1] else values[n + 2];
                },
                else => blk: {
                    n -= 2;
                    const x = values[n];
                    const y = values[n + 1];
                    break :blk switch (inst.op) {
                        .add => x + y,
                        .sub => x - y,
                        .mul => x * y,
                        .min => @min(x, y),
                        .max => @max(x, y),
                        .ge => if (x >= y) @as(f64, 1) else 0,
                        else => unreachable,
                    };
                },
            };
            values[n] = std.math.clamp(value, -1.0, 1.0);
            n += 1;
        }
        return values[0] * 1000;
    }
};

// Four 8-bit locality-sensitive hash bands per type. Keep the first
// 32 elected names in each band, ordered by visible support then key.
// Buckets and representatives exist only for the duration of this read.
const CandidateIndex = struct {
    const Band = struct { scope: u64, code: u16 };
    const Node = struct { key: S, index: usize, codes: S, norm: f64, next: ?usize };
    const Bucket = struct { head: ?usize = null, count: usize = 0 };
    bands: std.AutoHashMapUnmanaged(Band, Bucket) = .empty,
    nodes: std.ArrayList(Node) = .empty,
    remaining: usize = 256 * 1024 * 1024,
    program: *const ScoreProgram,

    fn elect(self: *CandidateIndex, a: A, names: []const Name, i: usize, encoded: S, d: usize, minimum: u16, weight: u16) !usize {
        const key = names[i].key;
        const p = stem(key);
        if (p == key.len) return error.Forbidden;
        const decoder = std.base64.standard.Decoder;
        if ((decoder.calcSizeForSlice(encoded) catch return error.Forbidden) != d) return error.Forbidden;
        var buffer: [1024]u8 = undefined;
        const codes = buffer[0..d];
        decoder.decode(codes, encoded) catch return error.Forbidden;
        var values: [1024]f64 = undefined;
        var norm: f64 = 0;
        for (codes, values[0..d]) |byte, *x| {
            if (byte == 0) return error.Forbidden;
            x.* = @as(f64, @floatFromInt(byte)) - 128;
            norm += x.* * x.*;
        }
        if (norm == 0) return i;
        const bits = queryBits(values[0..d]);
        const scope = std.hash.Wyhash.hash(0, key[0..p]);
        var keys: [4]Band = undefined;
        var best = i;
        var high: f64 = @floatFromInt(minimum);
        var seen: [128]usize = undefined;
        var count: usize = 0;
        for (&keys, 0..) |*band, k| {
            band.* = .{ .scope = scope, .code = @intCast(k * 256 + ((bits >> @intCast(k * 8)) & 255)) };
            var next = (self.bands.get(band.*) orelse continue).head;
            while (next) |n| {
                const node = self.nodes.items[n];
                next = node.next;
                if (stem(node.key) != p or !std.mem.eql(u8, key[0..p], node.key[0..p]) or std.mem.indexOfScalar(usize, seen[0..count], node.index) != null) continue;
                seen[count] = node.index;
                count += 1;
                const cost = d + self.program.len;
                if (self.remaining < cost) return error.SqlProgramLimitExceeded;
                self.remaining -= cost;
                var dot: f64 = 0;
                for (values[0..d], node.codes) |x, y| dot += x * (@as(f64, @floatFromInt(y)) - 128);
                const cosine = dot / @sqrt(norm * node.norm);
                const prefix = std.mem.indexOfDiff(u8, key[p..], node.key[p..]) orelse key.len - p;
                const lexical = @as(f64, @floatFromInt(prefix)) / @as(f64, @floatFromInt(@max(key.len, node.key.len) - p));
                const score = if (self.program.len != 0) self.program.run(cosine, lexical, ScoreProgram.ratio(key.len - p, node.key.len - p), ScoreProgram.ratio(names[i].support, names[node.index].support)) else @as(f64, @floatFromInt(1000 - weight)) * cosine + @as(f64, @floatFromInt(weight)) * lexical;
                if (score > high or (score == high and node.index < best)) {
                    best = node.index;
                    high = score;
                }
            }
        }
        if (best != i) return best;
        var owned: ?S = null;
        for (keys) |band| {
            const entry = try self.bands.getOrPut(a, band);
            if (!entry.found_existing) entry.value_ptr.* = .{};
            const bucket = entry.value_ptr;
            if (bucket.count == 32) continue;
            if (owned == null) owned = try a.dupe(u8, codes);
            try self.nodes.append(a, .{ .key = key, .index = i, .codes = owned.?, .norm = norm, .next = bucket.head });
            bucket.head = self.nodes.items.len - 1;
            bucket.count += 1;
        }
        return i;
    }
};

pub const Resolution = struct {
    names: []Name,
    by_key: std.StringHashMapUnmanaged(usize),

    /// Resolve only the active slice, after both local and external ACLs.
    /// A directive names evidence on each side, never just an entity.
    pub fn refine(self: Resolution, scratch: A, rows: []const []const Json, links: []const S, dimensions: usize, minimum: u16, weight: u16, ctx: anytype) !void {
        return self.refineWith(scratch, rows, links, dimensions, minimum, weight, "", ctx);
    }

    pub fn refineWith(self: Resolution, scratch: A, rows: []const []const Json, links: []const S, dimensions: usize, minimum: u16, weight: u16, source: S, ctx: anytype) !void {
        const program = try ScoreProgram.compile(source);
        if (program.len != 0 and (weight != 0 or minimum == 0)) return error.Forbidden;
        if (rows.len != links.len or minimum > 1000 or weight > 1000 or (minimum == 0 and weight != 0)) return error.Forbidden;
        var arena = std.heap.ArenaAllocator.init(scratch);
        defer arena.deinit();
        const a = arena.allocator();
        var ids: std.StringHashMapUnmanaged(usize) = .empty;
        const decisions = try a.alloc(?usize, self.names.len);
        @memset(decisions, null);
        const representatives = try a.alloc(?usize, self.names.len);
        @memset(representatives, null);
        for (rows, 0..) |row, i| {
            try ctx.ensureActive();
            const index = self.by_key.get(row[3].string) orelse return error.Forbidden;
            const entry = try ids.getOrPut(a, row[2].string);
            if (entry.found_existing) return error.Forbidden;
            entry.value_ptr.* = index;
            const old = representatives[index];
            if (old == null or std.mem.lessThan(u8, row[2].string, rows[old.?][2].string)) representatives[index] = i;
        }
        for (rows, links) |row, id| {
            if (id.len == 0) continue;
            const to = ids.get(id) orelse continue;
            const from = ids.get(row[2].string).?;
            const src = self.names[from].key;
            const dst = self.names[to].key;
            if (from == to or stem(src) == src.len or stem(dst) == dst.len or !std.mem.eql(u8, src[0..stem(src)], dst[0..stem(dst)]) or
                (decisions[from] orelse to) != to or (decisions[to] orelse to) != to) return error.Forbidden;
            decisions[from] = to;
            decisions[to] = to;
        }
        if (minimum != 0) {
            if (dimensions == 0 or dimensions > 1024) return error.Forbidden;
            var index: CandidateIndex = .{ .program = &program };
            for (self.names, 0..) |name, i| {
                if (decisions[i] != null or name.canonical != i) continue;
                try ctx.ensureActive();
                const row = rows[representatives[i].?];
                decisions[i] = try index.elect(a, self.names, i, row[5].string, dimensions, minimum, weight);
            }
        }
        for (self.names, 0..) |*name, i| {
            const root = name.canonical.?;
            name.canonical = decisions[i] orelse decisions[root] orelse root;
        }
    }

    pub fn key(self: Resolution, original: S) S {
        const i = self.by_key.get(original) orelse return original;
        return self.names[self.names[i].canonical.?].key;
    }
    pub fn label(self: Resolution, canonical: S) S {
        return self.names[self.by_key.get(canonical).?].label;
    }
};

pub fn resolve(a: A, scratch: A, rows: []const []const Json, fuzzy: bool, ctx: anytype) !Resolution {
    return resolveWithin(a, scratch, rows, @intFromBool(fuzzy), ctx);
}

// For larger distances, walk a trie of elected spellings with a banded
// Levenshtein row per depth. A subtree can be pruned as soon as no prefix
// can match within the radius. Never enumerate all possible misspellings.
const Trie = struct {
    const Node = struct {
        child: u32 = 0,
        next: u32 = 0,
        winner: u32 = std.math.maxInt(u32),
        letter: u8 = 0,
    };
    roots: std.StringHashMapUnmanaged(u32) = .empty,
    nodes: std.ArrayList(Node) = .empty,
    visited: usize = 0,

    fn append(t: *Trie, a: A, node: Node) !u32 {
        try t.nodes.append(a, node);
        return @intCast(t.nodes.items.len - 1);
    }

    fn insert(t: *Trie, a: A, root: u32, name: S, i: usize) !void {
        var parent = root;
        for (name) |c| {
            const head = t.nodes.items[parent].child;
            var child = head;
            while (child != 0 and t.nodes.items[child].letter != c) child = t.nodes.items[child].next;
            if (child == 0) {
                child = try t.append(a, .{ .letter = c, .next = head });
                t.nodes.items[parent].child = child;
            }
            parent = child;
        }
        t.nodes.items[parent].winner = @intCast(i);
    }

    const Matrix = [65][65]u8;
    fn visit(t: *Trie, id: u32, query: S, d: u8, depth: usize, cost: *Matrix, best: *usize, ctx: anytype) anyerror!void {
        var child = t.nodes.items[id].child;
        const prev = &cost[depth - 1];
        const lo = @max(1, depth -| d);
        const hi = @min(query.len, depth + d);
        if (lo > hi or child == 0) return;
        const row = &cost[depth];
        row[lo - 1] = if (lo == 1) @intCast(depth) else d + 1;
        if (hi < query.len) row[hi + 1] = d + 1;
        while (child != 0 and best.* != 0) {
            t.visited += 1;
            if (t.visited % 4096 == 0) {
                try ctx.ensureActive();
                if (t.visited > 32 * 1024 * 1024) return error.SqlProgramLimitExceeded;
            }
            const node = t.nodes.items[child];
            var minimum: u8 = d + 1;
            for (lo..hi + 1) |j| {
                row[j] = @min(prev[j] + 1, row[j - 1] + 1, prev[j - 1] + @as(u8, @intFromBool(query[j - 1] != node.letter)));
                minimum = @min(minimum, row[j]);
            }
            if (minimum <= d) {
                if (hi == query.len and row[hi] <= d) best.* = @min(best.*, node.winner);
                if (node.child != 0) try t.visit(child, query, d, depth + 1, cost, best, ctx);
            }
            child = node.next;
        }
    }

    fn group(t: *Trie, a: A, names: []Name, d: u8, ctx: anytype) !void {
        defer t.nodes.deinit(a);
        defer t.roots.deinit(a);
        var cost: Matrix = undefined;
        for (&cost[0], 0..) |*cell, j| cell.* = @intCast(j);
        for (names, 0..) |*n, i| {
            try ctx.ensureActive();
            n.canonical = i;
            const p = stem(n.key);
            const slug = n.key[p..];
            if (slug.len < 5 or slug.len > 64) continue;
            const root = try t.roots.getOrPut(a, n.key[0..p]);
            if (!root.found_existing) root.value_ptr.* = try t.append(a, .{});
            var best = i;
            try t.visit(root.value_ptr.*, slug, d, 1, &cost, &best, ctx);
            n.canonical = best;
            if (best == i) try t.insert(a, root.value_ptr.*, slug, i);
        }
    }
};

pub fn resolveWithin(a: A, scratch: A, rows: []const []const Json, edits: u8, ctx: anytype) !Resolution {
    if (edits > 4) return error.Forbidden;
    const storage = try a.alloc(Name, rows.len);
    var by_key: std.StringHashMapUnmanaged(usize) = .empty;
    for (rows) |row| {
        const key = row[3].string;
        const label = row[4].string;
        if (key.len == 0 or key.len > 256 or label.len > 4096) return error.Forbidden;
        const entry = try by_key.getOrPut(a, key);
        if (entry.found_existing) {
            const n = &storage[entry.value_ptr.*];
            n.support += 1;
            if (std.mem.lessThan(u8, label, n.label)) n.label = label;
        } else {
            entry.value_ptr.* = by_key.count() - 1;
            storage[entry.value_ptr.*] = .{ .key = key, .label = label };
        }
    }
    const names = storage[0..by_key.count()];
    stable_sort.sort(Name, names, {}, Name.preferred);
    for (names, 0..) |n, i| by_key.getPtr(n.key).?.* = i;
    if (edits > 1) {
        var trie: Trie = .{};
        try trie.group(scratch, names, edits, ctx);
        return .{ .names = names, .by_key = by_key };
    }
    // Index full names with one character omitted. At each position a
    // substitution shares the same omission. A deletion matches an exact
    // name. Only an elected representative may attract another name.
    var signatures: std.AutoHashMapUnmanaged(Code, usize) = .empty;
    defer signatures.deinit(scratch);
    for (names, 0..) |*n, i| {
        try ctx.ensureActive();
        const k = n.key;
        const start = stem(k);
        const len = k.len - start;
        n.canonical = i;
        if (edits == 0 or len < 5 or len > 64) continue;
        var best = i;
        consider(names, i, &best, signatures.get(code(k, 0)));
        var buffer: [256]u8 = undefined;
        var codes: [128]Code = undefined;
        for (start..k.len, 0..) |pos, j| {
            @memcpy(buffer[0..pos], k[0..pos]);
            @memcpy(buffer[pos .. k.len - 1], k[pos + 1 ..]);
            const shorter = buffer[0 .. k.len - 1];
            codes[2 * j] = code(shorter, 0);
            codes[2 * j + 1] = code(shorter, @intCast(j + 1));
            consider(names, i, &best, by_key.get(shorter));
            consider(names, i, &best, signatures.get(codes[2 * j + 1]));
        }
        n.canonical = best;
        if (best == i) for (codes[0 .. 2 * len]) |sig| {
            const item = try signatures.getOrPut(scratch, sig);
            if (!item.found_existing) item.value_ptr.* = i;
        };
    }
    return .{ .names = names, .by_key = by_key };
}

test "visible spellings elect a representative without bridging other kinds or hidden keys" {
    const Ctx = struct {
        pub fn ensureActive(_: @This()) !void {}
    };
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const rows = try std.json.parseFromSliceLeaky([]const []const Json, a,
        \\[["t","a","a","p/alice","Alice"],["t","a","b","p/alice","ALICE"],["t","a","c","p/alyce","Alyce"],["t","a","d","p/alcce","Alcce"],["t","a","e","org/alice","Alice"],["t","a","f","p/allice","Allice"],["t","a","g","p/alyne","Alyne"]]
    , .{});
    const r = try resolve(a, std.testing.allocator, rows, true, Ctx{});
    try std.testing.expectEqualStrings("p/alice", r.key("p/alyce"));
    try std.testing.expectEqualStrings("p/alice", r.key("p/allice"));
    try std.testing.expectEqualStrings("p/alyne", r.key("p/alyne"));
    try std.testing.expectEqualStrings("org/alice", r.key("org/alice"));
    try std.testing.expectEqualStrings("ALICE", r.label("p/alice"));
    const restricted = try resolve(a, std.testing.allocator, rows[2..], true, Ctx{});
    try std.testing.expect(!std.mem.eql(u8, "p/alice", restricted.key("p/alyce")));
    const exact = try resolve(a, std.testing.allocator, rows, false, Ctx{});
    try std.testing.expectEqualStrings("p/alyce", exact.key("p/alyce"));
}

test "record requires matching local permissions and the same owner revision" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const header =
        \\{"source_id":"s","source":{"id":"s","revision":"r"},"permissions":{"readers":["reader"]}
    ;
    const direct = try RecordAccess.parse(a, a, header ++ "}", 42, "s", "reader");
    try std.testing.expect(direct.allows("r", "a", false));
    try std.testing.expect(!direct.allows("r", "a", true));
    try std.testing.expect(!direct.allows("r2", "a", false));
    inline for (.{ "null", "{}", "{\"a\":{\"readers\":[\"other\"]}}" }) |acl| {
        const denied = try RecordAccess.parse(a, a, header ++ ",\"knowledge_permissions\":" ++ acl ++ "}", 42, "s", "reader");
        try std.testing.expect(!denied.allows("r", "a", false));
    }
    const public = header ++ ",\"knowledge_permissions\":{\"a\":{\"public\":true}}}";
    try std.testing.expect(!(try RecordAccess.parse(a, a, public, 42, "s", "other")).allows("r", "a", true));
    try std.testing.expect(!(try RecordAccess.parse(a, a, public, 42, "other", "reader")).allows("r", "a", true));
    try std.testing.expectError(error.Forbidden, RecordAccess.parse(a, a, header ++ ",\"knowledge_permissions\":1}", 42, "s", "reader"));
}

test "indexed candidates agree with exhaustive representative selection at each edit distance" {
    const Ctx = struct {
        pub fn ensureActive(_: @This()) !void {}
    };
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const rows = try a.alloc([]const Json, 1000);
    var rng = std.Random.DefaultPrng.init(0xabc12);
    const random = rng.random();
    for (rows) |*row| {
        const key = try a.alloc(u8, 7 + random.uintLessThan(usize, 3));
        key[0] = if (random.boolean()) 'p' else 'o';
        key[1] = '/';
        for (key[2..]) |*c| c.* = 'a' + random.uintLessThan(u8, 3);
        const cells = try a.alloc(Json, 5);
        @memset(cells, .{ .string = key });
        row.* = cells;
    }
    for (1..5) |distance| {
        const result = try resolveWithin(a, std.testing.allocator, rows, @intCast(distance), Ctx{});
        for (result.names, 0..) |n, i| {
            var best = i;
            for (result.names[0..i], 0..) |other, j| {
                if (other.canonical == j and n.key[0] == other.key[0] and editOracle(n.key[2..], other.key[2..]) <= distance) {
                    best = j;
                    break;
                }
            }
            try std.testing.expectEqual(best, n.canonical.?);
        }
    }
}

fn editOracle(l: S, r: S) usize {
    var cost: [65]usize = undefined;
    for (0..r.len + 1) |i| cost[i] = i;
    for (l, 1..) |c, i| {
        var diag = cost[0];
        cost[0] = i;
        for (r, 1..) |other, j| {
            const previous = cost[j];
            cost[j] = @min(cost[j - 1] + 1, previous + 1, diag + @as(usize, @intFromBool(c != other)));
            diag = previous;
        }
    }
    return cost[r.len];
}

test "curation needs both specific visible contributions and semantic candidates stay type-local" {
    const Ctx = struct {
        pub fn ensureActive(_: @This()) !void {}
    };
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const rows = try std.json.parseFromSliceLeaky([]const []const Json, a,
        \\[["","","a","p/alice","Alice","/4A="],["","","b","p/bob","Bob","gP8="],["","","c","p/alice","ALICE","/4A="],["","","d","p/robert","Robert","gP8="],["","","e","org/bob","Org","gP8="]]
    , .{});
    const t = std.testing;
    const cur = try resolveWithin(a, t.allocator, rows, 0, Ctx{});
    try cur.refine(t.allocator, rows, &.{ "", "a", "", "", "" }, 2, 0, 0, Ctx{});
    try t.expectEqualStrings("p/alice", cur.key("p/bob"));
    const denied = try resolveWithin(a, t.allocator, rows[1..], 0, Ctx{});
    try denied.refine(t.allocator, rows[1..], &.{ "a", "", "", "" }, 2, 990, 0, Ctx{});
    try t.expectEqualStrings("p/bob", denied.key("p/bob"));
    try t.expectEqualStrings("p/bob", denied.key("p/robert"));
    try t.expectEqualStrings("org/bob", denied.key("org/bob"));
    const custom = try resolveWithin(a, t.allocator, rows, 0, Ctx{});
    try custom.refineWith(t.allocator, rows, &.{ "", "", "", "", "" }, 2, 950, 0, "cosine 990 ge support 0 choose", Ctx{});
    try t.expectEqualStrings("p/bob", custom.key("p/robert"));
    const weighted = try resolveWithin(a, t.allocator, rows, 0, Ctx{});
    try weighted.refine(t.allocator, rows, &.{ "", "", "", "", "" }, 2, 990, 250, Ctx{});
    try t.expectEqualStrings("p/robert", weighted.key("p/robert"));
    try t.expectError(error.Forbidden, weighted.refine(t.allocator, rows, &.{ "b", "a", "", "", "" }, 2, 0, 0, Ctx{}));
    try t.expectError(error.Forbidden, weighted.refine(t.allocator, rows, &.{ "e", "", "", "", "" }, 2, 0, 0, Ctx{}));
}

test "score program rejects invalid instructions and charges bounded stack" {
    const t = std.testing;
    const score = try ScoreProgram.compile("cosine 800 mul prefix 200 mul add");
    try t.expectEqual(@as(f64, 900), score.run(1, 0.5, 0, 0));
    for ([_]S{ " ", "add", "literal", "cosine prefix", "1001", "01", "support 0 choose", "1  2 add", "cosine io", "1 1 1 1 1 1 1 1 1 1 1 1 1 1 1 1 1 add add add add add add add add add add add add add add add add", "1 1 add 1 add 1 add 1 add 1 add 1 add 1 add 1 add 1 add 1 add 1 add 1 add 1 add 1 add 1 add 1 add 1 add 1 add 1 add 1 add 1 add 1 add 1 add 1 add 1 add 1 add 1 add 1 add 1 add 1 add 1 add 1 add", "11111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111111" }) |invalid| try t.expectError(error.Forbidden, ScoreProgram.compile(invalid));
}

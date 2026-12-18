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
        const r = std.json.parseFromSliceLeaky(Record, tmp, raw, .{ .ignore_unknown_fields = true }) catch return error.Forbidden;
        if (!std.mem.eql(u8, r.source_id, id) or !std.mem.eql(u8, r.source.id, id) or !r.permissions.permits(principal)) return .{};
        var check: RecordAccess = .{ .version = version, .revision = try a.dupe(u8, r.source.revision) };
        switch (r.knowledge_permissions) {
            .number_string => |v| if (v.len != 0) return error.Forbidden,
            .null => check.explicit = true,
            .object => |map| {
                check.explicit = true;
                var it = map.iterator();
                while (it.next()) |entry| {
                    const permission = std.json.parseFromValueLeaky(Permission, tmp, entry.value_ptr.*, .{}) catch return error.Forbidden;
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

pub const Resolution = struct {
    names: []Name,
    by_key: std.StringHashMapUnmanaged(usize),

    pub fn key(self: Resolution, original: S) S {
        const i = self.by_key.get(original) orelse return original;
        return self.names[self.names[i].canonical.?].key;
    }
    pub fn label(self: Resolution, canonical: S) S {
        return self.names[self.by_key.get(canonical).?].label;
    }
};

pub fn resolve(a: A, scratch: A, rows: []const []const Json, fuzzy: bool, ctx: anytype) !Resolution {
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
    std.mem.sort(Name, names, {}, Name.preferred);
    for (names, 0..) |n, i| by_key.getPtr(n.key).?.* = i;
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
        if (!fuzzy or len < 5 or len > 64) continue;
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

test "indexed one-edit candidates agree with exhaustive representative selection" {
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
    const result = try resolve(a, std.testing.allocator, rows, true, Ctx{});
    for (result.names, 0..) |n, i| {
        var best = i;
        for (result.names[0..i], 0..) |other, j| {
            if (other.canonical == j and near(n.key, other.key)) {
                best = j;
                break;
            }
        }
        try std.testing.expectEqual(best, n.canonical.?);
    }
}

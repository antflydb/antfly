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

const std = @import("std");
const record_reader = @import("antfly-json").records;
const Namespace = @import("doc_identity_namespace.zig").Namespace;
pub const ttl_ms: u64 = 300_000;
pub const max_ttl_ms: u64 = std.time.ms_per_hour;
/// A frozen DB retains the creator's lock until all physical reads close.
/// File and executor state remain in the issuing owner. Move this capability;
/// copies do not acquire independent ownership.
pub const ReadLease = extern struct {
    version: u32 = 1,
    context: ?*anyopaque = null,
    release: ?*const fn (*anyopaque) callconv(.c) void = null,

    pub fn deinit(self: *ReadLease) !void {
        const context = self.context orelse return;
        if (self.version != 1) return error.UnsupportedVersion;
        const release = self.release orelse return error.InvalidArgument;
        self.context = null;
        self.release = null;
        release(context);
    }
};
/// Original committed key cover. Group IDs identify logical fanout slots;
/// namespaces identify immutable physical generations, independently of owners.
pub const Range = struct {
    group_id: u64,
    namespace: Namespace,
    /// Physical snapshot identity, independent of preserved document IDs.
    /// Legacy covers used the public request ID plus a unique namespace.
    generation_id: ?[]const u8 = null,
    start_key: []const u8,
    end_key: ?[]const u8 = null,
};
pub const Recipe = struct {
    schema_json: []const u8,
    read_schema_json: []const u8,
    indexes_json: []const u8,
    full_text_read_index: ?[]const u8 = null,

    pub fn jsonStringify(self: @This(), jw: anytype) !void {
        if (self.full_text_read_index) |version| {
            try jw.write(.{ .schema_json = self.schema_json, .read_schema_json = self.read_schema_json, .indexes_json = self.indexes_json, .full_text_read_index = version });
        } else {
            try jw.write(.{ .schema_json = self.schema_json, .read_schema_json = self.read_schema_json, .indexes_json = self.indexes_json });
        }
    }
};
pub fn validateCover(table_id: u64, cover: []const Range) !void {
    try validatePartition(table_id, cover);
    for (cover, 0..) |range, i| {
        for (cover[0..i]) |previous| try requireDistinct(previous, range);
    }
}

fn requireDistinct(left: Range, right: Range) !void {
    if (left.group_id == right.group_id) return error.CatalogGenerationChanged;
    if (left.generation_id) |id| {
        if (std.mem.eql(u8, id, right.generation_id.?)) return error.CatalogGenerationChanged;
    } else if (left.namespace.eql(right.namespace)) return error.CatalogGenerationChanged;
}

// Every physical slot has its own generation, or the whole legacy cover
// shares the request ID and distinguishes slots by namespace.
fn validatePartition(table_id: u64, cover: []const Range) !void {
    if (table_id == 0 or cover.len == 0 or cover.len > 4096 or cover[0].start_key.len != 0 or cover[cover.len - 1].end_key != null) return error.CatalogGenerationChanged;
    for (cover, 0..) |range, i| {
        if (range.group_id == 0 or range.namespace.table_id != table_id) return error.CatalogGenerationChanged;
        if (range.generation_id) |id| try validateId(id);
        if ((range.generation_id == null) != (cover[0].generation_id == null)) return error.CatalogGenerationChanged;
        if (range.end_key) |end| if (std.mem.order(u8, range.start_key, end) != .lt) return error.CatalogGenerationChanged;
        if (i != 0) {
            const end = cover[i - 1].end_key orelse return error.CatalogGenerationChanged;
            if (!std.mem.eql(u8, end, range.start_key)) return error.CatalogGenerationChanged;
        }
    }
}
fn validateId(id: []const u8) !void {
    if (id.len != 64) return error.InvalidQueryRequest;
    for (id) |byte| if (!((byte >= '0' and byte <= '9') or (byte >= 'a' and byte <= 'f'))) return error.InvalidQueryRequest;
}
/// Internal subrequests may carry a cut either at the top level or inside the
/// retrieval envelope. Do not recapture a resume cover on its current carrier.
pub fn bindBodyAlloc(a: std.mem.Allocator, body: []const u8, group_id: u64) !?[]u8 {
    var parsed = try std.json.parseFromSlice(std.json.Value, a, body, .{});
    defer parsed.deinit();
    if (!try bindValue(parsed.arena.allocator(), &parsed.value, group_id)) return null;
    return try std.json.Stringify.valueAlloc(a, parsed.value, .{});
}
fn bindValue(a: std.mem.Allocator, value: *std.json.Value, group_id: u64) !bool {
    if (value.* != .object) return false;
    if (value.object.getPtr("_native_cut")) |input| {
        const bytes = try std.json.Stringify.valueAlloc(a, input.*, .{});
        const cut = try record_reader.parseFromSliceLeaky(Request, a, bytes, .{});
        if (!cut.create or cut.cover.len == 0) return false;
        const selected = try cut.forGroup(group_id);
        input.* = try std.json.parseFromSliceLeaky(std.json.Value, a, try std.json.Stringify.valueAlloc(a, selected, .{}), .{});
        return true;
    }
    if (value.object.getPtr("query_request")) |query| return bindValue(a, query, group_id);
    return false;
}
/// Only the creating coordinator needs contributions. A later page may
/// route the entire verified cover through a single replacement owner.
pub const Visibility = struct {
    lineage: [16]u8,
    contribute: bool = false,
};

pub const Capture = struct {
    generation: [32]u8,
    window: @import("../statement_timeline.zig").Window,

    pub fn generationId(id: []const u8) ![32]u8 {
        try validateId(id);
        var key: [32]u8 = undefined;
        _ = try std.fmt.hexToBytes(&key, id);
        return key;
    }
};

pub const Request = struct {
    id: []const u8,
    table_id: u64,
    expires_ms: u64,
    create: bool = false,
    /// Standalone first-page publishers must still own the admission
    /// marker when they take the namespace lock. Never set on resume.
    requires_pending: bool = false,
    /// Internal statement cuts may omit unrelated managed projection assets.
    indexes: ?[]const []const u8 = null,
    /// Authenticated original generation identity. Execution may move to a
    /// replacement range, but physical document IDs remain in this namespace.
    origin: ?Namespace = null,
    timeout_ms: ?u64 = null,
    cover: []const Range = &.{},
    recipe: ?Recipe = null,
    visibility: ?Visibility = null,

    pub fn jsonStringify(self: Request, jw: anytype) !void {
        try jw.beginObject();
        inline for (@typeInfo(Request).@"struct".field_names) |field| {
            if (comptime std.mem.eql(u8, field, "visibility")) {
                if (self.visibility) |value| {
                    try jw.objectField(field);
                    try jw.write(value);
                }
            } else if (comptime !std.mem.eql(u8, field, "requires_pending")) {
                try jw.objectField(field);
                try jw.write(@field(self, field));
            } else if (self.requires_pending) {
                try jw.objectField(field);
                try jw.write(true);
            }
        }
        try jw.endObject();
    }
    /// Bind only at a catalog-fenced physical owner. A resume coordinator
    /// retains the whole cover; its virtual owners bind each original range.
    pub fn forGroup(self: Request, group_id: u64) !Request {
        if (self.cover.len == 0) return self;
        // Binding discards the logical cover. Validate the partition before
        // narrowing it and check this slot against every peer. Repeating
        // all pairwise checks at every owner would make fanout cubic.
        if (self.origin != null or self.recipe == null) return error.CatalogGenerationChanged;
        try validatePartition(self.table_id, self.cover);
        for (self.cover, 0..) |range, i| if (range.group_id == group_id) {
            for (self.cover, 0..) |peer, j| if (i != j) try requireDistinct(range, peer);
            var selected = self;
            selected.id = range.generation_id orelse self.id;
            selected.origin = range.namespace;
            if (selected.visibility) |*v| v.contribute = self.create and self.cover.len > 1;
            selected.cover = &.{};
            selected.recipe = null;
            return selected;
        };
        return error.CatalogGenerationChanged;
    }
    pub fn namespace(self: Request, owner: Namespace) !Namespace {
        if (owner.table_id != self.table_id) return error.CatalogGenerationChanged;
        const original = self.origin orelse owner;
        if (original.table_id != self.table_id or (self.create and !original.eql(owner))) return error.CatalogGenerationChanged;
        if (self.create and self.cover.len != 0) {
            for (self.cover) |range| if (range.namespace.eql(owner)) return original;
            return error.CatalogGenerationChanged;
        }
        return original;
    }
    /// Each original generation gets its own virtual/local cache root when
    /// multiple pre-split ranges execute on the same replacement owner.
    pub fn cacheId(self: Request, a: std.mem.Allocator, owner: Namespace) ![]u8 {
        const original = try self.namespace(owner);
        if (original.eql(owner)) return a.dupe(u8, self.id);
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update("native-query-origin-cache-v1");
        hash.update(self.id);
        var number: [8]u8 = undefined;
        for ([_]u64{ original.table_id, original.shard_id, original.range_id }) |value| {
            std.mem.writeInt(u64, &number, value, .big);
            hash.update(&number);
        }
        var digest: [32]u8 = undefined;
        hash.final(&digest);
        return a.dupe(u8, &std.fmt.bytesToHex(digest, .lower));
    }
    pub fn forDeadline(self: Request, deadline_ns: ?u64) Request {
        var request = self;
        if (deadline_ns) |deadline| request.timeout_ms = (deadline -| @import("antfly_platform").time.monotonicNs()) / std.time.ns_per_ms;
        return request;
    }
    /// Index selection is part of a generation's identity; transport deadlines
    /// are not. Keep null (all indexes) distinct from an empty selection.
    pub fn indexesEqual(self: Request, other: Request) bool {
        if ((self.indexes == null) != (other.indexes == null)) return false;
        if (self.indexes) |expected| {
            const actual = other.indexes.?;
            if (expected.len != actual.len) return false;
            for (expected, actual) |lhs, rhs| if (!std.mem.eql(u8, lhs, rhs)) return false;
        }
        return true;
    }

    pub fn validate(self: Request, now: u64) !void {
        if (self.id.len != 64 or self.table_id == 0) return error.InvalidQueryRequest;
        if (self.visibility) |v| {
            if (std.mem.allEqual(u8, &v.lineage, 0)) return error.InvalidQueryRequest;
            if (v.contribute and (!self.create or self.origin == null or self.cover.len != 0)) return error.InvalidQueryRequest;
        }
        if (self.cover.len != 0) {
            try validateCover(self.table_id, self.cover);
            if (self.origin != null or self.recipe == null) return error.CatalogGenerationChanged;
        }
        if (self.origin) |origin| if (origin.table_id != self.table_id) return error.CatalogGenerationChanged;
        try validateId(self.id);
        if (self.expires_ms <= now or self.expires_ms > now +| max_ttl_ms) return error.CatalogGenerationChanged;
    }
};

test "native query origins retain identities across repartition and isolate cache roots" {
    const a = std.testing.allocator;
    const original: Namespace = .{ .table_id = 7, .shard_id = 10, .range_id = 11 };
    const replacement: Namespace = .{ .table_id = 7, .shard_id = 20, .range_id = 21 };
    const id: [64]u8 = @splat('a');
    var request: Request = .{ .id = &id, .table_id = 7, .expires_ms = 1000, .origin = original };
    try request.validate(1);
    try std.testing.expect((try request.namespace(replacement)).eql(original));
    const moved = try request.cacheId(a, replacement);
    defer a.free(moved);
    const local = try request.cacheId(a, original);
    defer a.free(local);
    try std.testing.expectEqualStrings(&id, local);
    try std.testing.expect(!std.mem.eql(u8, moved, local));
    request.origin = .{ .table_id = 7, .shard_id = 30, .range_id = 31 };
    const other = try request.cacheId(a, replacement);
    defer a.free(other);
    try std.testing.expect(!std.mem.eql(u8, moved, other));
    request.create = true;
    try std.testing.expectError(error.CatalogGenerationChanged, request.namespace(replacement));
    request.create = false;
    request.origin = .{ .table_id = 8 };
    try std.testing.expectError(error.CatalogGenerationChanged, request.validate(1));
    try std.testing.expectError(error.CatalogGenerationChanged, request.namespace(replacement));
}

test "native fanout validates the original frontier before dropping its cover" {
    const a = std.testing.allocator;
    const logical: [64]u8 = @splat('a');
    const first: [64]u8 = @splat('b');
    const second: [64]u8 = @splat('c');
    const ns: Namespace = .{ .table_id = 7, .shard_id = 2, .range_id = 3 };
    var cover = [_]Range{
        .{ .group_id = 11, .namespace = ns, .start_key = "", .end_key = "m", .generation_id = &first },
        .{ .group_id = 12, .namespace = ns, .start_key = "m", .generation_id = &second },
    };
    var cut: Request = .{ .create = true, .id = &logical, .expires_ms = 100, .table_id = 7, .cover = &cover, .recipe = .{ .schema_json = "", .read_schema_json = "", .indexes_json = "" } };
    try std.testing.expectEqualStrings(&first, (try cut.forGroup(11)).id);
    cover[1].start_key = "n";
    try std.testing.expectError(error.CatalogGenerationChanged, cut.forGroup(11));
    const body = try std.json.Stringify.valueAlloc(a, .{ .query_request = .{ ._native_cut = cut } }, .{});
    defer a.free(body);
    try std.testing.expectError(error.CatalogGenerationChanged, bindBodyAlloc(a, body, 12));
    cover[1].start_key = "m";
    cover[1].group_id = 11;
    try std.testing.expectError(error.CatalogGenerationChanged, cut.forGroup(11));
    cover[1].group_id = 12;
    cover[1].generation_id = &first;
    try std.testing.expectError(error.CatalogGenerationChanged, cut.forGroup(11));
    cover[1].generation_id = null;
    cover[1].namespace.range_id = 4;
    try std.testing.expectError(error.CatalogGenerationChanged, cut.validate(1));
    cover[0].generation_id = null;
    try cut.validate(1);
    try std.testing.expectEqualStrings(&logical, (try cut.forGroup(11)).id);
    cut.origin = ns;
    try std.testing.expectError(error.CatalogGenerationChanged, cut.forGroup(11));
}

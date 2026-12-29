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

//! Authorization evidence for a statement that selects primary documents.
//! A complete result list still cannot prove authorization for rows examined
//! by joins, filters or graph traversal. Keep the corpus separate from row IDs.
const std = @import("std");
const Allocator = std.mem.Allocator;
const base64 = std.base64.url_safe_no_pad;

pub const StatementAudience = struct {
    source_id: u64,
    sql_table_id: ?u64 = null,
    graph: ?Graph = null,

    pub const Graph = struct {
        name: []const u8,
        graph_id: u64,
        graph_revision: u64,
        sources: []const u64,
        binding_digest: [32]u8,
    };

    pub const max_sources = 64;
    pub const max_name_bytes = 255;
    pub const max_identity_bytes = 4 * 1024;
    const family = "statement:";
    const prefix = family ++ "v1:";
    const Kind = enum(u8) { unqualified = 0, sql = 1, graph = 2 };
    // Big-endian source ID and tag. SQL adds one table ID. Graph adds
    // ID, revision, digest, one-byte source count, IDs and the UTF-8 name.
    const header = 8 + 1;
    const graph_header = header + 8 + 8 + 32 + 1;
    const max_frame = graph_header + 8 * max_sources + max_name_bytes;
    const max_encoded = prefix.len + base64.Encoder.calcSize(max_frame);
    const Scratch = struct {
        frame: [max_frame]u8,
        ids: [max_sources]u64,
    };

    comptime {
        if (max_encoded > max_identity_bytes) @compileError("statement audience exceeds publication identity limit");
    }

    /// Reserve all versions, including malformed statement identities. A
    /// positive prefix match never substitutes for validation.
    pub fn matches(id: []const u8) bool {
        return std.mem.startsWith(u8, id, family);
    }

    fn validate(self: StatementAudience) !void {
        if (self.source_id == 0) return error.InvalidDependencyState;
        if (self.sql_table_id) |table| if (table == 0 or self.graph != null) return error.InvalidDependencyState;
        if (self.graph) |g| {
            if (g.graph_id == 0 or g.graph_revision == 0 or g.name.len == 0 or g.name.len > max_name_bytes or
                !std.unicode.utf8ValidateSlice(g.name) or std.mem.allEqual(u8, &g.binding_digest, 0) or
                g.sources.len == 0 or g.sources.len > max_sources) return error.InvalidDependencyState;
            var previous: u64 = 0;
            var found = false;
            for (g.sources) |table| {
                if (table <= previous) return error.InvalidDependencyState;
                previous = table;
                if (table == self.source_id) found = true;
            }
            if (!found) return error.InvalidDependencyState;
        }
    }

    pub fn encode(self: StatementAudience, a: Allocator) ![]u8 {
        var buffer: [max_encoded]u8 = undefined;
        return a.dupe(u8, try self.encodeInto(&buffer));
    }

    fn encodeInto(self: StatementAudience, buffer: *[max_encoded]u8) ![]const u8 {
        try self.validate();
        var frame: [max_frame]u8 = undefined;
        std.mem.writeInt(u64, frame[0..8], self.source_id, .big);
        var length: usize = header;
        if (self.sql_table_id) |table| {
            frame[8] = @backingInt(Kind.sql);
            std.mem.writeInt(u64, frame[header..][0..8], table, .big);
            length += 8;
        } else if (self.graph) |g| {
            frame[8] = @backingInt(Kind.graph);
            std.mem.writeInt(u64, frame[9..17], g.graph_id, .big);
            std.mem.writeInt(u64, frame[17..25], g.graph_revision, .big);
            @memcpy(frame[25..57], &g.binding_digest);
            frame[57] = @intCast(g.sources.len);
            length = graph_header;
            for (g.sources) |table| {
                std.mem.writeInt(u64, frame[length..][0..8], table, .big);
                length += 8;
            }
            @memcpy(frame[length..][0..g.name.len], g.name);
            length += g.name.len;
        } else frame[8] = @backingInt(Kind.unqualified);
        @memcpy(buffer[0..prefix.len], prefix);
        const body = base64.Encoder.encode(buffer[prefix.len..][0..base64.Encoder.calcSize(length)], frame[0..length]);
        return buffer[0 .. prefix.len + body.len];
    }

    /// Parsing and canonical validation are allocation-free, including when
    /// checking stored keys in a publication scan or restore.
    pub fn validateIdentity(id: []const u8) !void {
        var scratch: Scratch = undefined;
        _ = try parse(id, &scratch);
    }

    fn parse(id: []const u8, scratch: *Scratch) !StatementAudience {
        if (id.len > max_encoded or !std.mem.startsWith(u8, id, prefix)) return error.InvalidDependencyState;
        const body = id[prefix.len..];
        const len = base64.Decoder.calcSizeForSlice(body) catch return error.InvalidDependencyState;
        if (len < header or len > max_frame) return error.InvalidDependencyState;
        const frame = scratch.frame[0..len];
        base64.Decoder.decode(frame, body) catch return error.InvalidDependencyState;
        var result = StatementAudience{ .source_id = std.mem.readInt(u64, frame[0..8], .big) };
        switch (frame[8]) {
            @backingInt(Kind.unqualified) => if (len != header) return error.InvalidDependencyState,
            @backingInt(Kind.sql) => {
                if (len != header + 8) return error.InvalidDependencyState;
                result.sql_table_id = std.mem.readInt(u64, frame[header..][0..8], .big);
            },
            @backingInt(Kind.graph) => {
                if (len < graph_header) return error.InvalidDependencyState;
                const count: usize = frame[57];
                const after = graph_header + 8 * count;
                if (count == 0 or count > max_sources or after >= len) return error.InvalidDependencyState;
                const ids = scratch.ids[0..count];
                for (ids, 0..) |*table, i| table.* = std.mem.readInt(u64, frame[graph_header + 8 * i ..][0..8], .big);
                result.graph = .{
                    .graph_id = std.mem.readInt(u64, frame[9..17], .big),
                    .graph_revision = std.mem.readInt(u64, frame[17..25], .big),
                    .binding_digest = frame[25..57].*,
                    .sources = ids,
                    .name = frame[after..],
                };
            },
            else => return error.InvalidDependencyState,
        }
        var canonical: [max_encoded]u8 = undefined;
        if (!std.mem.eql(u8, id, try result.encodeInto(&canonical))) return error.InvalidDependencyState;
        return result;
    }

    /// The parsed value owns all strings and source IDs until deinit.
    pub fn decode(a: Allocator, id: []const u8) !std.json.Parsed(StatementAudience) {
        var scratch: Scratch = undefined;
        var value = try parse(id, &scratch);
        const arena = try a.create(std.heap.ArenaAllocator);
        errdefer a.destroy(arena);
        arena.* = std.heap.ArenaAllocator.init(a);
        errdefer arena.deinit();
        if (value.graph) |*g| {
            g.name = try arena.allocator().dupe(u8, g.name);
            g.sources = try arena.allocator().dupe(u64, g.sources);
        }
        return .{ .arena = arena, .value = value };
    }
};

test "statement audience canonical identities pin hydration and SQL or graph scope" {
    const a = std.testing.allocator;
    var digest: [32]u8 = undefined;
    for (&digest, 0..) |*byte, i| byte.* = @intCast(i);
    const values = [_]StatementAudience{
        .{ .source_id = 17 },
        .{ .source_id = 17, .sql_table_id = 101 },
        .{ .source_id = 17, .graph = .{ .name = "雪", .graph_id = 98, .graph_revision = 9, .binding_digest = digest, .sources = &.{ 17, 1000 } } },
    };
    const expected = [_][]const u8{
        "statement:v1:AAAAAAAAABEA",
        "statement:v1:AAAAAAAAABEBAAAAAAAAAGU",
        "statement:v1:AAAAAAAAABECAAAAAAAAAGIAAAAAAAAACQABAgMEBQYHCAkKCwwNDg8QERITFBUWFxgZGhscHR4fAgAAAAAAAAARAAAAAAAAA-jpm6o",
    };
    for (values, expected) |value, fixture| {
        const encoded = try value.encode(a);
        defer a.free(encoded);
        try std.testing.expectEqualStrings(fixture, encoded);
        try std.testing.expect(StatementAudience.matches(encoded));
        try StatementAudience.validateIdentity(encoded);
        var parsed = try StatementAudience.decode(a, encoded);
        defer parsed.deinit();
        @memset(encoded, 0);
        try std.testing.expectEqualDeep(value, parsed.value);
    }
}

test "statement audience rejects unknown tags malformed encodings and noncanonical tails" {
    const oversized = "statement:v1:".* ++ @as([StatementAudience.max_identity_bytes]u8, @splat('A'));
    try std.testing.expect(!StatementAudience.matches("srv:17"));
    try std.testing.expect(!StatementAudience.matches("restore:unbound:statement:v1:AAAAAAAAABEA"));
    for ([_][]const u8{
        "statement:",
        "statement:v2:AAAAAAAAABEA",
        "statement:v1:",
        "statement:v1:AAAAAAAAABED", // unknown tag
        "statement:v1:AAAAAAAAAAAA", // zero source
        "statement:v1:AAAAAAAAABEBAAAAAAAAAAA", // zero SQL target
        "statement:v1:AAAAAAAAABEAAAAAAAAAAAw", // trailing bytes
        "statement:v1:AAAAAAAAABEC", // missing graph
        "statement:v1:AAAAAAAAABEBAAAAAAAAAGU=",
        "statement:v1:AAAAAAAAABEBAAAAAAAAAGV",
        "statement:v1:AAAAAAAAABEA\n",
        &oversized,
    }) |id| {
        try std.testing.expect(StatementAudience.matches(id));
        try std.testing.expectError(error.InvalidDependencyState, StatementAudience.validateIdentity(id));
        try std.testing.expectError(error.InvalidDependencyState, StatementAudience.decode(std.testing.allocator, id));
    }
}

test "statement audience enforces graph coverage bounds uniqueness and exclusivity" {
    const a = std.testing.allocator;
    var ids: [StatementAudience.max_sources + 1]u64 = undefined;
    for (&ids, 0..) |*id, i| id.* = i + 1;
    const valid: StatementAudience = .{ .source_id = 64, .graph = .{
        .name = &@as([StatementAudience.max_name_bytes]u8, @splat('g')),
        .graph_id = std.math.maxInt(u64),
        .graph_revision = 1,
        .binding_digest = @splat(0xff),
        .sources = ids[0..StatementAudience.max_sources],
    } };
    const encoded = try valid.encode(a);
    defer a.free(encoded);
    try std.testing.expect(encoded.len <= StatementAudience.max_identity_bytes);
    try StatementAudience.validateIdentity(encoded);
    var parsed = try StatementAudience.decode(a, encoded);
    defer parsed.deinit();
    try std.testing.expectEqualDeep(valid, parsed.value);
    for ([_][]const u64{ &.{}, &.{ 0, 64 }, &.{ 1, 2 }, &.{ 64, 1 }, &.{ 64, 64 }, &ids }) |sources| {
        var invalid = valid;
        invalid.graph.?.sources = sources;
        try std.testing.expectError(error.InvalidDependencyState, invalid.encode(a));
    }
    for ([_][]const u8{ "", &@as([StatementAudience.max_name_bytes + 1]u8, @splat('x')), "\xff" }) |name| {
        var invalid = valid;
        invalid.graph.?.name = name;
        try std.testing.expectError(error.InvalidDependencyState, invalid.encode(a));
    }
    var invalid = valid;
    invalid.sql_table_id = 64;
    try std.testing.expectError(error.InvalidDependencyState, invalid.encode(a));
    invalid = valid;
    invalid.graph.?.graph_revision = 0;
    try std.testing.expectError(error.InvalidDependencyState, invalid.encode(a));
    invalid = valid;
    invalid.graph.?.graph_id = 0;
    try std.testing.expectError(error.InvalidDependencyState, invalid.encode(a));
    invalid = valid;
    invalid.graph.?.binding_digest = @splat(0);
    try std.testing.expectError(error.InvalidDependencyState, invalid.encode(a));
}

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

//! Streaming decoding for large, single-operation catalog envelopes.
const std = @import("std");

/// Mirror the single-key tagged union representation. Switch once and
/// borrow the active payload so large operations stay off the writer stack.
pub fn write(request: anytype, writer: anytype) !void {
    try writer.beginObject();
    switch (request.*) {
        inline else => |*payload, tag| {
            try writer.objectField(@tagName(tag));
            if (@TypeOf(payload.*) == void) {
                try writer.beginObject();
                try writer.endObject();
            } else if (@TypeOf(writer) == *std.json.Stringify) {
                try @import("antfly-json").internal.write(writer, payload);
            } else try writer.write(payload.*);
        },
    }
    try writer.endObject();
}

pub fn parse(comptime T: type, allocator: std.mem.Allocator, source: anytype, options: std.json.ParseOptions) !T {
    if (try source.next() != .object_begin) return error.UnexpectedToken;
    const tag = selected: {
        const token = try @import("antfly-json").internal.nextKey(source, allocator, options.max_value_len.?);
        const name = switch (token) {
            inline .string, .allocated_string => |name| name,
            else => return error.UnexpectedToken,
        };
        defer if (token == .allocated_string) allocator.free(name);
        break :selected std.meta.stringToEnum(std.meta.Tag(T), name) orelse return error.UnknownField;
    };
    var result: T = undefined;
    switch (tag) {
        inline else => |selected| try parsePayload(T, &result, selected, allocator, source, options),
    }
    if (try source.next() != .object_end) return error.UnexpectedToken;
    return result;
}

// Debug codegen otherwise reserves independent parser temporaries for
// every payload in one frame, even though a request selects only one.
noinline fn parsePayload(comptime T: type, out: *T, comptime tag: std.meta.Tag(T), allocator: std.mem.Allocator, source: anytype, options: std.json.ParseOptions) !void {
    const Payload = @FieldType(T, @tagName(tag));
    const value: Payload = if (Payload == void) empty: {
        if (try source.next() != .object_begin or try source.next() != .object_end) return error.UnexpectedToken;
        break :empty {};
    } else try @import("antfly-json").internal.innerParse(Payload, allocator, source, options);
    out.* = @unionInit(T, @tagName(tag), value);
}

test "catalog request decoder consumes exactly one typed operation" {
    const Call = union(enum) {
        refresh: void,
        fetch: struct { table_id: u64 },

        pub fn jsonStringify(self: *const @This(), writer: anytype) !void {
            return write(self, writer);
        }

        pub fn jsonParse(a: std.mem.Allocator, source: anytype, options: std.json.ParseOptions) !@This() {
            return parse(@This(), a, source, options);
        }
    };
    const alloc = std.testing.allocator;
    var decoded = try std.json.parseFromSlice(Call, alloc, "{\"fe\\u0074ch\":{\"table_id\":23}}", .{});
    defer decoded.deinit();
    try std.testing.expectEqual(@as(u64, 23), decoded.value.fetch.table_id);
    var empty = try std.json.parseFromSlice(Call, alloc, "{\"refresh\":{}}", .{});
    defer empty.deinit();
    try std.testing.expect(empty.value == .refresh);
    const encoded = try std.json.Stringify.valueAlloc(alloc, decoded.value, .{});
    defer alloc.free(encoded);
    try std.testing.expectEqualStrings("{\"fetch\":{\"table_id\":23}}", encoded);
    const encoded_empty = try std.json.Stringify.valueAlloc(alloc, empty.value, .{});
    defer alloc.free(encoded_empty);
    try std.testing.expectEqualStrings("{\"refresh\":{}}", encoded_empty);
    try std.testing.expectError(error.UnknownField, std.json.parseFromSlice(Call, alloc, "{\"unknown\":{}}", .{}));
    try std.testing.expectError(error.UnexpectedToken, std.json.parseFromSlice(Call, alloc, "{\"refresh\":{},\"fetch\":{\"table_id\":23}}", .{}));
    try std.testing.expectError(error.UnexpectedToken, std.json.parseFromSlice(Call, alloc, "{\"refresh\":null}", .{}));
    try std.testing.expectError(error.MissingField, std.json.parseFromSlice(Call, alloc, "{\"fetch\":{}}", .{}));
}

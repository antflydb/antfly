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

//! On-demand member lookup, in the style of simdjson's on-demand API: walks
//! only the objects on a dotted path and skips every other value without
//! decoding it. Strings are skipped 32 bytes at a time and composites by
//! bracket depth, so a lookup costs roughly one memchr over the bytes before
//! the member rather than a full tokenize and DOM build.
//!
//! The input is trusted to be valid JSON (stored documents are validated on
//! write): skipped values are not validated, and a malformed input either
//! returns `error.InvalidJson` or a slice whose own parse will fail.

const std = @import("std");

const Vec = @Vector(32, u8);

pub const Error = error{
    InvalidJson,
    /// A key on the path holds an escape; callers fall back to a full parse.
    EscapedKey,
};

/// The raw bytes of the value at `path` (members separated by `separator`),
/// or null when a member is absent or an intermediate value is not an object.
/// The first of duplicate keys wins.
pub fn rawAtPath(input: []const u8, path: []const u8, separator: u8) Error!?[]const u8 {
    var cursor = skipSpace(input, 0);
    var parts = std.mem.splitScalar(u8, path, separator);
    while (parts.next()) |name| {
        if (cursor >= input.len or input[cursor] != '{') return null;
        cursor = try findMember(input, cursor + 1, name) orelse return null;
    }
    const end = try skipValue(input, cursor);
    return input[cursor..end];
}

/// Project members of an already validated object in one pass. As with
/// rawAtPath, skip composite values without decoding their contents.
pub fn rawObjectFields(input: []const u8, names: []const []const u8, values: []?[]const u8) Error!void {
    std.debug.assert(names.len == values.len);
    @memset(values, null);
    const start = skipSpace(input, 0);
    if (start >= input.len or input[start] != '{') return error.InvalidJson;
    var cursor = skipSpace(input, start + 1);
    if (cursor < input.len and input[cursor] == '}') return;
    while (true) {
        const key = try memberName(input, &cursor);
        const end = try skipValue(input, cursor);
        for (names, values) |name, *out| {
            if (std.mem.eql(u8, name, key)) {
                if (out.* != null) return error.InvalidJson;
                out.* = input[cursor..end];
            }
        }
        cursor = end;
        if (!try nextMember(input, &cursor)) return;
    }
}

fn findMember(input: []const u8, start: usize, name: []const u8) Error!?usize {
    var cursor = skipSpace(input, start);
    if (cursor < input.len and input[cursor] == '}') return null;
    while (true) {
        if (std.mem.eql(u8, try memberName(input, &cursor), name)) return cursor;
        cursor = try skipValue(input, cursor);
        if (!try nextMember(input, &cursor)) return null;
    }
}

inline fn memberName(input: []const u8, cursor: *usize) Error![]const u8 {
    const start = cursor.*;
    if (start >= input.len or input[start] != '"') return error.InvalidJson;
    const end = try stringEnd(input, start + 1);
    const name = input[start + 1 .. end - 1];
    const colon = skipSpace(input, end);
    if (colon >= input.len or input[colon] != ':') return error.InvalidJson;
    cursor.* = skipSpace(input, colon + 1);
    if (std.mem.indexOfScalar(u8, name, '\\') != null) return error.EscapedKey;
    return name;
}

inline fn nextMember(input: []const u8, cursor: *usize) Error!bool {
    const delimiter = skipSpace(input, cursor.*);
    if (delimiter >= input.len) return error.InvalidJson;
    switch (input[delimiter]) {
        ',' => cursor.* = skipSpace(input, delimiter + 1),
        '}' => return false,
        else => return error.InvalidJson,
    }
    return true;
}

/// The index just past the value starting at `start`.
fn skipValue(input: []const u8, start: usize) Error!usize {
    if (start >= input.len) return error.InvalidJson;
    switch (input[start]) {
        '"' => return stringEnd(input, start + 1),
        '{', '[' => return compositeEnd(input, start + 1),
        else => {
            var end = start;
            while (end < input.len) : (end += 1) switch (input[end]) {
                ',', '}', ']', ' ', '\t', '\n', '\r' => break,
                else => {},
            };
            if (end == start) return error.InvalidJson;
            return end;
        },
    }
}

/// The index just past the closing quote of a string whose body starts at
/// `start`.
fn stringEnd(input: []const u8, start: usize) Error!usize {
    var index = start;
    while (true) {
        while (index + 32 <= input.len) {
            const bytes: Vec = input[index..][0..32].*;
            const mask: u32 = @bitCast((bytes == @as(Vec, @splat('"'))) | (bytes == @as(Vec, @splat('\\'))));
            if (mask != 0) {
                index += @ctz(mask);
                break;
            }
            index += 32;
        } else while (index < input.len and input[index] != '"' and input[index] != '\\') index += 1;
        if (index >= input.len) return error.InvalidJson;
        if (input[index] == '"') return index + 1;
        index += 2;
    }
}

/// The index just past the bracket closing a composite whose body starts at
/// `start`. Only depth matters: `]` and `}` are interchangeable here, which
/// valid input never exercises.
fn compositeEnd(input: []const u8, start: usize) Error!usize {
    var depth: usize = 1;
    var index = start;
    while (index < input.len) {
        if (index + 32 <= input.len) {
            const bytes: Vec = input[index..][0..32].*;
            const mask: u32 = @bitCast((bytes == @as(Vec, @splat('"'))) | (bytes == @as(Vec, @splat('{'))) |
                (bytes == @as(Vec, @splat('}'))) | (bytes == @as(Vec, @splat('['))) | (bytes == @as(Vec, @splat(']'))));
            if (mask == 0) {
                index += 32;
                continue;
            }
            index += @ctz(mask);
        }
        switch (input[index]) {
            '"' => index = try stringEnd(input, index + 1),
            '{', '[' => {
                depth += 1;
                index += 1;
            },
            '}', ']' => {
                depth -= 1;
                index += 1;
                if (depth == 0) return index;
            },
            else => index += 1,
        }
    }
    return error.InvalidJson;
}

fn skipSpace(input: []const u8, start: usize) usize {
    var index = start;
    while (index < input.len) : (index += 1) switch (input[index]) {
        ' ', '\t', '\n', '\r' => {},
        else => break,
    };
    return index;
}

test "rawObjectFields borrows values across skipped vectors and escaped strings" {
    const names = [_][]const u8{ "q", "sql", "result", "q" };
    var values: [names.len]?[]const u8 = undefined;
    const input =
        \\ { "ignored": {"q":1,"body":"[[\"}","items":[0.0123,45.6,0.789,1.2345,0.23456,0.34567,0.45678]},
        \\    "q" : ["\\", "}\"]", {"sql":null}] , "result":null }
    ;
    try rawObjectFields(input, &names, &values);
    for (names, values) |name, value| {
        const expected = try rawAtPath(input, name, '.');
        if (expected) |raw| {
            try std.testing.expectEqual(raw.ptr, value.?.ptr);
            try std.testing.expectEqualStrings(raw, value.?);
        } else try std.testing.expect(value == null);
    }
    try rawObjectFields("{}", &names, &values);
    for (values) |value| try std.testing.expect(value == null);
    try std.testing.expectError(error.EscapedKey, rawObjectFields("{\"\\u0071\":{}}", &names, &values));
    try std.testing.expectError(error.InvalidJson, rawObjectFields("{\"q\":{},\"q\":1}", &names, &values));
    try std.testing.expectError(error.InvalidJson, rawObjectFields("{\"q\":[", &names, &values));
}

test "rawAtPath reads members on a dotted path and skips everything else" {
    const long: [100]u8 = @splat('x');
    const doc =
        \\ {"body": "
    ++ long ++
        \\ \"quoted\" { [ ", "nested": {"skip": [1, {"a": "]"}, "\\"], "tag": "red", "n": -1.5e3},
        \\  "tags": ["a", "b"], "flag": true, "nothing": null, "empty": {}}
    ;
    try std.testing.expectEqualStrings("\"red\"", (try rawAtPath(doc, "nested.tag", '.')).?);
    try std.testing.expectEqualStrings("-1.5e3", (try rawAtPath(doc, "nested.n", '.')).?);
    try std.testing.expectEqualStrings("[\"a\", \"b\"]", (try rawAtPath(doc, "tags", '.')).?);
    try std.testing.expectEqualStrings("true", (try rawAtPath(doc, "flag", '.')).?);
    try std.testing.expectEqualStrings("null", (try rawAtPath(doc, "nothing", '.')).?);
    try std.testing.expectEqualStrings("{}", (try rawAtPath(doc, "empty", '.')).?);
    try std.testing.expect(try rawAtPath(doc, "missing", '.') == null);
    try std.testing.expect(try rawAtPath(doc, "tags.a", '.') == null);
    try std.testing.expect(try rawAtPath(doc, "empty.a", '.') == null);
    try std.testing.expect(try rawAtPath("[1]", "a", '.') == null);
    try std.testing.expectError(error.EscapedKey, rawAtPath("{\"\\u0061\":1}", "a", '.'));
    try std.testing.expectError(error.InvalidJson, rawAtPath("{\"a\":[1,2", "a", '.'));
    // Every member of a mixed document agrees with the DOM's value.
    const parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, doc, .{});
    defer parsed.deinit();
    var it = parsed.value.object.iterator();
    while (it.next()) |entry| {
        const raw = (try rawAtPath(doc, entry.key_ptr.*, '.')).?;
        const reparsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, raw, .{});
        defer reparsed.deinit();
        const want = try std.json.Stringify.valueAlloc(std.testing.allocator, entry.value_ptr.*, .{});
        defer std.testing.allocator.free(want);
        const got = try std.json.Stringify.valueAlloc(std.testing.allocator, reparsed.value, .{});
        defer std.testing.allocator.free(got);
        try std.testing.expectEqualStrings(want, got);
    }
}

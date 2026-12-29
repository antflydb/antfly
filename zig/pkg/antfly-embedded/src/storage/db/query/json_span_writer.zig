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

//! Shared streaming JSON writer for projected values and stored artifact
//! bodies. Keep only active key sets and scanner state while copying arrays.
const std = @import("std");
const json = @import("antfly-json");
const Value = std.json.Value;

pub const Keys = json.ObjectKeyWorkspace(struct { object: bool, key: bool = true, count: usize = 0 });

const RootFilter = struct {
    names: []const []const u8,
    removed: bool = false,

    fn contains(self: *const @This(), name: []const u8) bool {
        for (self.names) |field| if (std.mem.eql(u8, name, field)) return true;
        return false;
    }
};

/// A lexical probe can also match a nested key. In that case .if_changed
/// returns null so an opaque payload keeps its original representation.
pub fn omitRootFieldsAlloc(
    output: std.mem.Allocator,
    raw: []const u8,
    names: []const []const u8,
    parse_numbers: bool,
    mode: enum { always, if_changed },
) !?[]u8 {
    const Emission = struct {
        source: []const u8,
        fields: []const []const u8,
        numbers: bool,
        only_changed: bool,
        keys: *Keys,

        pub fn write(self: @This(), writer: *std.Io.Writer) !void {
            var scanner = std.json.Scanner.initCompleteInput(self.keys.allocator, self.source);
            defer scanner.deinit();
            if (try scanner.peekNextTokenType() != .object_begin) return error.InvalidProjectedDocumentJson;
            var filter = RootFilter{ .names = self.fields };
            try streamValue(self.keys, writer, &scanner, self.source.len, self.numbers, null, &filter);
            if (try scanner.next() != .end_of_document) return error.SyntaxError;
            if (self.only_changed and !filter.removed) return error.NoOmittedField;
        }
    };
    var keys = Keys.init(@import("antfly_platform").allocator.reclaimingScratch(output));
    defer keys.deinit();
    return @import("serialized_output.zig").alloc(output, false, Emission{
        .source = raw,
        .fields = names,
        .numbers = parse_numbers,
        .only_changed = mode == .if_changed,
        .keys = &keys,
    }) catch |err| switch (err) {
        error.NoOmittedField => null,
        else => return err,
    };
}

/// The scanner owns escape and surrogate validation. Coalesce its decoded
/// chunks into fixed scratch, then use the standard encoder for canonical
/// escaping. No scalar-sized buffer or private scanner state is needed.
fn writeString(writer: *std.Io.Writer, scanner: *std.json.Scanner) !void {
    var buffer: [4096]u8 = undefined;
    var used: usize = 0;
    try writer.writeByte('"');
    while (true) {
        const token = try scanner.next();
        switch (token) {
            .string => |chunk| {
                try stringChunk(writer, &buffer, &used, chunk);
                try std.json.Stringify.encodeJsonStringChars(buffer[0..used], .{}, writer);
                try writer.writeByte('"');
                return;
            },
            .partial_string => |chunk| try stringChunk(writer, &buffer, &used, chunk),
            .partial_string_escaped_1 => |chunk| try stringChunk(writer, &buffer, &used, &chunk),
            .partial_string_escaped_2 => |chunk| try stringChunk(writer, &buffer, &used, &chunk),
            .partial_string_escaped_3 => |chunk| try stringChunk(writer, &buffer, &used, &chunk),
            .partial_string_escaped_4 => |chunk| try stringChunk(writer, &buffer, &used, &chunk),
            else => return error.SyntaxError,
        }
    }
}
fn stringChunk(writer: *std.Io.Writer, buffer: []u8, used: *usize, chunk: []const u8) !void {
    if (chunk.len >= buffer.len or chunk.len > buffer.len - used.*) {
        try std.json.Stringify.encodeJsonStringChars(buffer[0..used.*], .{}, writer);
        used.* = 0;
    }
    if (chunk.len >= buffer.len) return std.json.Stringify.encodeJsonStringChars(chunk, .{}, writer);
    @memcpy(buffer[used.*..][0..chunk.len], chunk);
    used.* += chunk.len;
}
/// Projection callers can supply a validated-ranges reference for copying
/// canonical strings. Stored artifacts always go through the strict scanner.
pub fn writeValue(keys: *Keys, writer: *std.Io.Writer, scanner: *std.json.Scanner, max_len: usize, parse_numbers: bool, proof: anytype) !void {
    return streamValue(keys, writer, scanner, max_len, parse_numbers, proof, null);
}

fn streamValue(keys: *Keys, writer: *std.Io.Writer, scanner: *std.json.Scanner, max_len: usize, parse_numbers: bool, proof: anytype, filter: ?*RootFilter) !void {
    errdefer keys.deinit();
    var root_seen = false;
    // Reuse arenas across siblings, but keep each live ancestor's duplicate
    // keys until its object ends. Retention is capped at every reuse.
    var depth: usize = 0;
    while (!root_seen or depth != 0) {
        const expecting_key = depth != 0 and keys.stack.items[depth - 1].state.object and keys.stack.items[depth - 1].state.key;
        // Keep decoded scalar strings out of the token arena. Object names
        // still need owned bytes until their duplicate-key frame ends.
        const string_value = !expecting_key and try scanner.peekNextTokenType() == .string;
        const token = if (string_value)
            std.json.Token{ .string = "" }
        else if (expecting_key)
            try keys.nextKey(depth - 1, scanner, max_len)
        else
            try scanner.next();
        if (token == .end_of_document) {
            if (!root_seen or depth != 0) return error.SyntaxError;
            break;
        }
        if (token == .object_end or token == .array_end) {
            try writer.writeByte(if (token == .object_end) '}' else ']');
            if (depth == 0) return error.SyntaxError;
            depth -= 1;
            try keys.finishFrame(depth);
            continue;
        }
        if (depth == 0) {
            if (root_seen) return error.SyntaxError;
            root_seen = true;
        }
        if (depth != 0) {
            const frame = &keys.stack.items[depth - 1].state;
            if (frame.object and frame.key) {
                const name = switch (token) {
                    .string, .allocated_string => |s| s,
                    else => return error.SyntaxError,
                };
                try keys.remember(depth - 1, name, false);
                if (depth == 1) if (filter) |omit| {
                    if (omit.contains(name)) {
                        // Keep the frame in key mode. The omitted value still
                        // has to pass syntax and nested duplicate-key checks.
                        try json.scanValue(keys.allocator, scanner, max_len, null);
                        omit.removed = true;
                        continue;
                    }
                };
                if (frame.count != 0) try writer.writeByte(',');
                try std.json.Stringify.value(name, .{}, writer);
                try writer.writeByte(':');
                frame.count += 1;
                frame.key = false;
                continue;
            }
            if (frame.object) {
                frame.key = true;
            } else {
                if (frame.count != 0) try writer.writeByte(',');
                frame.count += 1;
            }
        }
        switch (token) {
            .object_begin, .array_begin => {
                try writer.writeByte(if (token == .object_begin) '{' else '[');
                try keys.enter(depth, .{ .object = token == .object_begin });
                depth += 1;
            },
            .string, .allocated_string => |s| if (string_value) {
                const copied = if (@TypeOf(proof) == @TypeOf(null)) false else if (proof) |validated| try validated.copyCanonicalString(scanner, writer) else false;
                if (!copied) try writeString(writer, scanner);
            } else try std.json.Stringify.value(s, .{}, writer),
            .number, .allocated_number => |s| try std.json.Stringify.value(if (parse_numbers) Value.parseFromNumberSlice(s) else Value{ .number_string = s }, .{}, writer),
            .true => try writer.writeAll("true"),
            .false => try writer.writeAll("false"),
            .null => try writer.writeAll("null"),
            else => return error.SyntaxError,
        }
    }
    keys.finishValue();
}

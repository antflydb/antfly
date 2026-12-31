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
const builtin = @import("builtin");
const raw_json = @import("raw.zig");
const strings = @import("simd_string.zig");
const simd_stage1 = @import("simd_stage1.zig");

const Allocator = std.mem.Allocator;
const json = std.json;

// The x86_64 ReleaseFast handler probes favor a separate decoder and
// slice equality. On arm64 the optimizer does better with the direct call.
const x86_fast = builtin.target.cpu.arch == .x86_64 and builtin.mode == .fast;

// In Debug the vector mask conversion is expensive on x86-64.
const debug_vector_keys = builtin.mode == .debug and builtin.target.cpu.arch == .aarch64;

/// Generated OpenAPI objects retain std.json-compatible `jsonParse` methods
/// for fallback targets while publishing field metadata that this parser can
/// enforce directly. Treat those methods as adapters, not opaque custom
/// parsers, so supported typed responses stay on the SIMD path.
fn hasOpenApiFieldMetadata(comptime T: type) bool {
    return switch (@typeInfo(T)) {
        .@"struct" => @hasDecl(T, "openApiFieldMetadata"),
        else => false,
    };
}

pub fn supportsType(comptime T: type) bool {
    // OpenAPI response types can be wide, nested unions. Keep the capability
    // walk proportional to the generated type instead of Zig's small default
    // comptime branch budget.
    @setEvalBranchQuota(100_000);
    if (std.meta.hasFn(T, "jsonParseFromSliceLeaky") or
        (std.meta.hasFn(T, "jsonParse") and !hasOpenApiFieldMetadata(T))) return true;

    switch (@typeInfo(T)) {
        .bool, .int, .float, .comptime_int, .comptime_float => return true,
        .optional => |info| return supportsType(info.child),
        .@"enum" => return true,
        .@"union" => |info| {
            if (info.tag_type == null) return false;
            inline for (info.field_types) |Field| {
                if (Field != void and !supportsType(Field)) return false;
            }
            return true;
        },
        .@"struct" => |info| {
            inline for (info.field_types, info.field_attrs) |Field, attrs| {
                if (attrs.@"comptime") return false;
                if (!supportsType(Field)) return false;
            }
            return true;
        },
        .array => |info| return supportsType(info.child),
        .vector => |info| return supportsType(info.child),
        .pointer => |info| switch (info.size) {
            .slice => return if (info.child == u8) true else supportsType(info.child),
            .one => return supportsType(info.child),
            else => return false,
        },
        else => return false,
    }
}

pub fn containsCustomJsonParseType(comptime T: type) bool {
    if (T == json.Value) return false;
    @setEvalBranchQuota(100_000);
    // A complete-slice hook consumes one indexed subtree without
    // forcing the enclosing object through a scanner.
    if (std.meta.hasFn(T, "jsonParseFromSliceLeaky")) return false;
    if (std.meta.hasFn(T, "jsonParse") and !hasOpenApiFieldMetadata(T)) return true;

    switch (@typeInfo(T)) {
        .optional => |info| return containsCustomJsonParseType(info.child),
        .@"struct" => |info| {
            inline for (info.field_types) |Field| {
                if (containsCustomJsonParseType(Field)) return true;
            }
            return false;
        },
        .@"union" => |info| {
            inline for (info.field_types) |Field| {
                if (containsCustomJsonParseType(Field)) return true;
            }
            return false;
        },
        .array => |info| return containsCustomJsonParseType(info.child),
        .vector => |info| return containsCustomJsonParseType(info.child),
        else => return false,
    }
}

pub fn parseFromSlice(
    comptime T: type,
    allocator: Allocator,
    input: []const u8,
    options: json.ParseOptions,
    structural_index: simd_stage1.StructuralIndex,
) json.ParseError(json.Scanner)!json.Parsed(T) {
    var parsed = json.Parsed(T){
        .arena = try allocator.create(std.heap.ArenaAllocator),
        .value = undefined,
    };
    errdefer allocator.destroy(parsed.arena);
    parsed.arena.* = std.heap.ArenaAllocator.init(allocator);
    errdefer parsed.arena.deinit();

    parsed.value = try parseFromSliceLeaky(T, parsed.arena.allocator(), input, options, structural_index);
    return parsed;
}

pub fn parseFromSliceLeaky(
    comptime T: type,
    allocator: Allocator,
    input: []const u8,
    options: json.ParseOptions,
    structural_index: simd_stage1.StructuralIndex,
) json.ParseError(json.Scanner)!T {
    var parser = Parser.init(allocator, input, options, structural_index);
    parser.skipWhitespace();
    const value = try parser.parseType(T);
    parser.skipWhitespace();
    if (!parser.atEnd()) return error.SyntaxError;
    return value;
}

pub const record = @import("record_layout.zig");

pub fn parseRecordLeaky(comptime T: type, allocator: Allocator, input: []const u8, options: json.ParseOptions) json.ParseError(json.Scanner)!T {
    if (comptime record.collection(T) or Parser.mapValue(T) != null) {
        var parser = try recordParser(allocator, input, options);
        defer parser.releaseScanner();
        parser.skipWhitespace();
        const value = try parser.readNested(T);
        parser.skipWhitespace();
        if (!parser.atEnd()) return error.SyntaxError;
        return value;
    }
    if (comptime !record.supports(T)) return json.parseFromSliceLeaky(T, allocator, input, options);
    var result: T = undefined;
    try decodeRecord(record.get(T), @ptrCast(&result), allocator, input, options);
    return result;
}

// Generated request and response adapters own a separate arena. Share its
// setup and error cleanup across record types, writing into the final value.
pub noinline fn decodeOwnedRecord(layout: *const record.Layout, dest: [*]u8, allocator: Allocator, input: []const u8, options: json.ParseOptions) json.ParseError(json.Scanner)!*std.heap.ArenaAllocator {
    const arena = try allocator.create(std.heap.ArenaAllocator);
    errdefer allocator.destroy(arena);
    arena.* = std.heap.ArenaAllocator.init(allocator);
    errdefer arena.deinit();
    try @call(if (x86_fast) .never_inline else .auto, decodeRecord, .{ layout, dest, arena.allocator(), input, options });
    return arena;
}

fn decodeRecord(layout: *const record.Layout, dest: [*]u8, allocator: Allocator, input: []const u8, options: json.ParseOptions) json.ParseError(json.Scanner)!void {
    // Empty objects are common for requests with only optional settings.
    // Exact matching also proves that there is no trailing input to validate.
    if (input.len == 2 and input[0] == '{' and input[1] == '}') {
        if (layout.required != 0) return error.MissingField;
        if (layout.initial) |initial| @memcpy(dest[0..layout.size], initial[0..layout.size]);
        return;
    }
    var parser = try recordParser(allocator, input, options);
    defer parser.releaseScanner();
    try parser.readRecord(layout, dest);
    parser.skipWhitespace();
    if (!parser.atEnd()) return error.SyntaxError;
}

fn recordParser(allocator: Allocator, input: []const u8, options: json.ParseOptions) json.ParseError(json.Scanner)!Parser {
    if (!std.unicode.utf8ValidateSlice(input)) return error.SyntaxError;
    return Parser.init(allocator, input, options, .{ .offsets = &.{}, .quote_offsets = &.{}, .has_escapes = true, .has_string_controls = true, .has_non_ascii = true });
}

pub const Parser = struct {
    record_depth: usize = 0,
    scanner_stack: ?std.BitStack = null,

    allocator: Allocator,
    input: []const u8,
    pos: usize,
    quote_cursor: usize,
    structural_cursor: usize,
    max_value_len: usize,
    options: json.ParseOptions,
    allocate_strings: json.AllocWhen,
    quote_offsets: []const u32,
    has_escapes: bool,
    has_string_controls: bool,
    structural_offsets: []const u32,
    structural_index: simd_stage1.StructuralIndex,

    fn releaseScanner(self: *Parser) void {
        if (self.scanner_stack) |*stack| stack.deinit();
    }

    fn init(
        allocator: Allocator,
        input: []const u8,
        options: json.ParseOptions,
        structural_index: simd_stage1.StructuralIndex,
    ) Parser {
        return .{
            .allocator = allocator,
            .input = input,
            .pos = 0,
            .quote_cursor = 0,
            .structural_cursor = 0,
            .max_value_len = options.max_value_len orelse input.len,
            .options = options,
            .allocate_strings = options.allocate orelse .alloc_if_needed,
            .quote_offsets = structural_index.quote_offsets,
            .has_escapes = structural_index.has_escapes,
            .has_string_controls = structural_index.has_string_controls,
            .structural_offsets = structural_index.offsets,
            .structural_index = structural_index,
        };
    }

    inline fn consume(self: *Parser, byte: u8) bool {
        if (self.atEnd() or self.input[self.pos] != byte) return false;
        self.pos += 1;
        return true;
    }

    inline fn key(self: *Parser, limit: usize) json.ParseError(json.Scanner)!ParsedString {
        // Keep one copy of the vector scan in Debug, inline on hot release paths.
        if (builtin.mode == .debug) return self.scanKey(limit);
        return @call(.always_inline, scanKey, .{ self, limit });
    }

    // The first quote, escape or control ends the unescaped prefix.
    inline fn keyPrefix(prefix: *const [16]u8) u5 {
        const V = @Vector(16, u8);
        const bytes: V = prefix.*;
        const quotes: u16 = @bitCast(bytes == @as(V, @splat('"')));
        const escapes: u16 = @bitCast(bytes == @as(V, @splat('\\')));
        const controls: u16 = @bitCast(bytes < @as(V, @splat(0x20)));
        return @ctz(quotes | escapes | controls);
    }

    fn scanKey(self: *Parser, limit: usize) json.ParseError(json.Scanner)!ParsedString {
        if (self.atEnd()) return error.UnexpectedEndOfInput;
        if (self.input[self.pos] != '"') return error.UnexpectedToken;
        // Short unescaped keys, including dynamic map keys, can consume the
        // colon in the same pass. Indexed readers must advance quote_cursor.
        if ((builtin.mode == .fast or debug_vector_keys) and builtin.target.cpu.arch.endian() == .little and
            self.quote_offsets.len == 0 and self.input.len - self.pos >= 18)
        {
            const start = self.pos + 1;
            const len = keyPrefix(self.input[start..][0..16]);
            const end = start + len;
            if (len < 16 and self.input[end] == '"' and self.input[end + 1] == ':') {
                if (len > limit) return error.ValueTooLong;
                self.pos = end + 2;
                self.skipWhitespace();
                return .{ .direct = self.input[start..end] };
            }
        }
        if (builtin.mode == .debug and !debug_vector_keys) return @call(.always_inline, slowKey, .{ self, limit });
        return self.slowKey(limit);
    }

    fn slowKey(self: *Parser, limit: usize) json.ParseError(json.Scanner)!ParsedString {
        const name = if (self.quote_offsets.len == 0) blk: {
            const end = try self.currentStringClosingQuote();
            const content = self.input[self.pos + 1 .. end];
            self.pos = end + 1;
            if (self.has_escapes) break :blk ParsedString{ .allocated = try strings.decodeAlloc(self.allocator, content, limit) };
            if (content.len > limit) return error.ValueTooLong;
            // Consume an adjacent colon without scanning for whitespace twice.
            if (builtin.mode == .debug and !debug_vector_keys and self.pos < self.input.len and self.input[self.pos] == ':') {
                self.pos += 1;
                self.skipWhitespace();
                return .{ .direct = content };
            }
            break :blk ParsedString{ .direct = content };
        } else blk: {
            const saved = self.max_value_len;
            defer self.max_value_len = saved;
            self.max_value_len = limit;
            break :blk try self.parseString();
        };
        errdefer name.deinit(self.allocator);
        self.skipWhitespace();
        if (!self.consume(':')) return error.SyntaxError;
        self.skipWhitespace();
        return name;
    }

    // A generated record does not need a structural index. Unknown fields can
    // contain arbitrarily nested arrays and objects, so skip iteratively.
    fn skipUnknown(self: *Parser) json.ParseError(json.Scanner)!void {
        const limit = self.max_value_len;
        defer self.max_value_len = limit;
        self.max_value_len = self.input.len;
        var local: [64]u8 = undefined;
        var closes: []u8 = &local;
        var depth: usize = 0;
        defer if (closes.ptr != &local) self.allocator.free(closes);
        while (true) {
            if (self.atEnd()) return error.UnexpectedEndOfInput;
            switch (self.input[self.pos]) {
                '{', '[' => |open| {
                    self.pos += 1;
                    if (!self.atEnd() and self.input[self.pos] <= ' ') self.skipWhitespace();
                    const close: u8 = if (open == '{') '}' else ']';
                    if (!self.consume(close)) {
                        if (depth == closes.len) {
                            const spill = try self.allocator.alloc(u8, depth * 2);
                            @memcpy(spill[0..depth], closes);
                            if (closes.ptr != &local) self.allocator.free(closes);
                            closes = spill;
                        }
                        closes[depth] = close;
                        depth += 1;
                        if (open == '{') try self.skipKey();
                        continue;
                    }
                },
                '"' => try self.skipString(),
                't' => try self.skipLiteral("true"),
                'f' => try self.skipLiteral("false"),
                'n' => try self.skipLiteral("null"),
                '-', '0'...'9' => try self.skipNumberLike(),
                else => return error.UnexpectedToken,
            }
            while (depth != 0) {
                const close = closes[depth - 1];
                if (self.atEnd()) return error.SyntaxError;
                if (self.input[self.pos] <= ' ') {
                    self.skipWhitespace();
                    if (self.atEnd()) return error.SyntaxError;
                }
                const separator = self.input[self.pos];
                self.pos += 1;
                if (separator == close) {
                    depth -= 1;
                    continue;
                }
                if (separator != ',') return error.SyntaxError;
                if (!self.atEnd() and self.input[self.pos] <= ' ') self.skipWhitespace();
                if (close == '}') try self.skipKey();
                break;
            } else return;
        }
    }

    inline fn skipKey(self: *Parser) json.ParseError(json.Scanner)!void {
        if (self.atEnd() or self.input[self.pos] != '"') return error.SyntaxError;
        // skipUnknown has no structural index and sets the length limit to
        // the full input. Avoid constructing a ParsedString for ignored keys.
        if (x86_fast and self.quote_offsets.len == 0 and self.input.len - self.pos >= 18) {
            const start = self.pos + 1;
            const len = keyPrefix(self.input[start..][0..16]);
            const end = start + len;
            if (len < 16 and self.input[end] == '"' and self.input[end + 1] == ':') {
                self.pos = end + 2;
                self.skipWhitespace();
                return;
            }
        }
        try self.skipString();
        if (!self.consume(':')) {
            self.skipWhitespace();
            if (!self.consume(':')) return error.SyntaxError;
        }
        self.skipWhitespace();
    }

    // One implementation per primitive, independent of the enclosing record.
    inline fn readField(self: *Parser, field: *const record.Field, destination: ?[*]u8) json.ParseError(json.Scanner)!void {
        const address = if (destination) |p| p + field.offset else null;
        if (field.nested) {
            const child = field.payload.nested;
            const present = !(field.optional and !field.reject_null and self.consumeNull());
            const output = if (field.optional and address != null) child.set_optional(address.?, present) else address;
            if (present) try self.readRecord(child, output);
            return;
        }
        if (field.payload.adapter) |read| return read(self, address);
        switch (field.kind) {
            inline else => |kind| {
                const T = kind.Type();
                if (field.optional) {
                    const value: ?T = if (!field.reject_null and self.consumeNull()) null else try self.parseType(T);
                    if (destination) |p| {
                        const ptr: *?T = @ptrCast(@alignCast(p + field.offset));
                        ptr.* = value;
                    }
                } else {
                    const value = try self.parseType(T);
                    if (destination) |p| {
                        const ptr: *T = @ptrCast(@alignCast(p + field.offset));
                        ptr.* = value;
                    }
                }
            },
        }
    }

    pub fn consumeNull(self: *Parser) bool {
        if (!self.startsWith("null")) return false;
        self.pos += 4;
        return true;
    }

    fn readRecord(self: *Parser, layout: *const record.Layout, dest: ?[*]u8) json.ParseError(json.Scanner)!void {
        // Slice fields can refer to their parent schema recursively.
        if (self.record_depth >= 128) return error.SyntaxError;
        self.record_depth += 1;
        defer self.record_depth -= 1;
        self.skipWhitespace();
        if (!self.consume('{')) return error.UnexpectedToken;
        self.skipWhitespace();
        if (dest) |out| {
            if (layout.initial) |initial| @memcpy(out[0..layout.size], initial[0..layout.size]);
        }
        var seen: u64 = 0;
        if (!self.consume('}')) {
            while (true) {
                const name = try self.key(self.max_value_len);
                const match = layout.find(name.slice());
                name.deinit(self.allocator);
                if (match) |i| {
                    const field = &layout.fields[i];
                    if (field.reject_null and self.startsWith("null")) return error.UnexpectedToken;
                    const bit = @as(u64, 1) << i;
                    const target: ?[*]u8 = if (seen & bit == 0) dest else switch (self.options.duplicate_field_behavior) {
                        .@"error" => return error.DuplicateField,
                        .use_first => null,
                        .use_last => dest,
                    };
                    try self.readField(field, target);
                    seen |= bit;
                } else if (self.options.ignore_unknown_fields) {
                    try self.skipUnknown();
                } else return error.UnknownField;
                self.skipWhitespace();
                if (self.consume('}')) break;
                if (!self.consume(',')) return error.SyntaxError;
                self.skipWhitespace();
            }
        }
        if (seen & layout.required != layout.required) return error.MissingField;
    }

    // A scanner is only needed for the individual custom value. This preserves
    // generated discriminator rules and RawObject/RawValue canonicalization.
    fn customValue(self: *Parser, comptime T: type) json.ParseError(json.Scanner)!T {
        var scanner = json.Scanner.initCompleteInput(self.allocator, self.input[self.pos..]);
        // Each successful hook consumes one complete value. Reuse only the
        // empty nesting stack, leaving cursor and lexical state independent.
        if (self.scanner_stack) |stack| scanner.stack = stack;
        defer self.scanner_stack = scanner.stack;
        var options = self.options;
        options.allocate = self.allocate_strings;
        options.max_value_len = self.max_value_len;
        const value = try json.innerParse(T, self.allocator, &scanner, options);
        if (scanner.stackHeight() != 0 or scanner.cursor == 0) return error.SyntaxError;
        self.pos += scanner.cursor;
        return value;
    }

    // Share array growth and parsing across every layout of the same alignment.
    // Element offsets are multiples of the exact Zig stride, including padding.
    fn recordSlice(self: *Parser, comptime alignment: std.mem.Alignment, layout: *const record.Layout) json.ParseError(json.Scanner)![]align(alignment.toByteUnits()) u8 {
        if (!self.consume('[')) return error.UnexpectedToken;
        self.skipWhitespace();
        var list: std.array_list.Aligned(u8, alignment) = .empty;
        errdefer list.deinit(self.allocator);
        if (!self.consume(']')) {
            while (true) {
                const next = try list.addManyAsSlice(self.allocator, layout.size);
                try self.readRecord(layout, next.ptr);
                self.skipWhitespace();
                if (self.consume(']')) break;
                if (!self.consume(',')) return error.SyntaxError;
                self.skipWhitespace();
            }
        }
        return list.toOwnedSlice(self.allocator);
    }

    // Only specialize the exact standard map wrapper. Other types with a
    // member called map may have different key ownership or custom hooks.
    pub fn mapValue(comptime T: type) ?type {
        if (@typeInfo(T) != .@"struct" or !@hasField(T, "map")) return null;
        const Map = @FieldType(T, "map");
        if (!std.meta.hasFn(Map, "values")) return null;
        const Slice = @typeInfo(@TypeOf(Map.values)).@"fn".return_type orelse return null;
        if (@typeInfo(Slice) != .pointer or @typeInfo(Slice).pointer.size != .slice) return null;
        const V = @typeInfo(Slice).pointer.child;
        return if (T == json.ArrayHashMap(V)) V else null;
    }

    fn readMap(self: *Parser, comptime V: type) json.ParseError(json.Scanner)!json.ArrayHashMap(V) {
        if (!self.consume('{')) return error.UnexpectedToken;
        self.skipWhitespace();
        var result: json.ArrayHashMap(V) = .{};
        errdefer result.deinit(self.allocator);
        if (!self.consume('}')) {
            while (true) {
                // std.json.ArrayHashMap uses nextAlloc for keys, independently
                // of the caller's explicit value limit.
                const name = try self.key(json.default_max_value_len);
                const stored = if (name == .direct and self.allocate_strings == .alloc_always)
                    try self.allocator.dupe(u8, name.slice())
                else
                    name.slice();
                const entry = try result.map.getOrPut(self.allocator, stored);
                if (entry.found_existing and self.options.duplicate_field_behavior == .@"error") return error.DuplicateField;
                const value = try self.readNested(V);
                if (!entry.found_existing or self.options.duplicate_field_behavior == .use_last) entry.value_ptr.* = value;
                self.skipWhitespace();
                if (self.consume('}')) break;
                if (!self.consume(',')) return error.SyntaxError;
                self.skipWhitespace();
            }
        }
        return result;
    }

    fn dynamic(self: *Parser) json.ParseError(json.Scanner)!json.Value {
        if (self.atEnd()) return error.UnexpectedEndOfInput;
        switch (self.input[self.pos]) {
            '"' => return .{ .string = try self.parseStringAlloc() },
            't', 'f' => return .{ .bool = try self.parseBool() },
            'n' => return if (self.consumeNull()) .null else error.UnexpectedToken,
            '[', '{' => {
                // Keep the common shallow case on this cursor. Hand very deep
                // subtrees to the iterative scanner to bound stack usage.
                if (self.record_depth >= 32) return self.customValue(json.Value);
                self.record_depth += 1;
                defer self.record_depth -= 1;
                return self.dynamicContainer();
            },
            else => {
                if (self.options.parse_numbers) return self.shortNumber(json.Value);
                return .{ .number_string = try self.allocator.dupe(u8, try self.parseNumberLikeSlice()) };
            },
        }
    }

    fn dynamicContainer(self: *Parser) json.ParseError(json.Scanner)!json.Value {
        const is_array = self.input[self.pos] == '[';
        const end: u8 = if (is_array) ']' else '}';
        self.pos += 1;
        self.skipWhitespace();
        var result: json.Value = if (is_array) .{ .array = json.Array.init(self.allocator) } else .{ .object = .empty };
        if (self.consume(end)) return result;
        while (true) {
            if (is_array) {
                try result.array.append(try self.dynamic());
            } else {
                // Value owns its strings even when the enclosing record borrows.
                const name = try self.key(self.max_value_len);
                const key_bytes = switch (name) {
                    .allocated => |bytes| bytes,
                    .direct => |bytes| try self.allocator.dupe(u8, bytes),
                };
                // The scanner validates discarded duplicate values as well.
                const value = try self.dynamic();
                const entry = try result.object.getOrPut(self.allocator, key_bytes);
                if (entry.found_existing and self.options.duplicate_field_behavior == .@"error") return error.DuplicateField;
                if (!entry.found_existing or self.options.duplicate_field_behavior == .use_last) entry.value_ptr.* = value;
            }
            self.skipWhitespace();
            if (self.consume(end)) return result;
            if (!self.consume(',')) return error.SyntaxError;
            self.skipWhitespace();
        }
    }

    pub fn readNested(self: *Parser, comptime T: type) json.ParseError(json.Scanner)!T {
        if (T == json.Value) return self.dynamic();
        // Only generated unions with a value-based scanner hook opt in.
        if (comptime @typeInfo(T) == .@"union" and @hasDecl(T, "openApiValueUnion") and T.openApiValueUnion) {
            var options = self.options;
            options.allocate = self.allocate_strings;
            options.max_value_len = self.max_value_len;
            return T.jsonParseFromValue(self.allocator, try self.dynamic(), options);
        }
        if (comptime mapValue(T)) |V| return self.readMap(V);
        if (comptime @typeInfo(T) == .pointer and record.collection(T) and record.supports(@typeInfo(T).pointer.child)) {
            const Child = @typeInfo(T).pointer.child;
            const bytes = try self.recordSlice(.of(Child), record.get(Child));
            return @as([*]Child, @ptrCast(bytes.ptr))[0 .. bytes.len / @sizeOf(Child)];
        }
        if (comptime record.supports(T)) {
            var value: T = undefined;
            try self.readRecord(record.get(T), @ptrCast(&value));
            return value;
        }
        if (comptime @typeInfo(T) == .@"enum" and std.meta.hasFn(T, "openApiEnumFromString")) {
            // Generated jsonParse expects a single, unescaped string token.
            if (self.atEnd() or self.input[self.pos] != '"') return error.UnexpectedToken;
            const str = try self.parseString();
            defer str.deinit(self.allocator);
            if (str == .allocated) return error.UnexpectedToken;
            return T.openApiEnumFromString(str.slice());
        }
        if (T == raw_json.RawValue or T == raw_json.RawObject) {
            // Unescaped, whitespace-free values already match the compact
            // representation emitted by Raw.jsonParse. Keep independent ownership.
            const start = self.pos;
            if (T == raw_json.RawObject and (self.atEnd() or self.input[start] != '{')) return error.UnexpectedToken;
            if (self.options.max_value_len == null) {
                try self.skipUnknown();
                const bytes = self.input[start..self.pos];
                if (bytes.len <= raw_json.max_raw_nesting * 2 and
                    std.mem.indexOfAny(u8, bytes, " \t\r\n\\") == null)
                    return .{ .bytes = try self.allocator.dupe(u8, bytes) };
                self.pos = start;
            }
        }
        if (comptime record.Kind.of(T) != null) return self.parseType(T);
        switch (@typeInfo(T)) {
            .optional => |o| return if (self.consumeNull()) null else try self.readNested(o.child),
            .pointer => |p| if (p.size == .slice and p.sentinel() == null) return self.parseSlice(T, p.child, true),
            .array => |a| if (a.sentinel() == null) return self.parseArray(T, a.child, a.len, true),
            else => {},
        }
        return self.customValue(T);
    }

    fn parseType(self: *Parser, comptime T: type) json.ParseError(json.Scanner)!T {
        if (T == json.Value) {
            return @import("simd_value.zig").parseField(self.allocator, self.input, self.options, self.structural_index, &self.pos, &self.quote_cursor);
        }
        if (comptime std.meta.hasFn(T, "jsonParseFromSliceLeaky")) {
            const raw = try self.captureValueSliceForStdlib();
            return T.jsonParseFromSliceLeaky(self.allocator, raw, self.options);
        }
        if (comptime std.meta.hasFn(T, "jsonParse") and !hasOpenApiFieldMetadata(T)) {
            return self.parseViaStdlibSubtree(T);
        }

        switch (@typeInfo(T)) {
            .bool => return self.parseBool(),
            .float, .comptime_float => return self.parseFloat(T),
            .int, .comptime_int => return self.parseInt(T),
            .optional => |info| {
                if (self.startsWith("null")) {
                    self.pos += 4;
                    return null;
                }
                return try self.parseType(info.child);
            },
            .@"enum" => return self.parseEnum(T),
            .@"union" => |info| return self.parseUnion(T, info),
            .@"struct" => |info| {
                if (info.is_tuple) return self.parseTupleStruct(T, info);
                return self.parseStruct(T, info);
            },
            .array => |info| return self.parseArray(T, info.child, info.len, false),
            .vector => |info| return self.parseVector(T, info.child, info.len),
            .pointer => |info| return switch (info.size) {
                .slice => self.parseSlice(T, info.child, false),
                .one => self.parseOnePointer(T, info.child),
                else => @compileError("pointer size not supported by simd_typed: " ++ @typeName(T)),
            },
            else => @compileError("type not supported by simd_typed: " ++ @typeName(T)),
        }
    }

    fn parseViaStdlibSubtree(self: *Parser, comptime T: type) json.ParseError(json.Scanner)!T {
        const raw = try self.captureValueSliceForStdlib();
        return std.json.parseFromSliceLeaky(T, self.allocator, raw, self.options);
    }

    fn parseBool(self: *Parser) json.ParseError(json.Scanner)!bool {
        if (self.startsWith("true")) {
            self.pos += 4;
            return true;
        }
        if (self.startsWith("false")) {
            self.pos += 5;
            return false;
        }
        return error.UnexpectedToken;
    }

    fn parseFloat(self: *Parser, comptime T: type) json.ParseError(json.Scanner)!T {
        if (!self.atEnd() and self.input[self.pos] == '"') {
            const owned = try self.parseStringAlloc();
            defer self.allocator.free(owned);
            return try std.fmt.parseFloat(T, owned);
        }

        const slice = try self.parseNumberLikeSlice();
        return try std.fmt.parseFloat(T, slice);
    }

    fn parseInt(self: *Parser, comptime T: type) json.ParseError(json.Scanner)!T {
        if (!self.atEnd() and self.input[self.pos] == '"') {
            const str = try self.parseString();
            defer str.deinit(self.allocator);
            return self.integer(T, str.slice());
        }
        return self.integer(T, try self.parseNumberLikeSlice());
    }

    fn integer(self: *Parser, comptime T: type, text: []const u8) json.ParseError(json.Scanner)!T {
        if (json.isNumberFormattedLikeAnInteger(text)) return std.fmt.parseInt(T, text, 10);
        // f128 represents every integer in the record vocabulary exactly.
        // Retain stdlib coercion for types outside that range.
        if (@typeInfo(T) != .int or @bitSizeOf(T) > 64)
            return json.parseFromValueLeaky(T, self.allocator, .{ .number_string = text }, self.options);
        const number = try std.fmt.parseFloat(f128, text);
        if (@round(number) != number) return error.InvalidNumber;
        if (number < @as(f128, @floatFromInt(std.math.minInt(T))) or
            number > @as(f128, @floatFromInt(std.math.maxInt(T)))) return error.Overflow;
        return @intFromFloat(number);
    }

    fn parseEnum(self: *Parser, comptime T: type) json.ParseError(json.Scanner)!T {
        if (!self.atEnd() and self.input[self.pos] == '"') {
            const owned = try self.parseStringAlloc();
            defer self.allocator.free(owned);
            return enumFromSlice(T, owned);
        }
        return enumFromSlice(T, try self.parseNumberLikeSlice());
    }

    // Match std.json slice parsing. Converting through Value would invoke
    // jsonParseFromValue even on enums without a custom slice parser.
    fn enumFromSlice(comptime T: type, text: []const u8) !T {
        if (std.meta.stringToEnum(T, text)) |value| return value;
        if (!json.isNumberFormattedLikeAnInteger(text)) return error.InvalidEnumTag;
        const tag = std.fmt.parseInt(@typeInfo(T).@"enum".tag_type, text, 10) catch return error.InvalidEnumTag;
        return std.enums.fromInt(T, tag) orelse error.InvalidEnumTag;
    }

    fn parseStruct(self: *Parser, comptime T: type, comptime info: std.builtin.Type.Struct) json.ParseError(json.Scanner)!T {
        @setEvalBranchQuota(100_000);
        if (self.atEnd()) return error.UnexpectedEndOfInput;
        if (self.input[self.pos] != '{') return error.UnexpectedToken;
        self.pos += 1;
        self.skipWhitespace();

        var result: T = undefined;
        var seen = @as([info.field_names.len]bool, @splat(false));

        if (!self.atEnd() and self.input[self.pos] == '}') {
            self.pos += 1;
            try fillDefaults(T, &result, &seen);
            return result;
        }

        while (true) {
            if (self.atEnd()) return error.UnexpectedEndOfInput;
            if (self.input[self.pos] != '"') return error.UnexpectedToken;

            const field_name = try self.parseString();
            defer field_name.deinit(self.allocator);

            self.skipWhitespace();
            if (self.atEnd()) return error.UnexpectedEndOfInput;
            if (self.input[self.pos] != ':') return error.UnexpectedToken;
            self.pos += 1;
            self.skipWhitespace();

            var matched = false;
            inline for (info.field_names, info.field_types, 0..) |field_name_zig, Field, i| {
                const json_field_name = comptime structFieldJsonName(T, field_name_zig, i);
                if (std.mem.eql(u8, json_field_name, field_name.slice())) {
                    if (comptime structFieldRejectsNull(T, field_name_zig, i)) {
                        if (self.startsWith("null")) return error.UnexpectedToken;
                    }
                    if (seen[i]) {
                        switch (self.options.duplicate_field_behavior) {
                            .use_first => {
                                _ = try self.parseType(Field);
                                matched = true;
                                break;
                            },
                            .@"error" => return error.DuplicateField,
                            .use_last => {},
                        }
                    }
                    @field(result, field_name_zig) = try self.parseType(Field);
                    seen[i] = true;
                    matched = true;
                    break;
                }
            }

            if (!matched) {
                if (self.options.ignore_unknown_fields) {
                    try self.skipValue();
                } else {
                    return error.UnknownField;
                }
            }

            self.skipWhitespace();
            if (self.atEnd()) return error.UnexpectedEndOfInput;
            switch (self.input[self.pos]) {
                ',' => {
                    self.pos += 1;
                    self.skipWhitespace();
                },
                '}' => {
                    self.pos += 1;
                    try fillDefaults(T, &result, &seen);
                    return result;
                },
                else => return error.UnexpectedToken,
            }
        }
    }

    fn structFieldJsonName(comptime T: type, comptime zig_name: []const u8, comptime field_index: usize) []const u8 {
        if (!hasOpenApiFieldMetadata(T)) return zig_name;
        const metadata = T.openApiFieldMetadata;
        const field_names = @typeInfo(T).@"struct".field_names;
        if (metadata.len != field_names.len)
            @compileError("OpenAPI field metadata must match the generated struct");
        if (!std.mem.eql(u8, zig_name, metadata[field_index][1]))
            @compileError("OpenAPI field metadata order does not match the generated struct");
        return metadata[field_index][0];
    }

    fn structFieldRejectsNull(comptime T: type, comptime zig_name: []const u8, comptime field_index: usize) bool {
        if (!hasOpenApiFieldMetadata(T)) return false;
        _ = structFieldJsonName(T, zig_name, field_index);
        return T.openApiFieldMetadata[field_index][2];
    }

    fn parseTupleStruct(self: *Parser, comptime T: type, comptime info: std.builtin.Type.Struct) json.ParseError(json.Scanner)!T {
        if (self.atEnd()) return error.UnexpectedEndOfInput;
        if (self.input[self.pos] != '[') return error.UnexpectedToken;
        self.pos += 1;
        self.skipWhitespace();

        var result: T = undefined;

        inline for (info.field_types, 0..) |Field, i| {
            if (self.atEnd()) return error.UnexpectedEndOfInput;
            if (i > 0) {
                if (self.input[self.pos] != ',') return error.UnexpectedToken;
                self.pos += 1;
                self.skipWhitespace();
            }
            result[i] = try self.parseType(Field);
            self.skipWhitespace();
        }

        if (self.atEnd()) return error.UnexpectedEndOfInput;
        if (self.input[self.pos] != ']') return error.UnexpectedToken;
        self.pos += 1;
        return result;
    }

    fn parseVector(self: *Parser, comptime T: type, comptime Child: type, comptime len: usize) json.ParseError(json.Scanner)!T {
        if (self.atEnd()) return error.UnexpectedEndOfInput;
        if (self.input[self.pos] != '[') return error.UnexpectedToken;

        const A = [len]Child;
        const arr: A = try self.parseArray(A, Child, len, false);
        return arr;
    }

    fn parseUnion(self: *Parser, comptime T: type, comptime info: std.builtin.Type.Union) json.ParseError(json.Scanner)!T {
        if (info.tag_type == null) @compileError("untagged unions are not supported by simd_typed yet");
        if (self.atEnd()) return error.UnexpectedEndOfInput;
        if (self.input[self.pos] != '{') return error.UnexpectedToken;
        self.pos += 1;
        self.skipWhitespace();

        if (self.atEnd()) return error.UnexpectedEndOfInput;
        if (self.input[self.pos] != '"') return error.UnexpectedToken;

        const field_name = try self.parseString();
        defer field_name.deinit(self.allocator);

        self.skipWhitespace();
        if (self.atEnd()) return error.UnexpectedEndOfInput;
        if (self.input[self.pos] != ':') return error.UnexpectedToken;
        self.pos += 1;
        self.skipWhitespace();

        inline for (info.field_names, info.field_types) |field_name_zig, Field| {
            if (std.mem.eql(u8, field_name_zig, field_name.slice())) {
                const result = if (Field == void)
                    try self.parseVoidPayloadUnion(T, field_name_zig)
                else
                    @unionInit(T, field_name_zig, try self.parseType(Field));

                self.skipWhitespace();
                if (self.atEnd()) return error.UnexpectedEndOfInput;
                if (self.input[self.pos] != '}') return error.UnexpectedToken;
                self.pos += 1;
                return result;
            }
        }

        return error.UnknownField;
    }

    fn parseVoidPayloadUnion(self: *Parser, comptime T: type, comptime field_name: []const u8) json.ParseError(json.Scanner)!T {
        if (self.atEnd()) return error.UnexpectedEndOfInput;
        if (self.input[self.pos] != '{') return error.UnexpectedToken;
        self.pos += 1;
        self.skipWhitespace();
        if (self.atEnd()) return error.UnexpectedEndOfInput;
        if (self.input[self.pos] != '}') return error.UnexpectedToken;
        self.pos += 1;
        return @unionInit(T, field_name, {});
    }

    const ParsedString = union(enum) {
        direct: []const u8,
        allocated: []u8,

        fn slice(self: ParsedString) []const u8 {
            return switch (self) {
                .direct => |s| s,
                .allocated => |s| s,
            };
        }

        pub fn deinit(self: ParsedString, allocator: Allocator) void {
            switch (self) {
                .direct => {},
                .allocated => |s| allocator.free(s),
            }
        }
    };

    fn parseArray(self: *Parser, comptime T: type, comptime Child: type, comptime len: usize, comptime nested: bool) json.ParseError(json.Scanner)!T {
        if (Child == u8 and !self.atEnd() and self.input[self.pos] == '"') {
            const s = try self.parseStringAlloc();
            defer self.allocator.free(s);
            if (s.len != len) return error.LengthMismatch;
            var result: T = undefined;
            @memcpy(result[0..], s);
            return result;
        }

        if (self.atEnd()) return error.UnexpectedEndOfInput;
        if (self.input[self.pos] != '[') return error.UnexpectedToken;
        self.pos += 1;
        self.skipWhitespace();

        var result: T = undefined;
        var i: usize = 0;
        if (!self.atEnd() and self.input[self.pos] == ']') {
            if (len != 0) return error.LengthMismatch;
            self.pos += 1;
            return result;
        }

        while (true) {
            if (i >= len) return error.LengthMismatch;
            result[i] = if (nested and (Child == f32 or Child == f64)) try self.shortNumber(Child) else if (nested) try self.readNested(Child) else try self.parseType(Child);
            i += 1;

            self.skipWhitespace();
            if (self.atEnd()) return error.UnexpectedEndOfInput;
            switch (self.input[self.pos]) {
                ',' => {
                    self.pos += 1;
                    self.skipWhitespace();
                },
                ']' => {
                    self.pos += 1;
                    if (i != len) return error.LengthMismatch;
                    return result;
                },
                else => return error.UnexpectedToken,
            }
        }
    }

    // Validate and accumulate short decimals in the same pass. Up to seven
    // digits fit exactly in both f32 and f64, including the power of ten.
    // Leave the cursor untouched for quoted, long or exponential numbers.
    fn shortNumber(self: *Parser, comptime T: type) json.ParseError(json.Scanner)!T {
        const src = self.input[self.pos..];
        if (src.len == 0) return error.UnexpectedEndOfInput;
        const negative = src[0] == '-';
        const first: usize = @intFromBool(negative);
        if (first >= src.len or !std.ascii.isDigit(src[first])) return self.generalNumber(T);
        var i = first + 1;
        var numerator: u32 = src[first] - '0';
        if (numerator != 0) {
            while (i < src.len and std.ascii.isDigit(src[i])) : (i += 1) {
                if (i - first == 7) return self.generalNumber(T);
                numerator = numerator * 10 + (src[i] - '0');
            }
        }
        var denominator: u32 = 1;
        if (i < src.len and src[i] == '.') {
            i += 1;
            const fraction = i;
            while (i < src.len and std.ascii.isDigit(src[i])) : (i += 1) {
                if (i - first == 8) return self.generalNumber(T);
                numerator = numerator * 10 + (src[i] - '0');
                denominator *= 10;
            }
            if (i == fraction) {
                if (T == json.Value) return error.InvalidNumber;
                return error.UnexpectedToken;
            }
        }
        if (i < src.len) switch (src[i]) {
            ',', ']', '}', ' ', '\n', '\r', '\t' => {},
            else => return self.generalNumber(T),
        };
        if (i > self.max_value_len) return error.ValueTooLong;
        self.pos += i;
        if (T == json.Value and denominator == 1 and !(negative and numerator == 0)) {
            const integer_value: i64 = numerator;
            return json.Value{ .integer = if (negative) -integer_value else integer_value };
        }
        const Float = if (T == json.Value) f64 else T;
        const value = @as(Float, @floatFromInt(numerator)) / @as(Float, @floatFromInt(denominator));
        if (T == json.Value) return json.Value{ .float = if (negative) -value else value };
        return if (negative) -value else value;
    }

    inline fn generalNumber(self: *Parser, comptime T: type) json.ParseError(json.Scanner)!T {
        if (T != json.Value) return self.parseFloat(T);
        var value = json.Value.parseFromNumberSlice(try self.parseNumberLikeSlice());
        if (value == .number_string) value.number_string = try self.allocator.dupe(u8, value.number_string);
        return value;
    }

    fn parseSlice(self: *Parser, comptime T: type, comptime Child: type, comptime nested: bool) json.ParseError(json.Scanner)!T {
        if (self.atEnd()) return error.UnexpectedEndOfInput;
        if (Child == u8 and self.input[self.pos] == '"') return self.parseStringSlice(T);
        if (self.input[self.pos] != '[') return error.UnexpectedToken;
        self.pos += 1;
        self.skipWhitespace();

        var list = std.ArrayListUnmanaged(Child).empty;
        errdefer list.deinit(self.allocator);
        if (self.atEnd()) return error.UnexpectedEndOfInput;
        if (self.input[self.pos] != ']') {
            while (true) {
                const vector = nested and (Child == f32 or Child == f64);
                const item = if (vector) try self.shortNumber(Child) else if (nested) try self.readNested(Child) else try self.parseType(Child);
                // Debug doesn't inline the growable list and whitespace helpers.
                // Keep the common compact vector path in this loop.
                const compact = vector and builtin.mode == .debug;
                if (compact and list.items.len < list.capacity) {
                    const i = list.items.len;
                    list.items.len += 1;
                    list.items[i] = item;
                } else try list.append(self.allocator, item);
                if (self.pos < self.input.len and self.input[self.pos] == ',') {
                    self.pos += 1;
                    if (!compact or (self.pos < self.input.len and self.input[self.pos] <= ' ')) self.skipWhitespace();
                    continue;
                }
                self.skipWhitespace();
                if (self.atEnd()) return error.UnexpectedEndOfInput;
                switch (self.input[self.pos]) {
                    ',' => {
                        self.pos += 1;
                        self.skipWhitespace();
                    },
                    ']' => break,
                    else => return error.UnexpectedToken,
                }
            }
        }
        self.pos += 1;
        if (comptime @typeInfo(T).pointer.sentinel()) |sentinel| {
            return list.toOwnedSliceSentinel(self.allocator, sentinel);
        }
        return list.toOwnedSlice(self.allocator);
    }

    fn parseOnePointer(self: *Parser, comptime T: type, comptime Child: type) json.ParseError(json.Scanner)!T {
        const ptr = try self.allocator.create(Child);
        errdefer self.allocator.destroy(ptr);
        ptr.* = try self.parseType(Child);
        return ptr;
    }

    fn skipValue(self: *Parser) json.ParseError(json.Scanner)!void {
        if (self.atEnd()) return error.UnexpectedEndOfInput;
        switch (self.input[self.pos]) {
            '{' => {
                self.pos += 1;
                self.skipWhitespace();
                if (!self.atEnd() and self.input[self.pos] == '}') {
                    self.pos += 1;
                    return;
                }
                while (true) {
                    if (self.atEnd() or self.input[self.pos] != '"') return error.UnexpectedToken;
                    try self.skipString();
                    self.skipWhitespace();
                    if (self.atEnd() or self.input[self.pos] != ':') return error.UnexpectedToken;
                    self.pos += 1;
                    self.skipWhitespace();
                    try self.skipValue();
                    self.skipWhitespace();
                    if (self.atEnd()) return error.UnexpectedEndOfInput;
                    switch (self.input[self.pos]) {
                        ',' => {
                            self.pos += 1;
                            self.skipWhitespace();
                        },
                        '}' => {
                            self.pos += 1;
                            return;
                        },
                        else => return error.UnexpectedToken,
                    }
                }
            },
            '[' => {
                self.pos += 1;
                self.skipWhitespace();
                if (!self.atEnd() and self.input[self.pos] == ']') {
                    self.pos += 1;
                    return;
                }
                while (true) {
                    try self.skipValue();
                    self.skipWhitespace();
                    if (self.atEnd()) return error.UnexpectedEndOfInput;
                    switch (self.input[self.pos]) {
                        ',' => {
                            self.pos += 1;
                            self.skipWhitespace();
                        },
                        ']' => {
                            self.pos += 1;
                            return;
                        },
                        else => return error.UnexpectedToken,
                    }
                }
            },
            '"' => try self.skipString(),
            't', 'f', 'n', '-', '0'...'9' => try self.skipScalar(),
            else => return error.UnexpectedToken,
        }
    }

    fn skipScalar(self: *Parser) json.ParseError(json.Scanner)!void {
        if (self.atEnd()) return error.UnexpectedEndOfInput;
        switch (self.input[self.pos]) {
            't' => try self.skipLiteral("true"),
            'f' => try self.skipLiteral("false"),
            'n' => try self.skipLiteral("null"),
            '-', '0'...'9' => try self.skipNumberLike(),
            else => return error.UnexpectedToken,
        }
    }

    inline fn skipLiteral(self: *Parser, comptime literal: []const u8) json.ParseError(json.Scanner)!void {
        if (self.input.len - self.pos < literal.len) return error.UnexpectedToken;
        inline for (literal, 0..) |c, i| {
            if (self.input[self.pos + i] != c) return error.UnexpectedToken;
        }
        self.pos += literal.len;
    }

    fn skipNumberLike(self: *Parser) json.ParseError(json.Scanner)!void {
        const len = try numberLength(self.input[self.pos..]);
        if (len > self.max_value_len) return error.ValueTooLong;
        self.pos += len;
    }

    fn parseNumberLikeSlice(self: *Parser) json.ParseError(json.Scanner)![]const u8 {
        const start = self.pos;
        try self.skipNumberLike();
        return self.input[start..self.pos];
    }

    fn captureValueSliceForStdlib(self: *Parser) json.ParseError(json.Scanner)![]const u8 {
        const start = self.pos;
        const end = try self.findValueEndByStructural();
        self.pos = end;
        return self.input[start..end];
    }

    fn findValueEndByStructural(self: *Parser) json.ParseError(json.Scanner)!usize {
        if (self.atEnd()) return error.UnexpectedEndOfInput;

        return switch (self.input[self.pos]) {
            '"' => (try self.currentStringClosingQuote()) + 1,
            '{', '[' => self.findCompositeEndByStructural(),
            else => self.findPrimitiveEnd(),
        };
    }

    fn findCompositeEndByStructural(self: *Parser) json.ParseError(json.Scanner)!usize {
        std.debug.assert(self.input[self.pos] == '{' or self.input[self.pos] == '[');

        self.syncStructuralCursor();
        if (self.structural_cursor >= self.structural_offsets.len or self.structural_offsets[self.structural_cursor] != self.pos) {
            return error.SyntaxError;
        }

        var depth: usize = 0;
        var cursor = self.structural_cursor;
        while (cursor < self.structural_offsets.len) : (cursor += 1) {
            const offset = self.structural_offsets[cursor];
            switch (self.input[offset]) {
                '{', '[' => depth += 1,
                '}', ']' => {
                    if (depth == 0) return error.SyntaxError;
                    depth -= 1;
                    if (depth == 0) {
                        self.structural_cursor = cursor + 1;
                        return offset + 1;
                    }
                },
                else => {},
            }
        }

        return error.UnexpectedEndOfInput;
    }

    fn findPrimitiveEnd(self: *Parser) usize {
        return std.mem.indexOfAnyPos(u8, self.input, self.pos, " \t\r\n{}[]:,") orelse self.input.len;
    }

    fn parseStringSlice(self: *Parser, comptime T: type) json.ParseError(json.Scanner)!T {
        const ptr_info = @typeInfo(T).pointer;
        std.debug.assert(ptr_info.size == .slice and ptr_info.child == u8);

        if (ptr_info.attrs.@"const" and ptr_info.sentinel() == null and self.allocate_strings == .alloc_if_needed) {
            // The caller retains any allocation made while decoding escapes.
            return (try self.parseString()).slice();
        }

        const owned = try self.parseStringAlloc();
        if (ptr_info.sentinel()) |sentinel| {
            const out = try self.allocator.allocSentinel(u8, owned.len, sentinel);
            @memcpy(out[0..owned.len], owned);
            self.allocator.free(owned);
            return out;
        }
        return owned;
    }

    fn parseString(self: *Parser) json.ParseError(json.Scanner)!ParsedString {
        std.debug.assert(self.input[self.pos] == '"');

        const closing_quote = try self.currentStringClosingQuote();
        const direct_content = self.input[self.pos + 1 .. closing_quote];
        // With no quote index, currentStringClosingQuote already checked
        // this exact string for escapes and controls.
        const borrow = if (self.quote_offsets.len == 0) !self.has_escapes else strings.canBorrow(self.has_escapes, self.has_string_controls, direct_content);
        if (borrow) {
            if (direct_content.len > self.max_value_len) return error.ValueTooLong;
            self.pos = closing_quote + 1;
            self.quote_cursor += 2;
            return .{ .direct = direct_content };
        }

        const decoded = try strings.decodeAlloc(self.allocator, direct_content, self.max_value_len);
        self.pos = closing_quote + 1;
        self.quote_cursor += 2;
        return .{ .allocated = decoded };
    }

    fn skipString(self: *Parser) json.ParseError(json.Scanner)!void {
        std.debug.assert(self.input[self.pos] == '"');

        if (self.quote_offsets.len == 0) {
            const start = self.pos + 1;
            var i = start;
            while (i < self.input.len) {
                const c = self.input[i];
                i += 1;
                switch (c) {
                    '"' => {
                        if (i - start - 1 > self.max_value_len) return error.ValueTooLong;
                        self.pos = i;
                        return;
                    },
                    '\\' => try validateEscape(self.input, &i),
                    0...0x1f => return error.SyntaxError,
                    else => {},
                }
            }
            return error.UnexpectedEndOfInput;
        }
        const closing_quote = try self.currentStringClosingQuote();
        const content = self.input[self.pos + 1 .. closing_quote];

        if (!strings.canBorrow(self.has_escapes, self.has_string_controls, content)) {
            try validateEscapedStringContent(content);
        }

        if (content.len > self.max_value_len) return error.ValueTooLong;
        self.pos = closing_quote + 1;
        self.quote_cursor += 2;
    }

    fn parseStringAlloc(self: *Parser) json.ParseError(json.Scanner)![]u8 {
        return switch (try self.parseString()) {
            .direct => |content| self.allocator.dupe(u8, content),
            .allocated => |decoded| decoded,
        };
    }

    fn skipWhitespace(self: *Parser) void {
        while (!self.atEnd()) {
            switch (self.input[self.pos]) {
                ' ', '\t', '\r', '\n' => self.pos += 1,
                else => return,
            }
        }
    }

    fn startsWith(self: *const Parser, comptime needle: []const u8) bool {
        if (self.pos + needle.len > self.input.len) return false;
        if (x86_fast) return std.mem.eql(u8, self.input[self.pos .. self.pos + needle.len], needle);
        // Compare the complete null, true or false literal at its known width.
        const Word = @Int(.unsigned, needle.len * 8);
        const input = self.input[self.pos..][0..needle.len];
        return std.mem.readInt(Word, input, .little) == comptime std.mem.readInt(Word, needle[0..needle.len], .little);
    }

    fn currentStringClosingQuote(self: *Parser) json.ParseError(json.Scanner)!usize {
        if (self.quote_offsets.len == 0) {
            // Without an index, collect the escape/control flags in the same
            // pass that finds the end of the string.
            self.has_escapes = false;
            self.has_string_controls = false;
            var i = self.pos + 1;
            while (i < self.input.len) : (i += 1) {
                switch (self.input[i]) {
                    '"' => return i,
                    '\\' => {
                        self.has_escapes = true;
                        i += 1;
                    },
                    0...0x1f => return error.SyntaxError,
                    else => {},
                }
            }
            return error.UnexpectedEndOfInput;
        }
        self.syncQuoteCursor();
        if (self.quote_cursor >= self.quote_offsets.len or self.quote_offsets[self.quote_cursor] != self.pos) {
            return error.SyntaxError;
        }
        if (self.quote_cursor + 1 >= self.quote_offsets.len) return error.UnexpectedEndOfInput;
        return self.quote_offsets[self.quote_cursor + 1];
    }

    fn validateEscape(content: []const u8, index: *usize) json.ParseError(json.Scanner)!void {
        if (index.* >= content.len) return error.SyntaxError;
        const c = content[index.*];
        index.* += 1;
        switch (c) {
            '"', '\\', '/', 'b', 'f', 'n', 'r', 't' => {},
            'u' => _ = try strings.decodeUnicodeEscapeFromSlice(content, index),
            else => return error.SyntaxError,
        }
    }

    fn validateEscapedStringContent(content: []const u8) json.ParseError(json.Scanner)!void {
        var i: usize = 0;
        while (i < content.len) {
            const b = content[i];
            switch (b) {
                '\\' => {
                    i += 1;
                    try validateEscape(content, &i);
                },
                0...0x1F => return error.SyntaxError,
                else => i += 1,
            }
        }
    }

    fn syncQuoteCursor(self: *Parser) void {
        while (self.quote_cursor < self.quote_offsets.len and self.quote_offsets[self.quote_cursor] < self.pos) {
            self.quote_cursor += 1;
        }
    }

    fn syncStructuralCursor(self: *Parser) void {
        while (self.structural_cursor < self.structural_offsets.len and self.structural_offsets[self.structural_cursor] < self.pos) {
            self.structural_cursor += 1;
        }
    }

    fn quoteCursorAdvanceOnClosing(self: *Parser) void {
        if (self.quote_cursor < self.quote_offsets.len and self.quote_offsets[self.quote_cursor] == self.pos) {
            self.quote_cursor += 1;
            return;
        }
        self.syncQuoteCursor();
        if (self.quote_cursor < self.quote_offsets.len and self.quote_offsets[self.quote_cursor] == self.pos) {
            self.quote_cursor += 1;
        }
    }

    inline fn atEnd(self: *const Parser) bool {
        _ = self.structural_index;
        return self.pos >= self.input.len;
    }
};

// Scan and validate once. The caller owns the delimiter and container state.
fn numberLength(slice: []const u8) json.ParseError(json.Scanner)!usize {
    if (slice.len == 0) return error.UnexpectedToken;

    var i: usize = 0;
    if (slice[i] == '-') {
        i += 1;
        if (i == slice.len) return error.UnexpectedToken;
    }

    switch (slice[i]) {
        '0' => {
            i += 1;
            if (i < slice.len and std.ascii.isDigit(slice[i])) return error.UnexpectedToken;
        },
        '1'...'9' => {
            i += 1;
            while (i < slice.len and std.ascii.isDigit(slice[i])) : (i += 1) {}
        },
        else => return error.UnexpectedToken,
    }

    if (i < slice.len and slice[i] == '.') {
        i += 1;
        if (i == slice.len or !std.ascii.isDigit(slice[i])) return error.InvalidNumber;
        while (i < slice.len and std.ascii.isDigit(slice[i])) : (i += 1) {}
    }

    if (i < slice.len and (slice[i] == 'e' or slice[i] == 'E')) {
        i += 1;
        if (i == slice.len) return error.InvalidNumber;
        if (slice[i] == '+' or slice[i] == '-') {
            i += 1;
            if (i == slice.len) return error.InvalidNumber;
        }
        if (!std.ascii.isDigit(slice[i])) return error.InvalidNumber;
        while (i < slice.len and std.ascii.isDigit(slice[i])) : (i += 1) {}
    }

    if (i < slice.len) switch (slice[i]) {
        ',', '}', ']', ' ', '\n', '\r', '\t' => {},
        else => return error.UnexpectedToken,
    };
    return i;
}

fn fillDefaults(comptime T: type, result: *T, seen: []bool) json.ParseFromValueError!void {
    const info = @typeInfo(T).@"struct";
    inline for (info.field_names, info.field_types, info.field_attrs, 0..) |reflected_name, Field, attrs, i| {
        // A nullable field still requires a key unless a default was declared.
        if (!seen[i]) @field(result.*, reflected_name) = attrs.defaultValue(Field) orelse return error.MissingField;
    }
}

test "simd typed parser parses nested structs arrays and escapes natively" {
    const alloc = std.testing.allocator;
    const T = struct {
        name: []const u8,
        count: u32,
        enabled: bool = false,
        tags: []const []const u8,
        sub: struct {
            msg: []const u8,
        },
    };

    const raw =
        \\{"name":"ada","count":"7","tags":["x","y"],"sub":{"msg":"line\n"}}
    ;

    var structural = try simd_stage1.buildStructuralIndexAlloc(alloc, raw);
    defer structural.deinit(alloc);

    var parsed = try parseFromSlice(T, alloc, raw, .{}, structural);
    defer parsed.deinit();

    try std.testing.expectEqualStrings("ada", parsed.value.name);
    try std.testing.expectEqual(@as(u32, 7), parsed.value.count);
    try std.testing.expectEqual(false, parsed.value.enabled);
    try std.testing.expectEqualStrings("x", parsed.value.tags[0]);
    try std.testing.expectEqualStrings("line\n", parsed.value.sub.msg);
}

test "simd typed parser handles duplicate and unknown fields" {
    const alloc = std.testing.allocator;
    const T = struct {
        count: u32 = 0,
    };
    const raw = "{\"count\":1,\"count\":2,\"extra\":true}";

    var structural = try simd_stage1.buildStructuralIndexAlloc(alloc, raw);
    defer structural.deinit(alloc);

    var parsed = try parseFromSlice(T, alloc, raw, .{
        .duplicate_field_behavior = .use_last,
        .ignore_unknown_fields = true,
    }, structural);
    defer parsed.deinit();
    try std.testing.expectEqual(@as(u32, 2), parsed.value.count);
}

test "simd typed parser skips unknown nested values without allocating discarded strings" {
    const alloc = std.testing.allocator;
    const T = struct {
        count: u32,
    };
    const raw =
        \\{"count":1,"extra":{"msg":"line\\n","list":["alpha","beta"],"nested":{"emoji":"\uD83D\uDE00"}}}
    ;

    var structural = try simd_stage1.buildStructuralIndexAlloc(alloc, raw);
    defer structural.deinit(alloc);

    var buf: [16]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&buf);

    const parsed = try parseFromSliceLeaky(T, fba.allocator(), raw, .{
        .ignore_unknown_fields = true,
    }, structural);
    try std.testing.expectEqual(@as(u32, 1), parsed.count);
}

test "simd typed parser still validates skipped unknown string escapes" {
    const alloc = std.testing.allocator;
    const T = struct {
        count: u32,
    };
    const raw = "{\"count\":1,\"extra\":\"\\q\"}";

    var structural = try simd_stage1.buildStructuralIndexAlloc(alloc, raw);
    defer structural.deinit(alloc);

    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();

    try std.testing.expectError(error.SyntaxError, parseFromSliceLeaky(T, arena.allocator(), raw, .{
        .ignore_unknown_fields = true,
    }, structural));
}

test "simd typed parser still validates skipped unknown numbers" {
    const alloc = std.testing.allocator;
    const T = struct {
        count: u32,
    };
    const raw = "{\"count\":1,\"extra\":1e+}";

    var structural = try simd_stage1.buildStructuralIndexAlloc(alloc, raw);
    defer structural.deinit(alloc);

    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();

    try std.testing.expectError(error.InvalidNumber, parseFromSliceLeaky(T, arena.allocator(), raw, .{
        .ignore_unknown_fields = true,
    }, structural));
}

test "simd typed parser matches plain field names without allocating keys" {
    const T = struct {
        count: u32,
        enabled: bool,
    };
    const raw = "{\"count\":1,\"enabled\":true}";

    var structural = try simd_stage1.buildStructuralIndexAlloc(std.testing.allocator, raw);
    defer structural.deinit(std.testing.allocator);

    var buf: [1]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&buf);

    const parsed = try parseFromSliceLeaky(T, fba.allocator(), raw, .{}, structural);
    try std.testing.expectEqual(@as(u32, 1), parsed.count);
    try std.testing.expectEqual(true, parsed.enabled);
}

test "simd typed parser matches escaped field names" {
    const T = struct {
        count: u32,
    };
    const raw = "{\"co\\u0075nt\":7}";

    var structural = try simd_stage1.buildStructuralIndexAlloc(std.testing.allocator, raw);
    defer structural.deinit(std.testing.allocator);

    var parsed = try parseFromSlice(T, std.testing.allocator, raw, .{}, structural);
    defer parsed.deinit();
    try std.testing.expectEqual(@as(u32, 7), parsed.value.count);
}

test "simd typed parser supports tagged unions with payloads and void tags" {
    const alloc = std.testing.allocator;
    const T = union(enum) {
        count: u32,
        msg: []const u8,
        none: void,
    };

    var count_structural = try simd_stage1.buildStructuralIndexAlloc(alloc, "{\"count\":7}");
    defer count_structural.deinit(alloc);
    const count_parsed = try parseFromSliceLeaky(T, alloc, "{\"count\":7}", .{}, count_structural);
    try std.testing.expect(count_parsed == .count);
    try std.testing.expectEqual(@as(u32, 7), count_parsed.count);

    var msg_structural = try simd_stage1.buildStructuralIndexAlloc(alloc, "{\"msg\":\"hi\"}");
    defer msg_structural.deinit(alloc);
    var msg_parsed = try parseFromSlice(T, alloc, "{\"msg\":\"hi\"}", .{}, msg_structural);
    defer msg_parsed.deinit();
    try std.testing.expect(msg_parsed.value == .msg);
    try std.testing.expectEqualStrings("hi", msg_parsed.value.msg);

    var none_structural = try simd_stage1.buildStructuralIndexAlloc(alloc, "{\"none\":{}}");
    defer none_structural.deinit(alloc);
    const none_parsed = try parseFromSliceLeaky(T, alloc, "{\"none\":{}}", .{}, none_structural);
    try std.testing.expect(none_parsed == .none);
}

test "simd typed parser rejects unknown union field names" {
    const alloc = std.testing.allocator;
    const T = union(enum) {
        count: u32,
    };

    var structural = try simd_stage1.buildStructuralIndexAlloc(alloc, "{\"other\":7}");
    defer structural.deinit(alloc);

    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();

    try std.testing.expectError(error.UnknownField, parseFromSliceLeaky(T, arena.allocator(), "{\"other\":7}", .{}, structural));
}

test "simd typed parser supports tuple structs as arrays" {
    const alloc = std.testing.allocator;
    const T = struct { u32, []const u8, bool };

    var structural = try simd_stage1.buildStructuralIndexAlloc(alloc, "[7,\"hi\",true]");
    defer structural.deinit(alloc);

    var parsed = try parseFromSlice(T, alloc, "[7,\"hi\",true]", .{}, structural);
    defer parsed.deinit();

    try std.testing.expectEqual(@as(u32, 7), parsed.value[0]);
    try std.testing.expectEqualStrings("hi", parsed.value[1]);
    try std.testing.expectEqual(true, parsed.value[2]);
}

test "simd typed parser enforces tuple struct length" {
    const alloc = std.testing.allocator;
    const T = struct { u32, bool };

    var structural = try simd_stage1.buildStructuralIndexAlloc(alloc, "[1]");
    defer structural.deinit(alloc);

    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();

    try std.testing.expectError(error.UnexpectedToken, parseFromSliceLeaky(T, arena.allocator(), "[1]", .{}, structural));
}

test "simd typed parser supports vectors from arrays" {
    const alloc = std.testing.allocator;
    const T = @Vector(4, i32);

    var structural = try simd_stage1.buildStructuralIndexAlloc(alloc, "[1,2,3,4]");
    defer structural.deinit(alloc);

    const parsed = try parseFromSliceLeaky(T, alloc, "[1,2,3,4]", .{}, structural);
    try std.testing.expectEqual(@as(i32, 1), parsed[0]);
    try std.testing.expectEqual(@as(i32, 4), parsed[3]);
}

test "simd typed parser rejects strings for u8 vectors" {
    const alloc = std.testing.allocator;
    const T = @Vector(2, u8);

    var structural = try simd_stage1.buildStructuralIndexAlloc(alloc, "\"hi\"");
    defer structural.deinit(alloc);

    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();

    try std.testing.expectError(error.UnexpectedToken, parseFromSliceLeaky(T, arena.allocator(), "\"hi\"", .{}, structural));
}

test "simd typed parser falls back per-subtree for custom jsonParse types" {
    const alloc = std.testing.allocator;
    const Custom = struct {
        value: u32,

        pub fn jsonParse(allocator: Allocator, source: anytype, options: json.ParseOptions) !@This() {
            const raw = try std.json.innerParse(u32, allocator, source, options);
            return .{ .value = raw + 1 };
        }
    };

    const T = struct {
        plain: u32,
        custom: Custom,
    };

    var structural = try simd_stage1.buildStructuralIndexAlloc(alloc, "{\"plain\":1,\"custom\":4}");
    defer structural.deinit(alloc);

    var parsed = try parseFromSlice(T, alloc, "{\"plain\":1,\"custom\":4}", .{}, structural);
    defer parsed.deinit();

    try std.testing.expectEqual(@as(u32, 1), parsed.value.plain);
    try std.testing.expectEqual(@as(u32, 5), parsed.value.custom.value);
}

test "simd typed parser prefers allocation-light raw subtree parsers" {
    const alloc = std.testing.allocator;
    const Custom = struct {
        value: u32,

        pub fn jsonParseFromSliceLeaky(_: Allocator, input: []const u8, _: json.ParseOptions) !@This() {
            return .{ .value = try std.fmt.parseUnsigned(u32, input, 10) };
        }

        pub fn jsonParse(_: Allocator, _: anytype, _: json.ParseOptions) !@This() {
            return error.TestExpectedError;
        }
    };

    const T = struct {
        plain: u32,
        custom: Custom,
    };
    const raw = "{\"plain\":1,\"custom\":4}";
    var structural = try simd_stage1.buildStructuralIndexAlloc(alloc, raw);
    defer structural.deinit(alloc);

    var parsed = try parseFromSlice(T, alloc, raw, .{}, structural);
    defer parsed.deinit();
    try std.testing.expectEqual(@as(u32, 4), parsed.value.custom.value);
}

test "simd typed parser consumes generated OpenAPI field metadata without custom fallback" {
    const alloc = std.testing.allocator;
    const OpenApiObject = struct {
        required_nullable: ?u32,
        optional_value: ?u32 = null,

        pub const openApiFieldMetadata = .{
            .{ "required_nullable", "required_nullable", false },
            .{ "wire.value", "optional_value", true },
        };

        pub fn jsonParse(_: Allocator, _: anytype, _: json.ParseOptions) !@This() {
            return error.UnexpectedToken;
        }
    };

    try std.testing.expect(!containsCustomJsonParseType(OpenApiObject));

    const valid = "{\"required_nullable\":null,\"wire.value\":7}";
    var valid_structural = try simd_stage1.buildStructuralIndexAlloc(alloc, valid);
    defer valid_structural.deinit(alloc);
    var parsed = try parseFromSlice(OpenApiObject, alloc, valid, .{}, valid_structural);
    defer parsed.deinit();
    try std.testing.expectEqual(@as(?u32, null), parsed.value.required_nullable);
    try std.testing.expectEqual(@as(?u32, 7), parsed.value.optional_value);

    const missing_required = "{\"wire.value\":7}";
    var missing_structural = try simd_stage1.buildStructuralIndexAlloc(alloc, missing_required);
    defer missing_structural.deinit(alloc);
    try std.testing.expectError(
        error.MissingField,
        parseFromSliceLeaky(OpenApiObject, alloc, missing_required, .{}, missing_structural),
    );

    const invalid = "{\"required_nullable\":null,\"wire.value\":null}";
    var invalid_structural = try simd_stage1.buildStructuralIndexAlloc(alloc, invalid);
    defer invalid_structural.deinit(alloc);
    try std.testing.expectError(
        error.UnexpectedToken,
        parseFromSliceLeaky(OpenApiObject, alloc, invalid, .{}, invalid_structural),
    );
}

test "simd typed parser captures composite subtrees for custom jsonParse" {
    const alloc = std.testing.allocator;
    const Custom = struct {
        total: usize,

        pub fn jsonParse(allocator: Allocator, source: anytype, options: json.ParseOptions) !@This() {
            const Inner = struct {
                items: []const struct {
                    id: u32,
                },
            };
            const parsed = try std.json.innerParse(Inner, allocator, source, options);
            return .{ .total = parsed.items.len };
        }
    };

    const T = struct {
        plain: u32,
        custom: Custom,
    };

    const raw =
        \\{"plain":1,"custom":{"items":[{"id":1},{"id":2},{"id":3}]}}
    ;

    var structural = try simd_stage1.buildStructuralIndexAlloc(alloc, raw);
    defer structural.deinit(alloc);

    var parsed = try parseFromSlice(T, alloc, raw, .{}, structural);
    defer parsed.deinit();

    try std.testing.expectEqual(@as(u32, 1), parsed.value.plain);
    try std.testing.expectEqual(@as(usize, 3), parsed.value.custom.total);
}

test "simd typed parser borrows plain const string slices when alloc_if_needed" {
    const T = struct {
        msg: []const u8,
    };
    const raw = "{\"msg\":\"hello\"}";

    var structural = try simd_stage1.buildStructuralIndexAlloc(std.testing.allocator, raw);
    defer structural.deinit(std.testing.allocator);

    var buf: [0]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&buf);

    const parsed = try parseFromSliceLeaky(T, fba.allocator(), raw, .{
        .allocate = .alloc_if_needed,
    }, structural);

    try std.testing.expectEqualStrings("hello", parsed.msg);
    try std.testing.expectEqual(@intFromPtr(raw[8..13].ptr), @intFromPtr(parsed.msg.ptr));
}

test "simd typed parser allocate_always still allocates const string slices" {
    const T = struct {
        msg: []const u8,
    };
    const raw = "{\"msg\":\"hello\"}";

    var structural = try simd_stage1.buildStructuralIndexAlloc(std.testing.allocator, raw);
    defer structural.deinit(std.testing.allocator);

    var buf: [0]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&buf);

    try std.testing.expectError(error.OutOfMemory, parseFromSliceLeaky(T, fba.allocator(), raw, .{
        .allocate = .alloc_always,
    }, structural));
}

test "simd typed parser alloc_if_needed still allocates escaped const string slices" {
    const T = struct {
        msg: []const u8,
    };
    const raw = "{\"msg\":\"line\\n\"}";

    var structural = try simd_stage1.buildStructuralIndexAlloc(std.testing.allocator, raw);
    defer structural.deinit(std.testing.allocator);

    var buf: [0]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&buf);

    try std.testing.expectError(error.OutOfMemory, parseFromSliceLeaky(T, fba.allocator(), raw, .{
        .allocate = .alloc_if_needed,
    }, structural));
}

test "simd typed parser still borrows plain slices when another field is escaped" {
    const T = struct {
        plain: []const u8,
        escaped: []const u8,
    };
    const raw = "{\"plain\":\"hello\",\"escaped\":\"line\\n\"}";

    var structural = try simd_stage1.buildStructuralIndexAlloc(std.testing.allocator, raw);
    defer structural.deinit(std.testing.allocator);

    var parsed = try parseFromSlice(T, std.testing.allocator, raw, .{
        .allocate = .alloc_if_needed,
    }, structural);
    defer parsed.deinit();

    try std.testing.expectEqualStrings("hello", parsed.value.plain);
    try std.testing.expectEqualStrings("line\n", parsed.value.escaped);
    try std.testing.expectEqual(@intFromPtr(raw[10..15].ptr), @intFromPtr(parsed.value.plain.ptr));
}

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

//! Shared object loops for internal records. Nested payloads continue on
//! the caller's scanner. Complete messages share setup and error cleanup.
const std = @import("std");
const json = std.json;
const Allocator = std.mem.Allocator;
const Error = json.ParseError(json.Scanner);
const Writer = json.Stringify;

// A zero slot terminates a probe, leaving 255 possible field indices.
// Keep one word on the specialized release path.
const debug = @import("builtin").mode == .debug;
const Mask = [if (debug) 4 else 1]u64;
const Index = if (debug) u8 else u6;

fn plain(comptime T: type) bool {
    return recordLayout(T, false);
}

fn recordLayout(comptime T: type, comptime output: bool) bool {
    @setEvalBranchQuota(100_000);
    if (@typeInfo(T) != .@"struct") return false;
    const info = @typeInfo(T).@"struct";
    if (info.layout != .auto or info.is_tuple or info.field_names.len == 0 or info.field_names.len > (if (debug) 255 else 64)) return false;
    // Small sync envelopes still benefit when both fields are batches.
    if (!debug and info.field_names.len < 3) {
        if (info.field_names.len == 1) return false;
        for (info.field_types) |F| {
            if (@typeInfo(F) != .pointer or @typeInfo(F).pointer.size != .slice or
                @typeInfo(@typeInfo(F).pointer.child) != .@"struct") return false;
        }
    }
    for (info.field_names, info.field_types, info.field_attrs) |name, F, attrs| {
        if (attrs.@"comptime") return false;
        if (output and emptyObject(F)) continue;
        if (@sizeOf(F) == 0 or @alignOf(T) < @alignOf(F) or @offsetOf(T, name) % @alignOf(F) != 0) return false;
    }
    return true;
}

const Record = @import("record_layout.zig").Layout;

fn rowSlice(comptime T: type) bool {
    if (@typeInfo(T) != .pointer) return false;
    const p = @typeInfo(T).pointer;
    return p.size == .slice and (T == []p.child or T == []const p.child) and plain(p.child);
}

fn readableRows(comptime T: type) bool {
    return rowSlice(T) and !std.meta.hasFn(@typeInfo(T).pointer.child, "jsonParse");
}

fn tagged(comptime T: type, comptime hook: []const u8) bool {
    return debug and @typeInfo(T) == .@"union" and @typeInfo(T).@"union".tag_type != null and !std.meta.hasFn(T, hook);
}

fn collection(comptime T: type) bool {
    if (!debug) return readableRows(T);
    const Child = switch (@typeInfo(T)) {
        .optional => |o| o.child,
        .array => |a| if (a.sentinel() == null) a.child else return false,
        .pointer => |p| if (p.size == .slice and (T == []p.child or T == []const p.child)) p.child else return false,
        else => return false,
    };
    return (plain(Child) and !std.meta.hasFn(Child, "jsonParse")) or tagged(Child, "jsonParse") or collection(Child);
}

// Tree conversion has no tokenization cost to amortize field dispatch.
// Keep tiny value-only records and unions on the specialized path.
fn valueRecord(comptime T: type) bool {
    return switch (@typeInfo(T)) {
        .optional => |o| valueRecord(o.child),
        .pointer => |p| p.size == .slice and valueRecord(p.child),
        .@"struct" => |info| info.field_names.len >= 8 and plain(T) and !std.meta.hasFn(T, "jsonParseFromValue"),
        else => false,
    };
}

fn valueUnion(comptime T: type) bool {
    if (!tagged(T, "jsonParseFromValue")) return false;
    for (@typeInfo(T).@"union".field_types) |F| if (valueRecord(F)) return true;
    return false;
}

fn tagIndex(names: []const [:0]const u8, name: []const u8) error{UnknownField}!usize {
    for (names, 0..) |candidate, index| if (std.mem.eql(u8, name, candidate)) return index;
    return error.UnknownField;
}

fn Input(comptime Source: type) type {
    return struct {
        const DecodeError = if (Source == json.Value) json.ParseFromValueError else json.ParseError(@typeInfo(Source).pointer.child);
        const Field = struct {
            name: []const u8,
            offset: usize,
            read: *const fn (Allocator, Source, json.ParseOptions, ?[*]u8) DecodeError!void,

            fn reader(comptime F: type) @FieldType(Field, "read") {
                return struct {
                    fn read(a: Allocator, scanner: Source, opts: json.ParseOptions, target: ?[*]u8) DecodeError!void {
                        const value = try parse(F, a, scanner, opts);
                        if (target) |dest| {
                            const field: *F = @ptrCast(@alignCast(dest));
                            field.* = value;
                        }
                    }
                }.read;
            }
        };
        const Layout = struct {
            fields: []const Field,
            slots: []const u8,
            required: Mask,

            inline fn complete(self: *const Layout, seen: *const Mask) bool {
                if (seen[0] & self.required[0] != self.required[0]) return false;
                if (self.fields.len <= 64) return true;
                for (seen[1..], self.required[1..]) |present, required| {
                    if (present & required != required) return false;
                }
                return true;
            }

            inline fn lookup(self: *const Layout, key: []const u8) ?Index {
                return Record.findField(Index, self.fields, self.slots, key);
            }
        };
        // Keep the scanner on the parent stream. A byte buffer per alignment shares
        // growth and cleanup across row types, including records with padding.
        noinline fn readRows(comptime alignment: std.mem.Alignment, a: Allocator, scanner: Source, opts: json.ParseOptions, layout: *const Layout, initial: []const u8) DecodeError![]align(alignment.toByteUnits()) u8 {
            if (try scanner.next() != .array_begin) return error.UnexpectedToken;
            var bytes: std.array_list.Aligned(u8, alignment) = .empty;
            errdefer bytes.deinit(a);
            while (try scanner.peekNextTokenType() != .array_end) {
                // Grow in whole records. Byte-oriented growth can strand a partial
                // row at every allocation when the arena cannot resize in place.
                if (bytes.unusedCapacitySlice().len < initial.len) {
                    const need = bytes.items.len / initial.len + 1;
                    const capacity = need +| (need / 2 + @max(1, std.atomic.cache_line / initial.len));
                    try bytes.ensureTotalCapacityPrecise(a, capacity *| initial.len);
                }
                const row = bytes.addManyAsSliceAssumeCapacity(initial.len);
                @memcpy(row, initial);
                try readObject(a, scanner, opts, layout, row.ptr);
            }
            _ = try scanner.next();
            return bytes.toOwnedSlice(a);
        }

        fn parseStream(comptime T: type, a: Allocator, scanner: Source, opts: json.ParseOptions) DecodeError!T {
            if (comptime tagged(T, "jsonParse")) return readUnion(T, a, scanner, opts);
            if (comptime readableRows(T)) {
                const Child = @typeInfo(T).pointer.child;
                const schema = comptime inputSchema(Child);
                const bytes = try readRows(.of(Child), a, scanner, opts, &schema[0], std.mem.asBytes(&schema[1]));
                return @as([*]Child, @ptrCast(bytes.ptr))[0 .. bytes.len / @sizeOf(Child)];
            }
            if (comptime debug and @typeInfo(T) == .array and collection(T)) {
                if (try scanner.next() != .array_begin) return error.UnexpectedToken;
                var result: T = undefined;
                const Child = @typeInfo(T).array.child;
                if (result.len <= 2) {
                    inline for (&result) |*item| item.* = try parse(Child, a, scanner, opts);
                } else {
                    for (&result) |*item| item.* = try parse(Child, a, scanner, opts);
                }
                if (try scanner.next() != .array_end) return error.UnexpectedToken;
                return result;
            }
            if (comptime debug and @typeInfo(T) == .pointer and collection(T)) {
                const Child = @typeInfo(T).pointer.child;
                if (try scanner.next() != .array_begin) return error.UnexpectedToken;
                var rows: std.ArrayList(Child) = .empty;
                errdefer rows.deinit(a);
                while (try scanner.peekNextTokenType() != .array_end) try rows.append(a, try parse(Child, a, scanner, opts));
                _ = try scanner.next();
                return rows.toOwnedSlice(a);
            }
            if (comptime @typeInfo(T) == .optional and (plain(@typeInfo(T).optional.child) or collection(@typeInfo(T).optional.child))) {
                if (try scanner.peekNextTokenType() == .null) {
                    _ = try scanner.next();
                    return null;
                }
                return try parse(@typeInfo(T).optional.child, a, scanner, opts);
            }
            if (comptime !plain(T) or std.meta.hasFn(T, "jsonParse")) return json.innerParse(T, a, scanner, opts);
            const schema = comptime inputSchema(T);
            var result: T = schema[1];
            try readObject(a, scanner, opts, &schema[0], @ptrCast(&result));
            return result;
        }

        fn inputSchema(comptime T: type) struct { Layout, T } {
            return comptime blk: {
                @setEvalBranchQuota(100_000);
                const info = @typeInfo(T).@"struct";
                const n = info.field_names.len;
                const capacity = std.math.ceilPowerOfTwoAssert(usize, 2 * n);
                var fields: [n]Field = undefined;
                var slots: [capacity]u8 = @splat(0);
                var required: Mask = @splat(0);
                var initial: T = undefined;
                for (info.field_names, info.field_types, info.field_attrs, 0..) |name, F, attrs, i| {
                    fields[i] = .{ .name = name, .offset = @offsetOf(T, name), .read = Field.reader(F) };
                    if (attrs.defaultValue(F)) |v| @field(initial, name) = v else required[i / 64] |= @as(u64, 1) << @intCast(i % 64);
                    var slot = Record.bucket(name, capacity - 1);
                    while (slots[slot] != 0) slot = (slot + 1) & (capacity - 1);
                    slots[slot] = i + 1;
                }
                const values = fields;
                const table = slots;
                break :blk .{ Layout{ .fields = &values, .slots = &table, .required = required }, initial };
            };
        }

        noinline fn readObject(a: Allocator, scanner: Source, opts: json.ParseOptions, layout: *const Layout, dest: [*]u8) DecodeError!void {
            if (try scanner.next() != .object_begin) return error.UnexpectedToken;
            var seen: Mask = @splat(0);
            while (true) {
                const token = try nextKey(scanner, a, opts.max_value_len.?);
                const index = switch (token) {
                    .object_end => break,
                    .string => |s| layout.lookup(s),
                    .allocated_string => |s| blk: {
                        defer a.free(s);
                        break :blk layout.lookup(s);
                    },
                    else => return error.UnexpectedToken,
                };
                const i = index orelse {
                    if (!opts.ignore_unknown_fields) return error.UnknownField;
                    try scanner.skipValue();
                    continue;
                };
                const bit = @as(u64, 1) << @as(u6, @truncate(i));
                const word = &seen[@as(usize, i) / 64];
                const duplicate = word.* & bit != 0;
                if (duplicate and opts.duplicate_field_behavior == .@"error") return error.DuplicateField;
                const field = &layout.fields[i];
                // Even ignored duplicates must decode successfully.
                try field.read(a, scanner, opts, if (duplicate and opts.duplicate_field_behavior == .use_first) null else dest + field.offset);
                word.* |= bit;
            }
            if (!layout.complete(&seen)) return error.MissingField;
        }

        const parse = if (Source == json.Value) parseValue else parseStream;

        fn readUnion(comptime T: type, a: Allocator, source: Source, opts: json.ParseOptions) DecodeError!T {
            const info = @typeInfo(T).@"union";
            var payload = source;
            const index = if (Source == json.Value) blk: {
                if (source != .object or source.object.count() != 1) return error.UnexpectedToken;
                payload = source.object.values()[0];
                break :blk try tagIndex(info.field_names, source.object.keys()[0]);
            } else blk: {
                if (try source.next() != .object_begin) return error.UnexpectedToken;
                const token = try nextKey(source, a, opts.max_value_len.?);
                defer if (token == .allocated_string) a.free(token.allocated_string);
                const name = switch (token) {
                    inline .string, .allocated_string => |name| name,
                    else => return error.UnexpectedToken,
                };
                break :blk try tagIndex(info.field_names, name);
            };
            inline for (info.field_names, info.field_types, 0..) |name, F, i| {
                if (i == index) {
                    const item = if (F == void) blk: {
                        if (Source == json.Value) {
                            if (payload != .object or payload.object.count() != 0) return error.UnexpectedToken;
                        } else if (try source.next() != .object_begin or try source.next() != .object_end) return error.UnexpectedToken;
                        break :blk {};
                    } else try parse(F, a, payload, opts);
                    if (Source != json.Value and try source.next() != .object_end) return error.UnexpectedToken;
                    return @unionInit(T, name, item);
                }
            }
            unreachable;
        }

        fn parseValue(comptime T: type, a: Allocator, src: json.Value, opts: json.ParseOptions) DecodeError!T {
            if (comptime valueUnion(T)) return readUnion(T, a, src, opts);
            if (comptime @typeInfo(T) == .optional) {
                if (src == .null) return null;
                return try parseValue(@typeInfo(T).optional.child, a, src, opts);
            }
            if (comptime @typeInfo(T) == .pointer and valueRecord(T) and collection(T)) {
                if (src != .array) return error.UnexpectedToken;
                const Child = @typeInfo(T).pointer.child;
                const out = try a.alloc(Child, src.array.items.len);
                errdefer a.free(out);
                for (out, src.array.items) |*dest, item| dest.* = try parseValue(Child, a, item, opts);
                return out;
            }
            if (comptime @typeInfo(T) != .@"struct" or !valueRecord(T)) return json.innerParseFromValue(T, a, src, opts);
            const schema = comptime inputSchema(T);
            var result = schema[1];
            try readValueObject(a, src, opts, &schema[0], @ptrCast(&result));
            return result;
        }

        noinline fn readValueObject(a: Allocator, src: json.Value, opts: json.ParseOptions, layout: *const Layout, dest: [*]u8) DecodeError!void {
            if (src != .object) return error.UnexpectedToken;
            var seen: Mask = @splat(0);
            for (src.object.keys(), src.object.values()) |name, item| {
                const index = layout.lookup(name) orelse {
                    if (!opts.ignore_unknown_fields) return error.UnknownField;
                    continue;
                };
                const field = &layout.fields[index];
                try field.read(a, item, opts, dest + field.offset);
                seen[@as(usize, index) / 64] |= @as(u64, 1) << @as(u6, @truncate(index));
            }
            if (!layout.complete(&seen)) return error.MissingField;
        }
    };
}
const ScannerInput = Input(*json.Scanner);

pub const innerParseFromValue = Input(json.Value).parse;
pub const parseFromValueLeaky = innerParseFromValue;

pub inline fn parseFromValue(comptime T: type, a: Allocator, source: json.Value, opts: json.ParseOptions) json.ParseFromValueError!json.Parsed(T) {
    if (comptime !valueRecord(T) and !valueUnion(T)) return json.parseFromValue(T, a, source, opts);
    const arena = try a.create(std.heap.ArenaAllocator);
    errdefer a.destroy(arena);
    arena.* = std.heap.ArenaAllocator.init(a);
    errdefer arena.deinit();
    return .{ .arena = arena, .value = try innerParseFromValue(T, arena.allocator(), source, opts) };
}

pub fn parseFromTokenSourceLeaky(comptime T: type, a: Allocator, source: anytype, opts: json.ParseOptions) json.ParseError(@TypeOf(source.*))!T {
    const scanner = @TypeOf(source.*) == json.Scanner;
    var resolved = opts;
    resolved.max_value_len = opts.max_value_len orelse if (scanner) source.input.len else json.default_max_value_len;
    resolved.allocate = opts.allocate orelse if (scanner) .alloc_if_needed else .alloc_always;
    const value = try innerParse(T, a, source, resolved);
    if (try source.next() != .end_of_document) return error.SyntaxError;
    return value;
}

pub fn parseFromTokenSource(comptime T: type, a: Allocator, source: anytype, opts: json.ParseOptions) json.ParseError(@TypeOf(source.*))!json.Parsed(T) {
    const arena = try a.create(std.heap.ArenaAllocator);
    errdefer a.destroy(arena);
    arena.* = std.heap.ArenaAllocator.init(a);
    errdefer arena.deinit();
    return .{ .arena = arena, .value = try parseFromTokenSourceLeaky(T, arena.allocator(), source, opts) };
}

fn completeOptions(input: []const u8, opts: json.ParseOptions) json.ParseOptions {
    var resolved = opts;
    resolved.max_value_len = opts.max_value_len orelse input.len;
    resolved.allocate = opts.allocate orelse .alloc_if_needed;
    return resolved;
}

fn completeRows(comptime T: type, scratch: Allocator, a: Allocator, input: []const u8, opts: json.ParseOptions) Error!T {
    var scanner = json.Scanner.initCompleteInput(scratch, input);
    defer scanner.deinit();
    const resolved = completeOptions(input, opts);
    const rows = try ScannerInput.parse(T, a, &scanner, resolved);
    if (try scanner.next() != .end_of_document) return error.SyntaxError;
    return rows;
}

pub inline fn parseFromSlice(comptime T: type, a: Allocator, input: []const u8, opts: json.ParseOptions) Error!json.Parsed(T) {
    if (comptime collection(T) or tagged(T, "jsonParse")) {
        const arena = try a.create(std.heap.ArenaAllocator);
        errdefer a.destroy(arena);
        arena.* = std.heap.ArenaAllocator.init(a);
        errdefer arena.deinit();
        return .{ .arena = arena, .value = try completeRows(T, a, arena.allocator(), input, opts) };
    }
    if (comptime !plain(T) or std.meta.hasFn(T, "jsonParse")) return json.parseFromSlice(T, a, input, opts);
    const schema = comptime ScannerInput.inputSchema(T);
    var result: json.Parsed(T) = .{ .arena = undefined, .value = schema[1] };
    result.arena = try readOwned(a, input, opts, &schema[0], @ptrCast(&result.value));
    return result;
}

pub inline fn parseFromSliceLeaky(comptime T: type, a: Allocator, input: []const u8, opts: json.ParseOptions) Error!T {
    if (comptime collection(T) or tagged(T, "jsonParse")) return completeRows(T, a, a, input, opts);
    if (comptime !plain(T) or std.meta.hasFn(T, "jsonParse")) return json.parseFromSliceLeaky(T, a, input, opts);
    const schema = comptime ScannerInput.inputSchema(T);
    var result = schema[1];
    try readComplete(a, a, input, opts, &schema[0], @ptrCast(&result));
    return result;
}

fn readOwned(a: Allocator, input: []const u8, opts: json.ParseOptions, layout: *const ScannerInput.Layout, dest: [*]u8) Error!*std.heap.ArenaAllocator {
    const arena = try a.create(std.heap.ArenaAllocator);
    errdefer a.destroy(arena);
    arena.* = std.heap.ArenaAllocator.init(a);
    errdefer arena.deinit();
    try readComplete(a, arena.allocator(), input, opts, layout, dest);
    return arena;
}

fn readComplete(scratch: Allocator, a: Allocator, input: []const u8, opts: json.ParseOptions, layout: *const ScannerInput.Layout, dest: [*]u8) Error!void {
    var scanner = json.Scanner.initCompleteInput(scratch, input);
    defer scanner.deinit();
    const resolved = completeOptions(input, opts);
    try ScannerInput.readObject(a, &scanner, resolved, layout, dest);
    if (try scanner.next() != .end_of_document) return error.SyntaxError;
}

pub inline fn innerParse(comptime T: type, a: Allocator, source: anytype, opts: json.ParseOptions) json.ParseError(@TypeOf(source.*))!T {
    if (@TypeOf(source) == *json.Scanner or (debug and @TypeOf(source) == *json.Reader))
        return Input(@TypeOf(source)).parse(T, a, source, opts);
    return json.innerParse(T, a, source, opts);
}

/// Read an object key or object end. A complete scanner already validates
/// UTF-8 as it emits the token. Only escaped keys need a temporary buffer.
pub inline fn nextKey(source: anytype, a: Allocator, limit: usize) json.ParseError(@TypeOf(source.*))!json.Token {
    if (@TypeOf(source) != *json.Scanner) return source.nextAllocMax(a, .alloc_if_needed, limit);
    const first = try source.next();
    return switch (first) {
        .string, .object_end => first,
        .partial_string => |bytes| finishKey(source, a, bytes, limit),
        inline .partial_string_escaped_1, .partial_string_escaped_2, .partial_string_escaped_3, .partial_string_escaped_4 => |bytes| finishKey(source, a, &bytes, limit),
        else => error.UnexpectedToken,
    };
}

noinline fn finishKey(source: *json.Scanner, a: Allocator, first: []const u8, limit: usize) Error!json.Token {
    if (first.len > limit) return error.ValueTooLong;
    var bytes = std.array_list.Managed(u8).init(a);
    defer bytes.deinit();
    try bytes.appendSlice(first);
    _ = try source.allocNextIntoArrayListMax(&bytes, .alloc_always, limit);
    return .{ .allocated_string = try bytes.toOwnedSlice() };
}

// A required empty object in a journal envelope is part of the wire format,
// even though it has no addressable bytes in the parent value.
fn emptyObject(comptime F: type) bool {
    return @typeInfo(F) == .@"struct" and !@typeInfo(F).@"struct".is_tuple and
        @typeInfo(F).@"struct".field_names.len == 0 and !std.meta.hasFn(F, "jsonStringify");
}

fn emitEmpty(w: *Writer, name: []const u8, _: [*]const u8) Writer.Error!void {
    try w.objectFieldRaw(name);
    try w.beginObject();
    try w.endObject();
}

const Output = struct {
    name: []const u8,
    offset: usize,
    emit: *const fn (*Writer, []const u8, [*]const u8) Writer.Error!void,

    fn emitter(comptime F: type) @FieldType(Output, "emit") {
        return struct {
            fn emit(w: *Writer, name: []const u8, ptr: [*]const u8) Writer.Error!void {
                const value: *const F = @ptrCast(@alignCast(ptr));
                if (@typeInfo(F) == .optional and value.* == null and !w.options.emit_null_optional_fields) return;
                try w.objectFieldRaw(name);
                try write(w, value);
            }
        }.emit;
    }
};

fn writable(comptime T: type) bool {
    if (!recordLayout(T, true) or @sizeOf(T) == 0 or std.meta.hasFn(T, "jsonStringify")) return false;
    for (@typeInfo(T).@"struct".field_names) |name| {
        for (name) |c| if (!std.ascii.isAlphanumeric(c) and c != '_') return false;
    }
    return true;
}

fn writableRows(comptime T: type) bool {
    return rowSlice(T) and writable(@typeInfo(T).pointer.child);
}

fn outputFields(comptime T: type) []const Output {
    return comptime blk: {
        @setEvalBranchQuota(100_000);
        const info = @typeInfo(T).@"struct";
        var entries: [info.field_names.len]Output = undefined;
        for (info.field_names, info.field_types, 0..) |name, F, i| {
            const quoted = "\"" ++ name ++ "\"";
            entries[i] = if (emptyObject(F))
                .{ .name = quoted, .offset = 0, .emit = emitEmpty }
            else
                .{ .name = quoted, .offset = @offsetOf(T, name), .emit = Output.emitter(F) };
        }
        const fields = entries;
        break :blk &fields;
    };
}

pub inline fn valueAlloc(a: Allocator, value: anytype, opts: Writer.Options) Allocator.Error![]u8 {
    @setEvalBranchQuota(100_000);
    const T = @TypeOf(value);
    if (comptime writableRows(T)) {
        const Child = @typeInfo(T).pointer.child;
        return allocate(a, std.mem.sliceAsBytes(value), @sizeOf(Child), comptime outputFields(Child), opts);
    }
    if (comptime !writable(T)) return Writer.valueAlloc(a, value, opts);
    return allocate(a, std.mem.asBytes(&value), null, comptime outputFields(T), opts);
}

fn allocate(a: Allocator, bytes: []const u8, stride: ?usize, fields: []const Output, opts: Writer.Options) Allocator.Error![]u8 {
    var output: std.Io.Writer.Allocating = .init(a);
    defer output.deinit();
    var writer: Writer = .{ .writer = &output.writer, .options = opts };
    if (stride) |size| {
        writeRows(&writer, bytes, size, fields) catch return error.OutOfMemory;
    } else {
        writeObject(&writer, bytes.ptr, fields) catch return error.OutOfMemory;
    }
    return output.toOwnedSlice();
}

pub fn write(w: *Writer, ptr: anytype) Writer.Error!void {
    @setEvalBranchQuota(100_000);
    const T = @TypeOf(ptr.*);
    if (comptime writable(T)) {
        return writeObject(w, @ptrCast(ptr), comptime outputFields(T));
    }
    if (comptime @typeInfo(T) == .optional and (writable(@typeInfo(T).optional.child) or writableRows(@typeInfo(T).optional.child))) {
        if (ptr.*) |*value| return write(w, value);
        return w.write(null);
    }
    if (comptime writableRows(T)) {
        const Child = @typeInfo(T).pointer.child;
        return writeRows(w, std.mem.sliceAsBytes(ptr.*), @sizeOf(Child), comptime outputFields(Child));
    }
    try w.write(ptr.*);
}

noinline fn writeRows(w: *Writer, bytes: []const u8, stride: usize, fields: []const Output) Writer.Error!void {
    try w.beginArray();
    var offset: usize = 0;
    while (offset < bytes.len) : (offset += stride) try writeObject(w, bytes.ptr + offset, fields);
    try w.endArray();
}

noinline fn writeObject(w: *Writer, ptr: [*]const u8, fields: []const Output) Writer.Error!void {
    try w.beginObject();
    for (fields) |field| try field.emit(w, field.name, ptr + field.offset);
    try w.endObject();
}

const Example = struct {
    // Equal first/last bytes and length exercise a hash collision.
    abc: u64,
    axc: []const u8,
    enabled: bool = true,
    limit: ?u32 = 7,
    members: []const Member = &.{},
    const Member = struct { id: u64, name: []const u8, note: ?[]const u8 = null };
};
const Wrapped = struct {
    value: Example,
    pub fn jsonParse(a: Allocator, source: anytype, opts: json.ParseOptions) !@This() {
        return .{ .value = try innerParse(Example, a, source, opts) };
    }
    pub fn jsonStringify(self: *const @This(), w: *Writer) !void {
        try write(w, &self.value);
    }
};

test "internal scanner matches default, escaped key, duplicate and unknown field policies" {
    const a = std.testing.allocator;
    const raw =
        \\{"a\u0062c":5,"axc":"a\nb","abc":9,"extra":{"items":[1]},"members":[{"id":7,"name":"test"}]}
    ;
    for ([_]json.ParseOptions{ .{ .duplicate_field_behavior = .use_first, .ignore_unknown_fields = true }, .{ .duplicate_field_behavior = .use_last, .ignore_unknown_fields = true, .allocate = .alloc_always } }) |opts| {
        const got = try json.parseFromSlice(Wrapped, a, raw, opts);
        defer got.deinit();
        const expected = try json.parseFromSlice(Example, a, raw, opts);
        defer expected.deinit();
        try std.testing.expectEqualDeep(expected.value, got.value.value);
        for ([_]Writer.Options{ .{}, .{ .emit_null_optional_fields = false, .whitespace = .indent_2, .escape_unicode = true } }) |options| {
            const bytes = try Writer.valueAlloc(a, got.value, options);
            defer a.free(bytes);
            const reference = try Writer.valueAlloc(a, expected.value, options);
            defer a.free(reference);
            try std.testing.expectEqualStrings(reference, bytes);
        }
    }
    try std.testing.expectError(error.DuplicateField, json.parseFromSlice(Wrapped, a, raw, .{}));
    try std.testing.expectError(error.UnknownField, json.parseFromSlice(Wrapped, a, raw, .{ .duplicate_field_behavior = .use_last }));
    try std.testing.expectError(error.MissingField, json.parseFromSlice(Wrapped, a, "{}", .{}));
    try std.testing.expectError(error.UnexpectedToken, json.parseFromSlice(Wrapped, a,
        \\{"abc":1,"abc":[],"axc":"x"}
    , .{ .duplicate_field_behavior = .use_first }));
}

test "internal payloads retain custom field hooks and escaped field names" {
    const Custom = struct {
        x: u32,
        y: u32 = 0,
        z: u32 = 0,
        w: u32 = 0,
        f: bool = false,
        pub fn jsonParse(a: Allocator, source: anytype, opts: json.ParseOptions) !@This() {
            return .{ .x = try json.innerParse(u32, a, source, opts) };
        }
        pub fn jsonStringify(self: @This(), w: *Writer) !void {
            try w.write(self.x);
        }
    };
    const Test = struct {
        const Row = struct { custom: Custom, a: u32 = 1, b: u32 = 2, c: u32 = 3, d: u32 = 4 };
        row: Row,
        pub fn jsonParse(a: Allocator, source: anytype, opts: json.ParseOptions) !@This() {
            return .{ .row = try innerParse(Row, a, source, opts) };
        }
        pub fn jsonStringify(self: *const @This(), w: *Writer) !void {
            try write(w, &self.row);
        }
    };
    const a = std.testing.allocator;
    const custom_rows = try parseFromSlice([]const Custom, a, "[9]", .{});
    defer custom_rows.deinit();
    const encoded = try valueAlloc(a, custom_rows.value, .{});
    defer a.free(encoded);
    try std.testing.expectEqualStrings("[9]", encoded);
    const parsed = try json.parseFromSlice(Test, a, "{\"custom\":9}", .{});
    defer parsed.deinit();
    const bytes = try Writer.valueAlloc(a, parsed.value, .{});
    defer a.free(bytes);
    try std.testing.expectEqualStrings("{\"custom\":9,\"a\":1,\"b\":2,\"c\":3,\"d\":4}", bytes);
    try std.testing.expect(!comptime writable(struct { @"a\"": u8, b: u8, c: u8 }));
}

fn checkEscapedKeys(a: Allocator) !void {
    const raw =
        \\{"\u0061bc":1,"\u00e9":2,"\u20ac":3,"\ud83d\ude00":4}
    ;
    var scanner = json.Scanner.initCompleteInput(a, raw);
    defer scanner.deinit();
    try std.testing.expect(try scanner.next() == .object_begin);
    for ([_][]const u8{ "abc", "é", "€", "😀" }) |expected| {
        const token = try nextKey(&scanner, a, expected.len);
        defer a.free(token.allocated_string);
        try std.testing.expectEqualStrings(expected, token.allocated_string);
        try scanner.skipValue();
    }
    try std.testing.expect(try nextKey(&scanner, a, 0) == .object_end);
}

test "escaped keys decode leading one to four byte escapes and release temporary storage" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, checkEscapedKeys, .{});
}

test "internal key errors match standard scanner limits and syntax" {
    const a = std.testing.allocator;
    for ([_][]const u8{
        \\{"\u0061bc":1,"axc":"a"}
        ,
        \\{"\u20ac":1}
        ,
        \\{"a\u00zz":1}
        ,
        \\{"\ud800":1}
        ,
        \\{"ab
        ,
    }) |raw| {
        const opts: json.ParseOptions = .{ .max_value_len = 2 };
        if (json.parseFromSlice(Example, a, raw, opts)) |unexpected| {
            unexpected.deinit();
            return error.TestUnexpectedResult;
        } else |err| try std.testing.expectError(err, json.parseFromSlice(Wrapped, a, raw, opts));
    }
}

fn completeRoundTrip(a: Allocator) !void {
    var input = "{\"axc\":\"owned\",\"a\\u0062c\":42,\"limit\":null}".*;
    const parsed = try parseFromSlice(Example, a, &input, .{ .allocate = .alloc_always });
    defer parsed.deinit();
    @memset(&input, ' ');
    try std.testing.expectEqualStrings("owned", parsed.value.axc);
    const options = Writer.Options{ .emit_null_optional_fields = false, .whitespace = .indent_2 };
    const bytes = try valueAlloc(a, parsed.value, options);
    defer a.free(bytes);
    const expected = try Writer.valueAlloc(a, parsed.value, options);
    defer a.free(expected);
    try std.testing.expectEqualStrings(expected, bytes);
}

test "complete records retain ownership, options and failure cleanup" {
    const a = std.testing.allocator;
    try std.testing.checkAllAllocationFailures(a, completeRoundTrip, .{});
    const input =
        \\{"abc":1,"axc":"borrowed","extra":[1,2],"abc":2}
    ;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const record = try parseFromSliceLeaky(Example, arena.allocator(), input, .{ .ignore_unknown_fields = true, .duplicate_field_behavior = .use_last });
    try std.testing.expectEqual(2, record.abc);
    try std.testing.expect(record.axc.ptr == input.ptr + 16);
    try std.testing.expectError(error.SyntaxError, parseFromSlice(Example, a, "{\"abc\":1,\"axc\":\"a\"}{}", .{}));
    try std.testing.expectError(error.MissingField, parseFromSlice(Example, a, "{}", .{}));
}

fn rowsRoundTrip(a: Allocator) !void {
    const Row = struct { id: u128, key: []const u8, active: bool = true };
    var raw = "[{\"id\":1,\"key\":\"a\"},{\"id\":2,\"key\":\"b\\nc\",\"active\":false}]".*;
    const parsed = try parseFromSlice([]Row, a, &raw, .{ .allocate = .alloc_always });
    defer parsed.deinit();
    @memset(&raw, 0);
    try std.testing.expectEqualStrings("a", parsed.value[0].key);
    try std.testing.expectEqualStrings("b\nc", parsed.value[1].key);
    try std.testing.expect(parsed.value[0].active and !parsed.value[1].active);
    const opts: Writer.Options = .{ .whitespace = .indent_2 };
    const actual = try valueAlloc(a, parsed.value, opts);
    defer a.free(actual);
    const expected = try Writer.valueAlloc(a, parsed.value, opts);
    defer a.free(expected);
    try std.testing.expectEqualStrings(expected, actual);
}

test "record slices preserve alignment, owned strings, defaults and failure cleanup" {
    const a = std.testing.allocator;
    try std.testing.checkAllAllocationFailures(a, rowsRoundTrip, .{});
    const Rows = []const Example.Member;
    try std.testing.expectError(error.MissingField, parseFromSlice(Rows, a, "[{}]", .{}));
    try std.testing.expectError(error.SyntaxError, parseFromSlice(Rows, a, "[] true", .{}));
    try std.testing.expectError(error.DuplicateField, parseFromSlice(Rows, a, "[{\"id\":1,\"id\":2,\"name\":\"a\"}]", .{}));
    const Page = struct { title: []const u8, items: ?Rows = null, next: ?u32 = null };
    const opts: Writer.Options = .{ .emit_null_optional_fields = false };
    for ([_][]const u8{
        \\{"title":"a","items":[]}
        ,
        \\{"title":"b","items":null}
        ,
        \\{"title":"c","items":[{"id":2,"name":"ok"}]}
    }) |raw| {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const expected = try json.parseFromSliceLeaky(Page, arena.allocator(), raw, .{});
        const actual = try parseFromSliceLeaky(Page, arena.allocator(), raw, .{});
        try std.testing.expectEqualDeep(expected, actual);
        try std.testing.expectEqualStrings(try Writer.valueAlloc(arena.allocator(), expected, opts), try valueAlloc(arena.allocator(), actual, opts));
    }
}

test "nested internal records retain defaults, fixed lengths and string ownership" {
    const Item = struct { key: []const u8, n: u32 = 9 };
    const Rows = ?[]const [2]?Item;
    const a = std.testing.allocator;
    var input = "[[null,{\"key\":\"ok\"}]]".*;
    const decoded = try parseFromSlice(Rows, a, &input, .{ .allocate = .alloc_always });
    defer decoded.deinit();
    @memset(&input, 0);
    try std.testing.expectEqualDeep(Item{ .key = "ok" }, decoded.value.?[0][1].?);
    try std.testing.expect(decoded.value.?[0][0] == null);
    try std.testing.expectError(error.UnexpectedToken, parseFromSlice(Rows, a, "[[null]]", .{}));
    try std.testing.expectError(error.MissingField, parseFromSlice(Rows, a, "[[{},null]]", .{}));
    try std.testing.expectError(error.DuplicateField, parseFromSlice(Rows, a, "[[null,{\"key\":\"x\",\"key\":\"y\"}]]", .{}));
}

test "wide internal records track required and duplicate fields beyond the first word" {
    const Wide = comptime blk: {
        @setEvalBranchQuota(200_000);
        const info = @typeInfo(struct { n: u32 = 7, required: u32 }).@"struct";
        var names: [131]@TypeOf(info.field_names[0]) = undefined;
        var attrs: [131]@TypeOf(info.field_attrs[0]) = @splat(info.field_attrs[0]);
        for (&names, 0..) |*name, i| name.* = std.fmt.comptimePrint("n{d}", .{i});
        attrs[130] = info.field_attrs[1];
        break :blk @Struct(.auto, null, &names, &@as([131]type, @splat(u32)), &attrs);
    };
    const a = std.testing.allocator;
    const raw =
        \\{"n0":1,"n64":2,"n130":3,"n64":4}
    ;
    try std.testing.expectError(error.MissingField, parseFromSlice(Wide, a, "{\"n2\":15}", .{}));
    try std.testing.expectError(error.DuplicateField, parseFromSlice(Wide, a, raw, .{}));
    const parsed = try parseFromSlice(Wide, a, raw, .{ .duplicate_field_behavior = .use_last });
    defer parsed.deinit();
    try std.testing.expectEqual(1, parsed.value.n0);
    try std.testing.expectEqual(4, parsed.value.n64);
    try std.testing.expectEqual(7, parsed.value.n128);
    try std.testing.expectEqual(3, parsed.value.n130);
}

test "stream, token and tree readers agree on tagged records and empty payloads" {
    const Row = struct { name: []const u8, count: u64 = 7, enabled: bool = true, generation: u64 = 1, note: ?[]const u8 = null, epoch: u64 = 0, size: u64 = 0, archived: bool = false };
    const Item = union(enum) { row: Row, empty, rows: []const Row };
    const a = std.testing.allocator;
    for ([_][]const u8{
        \\{"row":{"name":"ok"}}
        ,
        \\{"r\u006fws":[{"name":"one","count":2},{"name":"two"}]}
        ,
        \\{"empty":{}}
    }) |raw| {
        const expected = try json.parseFromSlice(Item, a, raw, .{});
        defer expected.deinit();
        const bytes = try parseFromSlice(Item, a, raw, .{});
        defer bytes.deinit();
        try std.testing.expectEqualDeep(expected.value, bytes.value);
        var input = std.Io.Reader.fixed(raw);
        var reader = json.Reader.init(a, &input);
        defer reader.deinit();
        const stream = try parseFromTokenSource(Item, a, &reader, .{});
        defer stream.deinit();
        try std.testing.expectEqualDeep(expected.value, stream.value);
        const tree = try json.parseFromSlice(json.Value, a, raw, .{});
        defer tree.deinit();
        const value = try parseFromValue(Item, a, tree.value, .{});
        defer value.deinit();
        try std.testing.expectEqualDeep(expected.value, value.value);
    }
    try std.testing.expectError(error.UnknownField, parseFromSlice(Item, a, "{\"unknown\":{}}", .{}));
    try std.testing.expectError(error.UnexpectedToken, parseFromSlice(Item, a, "{\"empty\":{\"a\":1}}", .{}));
    try std.testing.expectError(error.UnexpectedToken, parseFromSlice(Item, a, "{\"empty\":{},\"empty\":{}}", .{}));
}

fn checkStreamOwnership(a: Allocator) !void {
    const Row = struct { key: []const u8, count: u32 = 0, enabled: bool = true };
    const Event = union(enum) { batch: []const Row, empty };
    var bytes =
        \\{"b\u0061tch":[{"key":"first","k\u0065y":"last"},{"key":"other"}]}
    .*;
    var input = std.Io.Reader.fixed(&bytes);
    var source = json.Reader.init(a, &input);
    defer source.deinit();
    const result = try parseFromTokenSource(Event, a, &source, .{ .duplicate_field_behavior = .use_last });
    defer result.deinit();
    @memset(&bytes, 0);
    try std.testing.expectEqualStrings("last", result.value.batch[0].key);
    try std.testing.expectEqualStrings("other", result.value.batch[1].key);
}

test "streamed tagged rows own strings and clean up after partial allocation" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, checkStreamOwnership, .{});
}

test "streamed records reject malformed ignored duplicates and trailing input" {
    const Row = struct { name: []const u8, count: u32, enabled: bool = false };
    const a = std.testing.allocator;
    const options = json.ParseOptions{ .duplicate_field_behavior = .use_first };
    for ([_][]const u8{
        \\{"name":"one","count":1,"count":[]}
        ,
        \\{"name":"one","count":1} true
        ,
        \\{"name":"one","count":1,"co\u0075nt":
    }) |raw| {
        var input = std.Io.Reader.fixed(raw);
        var source = json.Reader.init(a, &input);
        defer source.deinit();
        if (json.parseFromSlice(Row, a, raw, options)) |unexpected| {
            unexpected.deinit();
            return error.TestUnexpectedResult;
        } else |err| try std.testing.expectError(err, parseFromTokenSource(Row, a, &source, options));
    }
}

test "shared writers preserve empty requests and optional envelope fields byte for byte" {
    const Envelope = struct {
        version: u32,
        request: struct {},
        data: []const u8,
        token: ?u32 = null,
    };
    const value: Envelope = .{ .version = 1, .request = .{}, .data = "\x00x\n" };
    try std.testing.expect(comptime writable(Envelope));
    try std.testing.expect(!comptime plain(Envelope));
    const a = std.testing.allocator;
    for ([_]Writer.Options{ .{}, .{ .emit_strings_as_arrays = true }, .{ .whitespace = .indent_2, .emit_null_optional_fields = false } }) |opts| {
        const expected = try Writer.valueAlloc(a, value, opts);
        defer a.free(expected);
        const actual = try valueAlloc(a, value, opts);
        defer a.free(actual);
        try std.testing.expectEqualStrings(expected, actual);
    }
}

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

const builtin = @import("builtin");
const std = @import("std");

fn repeatBytesComptime(comptime bytes: []const u8, comptime count: usize) [bytes.len * count]u8 {
    var repeated: [bytes.len * count]u8 = undefined;
    for (0..count) |i| {
        @memcpy(repeated[i * bytes.len ..][0..bytes.len], bytes);
    }
    return repeated;
}
const simd_stage1 = @import("simd_stage1.zig");
const _skip_tape = @import("skip_tape.zig");
const simd_typed = @import("simd_typed.zig");
const simd_value = @import("simd_value.zig");
const raw_mod = @import("raw.zig");

pub const testing = @import("testing.zig");

test {
    _ = internal;
    _ = @import("lossless.zig");
    _ = testing;
    _ = raw_mod;
    _ = @import("validate_typed.zig");
    _ = @import("string_scan.zig");
    _ = @import("path.zig");
}

const Allocator = std.mem.Allocator;

pub const ObjectMap = std.json.ObjectMap;
pub const Array = std.json.Array;
pub const Value = std.json.Value;
pub const ArrayHashMap = std.json.ArrayHashMap;
pub const RawValue = raw_mod.RawValue;
pub const RawObject = raw_mod.RawObject;
pub const max_raw_nesting = raw_mod.max_raw_nesting;

/// A lexical JSON value borrowed from a complete-input scanner. Its input must
/// outlive the parsed result; use RawValue when independent ownership is needed.
pub const BorrowedValue = struct {
    json: []const u8,
    pub fn jsonParse(allocator: Allocator, scanner: anytype, options: ParseOptions) ParseError(@TypeOf(scanner.*))!@This() {
        var start = scanner.cursor;
        while (start < scanner.input.len and (std.ascii.isWhitespace(scanner.input[start]) or scanner.input[start] == ':' or scanner.input[start] == ',')) : (start += 1) {}
        scanValue(allocator, scanner, options.max_value_len orelse scanner.input.len, null) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            else => return error.UnexpectedToken,
        };
        return .{ .json = scanner.input[start..scanner.cursor] };
    }
};

/// Validate an object and borrow selected members directly from its input.
/// No DOM or reserialization is needed, including for large vector arrays.
/// Names are decoded and duplicate keys at every depth are rejected.
pub fn objectFields(allocator: Allocator, input: []const u8, names: []const []const u8, values: []?[]const u8) !void {
    std.debug.assert(names.len == values.len);
    @memset(values, null);
    const Observer = struct {
        names: []const []const u8,
        values: []?[]const u8,
        fn member(ctx: *anyopaque, name: []const u8, raw: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            for (self.names, self.values) |wanted, *out| if (std.mem.eql(u8, wanted, name)) {
                out.* = raw;
            };
        }
    };
    var observer: Observer = .{ .names = names, .values = values };
    var scanner = Scanner.initCompleteInput(allocator, input);
    defer scanner.deinit();
    if (try scanner.peekNextTokenType() != .object_begin) return error.UnexpectedToken;
    try scanValue(allocator, &scanner, input.len, .{ .ctx = &observer, .member_fn = Observer.member });
    if (try scanner.next() != .end_of_document) return error.UnexpectedToken;
}

/// Borrow members from a known-valid, duplicate-free object. Trusted
/// producers can skip nested values with the SIMD path reader. Escaped
/// keys use the same name decoding as objectFields. For untrusted data,
/// call objectFields directly to validate skipped values as well.
pub fn objectFieldsFromValidated(allocator: Allocator, input: []const u8, names: []const []const u8, values: []?[]const u8) !void {
    @import("path.zig").rawObjectFields(input, names, values) catch |err| switch (err) {
        error.EscapedKey => return objectFields(allocator, input, names, values),
        else => return err,
    };
}

pub const Scanner = std.json.Scanner;
pub const validate = std.json.validate;
pub const validateTyped = @import("validate_typed.zig").validateTyped;
pub const validateTypedValue = @import("validate_typed.zig").validateTypedValue;
pub const scanValue = @import("validate_typed.zig").scanValue;
pub const value_strings = @import("string_scan.zig");
/// On-demand member lookup by dotted path; see `path.zig`.
pub const rawAtPath = @import("path.zig").rawAtPath;
pub const ValueScanner = @import("validate_typed.zig").ValueScanner;
pub const ObjectKeyWorkspace = @import("object_key_workspace.zig").ObjectKeyWorkspace;
pub const MemberObserver = @import("validate_typed.zig").MemberObserver;
pub const Error = std.json.Error;
pub const default_buffer_size = std.json.default_buffer_size;
pub const Token = std.json.Token;
pub const TokenType = std.json.TokenType;
pub const Diagnostics = std.json.Diagnostics;
pub const AllocWhen = std.json.AllocWhen;
pub const default_max_value_len = std.json.default_max_value_len;
pub const Reader = std.json.Reader;
pub const isNumberFormattedLikeAnInteger = std.json.isNumberFormattedLikeAnInteger;

pub const ParseOptions = std.json.ParseOptions;
pub const Parsed = std.json.Parsed;
pub const parseFromTokenSource = std.json.parseFromTokenSource;
pub const parseFromTokenSourceLeaky = std.json.parseFromTokenSourceLeaky;
pub const innerParse = std.json.innerParse;
pub const internal = @import("internal_wire.zig");

/// Record-heavy code shares a single object loop in Debug. Keep LLVM's
/// specialized release readers where indirect field calls can cost throughput.
pub const records = if (builtin.mode == .debug) internal else std.json;
pub const recordWriter = if (builtin.mode == .debug) internal else std.json.Stringify;
pub const parseValueLossless = @import("lossless.zig").parse;
pub const parseValueLosslessLeaky = @import("lossless.zig").parseLeaky;
pub const stringifyValueAlloc = @import("lossless.zig").stringify;

pub const parseFromValue = std.json.parseFromValue;
pub const parseFromValueLeaky = std.json.parseFromValueLeaky;
pub const innerParseFromValue = std.json.innerParseFromValue;
pub const ParseError = std.json.ParseError;
pub const ParseFromValueError = std.json.ParseFromValueError;

pub const Stringify = std.json.Stringify;
pub const fmt = std.json.fmt;
pub const Formatter = std.json.Formatter;
pub const value = Stringify.value;
pub const valueAlloc = Stringify.valueAlloc;
/// Opt-in response decoder for generated OpenAPI metadata. Unsupported
/// schemas retain their generated std.json hooks and allocation behavior.
pub const openApi = struct {
    // Generated clients share response ownership and error handling across
    // record types. Always pair the layout for T with storage for that T.
    pub const RecordLayout = simd_typed.record.Layout;
    pub const recordLayout = simd_typed.record.get;
    pub const decodeOwnedRecord = simd_typed.decodeOwnedRecord;
    pub const supportsRecord = @import("record_layout.zig").supports;

    pub const parseFromSliceLeaky = simd_typed.parseRecordLeaky;

    pub fn parseFromSlice(comptime T: type, allocator: Allocator, input: []const u8, options: ParseOptions) ParseError(Scanner)!Parsed(T) {
        if (comptime supportsRecord(T)) {
            var result: Parsed(T) = undefined;
            result.arena = try simd_typed.decodeOwnedRecord(simd_typed.record.get(T), @ptrCast(&result.value), allocator, input, options);
            return result;
        }
        if (comptime !simd_typed.record.collection(T) and simd_typed.Parser.mapValue(T) == null) return std.json.parseFromSlice(T, allocator, input, options);
        const arena = try allocator.create(std.heap.ArenaAllocator);
        errdefer allocator.destroy(arena);
        arena.* = std.heap.ArenaAllocator.init(allocator);
        errdefer arena.deinit();
        return .{ .arena = arena, .value = try simd_typed.parseRecordLeaky(T, arena.allocator(), input, options) };
    }
};

pub const SimdStructuralIndex = simd_stage1.StructuralIndex;
pub const buildStructuralIndexAlloc = simd_stage1.buildStructuralIndexAlloc;
pub const simdTypedSupportsType = simd_typed.supportsType;
pub const containsCustomJsonParseType = simd_typed.containsCustomJsonParseType;

pub const Backend = enum {
    stdlib,
    simd,
};

pub const PreferredBackend = enum {
    auto,
    stdlib,
    simd,
};

pub const BackendSelectionReason = enum {
    explicit_stdlib,
    input_too_small,
    input_too_large,
    unsupported_target,
    simd_partial_backend,
    type_contains_custom_json_parse,
    options_ignore_unknown_fields,
};

pub const BackendConfig = struct {
    preferred_backend: PreferredBackend = .auto,
    // The x86_64 structural pass costs more than scanning a small RPC.
    simd_min_input_len: usize = if (builtin.target.cpu.arch == .x86_64) 512 else 256,
};

pub const BackendSelection = struct {
    requested: PreferredBackend,
    selected: Backend,
    reason: BackendSelectionReason,
    simd_target_supported: bool,
};

/// Defaults for the unconfigured slice APIs. Compile only the scanner for
/// Debug typed records and x86 Debug trees. Configured calls can still
/// exercise either implementation, including in differential tests.
pub fn defaultSliceConfig(comptime T: type) BackendConfig {
    if (!simdTargetSupported() or (builtin.mode == .debug and
        (T != Value or builtin.target.cpu.arch == .x86_64))) return .{ .preferred_backend = .stdlib };
    if (T != Value and simd_typed.containsCustomJsonParseType(T)) return .{ .preferred_backend = .stdlib };
    return .{};
}

pub fn parseFromSlice(
    comptime T: type,
    allocator: Allocator,
    s: []const u8,
    options: ParseOptions,
) ParseError(Scanner)!Parsed(T) {
    const config = comptime defaultSliceConfig(T);
    if (config.preferred_backend == .stdlib) return std.json.parseFromSlice(T, allocator, s, options);
    return parseFromSliceWithConfig(T, allocator, s, options, config);
}

pub fn parseFromSliceWithConfig(
    comptime T: type,
    allocator: Allocator,
    s: []const u8,
    options: ParseOptions,
    config: BackendConfig,
) ParseError(Scanner)!Parsed(T) {
    const selection = backendSelectionForTypedSliceWithOptions(T, s, options, config);
    return switch (selection.selected) {
        .stdlib => std.json.parseFromSlice(T, allocator, s, options),
        .simd => parseFromSliceSimdCompat(T, allocator, s, options),
    };
}

pub fn parseFromSliceLeaky(
    comptime T: type,
    allocator: Allocator,
    s: []const u8,
    options: ParseOptions,
) ParseError(Scanner)!T {
    const config = comptime defaultSliceConfig(T);
    if (config.preferred_backend == .stdlib) return std.json.parseFromSliceLeaky(T, allocator, s, options);
    return parseFromSliceLeakyWithConfig(T, allocator, s, options, config);
}

pub fn parseFromSliceLeakyWithConfig(
    comptime T: type,
    allocator: Allocator,
    s: []const u8,
    options: ParseOptions,
    config: BackendConfig,
) ParseError(Scanner)!T {
    const selection = backendSelectionForTypedSliceWithOptions(T, s, options, config);
    return switch (selection.selected) {
        .stdlib => std.json.parseFromSliceLeaky(T, allocator, s, options),
        .simd => parseFromSliceLeakySimdCompat(T, allocator, s, options),
    };
}

pub fn backendSelectionForSlice(input: []const u8, config: BackendConfig) BackendSelection {
    return backendSelectionForLength(input.len, config);
}

fn backendSelectionForLength(len: usize, config: BackendConfig) BackendSelection {
    const simd_supported = simdTargetSupported();

    switch (config.preferred_backend) {
        .stdlib => return .{
            .requested = .stdlib,
            .selected = .stdlib,
            .reason = .explicit_stdlib,
            .simd_target_supported = simd_supported,
        },
        .auto, .simd => {},
    }

    // Structural offsets and quote positions are stored as u32.
    if (len > std.math.maxInt(u32)) {
        return .{
            .requested = config.preferred_backend,
            .selected = .stdlib,
            .reason = .input_too_large,
            .simd_target_supported = simd_supported,
        };
    }
    if (len < config.simd_min_input_len) {
        return .{
            .requested = config.preferred_backend,
            .selected = .stdlib,
            .reason = .input_too_small,
            .simd_target_supported = simd_supported,
        };
    }

    if (!simd_supported) {
        return .{
            .requested = config.preferred_backend,
            .selected = .stdlib,
            .reason = .unsupported_target,
            .simd_target_supported = false,
        };
    }

    if (config.preferred_backend == .simd or config.preferred_backend == .auto) {
        return .{
            .requested = config.preferred_backend,
            .selected = .simd,
            .reason = .simd_partial_backend,
            .simd_target_supported = true,
        };
    }
    unreachable;
}

pub fn backendSelectionForTypedSlice(comptime T: type, input: []const u8, config: BackendConfig) BackendSelection {
    return backendSelectionForTypedSliceWithOptions(T, input, .{}, config);
}

pub fn backendSelectionForTypedSliceWithOptions(
    comptime T: type,
    input: []const u8,
    options: ParseOptions,
    config: BackendConfig,
) BackendSelection {
    const selection = backendSelectionForSlice(input, config);
    if (selection.selected == .simd and config.preferred_backend == .auto and options.ignore_unknown_fields and T != Value and options.max_value_len != null) {
        return .{
            .requested = config.preferred_backend,
            .selected = .stdlib,
            .reason = .options_ignore_unknown_fields,
            .simd_target_supported = selection.simd_target_supported,
        };
    }
    if (selection.selected == .simd and config.preferred_backend == .auto and T != Value and comptime simd_typed.containsCustomJsonParseType(T)) {
        return .{
            .requested = config.preferred_backend,
            .selected = .stdlib,
            .reason = .type_contains_custom_json_parse,
            .simd_target_supported = selection.simd_target_supported,
        };
    }
    return selection;
}

pub fn simdTargetSupported() bool {
    return switch (builtin.target.cpu.arch) {
        .x86_64, .aarch64 => true,
        else => false,
    };
}

// Recursive stage two must not exhaust the stack on untrusted documents.
// Stage one has already excluded punctuation inside strings.
fn needsScanner(s: []const u8, index: SimdStructuralIndex) bool {
    if (index.offsets.len < 128) return false;
    var depth: usize = 0;
    for (index.offsets) |offset| switch (s[offset]) {
        '[', '{' => {
            depth += 1;
            if (depth >= 128) return true;
        },
        ']', '}' => depth -|= 1,
        else => {},
    };
    return false;
}

fn parseFromSliceSimdCompat(
    comptime T: type,
    allocator: Allocator,
    s: []const u8,
    options: ParseOptions,
) ParseError(Scanner)!Parsed(T) {
    var structural_index = try simd_stage1.buildStructuralIndexAlloc(allocator, s);
    defer structural_index.deinit(allocator);
    if (structural_index.has_non_ascii and !std.unicode.utf8ValidateSlice(s)) return error.SyntaxError;
    if (needsScanner(s, structural_index)) return std.json.parseFromSlice(T, allocator, s, options);

    if (T == Value) {
        return simd_value.parseValueFromSlice(allocator, s, options, structural_index);
    }
    if (comptime simd_typed.supportsType(T)) {
        return simd_typed.parseFromSlice(T, allocator, s, options, structural_index);
    }

    // Unsupported types still use the custom Value parser as a front-end.
    var parsed_value = try simd_value.parseValueFromSlice(allocator, s, options, structural_index);
    errdefer parsed_value.deinit();
    const typed_value = try std.json.parseFromValueLeaky(T, parsed_value.arena.allocator(), parsed_value.value, options);
    return .{ .arena = parsed_value.arena, .value = typed_value };
}

fn parseFromSliceLeakySimdCompat(
    comptime T: type,
    allocator: Allocator,
    s: []const u8,
    options: ParseOptions,
) ParseError(Scanner)!T {
    var structural_index = try simd_stage1.buildStructuralIndexAlloc(allocator, s);
    defer structural_index.deinit(allocator);
    if (structural_index.has_non_ascii and !std.unicode.utf8ValidateSlice(s)) return error.SyntaxError;
    if (needsScanner(s, structural_index)) return std.json.parseFromSliceLeaky(T, allocator, s, options);

    if (T == Value) {
        return simd_value.parseValueFromSliceLeaky(allocator, s, options, structural_index);
    }
    if (comptime simd_typed.supportsType(T)) {
        return simd_typed.parseFromSliceLeaky(T, allocator, s, options, structural_index);
    }
    const parsed_value = try simd_value.parseValueFromSliceLeaky(allocator, s, options, structural_index);
    return std.json.parseFromValueLeaky(T, allocator, parsed_value, options);
}

test "parseFromSlice stays source-compatible with std.json callers" {
    const T = struct {
        name: []const u8,
        count: u32,
        enabled: bool = false,
    };

    var parsed = try parseFromSlice(T, std.testing.allocator, "{\"name\":\"alpha\",\"count\":2}", .{});
    defer parsed.deinit();

    try std.testing.expectEqualStrings("alpha", parsed.value.name);
    try std.testing.expectEqual(@as(u32, 2), parsed.value.count);
    try std.testing.expectEqual(false, parsed.value.enabled);
}

test "generated OpenAPI object metadata preserves automatic SIMD admission" {
    const T = struct {
        required_nullable: ?u32,
        optional_value: ?u32 = null,

        pub const openApiFieldMetadata = .{
            .{ "required_nullable", "required_nullable", false },
            .{ "optional_value", "optional_value", true },
        };

        pub fn jsonParse(_: Allocator, _: anytype, _: ParseOptions) !@This() {
            return error.UnexpectedToken;
        }
    };
    const input = &@as([256]u8, @splat(' '));
    const selection = backendSelectionForTypedSlice(T, input, .{ .simd_min_input_len = 0 });
    if (simdTargetSupported()) {
        try std.testing.expectEqual(Backend.simd, selection.selected);
        try std.testing.expectEqual(BackendSelectionReason.simd_partial_backend, selection.reason);
    } else {
        try std.testing.expectEqual(Backend.stdlib, selection.selected);
        try std.testing.expectEqual(BackendSelectionReason.unsupported_target, selection.reason);
    }

    if (simdTargetSupported()) {
        var parsed = try parseFromSliceWithConfig(
            T,
            std.testing.allocator,
            "{\"required_nullable\":null}",
            .{},
            .{ .simd_min_input_len = 0 },
        );
        defer parsed.deinit();
        try std.testing.expectEqual(@as(?u32, null), parsed.value.required_nullable);
        try std.testing.expectEqual(@as(?u32, null), parsed.value.optional_value);

        try std.testing.expectError(
            error.MissingField,
            parseFromSliceWithConfig(T, std.testing.allocator, "{}", .{}, .{ .simd_min_input_len = 0 }),
        );
    }
}

test "parseFromSliceLeaky supports Value callers" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();

    const parsed = try parseFromSliceLeaky(Value, arena.allocator(), "{\"ok\":true,\"n\":1}", .{});
    try std.testing.expect(parsed == .object);
    try std.testing.expect(parsed.object.get("ok").?.bool);
    try std.testing.expectEqual(@as(i64, 1), parsed.object.get("n").?.integer);
}

test "explicit simd requests select the stage1 backend path" {
    const selection = backendSelectionForSlice(
        &repeatBytesComptime("0123456789", 32),
        .{ .preferred_backend = .simd, .simd_min_input_len = 32 },
    );

    try std.testing.expectEqual(.simd, selection.requested);
    try std.testing.expectEqual(.simd, selection.selected);
    try std.testing.expectEqual(.simd_partial_backend, selection.reason);
    try std.testing.expectEqual(simdTargetSupported(), selection.simd_target_supported);
}

test "small inputs stay on stdlib path in auto mode" {
    const selection = backendSelectionForSlice("{}", .{});

    try std.testing.expectEqual(.auto, selection.requested);
    try std.testing.expectEqual(.stdlib, selection.selected);
    try std.testing.expectEqual(.input_too_small, selection.reason);
}

test "auto mode selects partial simd backend for large inputs" {
    const selection = backendSelectionForSlice(&repeatBytesComptime("0123456789", 32), .{ .simd_min_input_len = 32 });

    try std.testing.expectEqual(.auto, selection.requested);
    try std.testing.expectEqual(.simd, selection.selected);
    try std.testing.expectEqual(.simd_partial_backend, selection.reason);
}

test "parseFromValue and valueAlloc match common std.json helpers" {
    const alloc = std.testing.allocator;

    const source: Value = .{
        .object = blk: {
            var obj = ObjectMap{};
            try obj.put(alloc, "name", .{ .string = "ada" });
            try obj.put(alloc, "count", .{ .integer = 3 });
            break :blk obj;
        },
    };
    defer {
        var owned = source;
        owned.object.deinit(alloc);
    }

    const T = struct {
        name: []const u8,
        count: u32,
    };

    var parsed = try parseFromValue(T, alloc, source, .{});
    defer parsed.deinit();
    try std.testing.expectEqualStrings("ada", parsed.value.name);
    try std.testing.expectEqual(@as(u32, 3), parsed.value.count);

    const encoded = try valueAlloc(alloc, parsed.value, .{});
    defer alloc.free(encoded);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "\"name\":\"ada\"") != null);
}

test "auto typed selection stays on stdlib for custom jsonParse subtrees" {
    const T = struct {
        custom: struct {
            pub fn jsonParse(allocator: Allocator, source: anytype, options: ParseOptions) !@This() {
                _ = try std.json.innerParse(u32, allocator, source, options);
                return .{};
            }
        },
    };

    const selection = backendSelectionForTypedSlice(T, &repeatBytesComptime("0123456789", 32), .{ .simd_min_input_len = 32 });

    try std.testing.expectEqual(.auto, selection.requested);
    try std.testing.expectEqual(.stdlib, selection.selected);
    try std.testing.expectEqual(.type_contains_custom_json_parse, selection.reason);
}

test "auto typed selection retains stdlib for explicit limits when ignoring unknown fields" {
    const T = struct {
        count: u32,
    };

    const selection = backendSelectionForTypedSliceWithOptions(T, &repeatBytesComptime("0123456789", 32), .{
        .ignore_unknown_fields = true,
        .max_value_len = 16,
    }, .{ .simd_min_input_len = 32 });

    try std.testing.expectEqual(.auto, selection.requested);
    try std.testing.expectEqual(.stdlib, selection.selected);
    try std.testing.expectEqual(.options_ignore_unknown_fields, selection.reason);
}

test "explicit simd value parsing handles plain and escaped strings" {
    const alloc = std.testing.allocator;

    var fast = try parseFromSliceWithConfig(Value, alloc, "{\"name\":\"ada\",\"n\":1}", .{}, .{
        .preferred_backend = .simd,
        .simd_min_input_len = 0,
    });
    defer fast.deinit();
    try std.testing.expectEqualStrings("ada", fast.value.object.get("name").?.string);
    try std.testing.expectEqual(@as(i64, 1), fast.value.object.get("n").?.integer);

    var escaped = try parseFromSliceWithConfig(Value, alloc, "{\"msg\":\"line\\n\"}", .{}, .{
        .preferred_backend = .simd,
        .simd_min_input_len = 0,
    });
    defer escaped.deinit();
    try std.testing.expectEqualStrings("line\n", escaped.value.object.get("msg").?.string);

    var unicode = try parseFromSliceWithConfig(Value, alloc, "{\"emoji\":\"\\uD83D\\uDE00\"}", .{}, .{
        .preferred_backend = .simd,
        .simd_min_input_len = 0,
    });
    defer unicode.deinit();
    try std.testing.expectEqualStrings("😀", unicode.value.object.get("emoji").?.string);
}

test "explicit simd typed parsing uses the native typed parser when supported" {
    const alloc = std.testing.allocator;
    const T = struct {
        msg: []const u8,
        count: u32 = 0,
    };

    var parsed = try parseFromSliceWithConfig(T, alloc, "{\"msg\":\"line\\n\",\"count\":1,\"count\":2,\"extra\":true}", .{
        .ignore_unknown_fields = true,
        .duplicate_field_behavior = .use_last,
    }, .{
        .preferred_backend = .simd,
        .simd_min_input_len = 0,
    });
    defer parsed.deinit();

    try std.testing.expectEqualStrings("line\n", parsed.value.msg);
    try std.testing.expectEqual(@as(u32, 2), parsed.value.count);
}

test "auto mode uses simd backend transparently for large typed payloads" {
    const alloc = std.testing.allocator;
    const T = struct {
        msg: []const u8,
        count: u32,
    };

    const raw =
        \\{"msg":"this is a deliberately longer payload that crosses the backend threshold and includes an escaped newline -> \n done","count":7}
    ;

    var parsed = try parseFromSliceWithConfig(T, alloc, raw, .{}, .{
        .preferred_backend = .auto,
        .simd_min_input_len = 32,
    });
    defer parsed.deinit();

    try std.testing.expectEqual(@as(u32, 7), parsed.value.count);
    try std.testing.expect(std.mem.indexOf(u8, parsed.value.msg, "escaped newline") != null);
    try std.testing.expect(std.mem.indexOfScalar(u8, parsed.value.msg, '\n') != null);
}

test "native typed parser support predicate accepts common config shapes" {
    const T = struct {
        provider: enum { openai, antfly },
        model: ?[]const u8 = null,
        nested: struct {
            enabled: bool,
            count: u32,
        },
        tags: []const []const u8,
    };

    try std.testing.expect(simdTypedSupportsType(T));
}

test "borrowed object fields preserve lexical values and reject ambiguous documents" {
    const input = "{\"v\\u0061lue\": {\"integer\":18446744073709551615,\"float\":1.2300e+40,\"text\":\"a\\u0062\"},\"version\":1}";
    var fields: [2]?[]const u8 = undefined;
    try objectFields(std.testing.allocator, input, &.{ "value", "version" }, &fields);
    try std.testing.expectEqualStrings("{\"integer\":18446744073709551615,\"float\":1.2300e+40,\"text\":\"a\\u0062\"}", fields[0].?);
    try std.testing.expectEqualStrings("1", fields[1].?);
    try std.testing.expect(@intFromPtr(fields[0].?.ptr) >= @intFromPtr(input.ptr));
    const Wire = struct { value: BorrowedValue, version: u8 };
    const parsed = try parseFromSlice(Wire, std.testing.allocator, input, .{});
    defer parsed.deinit();
    try std.testing.expectEqualStrings(fields[0].?, std.mem.trim(u8, parsed.value.value.json, " \r\n\t"));
    for ([_][]const u8{
        "{\"value\":1,\"v\\u0061lue\":2}",
        "{\"value\":{\"nested\":1,\"nested\":2}}",
        "{\"value\":[1,]}",
        "{\"value\":1} true",
    }) |invalid| {
        if (objectFields(std.testing.allocator, invalid, &.{ "value", "version" }, &fields)) |_| return error.TestUnexpectedResult else |_| {}
    }
}

test "borrowed vector payload decoding keeps scratch independent of array length" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const vector = try a.alloc(f32, 1536);
    @memset(vector, 0.123456);
    const input = try Stringify.valueAlloc(a, .{ .memory_record_version = 1, .value = .{ .embedding = vector } }, .{});
    var buffer: [64 * 1024]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&buffer);
    var fields: [2]?[]const u8 = undefined;
    try objectFields(fixed.allocator(), input, &.{ "memory_record_version", "value" }, &fields);
    try std.testing.expect(fields[1].?.len > 1536 * 6);
    try std.testing.expect(fixed.end_index < 16 * 1024);
}

test "indexed dynamic fields preserve cursors and options between typed fields" {
    const T = struct { head: u32, data: Value, more: ?Value, tail: []const u8 };
    const input =
        \\{"head":1.0,"data":{"s":"a\"b","n":42,"n":1.00},"more":[null,"🎵"],"tail":"done"}
    ;
    const opts: ParseOptions = .{ .parse_numbers = false, .duplicate_field_behavior = .use_last };
    const cfg: BackendConfig = .{ .simd_min_input_len = 0 };
    if (simdTargetSupported()) try std.testing.expectEqual(.simd, backendSelectionForTypedSliceWithOptions(T, input, opts, cfg).selected);
    var parsed = try parseFromSliceWithConfig(T, std.testing.allocator, input, opts, cfg);
    defer parsed.deinit();
    try std.testing.expectEqual(1, parsed.value.head);
    try std.testing.expectEqualStrings("a\"b", parsed.value.data.object.get("s").?.string);
    try std.testing.expectEqualStrings("1.00", parsed.value.data.object.get("n").?.number_string);
    try std.testing.expectEqualStrings("🎵", parsed.value.more.?.array.items[1].string);
    try std.testing.expectEqualStrings("done", parsed.value.tail);
}

test "ignored plain fields validate syntax and deep dynamic values use the scanner" {
    const T = struct { id: u32, tag: enum { first, last } };
    const opts: ParseOptions = .{ .ignore_unknown_fields = true };
    const cfg: BackendConfig = .{ .simd_min_input_len = 0 };
    const input =
        \\{"skip":[{"key":true}],"id":2e1,"tag":"1"}
    ;
    if (simdTargetSupported()) try std.testing.expectEqual(.simd, backendSelectionForTypedSliceWithOptions(T, input, opts, cfg).selected);
    var parsed = try parseFromSliceWithConfig(T, std.testing.allocator, input, opts, cfg);
    defer parsed.deinit();
    try std.testing.expectEqual(20, parsed.value.id);
    try std.testing.expectEqual(.last, parsed.value.tag);
    if (parseFromSliceWithConfig(T, std.testing.allocator, "{\"skip\":[01],\"id\":0,\"tag\":1}", opts, cfg)) |unexpected| {
        unexpected.deinit();
        return error.AcceptedInvalidNumber;
    } else |_| {}
    try std.testing.expectError(error.SyntaxError, parseFromSliceWithConfig(Value, std.testing.allocator, "\"\xff\"", .{}, cfg));
    const deep = repeatBytesComptime("[", 150) ++ "0" ++ repeatBytesComptime("]", 150);
    var tree = try parseFromSliceWithConfig(Value, std.testing.allocator, deep, .{}, cfg);
    defer tree.deinit();
}

test "automatic SIMD distinguishes absent nullable fields from null" {
    const a = std.testing.allocator;
    const T = struct { required: ?u32, optional: ?u32 = null };
    const options: ParseOptions = .{ .ignore_unknown_fields = true };
    const pad = repeatBytesComptime(" ", 256);
    const missing = "{}" ++ pad;
    try std.testing.expectError(error.MissingField, std.json.parseFromSlice(T, a, missing, options));
    if (parseFromSlice(T, a, missing, options)) |unexpected| {
        unexpected.deinit();
        return error.AcceptedMissingField;
    } else |err| try std.testing.expectEqual(error.MissingField, err);
    var parsed = try parseFromSlice(T, a, "{\"required\":null}" ++ pad, options);
    defer parsed.deinit();
    try std.testing.expect(parsed.value.required == null and parsed.value.optional == null);
}

test "automatic SIMD accepts byte arrays as well as strings" {
    const T = struct { bytes: []const u8 };
    const a = std.testing.allocator;
    const options: ParseOptions = .{ .ignore_unknown_fields = true };
    const input = "{\"bytes\":[0,127,255]}" ++ repeatBytesComptime(" ", 256);
    var expected = try std.json.parseFromSlice(T, a, input, options);
    defer expected.deinit();
    var parsed = try parseFromSlice(T, a, input, options);
    defer parsed.deinit();
    try std.testing.expectEqualDeep(expected.value, parsed.value);
}

test "SIMD preserves slice sentinels for empty and populated JSON arrays" {
    const T = struct { bytes: [:0]const u8 };
    const a = std.testing.allocator;
    for ([_][]const u8{ "{\"bytes\":[]}", "{\"bytes\":[1,2]}", "{\"bytes\":\"abc\"}" }) |input| {
        var parsed = try parseFromSliceWithConfig(T, a, input, .{}, .{ .simd_min_input_len = 0 });
        defer parsed.deinit();
        const bytes = parsed.value.bytes;
        try std.testing.expectEqual(0, bytes[bytes.len]);
    }
}

test "oversized documents bypass the u32 structural index" {
    if (@bitSizeOf(usize) <= 32) return error.SkipZigTest;
    const selection = backendSelectionForLength(std.math.maxInt(u32) + 1, .{ .preferred_backend = .simd });
    try std.testing.expectEqual(.stdlib, selection.selected);
    try std.testing.expectEqual(.input_too_large, selection.reason);
}

test "SIMD enum parsing follows slice semantics even with a value-only hook" {
    const Tag = enum(u8) {
        normal = 1,
        custom = 2,

        pub fn jsonParseFromValue(_: Allocator, _: Value, _: ParseOptions) std.json.ParseFromValueError!@This() {
            return .custom;
        }
    };
    for ([_][]const u8{ "\"normal\"", "\"1\"", "1" }) |input| {
        const expected = try std.json.parseFromSlice(Tag, std.testing.allocator, input, .{});
        defer expected.deinit();
        const actual = try parseFromSliceWithConfig(Tag, std.testing.allocator, input, .{}, .{ .preferred_backend = .simd, .simd_min_input_len = 0 });
        defer actual.deinit();
        try std.testing.expectEqual(expected.value, actual.value);
    }
}

test "ignore unknown fields validates escapes and preserves decoded keys" {
    const T = struct { id: u32, label: []const u8 };
    const opts: ParseOptions = .{ .ignore_unknown_fields = true, .allocate = .alloc_always };
    const cfg: BackendConfig = .{ .simd_min_input_len = 0 };
    const input =
        \\{"i\u0064":4,"extra":{"nested":["\uD83C\uDFB5","a\"b"]},"label":"one\ntwo"}
    ;
    if (simdTargetSupported()) try std.testing.expectEqual(.simd, backendSelectionForTypedSliceWithOptions(T, input, opts, cfg).selected);
    const expected = try std.json.parseFromSlice(T, std.testing.allocator, input, opts);
    defer expected.deinit();
    const actual = try parseFromSliceWithConfig(T, std.testing.allocator, input, opts, cfg);
    defer actual.deinit();
    try std.testing.expectEqualDeep(expected.value, actual.value);
    for ([_][]const u8{
        \\{"id":1,"extra":"\q","label":"ok"}
        ,
        \\{"id":1,"extra":"\uD800","label":"ok"}
        ,
        \\{"id":1,"extra":{"\uDC00":1},"label":"ok"}
    }) |bad| {
        try std.testing.expectError(error.SyntaxError, std.json.parseFromSlice(T, std.testing.allocator, bad, opts));
        try std.testing.expectError(error.SyntaxError, parseFromSliceWithConfig(T, std.testing.allocator, bad, opts, cfg));
    }
}

test "slice-aware custom fields consume one subtree between escaped strings" {
    const Nested = struct {
        x: u32,
        pub fn jsonParseFromSliceLeaky(a: Allocator, raw: []const u8, opts: ParseOptions) !@This() {
            return .{ .x = (try std.json.parseFromSliceLeaky(struct { x: u32 }, a, raw, opts)).x };
        }
        pub fn jsonParse(a: Allocator, scanner: anytype, opts: ParseOptions) !@This() {
            return .{ .x = (try std.json.innerParse(struct { x: u32 }, a, scanner, opts)).x };
        }
    };
    const T = struct { first: []const u8, nested: Nested, last: []const u8 };
    const input =
        \\{"first":"a\"b","nested":{"x":42,"ignored":["}","]"]},"last":"c\nd"}
    ;
    const opts: ParseOptions = .{ .ignore_unknown_fields = true };
    const cfg: BackendConfig = .{ .simd_min_input_len = 0 };
    if (simdTargetSupported()) try std.testing.expectEqual(.simd, backendSelectionForTypedSliceWithOptions(T, input, opts, cfg).selected);
    const expected = try std.json.parseFromSlice(T, std.testing.allocator, input, opts);
    defer expected.deinit();
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const actual = try parseFromSliceLeakyWithConfig(T, arena.allocator(), input, opts, cfg);
    try std.testing.expectEqualDeep(expected.value, actual);
}

test "small RPC dispatch respects the architecture default and explicit minimum" {
    const input = &@as([320]u8, @splat(' '));
    if (!simdTargetSupported()) return;
    const expected: Backend = if (builtin.target.cpu.arch == .x86_64) .stdlib else .simd;
    try std.testing.expectEqual(expected, backendSelectionForSlice(input, .{}).selected);
    try std.testing.expectEqual(.simd, backendSelectionForSlice(input, .{ .simd_min_input_len = 256 }).selected);
    try std.testing.expectEqual(.simd, backendSelectionForSlice(&@as([512]u8, @splat(' ')), .{}).selected);
}

test "unconfigured Debug calls use the scanner for typed records and x86 trees" {
    if (builtin.mode != .debug) return;
    const T = struct { count: u32 };
    try std.testing.expectEqual(.stdlib, defaultSliceConfig(T).preferred_backend);
    if (builtin.target.cpu.arch == .x86_64) try std.testing.expectEqual(.stdlib, defaultSliceConfig(Value).preferred_backend);
    const raw = &repeatBytesComptime(" ", 600) ++ "{\"count\":42}";
    const decoded = try parseFromSlice(T, std.testing.allocator, raw, .{});
    defer decoded.deinit();
    try std.testing.expectEqual(42, decoded.value.count);
    try std.testing.expectEqual(42, (try parseFromSliceLeaky(T, std.testing.allocator, raw, .{})).count);
    if (simdTargetSupported()) try std.testing.expectEqual(.simd, backendSelectionForTypedSlice(T, raw, .{ .preferred_backend = .simd }).selected);
}

test "shared string decoding agrees across indexed trees, typed records and the scanner" {
    const a = std.testing.allocator;
    const T = struct { a: []const u8, b: []const u8 };
    const config: BackendConfig = .{ .preferred_backend = .simd, .simd_min_input_len = 0 };
    for ([_][]const u8{
        \\{"b":"\\\n\t\u0000","a":"\uD83C\uDFB5"}
        ,
        \\{"\u0061":"a\"b","b":"unescaped"}
        ,
        \\{"a":"first","b":"b","a":"\u0061"}
    }) |raw| {
        for ([_]ParseOptions{ .{ .duplicate_field_behavior = .use_last }, .{ .duplicate_field_behavior = .use_first, .allocate = .alloc_always } }) |opts| {
            const reference = try std.json.parseFromSlice(T, a, raw, opts);
            defer reference.deinit();
            const typed = try parseFromSliceWithConfig(T, a, raw, opts, config);
            defer typed.deinit();
            const tree = try parseFromSliceWithConfig(Value, a, raw, opts, config);
            defer tree.deinit();
            try std.testing.expectEqualDeep(reference.value, typed.value);
            try std.testing.expectEqualStrings(reference.value.a, tree.value.object.get("a").?.string);
            try std.testing.expectEqualStrings(reference.value.b, tree.value.object.get("b").?.string);
        }
    }
}

test "record descriptor reads strict and nullable fields" {
    const T = struct {
        first: []const u8,
        count: ?u64 = null,
        flag: ?bool,
        pub const openApiFieldMetadata = .{ .{ "wire", "first", false }, .{ "count", "count", true }, .{ "flag", "flag", false } };
    };
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const result = try openApi.parseFromSliceLeaky(T, arena.allocator(),
        \\{"wire":"a\"b","extra":[{},[],{"ok":42}],"flag":null}
    , .{ .ignore_unknown_fields = true });
    try std.testing.expectEqualStrings("a\"b", result.first);
    try std.testing.expect(result.count == null and result.flag == null);
}

test "request arena borrows plain record strings and owns unescaped bytes" {
    const T = struct {
        plain: []const u8,
        escaped: []const u8,
        pub const openApiFieldMetadata = .{ .{ "plain", "plain", false }, .{ "escaped", "escaped", false } };
    };
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var input = "{\"plain\":\"abc\",\"escaped\":\"a\\u0062c\"}".*;
    const result = try openApi.parseFromSliceLeaky(T, arena.allocator(), &input, .{ .allocate = .alloc_if_needed });
    try std.testing.expect(result.plain.ptr == input[10..].ptr);
    @memset(&input, 0);
    try std.testing.expectEqualStrings("abc", result.escaped);
}

test "OpenAPI record lookup handles collisions, ownership, duplicates and unknown values" {
    const T = struct {
        a: []const u8,
        b: ?i32 = null,
        c: ?[]const []const u8 = null,
        pub const openApiFieldMetadata = .{ .{ "aaa", "a", false }, .{ "aba", "b", true }, .{ "aca", "c", false } };
    };
    const allocator = std.testing.allocator;
    var input = "{\"aca\":[\"\\u2603\"],\"a\\u0061a\":\"hello\",\"aba\":2e1,\"aba\":\"13\"}".*;
    const first = try openApi.parseFromSlice(T, allocator, &input, .{ .duplicate_field_behavior = .use_first, .allocate = .alloc_always });
    defer first.deinit();
    const last = try openApi.parseFromSlice(T, allocator, &input, .{ .duplicate_field_behavior = .use_last });
    defer last.deinit();
    try std.testing.expectEqual(@as(i32, 20), first.value.b.?);
    try std.testing.expectEqual(@as(i32, 13), last.value.b.?);
    try std.testing.expectError(error.DuplicateField, openApi.parseFromSlice(T, allocator, &input, .{}));
    @memset(&input, 0);
    try std.testing.expectEqualStrings("hello", first.value.a);
    try std.testing.expectEqualStrings("☃", first.value.c.?[0]);
    try std.testing.expectError(error.MissingField, openApi.parseFromSlice(T, allocator, "{}", .{}));
    try std.testing.expectError(error.UnexpectedToken, openApi.parseFromSlice(T, allocator, "{\"aaa\":\"\",\"aba\":null}", .{}));
    try std.testing.expectError(error.UnknownField, openApi.parseFromSlice(T, allocator, "{\"ada\":1}", .{}));
    try std.testing.expectError(error.ValueTooLong, openApi.parseFromSlice(T, allocator, "{\"aaa\":\"abcd\"}", .{ .max_value_len = 3 }));
    const opts: ParseOptions = .{ .ignore_unknown_fields = true };
    const deep = "{\"aaa\":\"\",\"ada\":" ++ repeatBytesComptime("[", 512) ++ "false" ++ repeatBytesComptime("]", 512) ++ "}";
    const skipped = try openApi.parseFromSlice(T, allocator, deep, opts);
    defer skipped.deinit();
    for ([_][]const u8{ "[1,]", "{\"x\":}", "01", "\"\\uDC00\"", "\"\xff\"", "[}", "true}{}", "[", "nullx" }) |bad| {
        const raw = try std.mem.concat(allocator, u8, &.{ "{\"aaa\":\"\",\"ada\":", bad, "}" });
        defer allocator.free(raw);
        if (openApi.parseFromSlice(T, allocator, raw, opts)) |parsed| {
            defer parsed.deinit();
            return error.AcceptedInvalidRecord;
        } else |err| if (err == error.OutOfMemory) return err;
    }
}

test "OpenAPI response decoder preserves non-null generated defaults" {
    const T = struct {
        id: i64 = 42,
        pub const openApiFieldMetadata = .{.{ "id", "id", false }};
    };
    try std.testing.expect(openApi.supportsRecord(T));
    const result = try openApi.parseFromSlice(T, std.testing.allocator, "{}", .{});
    defer result.deinit();
    try std.testing.expectEqual(@as(i64, 42), result.value.id);
}

test "record numeric coercion checks integer bounds before conversion" {
    const T = struct {
        i: i64,
        u: u64,
        pub const openApiFieldMetadata = .{ .{ "i", "i", false }, .{ "u", "u", false } };
    };
    const allocator = std.testing.allocator;
    const ok = try openApi.parseFromSlice(T, allocator, "{\"i\":-9223372036854775808.0,\"u\":\"18446744073709551615.0\"}", .{});
    defer ok.deinit();
    try std.testing.expectEqual(std.math.minInt(i64), ok.value.i);
    try std.testing.expectEqual(std.math.maxInt(u64), ok.value.u);
    try std.testing.expectError(error.Overflow, openApi.parseFromSlice(T, allocator, "{\"u\":18446744073709551616.0}", .{}));
    try std.testing.expectError(error.Overflow, openApi.parseFromSlice(T, allocator, "{\"i\":-9223372036854775809.0}", .{}));
    try std.testing.expectError(error.InvalidNumber, openApi.parseFromSlice(T, allocator, "{\"u\":0.5}", .{}));
}

test "record collections preserve defaults, ownership, fixed lengths and nested strictness" {
    const Row = struct {
        id: i32,
        label: ?[]const u8 = "unassigned",
        pub const openApiFieldMetadata = .{ .{ "id", "id", false }, .{ "wire", "label", true } };
    };
    const T = struct { rows: []const Row, pair: [2]Row, next: ?Row = null };
    const a = std.testing.allocator;
    const input =
        \\{"rows":[{"id":2,"wire":"\u2603"},{"id":3}],"pair":[{"id":4},{"id":5}],"next":{"id":6}}
    ;
    const decoded = try openApi.parseFromSlice(T, a, input, .{ .allocate = .alloc_always });
    defer decoded.deinit();
    try std.testing.expectEqualStrings("☃", decoded.value.rows[0].label.?);
    try std.testing.expectEqualStrings("unassigned", decoded.value.rows[1].label.?);
    try std.testing.expectEqual(@as(i32, 5), decoded.value.pair[1].id);
    try std.testing.expectEqual(@as(i32, 6), decoded.value.next.?.id);
    const root = try openApi.parseFromSlice([]const Row, a, "[{\"id\":8}]", .{});
    defer root.deinit();
    try std.testing.expectEqual(@as(i32, 8), root.value[0].id);
    try std.testing.expectError(error.LengthMismatch, openApi.parseFromSlice([2]Row, a, "[{\"id\":2}]", .{}));
    try std.testing.expectError(error.UnexpectedToken, openApi.parseFromSlice(T, a, "{\"next\":{\"id\":2,\"wire\":null}}", .{}));
    try std.testing.expectError(error.MissingField, openApi.parseFromSlice(T, a, "{\"rows\":[{}]}", .{}));
    try std.testing.expectError(error.SyntaxError, openApi.parseFromSlice([]const Row, a, "[] false", .{}));
}

test "record adapters preserve raw objects, discriminators and scanner position" {
    const Choice = union(enum) {
        text: []const u8,
        count: i64,
        pub fn jsonParse(a: Allocator, source: anytype, options: ParseOptions) !@This() {
            const wire = try std.json.innerParse(struct { kind: []const u8, value: i64 }, a, source, options);
            if (!std.mem.eql(u8, wire.kind, "count")) return error.UnexpectedToken;
            return .{ .count = wire.value };
        }
    };
    const T = struct { extra: RawObject, raw: RawValue, choice: Choice, enabled: bool };
    const input =
        \\{"extra":{ "items" : [1,2] },"raw":1.5,"choice":{"kind":"count","value":3},"enabled":true}
    ;
    const a = std.testing.allocator;
    const expected = try std.json.parseFromSlice(T, a, input, .{});
    defer expected.deinit();
    const actual = try openApi.parseFromSlice(T, a, input, .{});
    defer actual.deinit();
    try std.testing.expectEqualDeep(expected.value, actual.value);
    try std.testing.expectError(error.UnexpectedToken, openApi.parseFromSlice(T, a, "{\"extra\":[]}", .{}));
    try std.testing.expectError(error.UnexpectedToken, openApi.parseFromSlice(T, a, "{\"choice\":{\"kind\":\"other\",\"value\":4}}", .{}));
}

test "deeply recursive generated records stop at the nesting limit" {
    const Tree = struct { branches: []const @This() };
    const input = repeatBytesComptime("{\"branches\":[", 129) ++ repeatBytesComptime("]}", 129);
    try std.testing.expectError(error.SyntaxError, openApi.parseFromSlice(Tree, std.testing.allocator, &input, .{}));
}

test "record slices and maps validate ignored duplicates and keep independent inputs" {
    const Leaf = struct { n: i64, text: []const u8 };
    const T = struct { rows: []const Leaf, by_key: std.json.ArrayHashMap(Leaf), next: ?Leaf = null };
    const a = std.testing.allocator;
    var input =
        "{\"rows\":[{\"n\":1,\"text\":\"one\"}],\"by_key\":{\"k\":{\"n\":2,\"text\":\"two\"},\"\\u006b\":{\"n\":3,\"text\":\"three\"}},\"next\":{\"n\":4,\"text\":\"four\"},\"next\":null}".*;
    try std.testing.expectError(error.DuplicateField, openApi.parseFromSlice(T, a, &input, .{}));
    const first = try openApi.parseFromSlice(T, a, &input, .{ .allocate = .alloc_always, .duplicate_field_behavior = .use_first });
    defer first.deinit();
    const last = try openApi.parseFromSlice(T, a, &input, .{ .allocate = .alloc_always, .duplicate_field_behavior = .use_last });
    defer last.deinit();
    @memset(&input, 0);
    try std.testing.expectEqualStrings("one", first.value.rows[0].text);
    try std.testing.expectEqualStrings("two", first.value.by_key.map.get("k").?.text);
    try std.testing.expectEqualStrings("three", last.value.by_key.map.get("k").?.text);
    try std.testing.expectEqualStrings("four", first.value.next.?.text);
    try std.testing.expect(last.value.next == null);
    try std.testing.expectError(error.MissingField, openApi.parseFromSlice(T, a, "{\"next\":{\"n\":4,\"text\":\"four\"},\"next\":{}}", .{ .duplicate_field_behavior = .use_first }));
    try std.testing.expectError(error.MissingField, openApi.parseFromSlice(std.json.ArrayHashMap(Leaf), a, "{\"a\":{\"n\":1,\"text\":\"ok\"},\"a\":{}}", .{ .duplicate_field_behavior = .use_first }));
}

test "map value limits, numeric lexemes and raw canonicalization agree with scanner" {
    const T = struct { stats: std.json.ArrayHashMap(std.json.Value), obj: RawObject, text: RawValue, values: []const RawValue };
    const input =
        \\{"stats":{"a":-0.0,"b":1.50e2,"c":false,"d":null,"e":"a\nb","f":[true]},"obj":{"a":3},"text":"\u0041","values":[ 1 , {"a": [true]}, "a b",null ]}
    ;
    const a = std.testing.allocator;
    for ([_]ParseOptions{ .{}, .{ .parse_numbers = false }, .{ .allocate = .alloc_always } }) |opts| {
        const expected = try std.json.parseFromSlice(T, a, input, opts);
        defer expected.deinit();
        const actual = try openApi.parseFromSlice(T, a, input, opts);
        defer actual.deinit();
        try std.testing.expectEqualDeep(expected.value.obj, actual.value.obj);
        try std.testing.expectEqualDeep(expected.value.text, actual.value.text);
        try std.testing.expectEqualDeep(expected.value.values, actual.value.values);
        const left = try std.json.Stringify.valueAlloc(a, expected.value, .{});
        defer a.free(left);
        const right = try std.json.Stringify.valueAlloc(a, actual.value, .{});
        defer a.free(right);
        try std.testing.expectEqualStrings(left, right);
    }
    const Map = std.json.ArrayHashMap([]const u8);
    const short = try openApi.parseFromSlice(Map, a, "{\"longer\":\"ab\"}", .{ .max_value_len = 2 });
    defer short.deinit();
    try std.testing.expectEqualStrings("ab", short.value.map.get("longer").?);
    try std.testing.expectError(error.ValueTooLong, openApi.parseFromSlice(Map, a, "{\"k\":\"abc\"}", .{ .max_value_len = 2 }));
}

test "record decoder frees partial collections and reused scanner stack on allocation failure" {
    const Check = struct {
        fn run(a: Allocator) !void {
            const Item = struct { value: std.json.Value, raw: RawObject };
            const parsed = try openApi.parseFromSlice([]const Item, a,
                \\[{"value":[{"nested":1}],"raw":{"a":1}},{"value":{"ok":true},"raw":{"b":"\u0041"}}]
            , .{});
            defer parsed.deinit();
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Check.run, .{});
}

test "vector decimals agree bit for bit with standard float parsing" {
    const input =
        \\{"values":[-0, 0.0,  -0.00000,1.000001,-12.31,0.1234567,9999999,1234567.8,10.00001,0.000001,16777217,1e-20,-0.00000000001,"0.25"],"fixed":[-0.0625,1.4e-10]}
    ;
    inline for (.{ f32, f64 }) |F| {
        const T = struct { values: []const F, fixed: [2]F };
        const a = std.testing.allocator;
        const expected = try std.json.parseFromSlice(T, a, input, .{});
        defer expected.deinit();
        const actual = try openApi.parseFromSlice(T, a, input, .{});
        defer actual.deinit();
        try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(expected.value.values), std.mem.sliceAsBytes(actual.value.values));
        try std.testing.expectEqualSlices(u8, std.mem.asBytes(&expected.value.fixed), std.mem.asBytes(&actual.value.fixed));
        try std.testing.expectError(error.ValueTooLong, openApi.parseFromSlice(T, a, "{\"values\":[0.000001]}", .{ .max_value_len = 6 }));
        try std.testing.expectError(error.UnexpectedEndOfInput, openApi.parseFromSlice(T, a, "{\"values\":[0.25,", .{}));
        for ([_][]const u8{ "01", "1.", "1e", "--1", ".1", "1.2.3" }) |number| {
            const raw = try std.fmt.allocPrint(a, "{{\"values\":[{s}],\"fixed\":[1,2]}}", .{number});
            defer a.free(raw);
            if (openApi.parseFromSlice(T, a, raw, .{})) |parsed| {
                parsed.deinit();
                return error.ExpectedInvalidNumber;
            } else |_| {}
        }
    }
}

test "unindexed ignored strings validate escapes and spill past the local stack" {
    const T = struct { id: u32 = 3, name: ?[]const u8 = null };
    const a = std.testing.allocator;
    const opts: ParseOptions = .{ .ignore_unknown_fields = true };
    const nested = "{\"ignore\":" ++ @as([140]u8, @splat('[')) ++ "\"\\uD83D\\uDE80\"" ++ @as([140]u8, @splat(']')) ++ ",\"\\u0069d\":7}";
    const result = try openApi.parseFromSlice(T, a, nested, opts);
    defer result.deinit();
    try std.testing.expectEqual(@as(u32, 7), result.value.id);
    try std.testing.expectEqual(null, result.value.name);
    for ([_][]const u8{
        \\{"ignored":[{"\uD800":0}]}
        ,
        \\{"ignored":["\uDC00"]}
        ,
        \\{"ignored":"\x"}
        ,
        \\{"ignored":"\u000Z"}
        ,
        "{\"ignored\":\"\n\"}",
    }) |raw| try std.testing.expectError(error.SyntaxError, openApi.parseFromSlice(T, a, raw, opts));
}

test "ignored literal tokens must match completely" {
    const T = struct { id: u32 = 0 };
    const a = std.testing.allocator;
    const opts: ParseOptions = .{ .ignore_unknown_fields = true };
    for ([_][]const u8{ "tru", "trux", "fals", "falsE", "nulk", "n" }) |token| {
        const input = try std.fmt.allocPrint(a, "{{\"extra\":{s}}}", .{token});
        defer a.free(input);
        try std.testing.expectError(error.UnexpectedToken, openApi.parseFromSlice(T, a, input, opts));
    }
}

test "empty and unknown-only records restore nested typed defaults" {
    const Nested = struct { count: i64 = -7 };
    const T = struct {
        name: ?[]const u8 = "seed",
        child: ?Nested = .{},
        values: []const u32 = &.{ 3, 5 },
        empty: ?bool = null,
    };
    const result = try openApi.parseFromSlice([]const T, std.testing.allocator,
        \\[{},{"ignored":[true,{"k":2}]},{"child":null,"name":null}]
    , .{ .ignore_unknown_fields = true });
    defer result.deinit();
    try std.testing.expectEqualDeep(T{}, result.value[0]);
    try std.testing.expectEqualDeep(T{}, result.value[1]);
    try std.testing.expectEqualDeep(T{ .child = null, .name = null }, result.value[2]);
}

test "dynamic record fields own object keys, strings and exact number tokens" {
    const T = struct { data: std.json.Value, done: bool };
    const a = std.testing.allocator;
    var input = "{\"data\":[{\"a\":\"x\",\"\\u0061\":\"y\",\"b\":[1.20e3,true,null]}],\"done\":true}".*;
    try std.testing.expectError(error.DuplicateField, openApi.parseFromSlice(T, a, &input, .{}));
    const first = try openApi.parseFromSlice(T, a, &input, .{ .duplicate_field_behavior = .use_first, .parse_numbers = false });
    defer first.deinit();
    const last = try openApi.parseFromSlice(T, a, &input, .{ .duplicate_field_behavior = .use_last });
    defer last.deinit();
    @memset(&input, 0);
    const obj = first.value.data.array.items[0].object;
    try std.testing.expect(first.value.done);
    try std.testing.expectEqualStrings("x", obj.get("a").?.string);
    try std.testing.expectEqualStrings("y", last.value.data.array.items[0].object.get("a").?.string);
    try std.testing.expectEqualStrings("1.20e3", obj.get("b").?.array.items[0].number_string);
    try std.testing.expectError(error.ValueTooLong, openApi.parseFromSlice(T, a,
        \\{"data":{"oversize":1},"done":true}
    , .{ .max_value_len = 5 }));
    const nested = "{\"data\":" ++ @as([64]u8, @splat('[')) ++ "1" ++ @as([64]u8, @splat(']')) ++ ",\"done\":true}";
    const deep = try openApi.parseFromSlice(T, a, nested, .{});
    defer deep.deinit();
    try std.testing.expect(deep.value.done);
}

test "value-based OpenAPI unions consume exactly one subtree and preserve parse options" {
    const Choice = union(enum) {
        number: []const u8,
        pub const openApiValueUnion = true;
        pub fn jsonParseFromValue(_: Allocator, tree: Value, options: ParseOptions) std.json.ParseFromValueError!@This() {
            if (tree != .object or options.parse_numbers) return error.UnexpectedToken;
            const item = tree.object.get("number") orelse return error.MissingField;
            if (item != .number_string) return error.UnexpectedToken;
            return .{ .number = item.number_string };
        }
    };
    const Row = struct { choice: Choice, after: bool };
    const raw =
        \\{"choice":{"number":1.25e+5},"after":true}
    ;
    const parsed = try openApi.parseFromSlice(Row, std.testing.allocator, raw, .{ .parse_numbers = false });
    defer parsed.deinit();
    try std.testing.expectEqualStrings("1.25e+5", parsed.value.choice.number);
    try std.testing.expect(parsed.value.after);
    try std.testing.expectError(error.UnexpectedToken, openApi.parseFromSlice(Row, std.testing.allocator, raw, .{}));
}

test "record key scan handles vector boundaries, escapes, whitespace and malformed inputs" {
    const T = struct { abcdefghijklmno: u32 = 7, abcdefghijklmnop: u32 = 9, end: bool = false };
    const a = std.testing.allocator;
    for ([_][]const u8{
        \\{}
        ,
        \\{"abcdefghijklmno":1,"abcdefghijklmnop":2,"end":true}
        ,
        \\{"\u0061bcdefghijklmno":3,"end" : true}
        ,
        \\{ "end" : false, "abcdefghijklmno" : 42 }
        ,
    }) |input| {
        const expected = try std.json.parseFromSlice(T, a, input, .{});
        defer expected.deinit();
        const got = try openApi.parseFromSlice(T, a, input, .{});
        defer got.deinit();
        try std.testing.expectEqualDeep(expected.value, got.value);
    }
    try std.testing.expectError(error.MissingField, openApi.parseFromSlice(struct { id: u64 }, a, "{}", .{}));
    try std.testing.expectError(error.SyntaxError, openApi.parseFromSlice(T, a, "{}x", .{}));
    try std.testing.expectError(error.SyntaxError, openApi.parseFromSlice(T, a, "{\"en\td\":true,\"end\":false}", .{}));
    try std.testing.expectError(error.ValueTooLong, openApi.parseFromSlice(T, a, "{\"abcdefghijklmno\":1,\"end\":true}", .{ .max_value_len = 14 }));
}

test "dynamic numbers preserve integer, decimal and negative zero semantics" {
    const T = struct { data: std.json.Value };
    const a = std.testing.allocator;
    const raw =
        \\{"data":[0,-0,-0.0,0.0000001,1.25,-42,9999999,10000000,0.12345678,2.5e5,9223372036854775808,{"x":-1.25}]}
    ;
    for ([_]bool{ true, false }) |numbers| {
        const expected = try std.json.parseFromSlice(T, a, raw, .{ .parse_numbers = numbers });
        defer expected.deinit();
        const got = try openApi.parseFromSlice(T, a, raw, .{ .parse_numbers = numbers });
        defer got.deinit();
        for (expected.value.data.array.items, got.value.data.array.items) |x, y| {
            if (x == .object) {
                try std.testing.expectEqualDeep(x.object.get("x"), y.object.get("x"));
            } else try std.testing.expectEqualDeep(x, y);
        }
        if (numbers) try std.testing.expect(std.math.signbit(got.value.data.array.items[1].float));
    }
    try std.testing.expectError(error.InvalidNumber, openApi.parseFromSlice(T, a, "{\"data\":1.}", .{}));
    try std.testing.expectError(error.ValueTooLong, openApi.parseFromSlice(T, a, "{\"data\":1234567}", .{ .max_value_len = 6 }));
}

test "number scan validates skipped fractions, exponents and delimiters" {
    const Row = struct { id: u64 };
    const a = std.testing.allocator;
    const opts = ParseOptions{ .ignore_unknown_fields = true };
    const decoded = try openApi.parseFromSlice(Row, a,
        \\{"extra" : [-0,1.5e-12,{"n":1E+20},23 ],"id":42}
    , opts);
    defer decoded.deinit();
    try std.testing.expectEqual(42, decoded.value.id);
    for ([_][]const u8{ "1.", "1e", "01", "-01", "1e+", "1.1.1", "1x", "1:", "1[", "+2", "--2" }) |bad| {
        const raw = try std.fmt.allocPrint(a, "{{\"id\":1,\"extra\":[{s}]}}", .{bad});
        defer a.free(raw);
        if (openApi.parseFromSlice(Row, a, raw, opts)) |unexpected| {
            unexpected.deinit();
            return error.TestUnexpectedResult;
        } else |err| switch (err) {
            error.UnexpectedToken, error.InvalidNumber, error.SyntaxError => {},
            else => return err,
        }
    }
}

test "unknown containers validate separators after whitespace and stack growth" {
    const Row = struct { id: u64 };
    const a = std.testing.allocator;
    const opts = std.json.ParseOptions{ .ignore_unknown_fields = true };
    var input: std.Io.Writer.Allocating = .init(a);
    defer input.deinit();
    try input.writer.writeAll("{\"extra\":");
    for (0..70) |_| try input.writer.writeAll("[ \n");
    try input.writer.writeAll("{ \"x\" : false ,\t\"y\": [true, null, -1e2, \"\\u0041\"] }");
    for (0..70) |_| try input.writer.writeAll(" \r]");
    try input.writer.writeAll(", \"id\":42}");
    const got = try openApi.parseFromSlice(Row, a, input.written(), opts);
    defer got.deinit();
    try std.testing.expectEqual(42, got.value.id);
    for ([_][]const u8{ "[true false]", "[null}", "[1 \t", "{\"x\":true,}", "[1,\n]", "[falseX]", "[null\x0b]" }) |bad| {
        const raw = try std.fmt.allocPrint(a, "{{\"id\":1,\"extra\":{s}}}", .{bad});
        defer a.free(raw);
        if (openApi.parseFromSlice(Row, a, raw, opts)) |unexpected| {
            unexpected.deinit();
            return error.TestUnexpectedResult;
        } else |err| switch (err) {
            error.UnexpectedToken, error.SyntaxError, error.UnexpectedEndOfInput => {},
            else => return err,
        }
    }
}

test "OpenAPI nested collections preserve null rows and generated field requirements" {
    const Row = struct {
        value: []const u8,
        pub const openApiFieldMetadata = .{.{ "wire", "value", false }};
    };
    const Rows = ?[]const [2]?Row;
    const a = std.testing.allocator;
    try std.testing.expect(simd_typed.record.collection(Rows));
    var input = "[[null,{\"wire\":\"abc\"}]]".*;
    const result = try openApi.parseFromSlice(Rows, a, &input, .{ .allocate = .alloc_always });
    defer result.deinit();
    @memset(&input, 0);
    try std.testing.expect(result.value.?[0][0] == null);
    try std.testing.expectEqualStrings("abc", result.value.?[0][1].?.value);
    try std.testing.expectError(error.MissingField, openApi.parseFromSlice(Rows, a, "[[null,{}]]", .{}));
    try std.testing.expectError(error.LengthMismatch, openApi.parseFromSlice(Rows, a, "[[null]]", .{}));
}

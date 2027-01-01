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

//! Typed membership predicates: the predicate layer of the shared query plan
//! (docs/design/query-api.md, "Shared IR"). JSON filters, SQL WHERE pushdown
//! and Cypher WHERE pushdown all build this tree; admission parses a filter
//! once and ships its canonical encoding, so shards and every resolver see
//! one dialect instead of the Bleve, canonical and structured spellings.
//!
//! Row-decidable leaves are typed. Leaves whose meaning depends on an index
//! (text matching, geo, logical value queries, wildcard, regexp, fuzzy, ...)
//! stay opaque and pass through unchanged. Normalization never changes
//! meaning: `bool` keeps its clause structure, `conjuncts` becomes
//! `bool.filter`, and `disjuncts` becomes `bool.should` with an explicit
//! minimum.

const std = @import("std");

/// Remove only the specific outer conjunction produced by policy injection.
/// The separately evaluated policy still governs the candidate scope.
pub fn stripInjectedPolicyAlloc(alloc: std.mem.Allocator, filter_json: []const u8, policy_json: []const u8) !?[]const u8 {
    if (filter_json.len == 0 or policy_json.len == 0) return null;
    if (std.mem.eql(u8, filter_json, policy_json)) return "";
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const scratch = arena.allocator();
    const parsed = try std.json.parseFromSliceLeaky(std.json.Value, scratch, filter_json, .{ .parse_numbers = false });
    if (parsed != .object or parsed.object.count() != 1) return null;
    const conjuncts = parsed.object.get("conjuncts") orelse return null;
    if (conjuncts != .array or conjuncts.array.items.len != 2) return null;
    const policy = try std.json.parseFromSliceLeaky(std.json.Value, scratch, policy_json, .{ .parse_numbers = false });
    const expected = try std.json.Stringify.valueAlloc(scratch, policy, .{});
    const actual = try std.json.Stringify.valueAlloc(scratch, conjuncts.array.items[1], .{});
    if (!std.mem.eql(u8, actual, expected)) return null;
    return try std.json.Stringify.valueAlloc(alloc, conjuncts.array.items[0], .{});
}

const Value = std.json.Value;
const ObjectMap = std.json.ObjectMap;
const Array = std.json.Array;

pub const Error = error{ OutOfMemory, InvalidQueryRequest };

pub const max_depth: usize = 64;

pub fn decodePatternJsonPointerSegmentAlloc(
    alloc: std.mem.Allocator,
    encoded: []const u8,
) ![]const u8 {
    if (std.mem.indexOfScalar(u8, encoded, '~') == null) return encoded;
    const decoded = try alloc.alloc(u8, encoded.len);
    errdefer alloc.free(decoded);
    var read: usize = 0;
    var written: usize = 0;
    while (read < encoded.len) {
        if (encoded[read] != '~') {
            decoded[written] = encoded[read];
            read += 1;
            written += 1;
            continue;
        }
        if (read + 1 >= encoded.len) return error.InvalidArgument;
        decoded[written] = switch (encoded[read + 1]) {
            '0' => '~',
            '1' => '/',
            else => return error.InvalidArgument,
        };
        read += 2;
        written += 1;
    }
    return try alloc.realloc(decoded, written);
}

/// Native indexes use dotted source paths. Only translate pointers whose
/// components have the same meaning; literal dots and array positions need
/// stored evaluation rather than an approximate index predicate.
/// Borrow ordinary fields. The caller owns the result for a pointer.
pub fn nativeFilterFieldAlloc(alloc: std.mem.Allocator, field: []const u8) ![]const u8 {
    if (!std.mem.startsWith(u8, field, "/")) {
        if (field.len == 0) return error.InvalidArgument;
        return field;
    }
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(alloc);
    var parts = std.mem.splitScalar(u8, field[1..], '/');
    while (parts.next()) |part| {
        const decoded = try decodePatternJsonPointerSegmentAlloc(alloc, part);
        defer if (std.mem.indexOfScalar(u8, part, '~') != null) alloc.free(decoded);
        if (decoded.len == 0 or std.mem.indexOfScalar(u8, decoded, '.') != null) return error.InvalidArgument;
        if (std.fmt.parseInt(u64, decoded, 10)) |_| return error.InvalidArgument else |_| {}
        if (out.items.len != 0) try out.append(alloc, '.');
        try out.appendSlice(alloc, decoded);
    }
    return out.toOwnedSlice(alloc);
}

/// A field addressed by declared column name or by JSON pointer.
pub const Target = union(enum) {
    field: []const u8,
    path: []const u8,

    fn eql(a: Target, b: Target) bool {
        return switch (a) {
            .field => |x| b == .field and std.mem.eql(u8, x, b.field),
            .path => |x| b == .path and std.mem.eql(u8, x, b.path),
        };
    }
};

/// Scalars keep their JSON lexical form: numbers arrive as `number_string`
/// so exact integers and decimals survive the round trip.
pub const Scalar = Value;

pub const Bound = struct { value: Scalar, inclusive: bool };

pub const Predicate = union(enum) {
    match_all,
    match_none,
    term: struct { target: Target, value: Scalar },
    terms: struct { target: Target, values: []const Scalar },
    range: struct { target: Target, lower: ?Bound = null, upper: ?Bound = null },
    exists: Target,
    prefix: struct { target: Target, value: []const u8 },
    doc_ids: []const []const u8,
    /// `bool` with its clause structure intact; `minimum` is
    /// `minimum_should_match` when given.
    boolean: struct {
        must: []const Predicate = &.{},
        filter: []const Predicate = &.{},
        should: []const Predicate = &.{},
        must_not: []const Predicate = &.{},
        minimum: ?u32 = null,
    },
    /// A leaf whose meaning depends on an index or analyzer, kept verbatim.
    opaque_leaf: Value,

    pub fn eql(a: Predicate, b: Predicate) bool {
        if (std.meta.activeTag(a) != std.meta.activeTag(b)) return false;
        return switch (a) {
            .match_all, .match_none => true,
            .term => |x| x.target.eql(b.term.target) and jsonEqual(x.value, b.term.value),
            .terms => |x| x.target.eql(b.terms.target) and jsonSliceEqual(x.values, b.terms.values),
            .range => |x| x.target.eql(b.range.target) and boundEql(x.lower, b.range.lower) and boundEql(x.upper, b.range.upper),
            .exists => |x| x.eql(b.exists),
            .prefix => |x| x.target.eql(b.prefix.target) and std.mem.eql(u8, x.value, b.prefix.value),
            .doc_ids => |x| blk: {
                if (x.len != b.doc_ids.len) break :blk false;
                for (x, b.doc_ids) |l, r| if (!std.mem.eql(u8, l, r)) break :blk false;
                break :blk true;
            },
            .boolean => |x| sliceEql(x.must, b.boolean.must) and sliceEql(x.filter, b.boolean.filter) and
                sliceEql(x.should, b.boolean.should) and sliceEql(x.must_not, b.boolean.must_not) and
                std.meta.eql(x.minimum, b.boolean.minimum),
            .opaque_leaf => |x| jsonEqual(x, b.opaque_leaf),
        };
    }
};

/// Conjunction in filter context, the form SQL and Cypher pushdown build.
pub fn allOf(alloc: std.mem.Allocator, children: []const Predicate) Error!Predicate {
    if (children.len == 1) return children[0];
    return .{ .boolean = .{ .filter = try alloc.dupe(Predicate, children) } };
}

pub fn not(alloc: std.mem.Allocator, child: Predicate) Error!Predicate {
    return .{ .boolean = .{ .must_not = try alloc.dupe(Predicate, &.{child}) } };
}

// -- parsing ---------------------------------------------------------------

/// Parses a filter tree. The arena owns every allocation; returned slices may
/// borrow strings from `value`.
pub fn parse(arena: std.mem.Allocator, value: Value) Error!Predicate {
    return parseAt(arena, value, 0);
}

pub fn parseSlice(arena: std.mem.Allocator, json: []const u8) Error!Predicate {
    const value = std.json.parseFromSliceLeaky(Value, arena, json, .{ .parse_numbers = false, .allocate = .alloc_always }) catch |err| return switch (err) {
        error.OutOfMemory => error.OutOfMemory,
        else => error.InvalidQueryRequest,
    };
    return parse(arena, value);
}

fn parseAt(arena: std.mem.Allocator, value: Value, depth: usize) Error!Predicate {
    if (depth > max_depth) return error.InvalidQueryRequest;
    if (value != .object or value.object.count() == 0) return error.InvalidQueryRequest;
    const object = value.object;
    // A leaf with a boost or other scoring decoration keeps its JSON form.
    if (object.count() != 1) return .{ .opaque_leaf = value };
    const kind = object.keys()[0];
    const body = object.values()[0];
    if (std.mem.eql(u8, kind, "match_all")) return .match_all;
    if (std.mem.eql(u8, kind, "match_none")) return .match_none;
    if (std.mem.eql(u8, kind, "term")) return (try parseTerm(body)) orelse .{ .opaque_leaf = value };
    if (std.mem.eql(u8, kind, "terms")) return (try parseTerms(arena, body)) orelse .{ .opaque_leaf = value };
    if (std.mem.eql(u8, kind, "range")) return (try parseRange(body)) orelse .{ .opaque_leaf = value };
    if (std.mem.eql(u8, kind, "numeric_range")) return (try parseNumericRange(body)) orelse .{ .opaque_leaf = value };
    if (std.mem.eql(u8, kind, "exists")) return (try parseExists(body)) orelse .{ .opaque_leaf = value };
    if (std.mem.eql(u8, kind, "prefix")) return (try parsePrefix(body)) orelse .{ .opaque_leaf = value };
    if (std.mem.eql(u8, kind, "doc_id") or std.mem.eql(u8, kind, "ids")) return (try parseDocIds(arena, body)) orelse .{ .opaque_leaf = value };
    if (std.mem.eql(u8, kind, "conjuncts")) return .{ .boolean = .{ .filter = try parseChildren(arena, body, depth) } };
    if (std.mem.eql(u8, kind, "disjuncts")) {
        // `{"disjuncts": [...]}` without `min` requires one match.
        return .{ .boolean = .{ .should = try parseChildren(arena, body, depth), .minimum = 1 } };
    }
    if (std.mem.eql(u8, kind, "bool")) return try parseBool(arena, body, depth);
    return .{ .opaque_leaf = value };
}

fn parseChildren(arena: std.mem.Allocator, value: Value, depth: usize) Error![]const Predicate {
    const items: []const Value = switch (value) {
        .array => |array| array.items,
        .object => &.{value},
        else => return error.InvalidQueryRequest,
    };
    if (items.len == 0) return error.InvalidQueryRequest;
    const out = try arena.alloc(Predicate, items.len);
    for (items, out) |item, *child| child.* = try parseAt(arena, item, depth + 1);
    return out;
}

fn parseBool(arena: std.mem.Allocator, value: Value, depth: usize) Error!Predicate {
    if (value != .object) return error.InvalidQueryRequest;
    var out: @FieldType(Predicate, "boolean") = .{};
    var it = value.object.iterator();
    while (it.next()) |entry| {
        const key = entry.key_ptr.*;
        if (std.mem.eql(u8, key, "must")) {
            out.must = try parseChildren(arena, entry.value_ptr.*, depth);
        } else if (std.mem.eql(u8, key, "filter")) {
            out.filter = try parseChildren(arena, entry.value_ptr.*, depth);
        } else if (std.mem.eql(u8, key, "should")) {
            out.should = try parseChildren(arena, entry.value_ptr.*, depth);
        } else if (std.mem.eql(u8, key, "must_not")) {
            out.must_not = try parseChildren(arena, entry.value_ptr.*, depth);
        } else if (std.mem.eql(u8, key, "minimum_should_match")) {
            out.minimum = try parseCount(entry.value_ptr.*);
        } else if (std.mem.eql(u8, key, "boost")) {
            // Boosts only weight scores; membership ignores them.
        } else return error.InvalidQueryRequest;
    }
    return .{ .boolean = out };
}

fn parseCount(value: Value) Error!u32 {
    return switch (value) {
        .integer => |n| std.math.cast(u32, n) orelse error.InvalidQueryRequest,
        .number_string => |text| std.fmt.parseUnsigned(u32, text, 10) catch error.InvalidQueryRequest,
        else => error.InvalidQueryRequest,
    };
}

/// `{"field"|"path": x, ...}` or the keyed form `{"<name>": ...}`.
fn parseTarget(object: ObjectMap) Error!?Target {
    const field = object.get("field");
    const path = object.get("path");
    if (field != null and path != null) return null;
    if (field) |name| return if (name == .string and name.string.len > 0) .{ .field = name.string } else error.InvalidQueryRequest;
    if (path) |pointer| return if (pointer == .string and pointer.string.len > 0) .{ .path = pointer.string } else error.InvalidQueryRequest;
    return null;
}

fn keyedTarget(name: []const u8) Error!Target {
    if (name.len == 0) return error.InvalidQueryRequest;
    return if (name[0] == '/') .{ .path = name } else .{ .field = name };
}

fn isScalar(value: Value) bool {
    return switch (value) {
        .null, .bool, .integer, .float, .number_string, .string => true,
        else => false,
    };
}

fn parseTerm(body: Value) Error!?Predicate {
    if (body != .object) return error.InvalidQueryRequest;
    if (try parseTarget(body.object)) |target| {
        if (body.object.count() != 2) return null;
        const value = body.object.get("value") orelse body.object.get("term") orelse return null;
        if (!isScalar(value)) return error.InvalidQueryRequest;
        return .{ .term = .{ .target = target, .value = value } };
    }
    if (body.object.count() != 1) return null;
    const value = body.object.values()[0];
    if (!isScalar(value)) return null;
    return .{ .term = .{ .target = try keyedTarget(body.object.keys()[0]), .value = value } };
}

fn parseTerms(arena: std.mem.Allocator, body: Value) Error!?Predicate {
    if (body != .object) return error.InvalidQueryRequest;
    const target, const raw = if (try parseTarget(body.object)) |target| blk: {
        if (body.object.count() != 2) return null;
        break :blk .{ target, body.object.get("values") orelse body.object.get("terms") orelse return null };
    } else blk: {
        if (body.object.count() != 1) return null;
        break :blk .{ try keyedTarget(body.object.keys()[0]), body.object.values()[0] };
    };
    if (raw != .array or raw.array.items.len == 0) return error.InvalidQueryRequest;
    for (raw.array.items) |item| if (!isScalar(item)) return error.InvalidQueryRequest;
    return .{ .terms = .{ .target = target, .values = try arena.dupe(Value, raw.array.items) } };
}

fn parseRange(body: Value) Error!?Predicate {
    if (body != .object) return error.InvalidQueryRequest;
    const target, const bounds = if (try parseTarget(body.object)) |target|
        .{ target, body.object }
    else blk: {
        if (body.object.count() != 1 or body.object.values()[0] != .object) return null;
        break :blk .{ try keyedTarget(body.object.keys()[0]), body.object.values()[0].object };
    };
    var lower: ?Bound = null;
    var upper: ?Bound = null;
    var it = bounds.iterator();
    while (it.next()) |entry| {
        const key = entry.key_ptr.*;
        const bound = entry.value_ptr.*;
        if (std.mem.eql(u8, key, "field") or std.mem.eql(u8, key, "path")) continue;
        if (std.mem.eql(u8, key, "gte")) {
            try setBound(&lower, bound, true);
        } else if (std.mem.eql(u8, key, "gt")) {
            try setBound(&lower, bound, false);
        } else if (std.mem.eql(u8, key, "from")) {
            try setBound(&lower, bound, try boolOrDefault(bounds.get("include_lower"), true));
        } else if (std.mem.eql(u8, key, "min")) {
            try setBound(&lower, bound, try boolOrDefault(bounds.get("inclusive_min"), true));
        } else if (std.mem.eql(u8, key, "lte")) {
            try setBound(&upper, bound, true);
        } else if (std.mem.eql(u8, key, "lt")) {
            try setBound(&upper, bound, false);
        } else if (std.mem.eql(u8, key, "to")) {
            try setBound(&upper, bound, try boolOrDefault(bounds.get("include_upper"), true));
        } else if (std.mem.eql(u8, key, "max")) {
            try setBound(&upper, bound, try boolOrDefault(bounds.get("inclusive_max"), false));
        } else if (std.mem.eql(u8, key, "include_lower") or std.mem.eql(u8, key, "include_upper") or
            std.mem.eql(u8, key, "inclusive_min") or std.mem.eql(u8, key, "inclusive_max"))
        {
            continue;
        } else {
            // Date parsers, formats and other options change comparison.
            return null;
        }
    }
    if (lower == null and upper == null) return error.InvalidQueryRequest;
    return .{ .range = .{ .target = target, .lower = lower, .upper = upper } };
}

/// The Bleve numeric form, `{"field", "min", "max", "inclusive_min" (true),
/// "inclusive_max" (false)}`: numeric bounds only.
fn parseNumericRange(body: Value) Error!?Predicate {
    if (body != .object) return error.InvalidQueryRequest;
    const target = (try parseTarget(body.object)) orelse return null;
    var lower: ?Bound = null;
    var upper: ?Bound = null;
    var it = body.object.iterator();
    while (it.next()) |entry| {
        const key = entry.key_ptr.*;
        if (std.mem.eql(u8, key, "field") or std.mem.eql(u8, key, "path") or
            std.mem.eql(u8, key, "inclusive_min") or std.mem.eql(u8, key, "inclusive_max")) continue;
        if (std.mem.eql(u8, key, "min")) {
            if (entry.value_ptr.* == .null) continue;
            if (!isNumber(entry.value_ptr.*)) return null;
            lower = .{ .value = entry.value_ptr.*, .inclusive = try boolOrDefault(body.object.get("inclusive_min"), true) };
        } else if (std.mem.eql(u8, key, "max")) {
            if (entry.value_ptr.* == .null) continue;
            if (!isNumber(entry.value_ptr.*)) return null;
            upper = .{ .value = entry.value_ptr.*, .inclusive = try boolOrDefault(body.object.get("inclusive_max"), false) };
        } else return null;
    }
    if (lower == null and upper == null) return error.InvalidQueryRequest;
    return .{ .range = .{ .target = target, .lower = lower, .upper = upper } };
}

fn isNumber(value: Value) bool {
    return value == .integer or value == .float or value == .number_string;
}

fn setBound(slot: *?Bound, value: Value, inclusive: bool) Error!void {
    if (slot.* != null) return error.InvalidQueryRequest;
    if (value == .null) return;
    if (!isScalar(value)) return error.InvalidQueryRequest;
    slot.* = .{ .value = value, .inclusive = inclusive };
}

fn boolOrDefault(value: ?Value, default: bool) Error!bool {
    const raw = value orelse return default;
    return switch (raw) {
        .bool => |b| b,
        .null => default,
        else => error.InvalidQueryRequest,
    };
}

fn parseExists(body: Value) Error!?Predicate {
    if (body != .object) return error.InvalidQueryRequest;
    const target = (try parseTarget(body.object)) orelse return null;
    if (body.object.count() != 1) return null;
    return .{ .exists = target };
}

fn parsePrefix(body: Value) Error!?Predicate {
    if (body != .object) return error.InvalidQueryRequest;
    if (try parseTarget(body.object)) |target| {
        if (body.object.count() != 2) return null;
        const value = body.object.get("value") orelse body.object.get("prefix") orelse return null;
        if (value != .string) return error.InvalidQueryRequest;
        return .{ .prefix = .{ .target = target, .value = value.string } };
    }
    if (body.object.count() != 1 or body.object.values()[0] != .string) return null;
    return .{ .prefix = .{ .target = try keyedTarget(body.object.keys()[0]), .value = body.object.values()[0].string } };
}

fn parseDocIds(arena: std.mem.Allocator, body: Value) Error!?Predicate {
    const ids = switch (body) {
        .array => body,
        .object => |object| blk: {
            if (object.count() != 1) return null;
            break :blk object.get("ids") orelse return null;
        },
        else => return error.InvalidQueryRequest,
    };
    if (ids != .array or ids.array.items.len == 0) return error.InvalidQueryRequest;
    const out = try arena.alloc([]const u8, ids.array.items.len);
    for (ids.array.items, out) |id, *key| {
        if (id != .string) return error.InvalidQueryRequest;
        key.* = id.string;
    }
    return .{ .doc_ids = out };
}

// -- canonical encoding ----------------------------------------------------

/// Encodes the canonical JSON form every filter resolver accepts.
pub fn encodeAlloc(alloc: std.mem.Allocator, predicate: Predicate) Error![]u8 {
    var arena_state = std.heap.ArenaAllocator.init(alloc);
    defer arena_state.deinit();
    const value = try toJson(arena_state.allocator(), predicate);
    const out = std.json.Stringify.valueAlloc(arena_state.allocator(), value, .{}) catch return error.OutOfMemory;
    return try alloc.dupe(u8, out);
}

pub fn toJson(arena: std.mem.Allocator, predicate: Predicate) Error!Value {
    return switch (predicate) {
        .match_all => try single(arena, "match_all", .{ .object = .empty }),
        .match_none => try single(arena, "match_none", .{ .object = .empty }),
        .term => |leaf| blk: {
            var body = try targetObject(arena, leaf.target);
            try body.put(arena, "value", leaf.value);
            break :blk try single(arena, "term", .{ .object = body });
        },
        .terms => |leaf| blk: {
            var body = try targetObject(arena, leaf.target);
            var values = Array.init(arena);
            try values.appendSlice(leaf.values);
            try body.put(arena, "values", .{ .array = values });
            break :blk try single(arena, "terms", .{ .object = body });
        },
        .range => |leaf| blk: {
            var bounds = ObjectMap.empty;
            if (leaf.lower) |bound| try bounds.put(arena, if (bound.inclusive) "gte" else "gt", bound.value);
            if (leaf.upper) |bound| try bounds.put(arena, if (bound.inclusive) "lte" else "lt", bound.value);
            const key = switch (leaf.target) {
                .field => |name| name,
                .path => |pointer| pointer,
            };
            break :blk try single(arena, "range", try single(arena, key, .{ .object = bounds }));
        },
        .exists => |target| try single(arena, "exists", .{ .object = try targetObject(arena, target) }),
        .prefix => |leaf| blk: {
            var body = try targetObject(arena, leaf.target);
            try body.put(arena, "value", .{ .string = leaf.value });
            break :blk try single(arena, "prefix", .{ .object = body });
        },
        .doc_ids => |ids| blk: {
            var values = Array.init(arena);
            for (ids) |id| try values.append(.{ .string = id });
            break :blk try single(arena, "doc_id", .{ .array = values });
        },
        .boolean => |b| blk: {
            var body = ObjectMap.empty;
            inline for (.{ "must", "filter", "should", "must_not" }) |clause| {
                const children = @field(b, clause);
                if (children.len > 0) {
                    var array = Array.init(arena);
                    for (children) |child| try array.append(try toJson(arena, child));
                    try body.put(arena, clause, .{ .array = array });
                }
            }
            if (b.minimum) |minimum| try body.put(arena, "minimum_should_match", .{ .integer = minimum });
            break :blk try single(arena, "bool", .{ .object = body });
        },
        .opaque_leaf => |value| value,
    };
}

fn single(arena: std.mem.Allocator, key: []const u8, value: Value) Error!Value {
    var object = ObjectMap.empty;
    try object.put(arena, key, value);
    return .{ .object = object };
}

fn targetObject(arena: std.mem.Allocator, target: Target) Error!ObjectMap {
    var object = ObjectMap.empty;
    switch (target) {
        .field => |name| try object.put(arena, "field", .{ .string = name }),
        .path => |pointer| try object.put(arena, "path", .{ .string = pointer }),
    }
    return object;
}

/// Parses and re-encodes a filter in canonical form; equal filters written in
/// different dialects encode to equal bytes.
pub fn canonicalizeAlloc(alloc: std.mem.Allocator, json: []const u8) Error![]u8 {
    var arena_state = std.heap.ArenaAllocator.init(alloc);
    defer arena_state.deinit();
    const predicate = try parseSlice(arena_state.allocator(), json);
    return try encodeAlloc(alloc, predicate);
}

// -- equality helpers -------------------------------------------------------

fn sliceEql(a: []const Predicate, b: []const Predicate) bool {
    if (a.len != b.len) return false;
    for (a, b) |l, r| if (!l.eql(r)) return false;
    return true;
}

fn boundEql(a: ?Bound, b: ?Bound) bool {
    if (a == null or b == null) return a == null and b == null;
    return a.?.inclusive == b.?.inclusive and jsonEqual(a.?.value, b.?.value);
}

fn jsonSliceEqual(a: []const Value, b: []const Value) bool {
    if (a.len != b.len) return false;
    for (a, b) |l, r| if (!jsonEqual(l, r)) return false;
    return true;
}

pub fn jsonEqual(a: Value, b: Value) bool {
    return switch (a) {
        .null => b == .null,
        .bool => |x| b == .bool and b.bool == x,
        .integer => |x| switch (b) {
            .integer => |y| x == y,
            .number_string => |y| blk: {
                const parsed = std.fmt.parseInt(i64, y, 10) catch break :blk false;
                break :blk parsed == x;
            },
            else => false,
        },
        .float => |x| b == .float and b.float == x,
        .number_string => |x| switch (b) {
            .number_string => |y| std.mem.eql(u8, x, y),
            .integer => jsonEqual(b, a),
            else => false,
        },
        .string => |x| b == .string and std.mem.eql(u8, x, b.string),
        .array => |x| b == .array and jsonSliceEqual(x.items, b.array.items),
        .object => |x| blk: {
            if (b != .object or b.object.count() != x.count()) break :blk false;
            var it = x.iterator();
            while (it.next()) |entry| {
                const other = b.object.get(entry.key_ptr.*) orelse break :blk false;
                if (!jsonEqual(entry.value_ptr.*, other)) break :blk false;
            }
            break :blk true;
        },
    };
}

test "api query contract predicate canonicalizes filter dialects to one encoding" {
    const alloc = std.testing.allocator;
    const cases = [_]struct { input: []const u8, expected: []const u8 }{
        .{ .input = "{\"numeric_range\":{\"field\":\"price\",\"min\":10,\"max\":20}}", .expected = "{\"range\":{\"price\":{\"gte\":10,\"lt\":20}}}" },
        .{ .input = "{\"range\":{\"field\":\"price\",\"from\":10,\"include_lower\":false}}", .expected = "{\"range\":{\"price\":{\"gt\":10}}}" },
        .{ .input = "{\"range\":{\"/a/b\":{\"lte\":\"z\"}}}", .expected = "{\"range\":{\"/a/b\":{\"lte\":\"z\"}}}" },
        .{ .input = "{\"term\":{\"status\":\"x\"}}", .expected = "{\"term\":{\"field\":\"status\",\"value\":\"x\"}}" },
        .{ .input = "{\"conjuncts\":[{\"term\":{\"path\":\"/a\",\"value\":1}},{\"exists\":{\"field\":\"b\"}}]}", .expected = "{\"bool\":{\"filter\":[{\"term\":{\"path\":\"/a\",\"value\":1}},{\"exists\":{\"field\":\"b\"}}]}}" },
        .{ .input = "{\"disjuncts\":[{\"ids\":[\"a\"]},{\"match_none\":{}}]}", .expected = "{\"bool\":{\"should\":[{\"doc_id\":[\"a\"]},{\"match_none\":{}}],\"minimum_should_match\":1}}" },
        .{ .input = "{\"match\":{\"field\":\"body\",\"text\":\"raft\"}}", .expected = "{\"match\":{\"field\":\"body\",\"text\":\"raft\"}}" },
        .{ .input = "{\"range\":{\"d\":{\"gte\":\"2026\",\"format\":\"yyyy\"}}}", .expected = "{\"range\":{\"d\":{\"gte\":\"2026\",\"format\":\"yyyy\"}}}" },
    };
    for (cases) |case| {
        const out = try canonicalizeAlloc(alloc, case.input);
        defer alloc.free(out);
        const actual = try std.json.parseFromSlice(Value, alloc, out, .{ .parse_numbers = false });
        defer actual.deinit();
        const wanted = try std.json.parseFromSlice(Value, alloc, case.expected, .{ .parse_numbers = false });
        defer wanted.deinit();
        if (!jsonEqual(actual.value, wanted.value)) {
            std.debug.print("canonical: {s}\nexpected: {s}\n", .{ out, case.expected });
            return error.TestUnexpectedResult;
        }
    }
}

test "api query contract predicate equality ignores dialect" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const left = try parseSlice(a, "{\"bool\":{\"filter\":[{\"numeric_range\":{\"field\":\"n\",\"min\":1,\"inclusive_min\":false}},{\"term\":{\"k\":\"v\"}}]}}");
    const right = try parseSlice(a, "{\"conjuncts\":[{\"range\":{\"n\":{\"gt\":1}}},{\"term\":{\"field\":\"k\",\"value\":\"v\"}}]}");
    try std.testing.expect(left.eql(right));
    const other = try parseSlice(a, "{\"conjuncts\":[{\"range\":{\"n\":{\"gte\":1}}},{\"term\":{\"field\":\"k\",\"value\":\"v\"}}]}");
    try std.testing.expect(!left.eql(other));
    try std.testing.expectError(error.InvalidQueryRequest, parseSlice(a, "{\"range\":{\"n\":{\"gt\":1,\"gte\":2}}}"));
    try std.testing.expectError(error.InvalidQueryRequest, parseSlice(a, "{\"terms\":{\"field\":\"k\",\"values\":[]}}"));
}

// -- parse once ------------------------------------------------------------

/// A filter parsed once: the JSON tree storage resolvers read and the typed
/// predicate the plan and wire use. It serves only a string equal to the one
/// it was parsed from (it keeps its own copy), so code that replaces a
/// request's filter (membership rewrites, merged internal filters) simply
/// misses and parses afresh.
pub const Parsed = struct {
    source: []const u8,
    /// Default parse, for resolvers that read numbers as integers and floats.
    value: Value,
    /// Exact parse (`parse_numbers = false`), for resolvers that keep number
    /// text; the typed predicate is built from it.
    exact: Value,
    /// The pattern-filter form (`graph_exec.parsePatternJsonLeaky`): exact
    /// numbers normalized where the pattern compiler expects them.
    pattern: Value,
    predicate: Predicate,

    pub fn matches(self: *const Parsed, json: []const u8) bool {
        return std.mem.eql(u8, self.source, json);
    }
};

/// Parses `json` into `out`, every allocation in `arena`. A filter outside
/// the typed grammar keeps its JSON tree and becomes an opaque leaf.
pub fn parseInto(arena: std.mem.Allocator, json: []const u8, out: *Parsed) !void {
    const source = try arena.dupe(u8, json);
    const exact = try std.json.parseFromSliceLeaky(Value, arena, source, .{ .allocate = .alloc_if_needed, .parse_numbers = false });
    out.* = try parsedFromExact(arena, source, exact);
}

pub fn parseOnce(arena: std.mem.Allocator, json: []const u8) !*Parsed {
    const out = try arena.create(Parsed);
    try parseInto(arena, json, out);
    return out;
}

/// A parsed filter that owns its memory, for requests that own their filter
/// strings; `destroyOwned` frees it with the strings.
const OwnedParsed = struct {
    arena: std.heap.ArenaAllocator,
    parsed: Parsed,
};

pub fn parseOwned(alloc: std.mem.Allocator, json: []const u8) !*const Parsed {
    const owned = try alloc.create(OwnedParsed);
    owned.arena = std.heap.ArenaAllocator.init(alloc);
    errdefer {
        owned.arena.deinit();
        alloc.destroy(owned);
    }
    try parseInto(owned.arena.allocator(), json, &owned.parsed);
    return &owned.parsed;
}

/// Like `parseOwned`, but a filter that is not JSON (a query string) has no
/// parsed form rather than failing the request.
pub fn parseOwnedOptional(alloc: std.mem.Allocator, json: []const u8) !?*const Parsed {
    if (json.len == 0) return null;
    return parseOwned(alloc, json) catch |err| switch (err) {
        error.OutOfMemory => error.OutOfMemory,
        else => null,
    };
}

pub fn destroyOwned(alloc: std.mem.Allocator, parsed: *const Parsed) void {
    const owned: *OwnedParsed = @alignCast(@constCast(@fieldParentPtr("parsed", parsed)));
    owned.arena.deinit();
    alloc.destroy(owned);
}

/// Whichever of a request's parsed filters belongs to `json`.
pub fn cachedFor(filter: ?*const Parsed, exclusion: ?*const Parsed, json: []const u8) ?*const Parsed {
    if (filter) |parsed| if (parsed.matches(json)) return parsed;
    if (exclusion) |parsed| if (parsed.matches(json)) return parsed;
    return null;
}

/// The exact-number tree for `json` (see `Parsed.exact`).
pub fn exactTreeFor(arena: std.mem.Allocator, cached: ?*const Parsed, json: []const u8) !Value {
    if (cached) |parsed| if (parsed.matches(json)) return parsed.exact;
    return try std.json.parseFromSliceLeaky(Value, arena, json, .{ .parse_numbers = false, .allocate = .alloc_always });
}

/// The pattern-filter tree for `json` (see `Parsed.pattern`).
pub fn patternTreeFor(arena: std.mem.Allocator, cached: ?*const Parsed, json: []const u8) !Value {
    if (cached) |parsed| if (parsed.matches(json)) return parsed.pattern;
    return try @import("graph_exec.zig").parsePatternJsonLeaky(arena, json);
}

/// The JSON tree for `json`: the cached parse when it was parsed from an
/// equal string, otherwise a fresh parse into `arena`.
pub fn treeFor(arena: std.mem.Allocator, cached: ?*const Parsed, json: []const u8) !Value {
    if (cached) |parsed| if (parsed.matches(json)) return parsed.value;
    return try std.json.parseFromSliceLeaky(Value, arena, json, .{});
}

test "api query contract parsed filters serve only the string they were parsed from" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const json = "{\"term\":{\"path\":\"/k\",\"value\":\"v\"}}";
    const parsed = try parseOnce(arena, json);
    try std.testing.expect(parsed.predicate == .term);
    const cached = try treeFor(arena, parsed, json);
    try std.testing.expect(cached.object.get("term") != null);
    // An equal string anywhere is the same filter; a different one misses.
    try std.testing.expect(parsed.matches(try arena.dupe(u8, json)));
    const other = "{\"term\":{\"path\":\"/k\",\"value\":\"w\"}}";
    try std.testing.expect(!parsed.matches(other));
    const fresh = try treeFor(arena, parsed, other);
    try std.testing.expect(!jsonEqual(cached, fresh));
    const owned = try parseOwned(std.testing.allocator, json);
    defer destroyOwned(std.testing.allocator, owned);
    try std.testing.expect(owned.predicate.eql(parsed.predicate));
    try std.testing.expect((try parseOwnedOptional(std.testing.allocator, "title:raft")) == null);
    // Outside the typed grammar the tree survives as an opaque leaf.
    const lucene = try parseOnce(arena, "\"title:raft\"");
    try std.testing.expect(lucene.predicate == .opaque_leaf);
}

// -- binary wire form --------------------------------------------------------

/// Shards receive a filter as its exact tree in a compact binary encoding and
/// rebuild the parsed filter without tokenizing JSON. The encoding is
/// lossless (numbers keep their text), so a shard evaluates exactly the
/// filter the coordinator admitted.
const Tag = enum(u8) { null, false, true, number, string, array, object };

pub fn encodeTreeAlloc(alloc: std.mem.Allocator, value: Value) Error![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(alloc);
    try encodeNode(alloc, &out, value, 0);
    return try out.toOwnedSlice(alloc);
}

fn encodeLength(alloc: std.mem.Allocator, out: *std.ArrayList(u8), len: usize) Error!void {
    var rest: u64 = len;
    while (rest >= 0x80) : (rest >>= 7) try out.append(alloc, @as(u8, @truncate(rest)) | 0x80);
    try out.append(alloc, @truncate(rest));
}

fn encodeBytes(alloc: std.mem.Allocator, out: *std.ArrayList(u8), bytes: []const u8) Error!void {
    try encodeLength(alloc, out, bytes.len);
    try out.appendSlice(alloc, bytes);
}

fn encodeNode(alloc: std.mem.Allocator, out: *std.ArrayList(u8), value: Value, depth: usize) Error!void {
    if (depth > max_depth) return error.InvalidQueryRequest;
    switch (value) {
        .null => try out.append(alloc, @backingInt(Tag.null)),
        .bool => |b| try out.append(alloc, @backingInt(if (b) Tag.true else Tag.false)),
        .number_string => |text| {
            try out.append(alloc, @backingInt(Tag.number));
            try encodeBytes(alloc, out, text);
        },
        .integer => |n| {
            var buf: [24]u8 = undefined;
            try out.append(alloc, @backingInt(Tag.number));
            try encodeBytes(alloc, out, std.fmt.bufPrint(&buf, "{d}", .{n}) catch unreachable);
        },
        .float => |f| {
            var buf: [64]u8 = undefined;
            try out.append(alloc, @backingInt(Tag.number));
            try encodeBytes(alloc, out, std.fmt.bufPrint(&buf, "{e}", .{f}) catch return error.InvalidQueryRequest);
        },
        .string => |text| {
            try out.append(alloc, @backingInt(Tag.string));
            try encodeBytes(alloc, out, text);
        },
        .array => |array| {
            try out.append(alloc, @backingInt(Tag.array));
            try encodeLength(alloc, out, array.items.len);
            for (array.items) |item| try encodeNode(alloc, out, item, depth + 1);
        },
        .object => |object| {
            try out.append(alloc, @backingInt(Tag.object));
            try encodeLength(alloc, out, object.count());
            var it = object.iterator();
            while (it.next()) |entry| {
                try encodeBytes(alloc, out, entry.key_ptr.*);
                try encodeNode(alloc, out, entry.value_ptr.*, depth + 1);
            }
        },
    }
}

const Decoder = struct {
    arena: std.mem.Allocator,
    bytes: []const u8,
    at: usize = 0,
    // A valid tree uses at least one input byte per child. Charge declared
    // sizes across the whole frame before reserving container memory.
    remaining_children: usize,

    fn childCount(self: *Decoder) Error!usize {
        const count = try self.length();
        if (count > self.remaining_children) return error.InvalidQueryRequest;
        self.remaining_children -= count;
        return count;
    }

    fn byte(self: *Decoder) Error!u8 {
        if (self.at >= self.bytes.len) return error.InvalidQueryRequest;
        defer self.at += 1;
        return self.bytes[self.at];
    }

    fn length(self: *Decoder) Error!usize {
        var out: u64 = 0;
        var shift: u6 = 0;
        while (true) {
            const b = try self.byte();
            if (shift == 63 and b > 1) return error.InvalidQueryRequest;
            out |= @as(u64, b & 0x7f) << shift;
            if (b & 0x80 == 0) break;
            shift = std.math.add(u6, shift, 7) catch return error.InvalidQueryRequest;
        }
        if (out > self.bytes.len - self.at and out > 0) {
            // Every element needs at least one byte; a longer count is forged.
            return error.InvalidQueryRequest;
        }
        return @intCast(out);
    }

    fn slice(self: *Decoder) Error![]const u8 {
        const len = try self.length();
        if (len > self.bytes.len - self.at) return error.InvalidQueryRequest;
        defer self.at += len;
        const data = self.bytes[self.at..][0..len];
        if (!std.unicode.utf8ValidateSlice(data)) return error.InvalidQueryRequest;
        return try self.arena.dupe(u8, data);
    }

    fn node(self: *Decoder, depth: usize) Error!Value {
        if (depth > max_depth) return error.InvalidQueryRequest;
        const raw_tag = try self.byte();
        if (raw_tag > @backingInt(Tag.object)) return error.InvalidQueryRequest;
        const tag: Tag = @fromBackingInt(@intCast(raw_tag));
        return switch (tag) {
            .null => .null,
            .false => .{ .bool = false },
            .true => .{ .bool = true },
            .number => blk: {
                const text = try self.slice();
                // Reject anything the JSON scanner would not accept as a number.
                var scanner = std.json.Scanner.initCompleteInput(self.arena, text);
                defer scanner.deinit();
                const token = scanner.next() catch return error.InvalidQueryRequest;
                if (token != .number or token.number.len != text.len) return error.InvalidQueryRequest;
                break :blk .{ .number_string = text };
            },
            .string => .{ .string = try self.slice() },
            .array => blk: {
                const len = try self.childCount();
                var array = Array.init(self.arena);
                try array.ensureTotalCapacity(len);
                for (0..len) |_| array.appendAssumeCapacity(try self.node(depth + 1));
                break :blk .{ .array = array };
            },
            .object => blk: {
                const len = try self.childCount();
                var object = ObjectMap.empty;
                try object.ensureTotalCapacity(self.arena, len);
                for (0..len) |_| {
                    const key = try self.slice();
                    const entry = try object.getOrPut(self.arena, key);
                    if (entry.found_existing) return error.InvalidQueryRequest;
                    entry.value_ptr.* = try self.node(depth + 1);
                }
                break :blk .{ .object = object };
            },
        };
    }
};

/// Decodes an exact tree (numbers as `number_string`).
pub fn decodeTree(arena: std.mem.Allocator, bytes: []const u8) Error!Value {
    var decoder: Decoder = .{ .arena = arena, .bytes = bytes, .remaining_children = bytes.len };
    const value = try decoder.node(0);
    if (decoder.at != bytes.len) return error.InvalidQueryRequest;
    return value;
}

/// Containers are independent so the pattern resolver can normalize its
/// numbers in place. Strings borrow from the exact tree in the same arena.
fn cloneTree(arena: std.mem.Allocator, value: Value, comptime parse_numbers: bool, depth: usize) Error!Value {
    if (depth > 128) return error.InvalidQueryRequest;
    return switch (value) {
        .number_string => |raw| if (parse_numbers) Value.parseFromNumberSlice(raw) else value,
        .array => |array| blk: {
            var out = Array.init(arena);
            try out.ensureTotalCapacity(array.items.len);
            for (array.items) |item| out.appendAssumeCapacity(try cloneTree(arena, item, parse_numbers, depth + 1));
            break :blk .{ .array = out };
        },
        .object => |object| blk: {
            var out = ObjectMap.empty;
            try out.ensureTotalCapacity(arena, object.count());
            var it = object.iterator();
            while (it.next()) |entry| out.putAssumeCapacity(entry.key_ptr.*, try cloneTree(arena, entry.value_ptr.*, parse_numbers, depth + 1));
            break :blk .{ .object = out };
        },
        else => value,
    };
}

fn parsedFromExact(arena: std.mem.Allocator, source: []const u8, exact: Value) !Parsed {
    var pattern = try cloneTree(arena, exact, false, 0);
    try @import("graph_exec.zig").normalizePatternNumbers(&pattern);
    const typed = parse(arena, exact) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        error.InvalidQueryRequest => Predicate{ .opaque_leaf = exact },
    };
    return .{ .source = source, .value = try cloneTree(arena, exact, true, 0), .exact = exact, .pattern = pattern, .predicate = typed };
}

/// Builds an owned parsed filter from its binary wire form.
pub fn parseOwnedBinary(alloc: std.mem.Allocator, bytes: []const u8) !*const Parsed {
    const owned = try alloc.create(OwnedParsed);
    owned.arena = std.heap.ArenaAllocator.init(alloc);
    errdefer {
        owned.arena.deinit();
        alloc.destroy(owned);
    }
    const arena = owned.arena.allocator();
    const exact = try decodeTree(arena, bytes);
    const source = std.json.Stringify.valueAlloc(arena, exact, .{}) catch return error.OutOfMemory;
    owned.parsed = try parsedFromExact(arena, source, exact);
    return &owned.parsed;
}

/// Reuses `pending` (decoded from the wire) when it is the final filter,
/// otherwise frees it and parses `json`.
pub fn reuseOrParseOwned(alloc: std.mem.Allocator, pending: ?*const Parsed, json: []const u8) !?*const Parsed {
    if (pending) |parsed| {
        if (parsed.matches(json)) return parsed;
        destroyOwned(alloc, parsed);
    }
    return parseOwnedOptional(alloc, json);
}

test "api query contract binary filters rebuild the same parsed filter as JSON" {
    const alloc = std.testing.allocator;
    const json =
        \\{"bool":{"filter":[{"term":{"path":"/n","value":9007199254740993}},{"range":{"price":{"gte":1.5,"lt":20}}},{"match":{"field":"body","text":"raft"}}],"must_not":[{"doc_id":["a","b"]}]}}
    ;
    const from_json = try parseOwned(alloc, json);
    defer destroyOwned(alloc, from_json);
    const bytes = try encodeTreeAlloc(alloc, from_json.exact);
    defer alloc.free(bytes);
    try std.testing.expect(bytes.len < json.len);
    const from_wire = try parseOwnedBinary(alloc, bytes);
    defer destroyOwned(alloc, from_wire);
    try std.testing.expect(from_wire.predicate.eql(from_json.predicate));
    try std.testing.expect(jsonEqual(from_wire.exact, from_json.exact));
    try std.testing.expect(jsonEqual(from_wire.value, from_json.value));
    try std.testing.expect(jsonEqual(from_wire.pattern, from_json.pattern));
    // Its source is the same filter, so it serves the shard's string too.
    const reparsed = try parseOwned(alloc, from_wire.source);
    defer destroyOwned(alloc, reparsed);
    try std.testing.expect(reparsed.predicate.eql(from_json.predicate));
    const large = try parseOwned(alloc, "{\"term\":{\"field\":\"x\",\"value\":1e999}}");
    defer destroyOwned(alloc, large);
    try std.testing.expect(large.value.object.get("term").?.object.get("value").? == .number_string);
    try std.testing.expectError(error.InvalidQueryRequest, parseOwnedBinary(alloc, &.{ @backingInt(Tag.number), 3, 'n', 'a', 'n' }));
    // Truncated and forged inputs are rejected.
    try std.testing.expectError(error.InvalidQueryRequest, parseOwnedBinary(alloc, bytes[0 .. bytes.len - 1]));
    try std.testing.expectError(error.InvalidQueryRequest, parseOwnedBinary(alloc, &.{ 5, 0xff, 0xff, 0xff, 0x7f }));
}

// -- every other filter in a request ----------------------------------------

/// The request's other filters (per-list filters, doc-filter bindings, graph
/// node filters), each parsed once at admission and found by content, so a
/// reader holding only the string reaches the parsed form.
pub const ParsedSet = struct {
    arena: std.heap.ArenaAllocator,
    entries: @import("../../../common/string_pointer_map.zig").StringPointerMap(Parsed) = .empty,

    pub fn get(self: *const ParsedSet, json: []const u8) ?*const Parsed {
        return self.entries.get(json);
    }

    fn add(self: *ParsedSet, json: []const u8) !void {
        if (json.len == 0 or self.entries.contains(json)) return;
        const arena = self.arena.allocator();
        const parsed = try arena.create(Parsed);
        parseInto(arena, json, parsed) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            // Not JSON (a query string): readers keep their own handling.
            else => return,
        };
        try self.entries.put(arena, parsed.source, parsed);
    }
};

/// Parses `jsons` into an owned set; null when none parses.
pub fn parseOwnedSet(alloc: std.mem.Allocator, jsons: []const []const u8) !?*const ParsedSet {
    if (jsons.len == 0) return null;
    const set = try alloc.create(ParsedSet);
    set.* = .{ .arena = std.heap.ArenaAllocator.init(alloc) };
    errdefer {
        set.arena.deinit();
        alloc.destroy(set);
    }
    for (jsons) |json| try set.add(json);
    if (set.entries.count() == 0) {
        set.arena.deinit();
        alloc.destroy(set);
        return null;
    }
    return set;
}

pub fn destroyOwnedSet(alloc: std.mem.Allocator, set: *const ParsedSet) void {
    const owned: *ParsedSet = @constCast(set);
    owned.arena.deinit();
    alloc.destroy(owned);
}

pub fn lookup(set: ?*const ParsedSet, json: []const u8) ?*const Parsed {
    const value = set orelse return null;
    return value.get(json);
}

test "api query contract parsed sets find each filter by content" {
    const alloc = std.testing.allocator;
    const set = (try parseOwnedSet(alloc, &.{ "{\"term\":{\"path\":\"/a\",\"value\":1}}", "title:raft", "{\"exists\":{\"path\":\"/b\"}}" })).?;
    defer destroyOwnedSet(alloc, set);
    try std.testing.expect(lookup(set, "{\"exists\":{\"path\":\"/b\"}}").?.predicate == .exists);
    try std.testing.expect(lookup(set, "title:raft") == null);
    try std.testing.expect(lookup(set, "{}") == null);
    try std.testing.expect((try parseOwnedSet(alloc, &.{"not json"})) == null);
}

/// The parsed form of `{"bool":{"filter":[parts...]}}`, built from parsed
/// parts without parsing; `source` is that combined string.
pub fn composeAllOwned(alloc: std.mem.Allocator, source: []const u8, parts: []const *const Parsed) !*const Parsed {
    const owned = try alloc.create(OwnedParsed);
    owned.arena = std.heap.ArenaAllocator.init(alloc);
    errdefer {
        owned.arena.deinit();
        alloc.destroy(owned);
    }
    const arena = owned.arena.allocator();
    var trees: [3]Value = undefined;
    inline for (.{ "value", "exact" }, 0..) |field, slot| {
        var filter = Array.init(arena);
        for (parts) |part| try filter.append(@field(part, field));
        trees[slot] = try single(arena, "bool", try single(arena, "filter", .{ .array = filter }));
    }
    trees[2] = try cloneTree(arena, trees[1], false, 0);
    try @import("graph_exec.zig").normalizePatternNumbers(&trees[2]);
    const predicates = try arena.alloc(Predicate, parts.len);
    for (parts, predicates) |part, *out| out.* = part.predicate;
    owned.parsed = .{
        .source = try arena.dupe(u8, source),
        .value = trees[0],
        .exact = trees[1],
        .pattern = trees[2],
        .predicate = .{ .boolean = .{ .filter = predicates } },
    };
    return &owned.parsed;
}

test "api query contract composed filters equal parsing the combined string" {
    const alloc = std.testing.allocator;
    const a = try parseOwned(alloc, "{\"term\":{\"path\":\"/a\",\"value\":1}}");
    defer destroyOwned(alloc, a);
    const b = try parseOwned(alloc, "{\"range\":{\"n\":{\"gte\":2.5}}}");
    defer destroyOwned(alloc, b);
    const combined = "{\"bool\":{\"filter\":[{\"term\":{\"path\":\"/a\",\"value\":1}},{\"range\":{\"n\":{\"gte\":2.5}}}]}}";
    const composed = try composeAllOwned(alloc, combined, &.{ a, b });
    defer destroyOwned(alloc, composed);
    const parsed = try parseOwned(alloc, combined);
    defer destroyOwned(alloc, parsed);
    try std.testing.expect(composed.matches(combined));
    try std.testing.expect(composed.predicate.eql(parsed.predicate));
    try std.testing.expect(jsonEqual(composed.value, parsed.value));
    try std.testing.expect(jsonEqual(composed.exact, parsed.exact));
    try std.testing.expect(jsonEqual(composed.pattern, parsed.pattern));
}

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

const Value = std.json.Value;
const ObjectMap = std.json.ObjectMap;
const Array = std.json.Array;

pub const Error = error{ OutOfMemory, InvalidQueryRequest };

pub const max_depth: usize = 64;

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

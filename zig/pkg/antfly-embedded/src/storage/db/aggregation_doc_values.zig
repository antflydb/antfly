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

//! Aggregations over every match read a few fields of each matching
//! document. When each of those fields is a declared, single-valued typed
//! doc-value column, a hit's stored body can be the compact JSON object of
//! just those values, read from the text index's columns, instead of the
//! stored document. The aggregation code then runs unchanged over it.
//!
//! The plan accepts only what the stored-JSON evaluation computes the same
//! way from a column value:
//! - metrics (`sum`/`min`/`max`/`avg`/`stats`/`sumsquares`) and `histogram`
//!   over numeric columns; `date_histogram` over datetime columns; `count`;
//! - `terms` on a keyword, numeric or boolean column only with `exclude_null`
//!   (columns do not record a JSON null, which otherwise forms a bucket);
//! - pipeline aggregations, which read their siblings' results.
//! Everything else (cardinality, composite terms, significant terms, ranges,
//! geo, `terms` on dates, whose key spelling is the stored text) keeps the
//! stored documents. A column missing or conflicted in any segment holding a
//! hit declines at execution, and the caller loads the stored documents.

const std = @import("std");
const stable_sort = @import("../../common/stable_sort.zig");
const types = @import("types.zig");
const aggregations = @import("aggregations.zig");
const schema_mod = @import("../schema.zig");
const index_mod = @import("../../index.zig");
const segment_mod = @import("../../segment.zig");

const Allocator = std.mem.Allocator;
const Request = aggregations.SearchAggregationRequest;

pub const Field = struct {
    /// The path aggregations read from a hit's stored body.
    logical: []const u8,
    /// The typed doc-value column holding it.
    physical: []const u8,
    field_type: schema_mod.AntflyType,
    term_key: bool,
};

pub const Plan = struct {
    fields: []Field,

    pub fn deinit(self: *Plan, alloc: Allocator) void {
        for (self.fields) |field| {
            alloc.free(field.logical);
            alloc.free(field.physical);
        }
        alloc.free(self.fields);
        self.* = undefined;
    }
};

const Need = enum { numeric, datetime, term };

/// Null when any request needs the stored documents.
pub fn planAlloc(alloc: Allocator, schema: schema_mod.TableSchema, requests: []const Request) !?Plan {
    var fields: std.ArrayListUnmanaged(Field) = .empty;
    errdefer {
        for (fields.items) |field| {
            alloc.free(field.logical);
            alloc.free(field.physical);
        }
        fields.deinit(alloc);
    }
    if (!try collect(alloc, schema, requests, &fields, 0)) {
        for (fields.items) |field| {
            alloc.free(field.logical);
            alloc.free(field.physical);
        }
        fields.deinit(alloc);
        return null;
    }
    if (fields.items.len == 0) {
        fields.deinit(alloc);
        return null;
    }
    return .{ .fields = try fields.toOwnedSlice(alloc) };
}

fn collect(alloc: Allocator, schema: schema_mod.TableSchema, requests: []const Request, fields: *std.ArrayListUnmanaged(Field), depth: usize) !bool {
    if (depth > 16) return false;
    for (requests) |request| {
        if (request.algebraic_join != null) return false;
        const kind = request.type;
        const need: ?Need = if (isOneOf(kind, &.{ "sum", "min", "max", "avg", "stats", "sumsquares", "histogram" }))
            .numeric
        else if (std.mem.eql(u8, kind, "date_histogram"))
            .datetime
        else if (std.mem.eql(u8, kind, "terms")) need: {
            if (!request.exclude_null or request.fields.len != 0 or request.background_query != null) return false;
            break :need .term;
        } else if (std.mem.eql(u8, kind, "count") or aggregations.isPipelineAggregation(kind))
            null
        else
            return false;
        if (need) |required| {
            const resolved = schema_mod.resolveLogicalDocValues(schema, request.field) orelse return false;
            // A generated multi-field contains its parent's value. It cannot
            // answer a stored-JSON lookup at the generated field's own name.
            if (schema_mod.findExactField(schema.exact_fields, resolved.field)) |exact| {
                if (!std.mem.eql(u8, exact.source_field, request.field)) return false;
            }
            if (!fits(resolved.mapping.field_type, required)) return false;
            for (fields.items) |*existing| {
                if (!std.mem.eql(u8, existing.logical, request.field)) continue;
                existing.term_key = existing.term_key or required == .term;
                break;
            } else {
                const logical = try alloc.dupe(u8, request.field);
                errdefer alloc.free(logical);
                const physical = try alloc.dupe(u8, resolved.field);
                errdefer alloc.free(physical);
                try fields.append(alloc, .{ .logical = logical, .physical = physical, .field_type = resolved.mapping.field_type, .term_key = required == .term });
            }
        }
        if (!try collect(alloc, schema, request.aggregations, fields, depth + 1)) return false;
    }
    return true;
}

fn fits(field_type: schema_mod.AntflyType, need: Need) bool {
    return switch (need) {
        .numeric => field_type == .numeric,
        .datetime => field_type == .datetime,
        .term => field_type == .keyword or field_type == .numeric or field_type == .boolean,
    };
}

fn isOneOf(value: []const u8, comptime names: []const []const u8) bool {
    inline for (names) |name| if (std.mem.eql(u8, value, name)) return true;
    return false;
}

/// Replaces every hit's stored body with its plan fields read from the
/// snapshot's typed columns. False (and the hits untouched) when a hit has
/// no ordinal, the snapshot cannot map ordinals, or a column is absent from
/// a segment that holds a hit.
pub fn projectHits(alloc: Allocator, snapshot: *const index_mod.IndexSnapshot, plan: Plan, hits: []types.SearchHit, control: @import("query/search_exec.zig").QueryExecutionControl) !bool {
    if (hits.len == 0) return true;
    const scratch_allocator = @import("antfly_platform").allocator.reclaimingScratch(alloc);
    if (!(try snapshot.hasDocOrdinalCoverage())) return false;
    var setup_state = std.heap.ArenaAllocator.init(scratch_allocator);
    defer setup_state.deinit();
    const setup = setup_state.allocator();

    const ordinals = try setup.alloc(u32, hits.len);
    for (hits, ordinals) |hit, *ordinal| {
        if (hit.source_table != null or hit.artifact_ref != null) return false;
        ordinal.* = hit.doc_ordinal orelse return false;
    }
    var doc_by_ordinal: std.AutoHashMapUnmanaged(u32, u32) = .empty;
    var matches = try snapshot.collectOrdinalSortFrontierAlloc(scratch_allocator, ordinals, control);
    defer matches.deinit();
    var pairs = matches.ordinals.iterator();
    while (pairs.next()) |pair| {
        const slot = try doc_by_ordinal.getOrPut(setup, pair.value_ptr.*);
        if (slot.found_existing) return false;
        slot.value_ptr.* = pair.key_ptr.*;
    }
    // Flat paths write straight to the body; nested ones build objects.
    const flat = for (plan.fields) |field| {
        if (std.mem.indexOfScalar(u8, field.logical, '.') != null) break false;
    } else true;

    const Location = struct {
        index: usize,
        segment: usize,
        local: u32,

        fn less(_: void, left: @This(), right: @This()) bool {
            if (left.segment != right.segment) return left.segment < right.segment;
            return left.local < right.local;
        }
    };
    const locations = try setup.alloc(Location, hits.len);
    for (ordinals, locations, 0..) |ordinal, *location, i| {
        const doc = snapshot.resolveDocId(doc_by_ordinal.get(ordinal) orelse return false) orelse return false;
        location.* = .{ .index = i, .segment = doc.seg_idx, .local = doc.local_id };
    }
    stable_sort.sort(Location, locations, {}, Location.less);

    var per_hit_state = std.heap.ArenaAllocator.init(scratch_allocator);
    defer per_hit_state.deinit();
    const bodies = try setup.alloc([]u8, hits.len);
    var filled: usize = 0;
    var transferred = false;
    defer if (!transferred) {
        for (locations[0..filled]) |location| alloc.free(bodies[location.index]);
    };
    while (filled < locations.len) {
        const segment = locations[filled].segment;
        var lease = try snapshot.leaseSegment(segment);
        defer lease.deinit();
        var reads = segment_mod.TypedReadScope.init(scratch_allocator);
        defer reads.deinit();
        const columns = try scratch_allocator.alloc(Column, plan.fields.len);
        defer scratch_allocator.free(columns);
        var opened: usize = 0;
        defer for (columns[0..opened]) |*col| switch (col.*) {
            .source => |*cursor| cursor.deinit(),
            .typed => {},
        };
        for (plan.fields, columns) |field, *column| {
            column.* = openColumn(scratch_allocator, &reads, lease.entry.reader.encoded(), field) catch |err| switch (err) {
                error.ColumnUnavailable, error.InvalidData, error.InvalidSegment, error.CorruptInput, error.CrcMismatch => return false,
                else => return err,
            };
            opened += 1;
        }
        while (filled < locations.len and locations[filled].segment == segment) {
            try control.check();
            _ = per_hit_state.reset(.retain_capacity);
            const location = locations[filled];
            bodies[location.index] = (hitBodyAlloc(alloc, per_hit_state.allocator(), columns, plan, flat, location.local) catch |err| switch (err) {
                error.ColumnUnavailable, error.InvalidData, error.InvalidSegment, error.CorruptInput, error.CrcMismatch => return false,
                else => return err,
            }) orelse return false;
            filled += 1;
        }
    }
    for (hits, bodies) |*hit, body| {
        if (hit.stored_data) |previous| alloc.free(previous);
        hit.stored_data = body;
    }
    transferred = true;
    return true;
}

const Column = union(enum) {
    typed: *@import("../../section/typed_doc_values.zig").TypedDocValuesReader,
    source: @import("../../section/source_column.zig").Cursor,
};

fn openColumn(a: Allocator, reads: *segment_mod.TypedReadScope, segment: *const segment_mod.SegmentReader, field: Field) !Column {
    if (std.mem.indexOfScalar(u8, field.logical, '.')) |dot| {
        // Literal dotted keys and array parents can map to the same flattened
        // column as a nested JSON value. An exact numeric witness excludes
        // both. Otherwise read just the containing stored source column.
        if (field.field_type != .numeric or (try segment.numericRangeCoverage(field.physical)) != .populated) {
            const reader = (try segment.storedColumnScoped(a, field.logical[0..dot])) orelse return error.ColumnUnavailable;
            return .{ .source = .init(reader) };
        }
    }
    const reader = (try reads.get(segment, field.physical)) orelse return error.ColumnUnavailable;
    const compatible = switch (reader.value_type) {
        .numeric_val, .u64_val, .i64_val, .f64_val => field.field_type == .numeric,
        .bool_val => field.field_type == .boolean,
        .bytes_val => field.field_type == .keyword,
        .datetime_ns => field.field_type == .datetime,
        .geo_point => false,
    };
    return if (compatible) .{ .typed = reader } else error.ColumnUnavailable;
}

fn hitBodyAlloc(alloc: Allocator, scratch: Allocator, columns: []Column, plan: Plan, flat: bool, local: u32) !?[]u8 {
    var out: std.Io.Writer.Allocating = .init(alloc);
    errdefer out.deinit();
    var root: std.json.ObjectMap = .empty;
    if (flat) try out.writer.writeByte('{');
    var first = true;
    for (plan.fields, columns) |field, *column| {
        const value = switch (column.*) {
            .source => |*cursor| source: {
                const bytes = (try cursor.get(local)) orelse return error.ColumnUnavailable;
                var current = try @import("../typed_json.zig").decodeBinaryBorrowed(scratch, bytes);
                var parts = std.mem.splitScalar(u8, field.logical, '.');
                _ = parts.next();
                while (parts.next()) |part| {
                    if (current != .object) break;
                    current = current.object.get(part) orelse break;
                } else break :source current;
                continue;
            },
            .typed => |reader| (try columnValueAlloc(scratch, reader, local, field)) orelse {
                // A missing typed value may mean an incompatible source
                // type, which terms still groups under its original key.
                if (field.term_key) return error.ColumnUnavailable;
                continue;
            },
        };
        if (flat) {
            if (!first) try out.writer.writeByte(',');
            first = false;
            try std.json.Stringify.value(field.logical, .{}, &out.writer);
            try out.writer.writeByte(':');
            try std.json.Stringify.value(value, .{}, &out.writer);
        } else if (try putPath(scratch, &root, field.logical, value) == null) {
            out.deinit();
            return null;
        }
    }
    if (flat) try out.writer.writeByte('}') else try std.json.Stringify.value(std.json.Value{ .object = root }, .{}, &out.writer);
    return try out.toOwnedSlice();
}

/// The column value for one document, as the JSON the stored body would hold;
/// null when the document has none. A segment without the column declines.
fn columnValueAlloc(a: Allocator, reader: *@import("../../section/typed_doc_values.zig").TypedDocValuesReader, local: u32, field: Field) !?std.json.Value {
    return switch (reader.value_type) {
        .u64_val => if (try reader.getU64(local)) |value| try integerValue(a, value) else null,
        .i64_val => if (try reader.getI64(local)) |value| std.json.Value{ .integer = value } else null,
        .f64_val => if (try reader.getF64(local)) |value| try floatValue(value, field.term_key) else null,
        .numeric_val => if (try reader.getNumeric(local)) |value| switch (value) {
            .u64_val => |number| try integerValue(a, number),
            .i64_val => |number| std.json.Value{ .integer = number },
            .f64_val => |number| try floatValue(number, field.term_key),
        } else null,
        .bool_val => if (try reader.getBool(local)) |value| std.json.Value{ .bool = value } else null,
        .bytes_val => if (try reader.getBytesAllocWithAllocator(a, local)) |value| std.json.Value{ .string = value } else null,
        .datetime_ns => if (try reader.getDateTimeNs(local)) |value| std.json.Value{ .number_string = try std.fmt.allocPrint(a, "{d}", .{value}) } else null,
        .geo_point => error.ColumnUnavailable,
    };
}

fn floatValue(value: f64, term_key: bool) !std.json.Value {
    // An integer outside the column's integer range is stored as a rounded
    // float. Its original decimal term key cannot be reconstructed.
    if (term_key and (value <= -0x1p63 or value >= 0x1p64)) return error.ColumnUnavailable;
    return .{ .float = value };
}

fn integerValue(a: Allocator, value: u64) !std.json.Value {
    if (std.math.cast(i64, value)) |signed| return .{ .integer = signed };
    return .{ .number_string = try std.fmt.allocPrint(a, "{d}", .{value}) };
}

/// Places a value at a dotted path, creating objects; null when the path
/// collides with a value already placed.
fn putPath(a: Allocator, root: *std.json.ObjectMap, path: []const u8, value: std.json.Value) !?void {
    var current = root;
    var parts = std.mem.splitScalar(u8, path, '.');
    var part = parts.next().?;
    while (parts.next()) |next| : (part = next) {
        const entry = try current.getOrPut(a, part);
        if (!entry.found_existing) entry.value_ptr.* = .{ .object = .empty };
        if (entry.value_ptr.* != .object) return null;
        current = &entry.value_ptr.object;
    }
    if (current.contains(part)) return null;
    try current.put(a, part, value);
}

test "aggregation doc values plan accepts only column-equivalent aggregations" {
    const alloc = std.testing.allocator;
    // Sorted by field: lookups binary-search the declared fields.
    const exact = [_]schema_mod.ExactField{
        .{ .source_field = "at", .field = "at", .mapping = .{ .field_type = .datetime, .doc_values = true } },
        .{ .source_field = "body", .field = "body", .mapping = .{ .field_type = .text } },
        .{ .source_field = "body", .field = "body.raw", .mapping = .{ .field_type = .keyword, .doc_values = true } },
        .{ .source_field = "n", .field = "n", .mapping = .{ .field_type = .numeric, .doc_values = true } },
        .{ .source_field = "tag", .field = "tag", .mapping = .{ .field_type = .keyword, .doc_values = true } },
    };
    const schema: schema_mod.TableSchema = .{ .exact_fields = &exact };
    const avg_n = [_]Request{.{ .name = "a", .type = "avg", .field = "n" }};
    var plan = (try planAlloc(alloc, schema, &.{
        .{ .name = "t", .type = "terms", .field = "tag", .exclude_null = true, .aggregations = &avg_n },
        .{ .name = "h", .type = "date_histogram", .field = "at" },
    })).?;
    defer plan.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 3), plan.fields.len);
    try std.testing.expectEqualStrings("tag", plan.fields[0].logical);
    try std.testing.expectEqualStrings("n", plan.fields[1].logical);
    try std.testing.expectEqualStrings("at", plan.fields[2].logical);

    for ([_]Request{
        // JSON nulls form a bucket the column cannot see.
        .{ .name = "t", .type = "terms", .field = "tag" },
        // A date's term key is its stored spelling.
        .{ .name = "t", .type = "terms", .field = "at", .exclude_null = true },
        .{ .name = "c", .type = "cardinality", .field = "tag" },
        .{ .name = "t", .type = "terms", .field = "body.raw", .exclude_null = true },
        // Undeclared and text fields have no exact column.
        .{ .name = "a", .type = "avg", .field = "missing" },
        .{ .name = "t", .type = "terms", .field = "body", .exclude_null = true },
        .{ .name = "a", .type = "avg", .field = "tag" },
    }) |request| {
        try std.testing.expect(try planAlloc(alloc, schema, &.{request}) == null);
    }
}

test "aggregation doc values place nested paths and refuse collisions" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var root: std.json.ObjectMap = .empty;
    (try putPath(a, &root, "attrs.n", .{ .integer = 3 })).?;
    (try putPath(a, &root, "attrs.tag", .{ .string = "x" })).?;
    (try putPath(a, &root, "top", .{ .bool = true })).?;
    const json = try std.json.Stringify.valueAlloc(a, std.json.Value{ .object = root }, .{});
    try std.testing.expectEqualStrings("{\"attrs\":{\"n\":3,\"tag\":\"x\"},\"top\":true}", json);
    try std.testing.expect(try putPath(a, &root, "top.x", .{ .integer = 1 }) == null);
}

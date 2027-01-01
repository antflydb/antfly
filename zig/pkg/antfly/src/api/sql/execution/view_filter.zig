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

//! View-resource row filters use the same compiler and canonical SQL row image
//! as Antfly mutation/overlay authorization. Only referenced output columns are
//! materialized; no stringify/parse round trip occurs on the row path.
const std = @import("std");
const sources = @import("antfly_local_sources");
const catalog = sources.sql_catalog;
const scalar = sources.sql_scalar;
const http = @import("antfly_source_root").antfly_sources.http_server;
const Pattern = sources.search_pattern_filter.PreparedPatternFilter;
const Compiled = @FieldType(Pattern, "compiled");
const A = std.mem.Allocator;

const Required = struct {
    names: std.StringHashMapUnmanaged(void) = .empty,
    all: bool = false,
    fn collect(self: *Required, a: A, filter: Compiled, depth: usize) anyerror!void {
        if (depth >= 128) return error.SqlProgramLimitExceeded;
        switch (filter) {
            .match_all, .match_none => {},
            .doc_id => try self.names.put(a, "_id", {}),
            .logical_value => |matcher| {
                const field = matcher.spec.field;
                const top = field[0 .. std.mem.indexOfScalar(u8, field, '.') orelse field.len];
                if (top.len == 0) self.all = true else try self.names.put(a, top, {});
            },
            .conjuncts, .disjuncts => |children| for (children) |child| try self.collect(a, child, depth + 1),
            .bool_query => |query| {
                for (query.must) |child| try self.collect(a, child, depth + 1);
                for (query.should) |child| try self.collect(a, child, depth + 1);
                for (query.must_not) |child| try self.collect(a, child, depth + 1);
            },
            .field_matcher => |matcher| {
                const top = switch (matcher.path) {
                    .single => |name| name,
                    .dotted, .json_pointer => |path| if (path.len == 0) "" else path[0],
                };
                if (top.len == 0) self.all = true else try self.names.put(a, top, {});
            },
        }
    }
};

const Filter = struct {
    pattern: Pattern,
    columns: []const catalog.Column,
    ordinals: []const usize,
    context: sources.api_operation.RequestContext,

    fn matches(raw: *const anyopaque, scratch: A, cells: []const scalar.Datum) !bool {
        const self: *const Filter = @ptrCast(@alignCast(raw));
        if (cells.len != self.columns.len) return error.InvalidSqlBackendResponse;
        var object: std.json.ObjectMap = .empty;
        try object.ensureTotalCapacity(scratch, @intCast(self.ordinals.len));
        var key: []const u8 = "";
        for (self.ordinals, 0..) |ordinal, position| {
            if (position % 64 == 0) try self.context.ensureActive();
            const datum = cells[ordinal];
            if (datum.sql_null) continue; // SQL NULL is absent, JSONB null exists.
            const column = self.columns[ordinal];
            const value: std.json.Value = if (datum.range()) |range| range_text: {
                if (sources.sql_range_value.kindFromType(column.type) != range.kind) return error.InvalidSqlBackendResponse;
                var context: sources.sql_range_value.Context = .{ .alloc = scratch };
                break :range_text .{ .string = try sources.sql_range_value.formatLeaky(&context, range.*) };
            } else if (datum.temporal()) |value| temporal: {
                try datum.validateTemporal();
                if (column.type != .datetime or (column.temporal_kind orelse .timestamp_tz) != value.kind()) return error.InvalidSqlBackendResponse;
                if (value.kind() != .timestamp_tz) {
                    var text: [sources.sql_temporal_text.output_capacity]u8 = undefined;
                    break :temporal .{ .string = try scratch.dupe(u8, try sources.sql_temporal_text.format(value.*, &text)) };
                }
                var bytes: [@import("antfly_local_sources").sql_temporal_text.output_capacity]u8 = undefined;
                break :temporal .{ .string = try scratch.dupe(u8, try scalar.formatTimestampResult(datum, column.type, &bytes)) };
            } else if (datum.numeric != null or datum.array != null)
                try sources.sql_runtime.encodeStorageDatum(scratch, datum, column, 8 * 1024 * 1024)
            else
                datum.value;
            try object.put(scratch, column.name, value);
            if (std.mem.eql(u8, column.name, "_id") and value == .string) key = value.string;
        }
        return self.pattern.matchesJson(scratch, key, .{ .object = object });
    }
};

pub fn prepare(a: A, context: sources.api_operation.RequestContext, caller: ?http.AuthenticatedIdentity, incoming: ?http.AuthenticatedIdentity, logical_view: []const u8, columns: []const catalog.Column) !?catalog.ViewRowFilter {
    const left = try http.resolveEffectiveRowFilterJson(a, caller, logical_view);
    const right = try http.resolveEffectiveRowFilterJson(a, incoming, logical_view);
    if (left == null and right == null) return null;
    const json = if (left != null and right != null and !std.mem.eql(u8, left.?, right.?)) combined: {
        const first = try std.json.parseFromSliceLeaky(std.json.Value, a, left.?, .{});
        const second = try std.json.parseFromSliceLeaky(std.json.Value, a, right.?, .{});
        break :combined try std.json.Stringify.valueAlloc(a, .{ .conjuncts = [_]std.json.Value{ first, second } }, .{});
    } else left orelse right.?;
    const filter = try a.create(Filter);
    filter.* = .{ .pattern = try Pattern.init(a, json), .columns = columns, .ordinals = &.{}, .context = context };
    var required: Required = .{};
    try required.collect(a, filter.pattern.compiled, 0);
    var ordinals: std.ArrayList(usize) = .empty;
    for (columns, 0..) |column, ordinal| if (required.all or required.names.contains(column.name))
        try ordinals.append(a, ordinal);
    filter.ordinals = try ordinals.toOwnedSlice(a);
    return .{ .ptr = filter, .matches = Filter.matches };
}

test "SQL view filters preserve wide integers and SQL versus JSON null without reading cold outputs" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const region = arena.allocator();
    const usermgr = @import("../../../usermgr/mod.zig");
    var filters = [_]usermgr.RowFilterEntry{.{
        .table = @constCast("*"),
        .filter = @constCast("{\"conjuncts\":[{\"term\":{\"n\":9007199254740993}},{\"exists\":{\"field\":\"json_value\"}},{\"bool\":{\"must_not\":[{\"exists\":{\"field\":\"sql_value\"}}]}}]}"),
    }};
    const identity: http.AuthenticatedIdentity = .{ .username = @constCast("reader"), .row_filter = &filters };
    const columns = [_]catalog.Column{
        .{ .name = "n", .path = "n", .type = .integer },
        .{ .name = "json_value", .path = "json_value", .type = .json },
        .{ .name = "sql_value", .path = "sql_value", .type = .string },
        .{ .name = "cold_temporal", .path = "cold_temporal", .type = .datetime },
    };
    const filter = (try prepare(region, .{}, identity, identity, "stored", &columns)).?;
    const owner: *const Filter = @ptrCast(@alignCast(filter.ptr));
    try std.testing.expectEqual(@as(usize, 3), owner.ordinals.len);
    var cells = [_]scalar.Datum{ scalar.Datum.json(.{ .integer = 9007199254740993 }), scalar.Datum.json(.null), .{}, .{} };
    try std.testing.expect(try filter.matches(filter.ptr, region, &cells));
    cells[0].value.integer -= 1;
    try std.testing.expect(!try filter.matches(filter.ptr, region, &cells));
    cells[0].value.integer += 1;
    cells[1] = .{};
    try std.testing.expect(!try filter.matches(filter.ptr, region, &cells));
}

test "SQL view filters use native logical value semantics with narrow nested output and intersected identities" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const region = arena.allocator();
    const usermgr = @import("../../../usermgr/mod.zig");
    const columns = [_]catalog.Column{
        .{ .name = "payload", .path = "payload", .type = .json },
        .{ .name = "cold_temporal", .path = "cold_temporal", .type = .datetime },
    };
    var allowed = [_]scalar.Datum{
        scalar.Datum.json(try std.json.parseFromSliceLeaky(std.json.Value, region,
            \\{"names":["other","Kelvin"],"content":"Connection-Refused"}
        , .{})),
        // An invalid unreferenced temporal output must not be decoded by RLS.
        scalar.Datum.json(.{ .string = "invalid cold temporal" }),
    };
    const denied = [_]scalar.Datum{
        scalar.Datum.json(try std.json.parseFromSliceLeaky(std.json.Value, region,
            \\{"names":["other"],"content":"Connection-Refused"}
        , .{})),
        allowed[1],
    };
    var caller_filters = [_]usermgr.RowFilterEntry{.{ .table = @constCast("*"), .filter = @constCast(
        \\{"value":{"kind":"equals","field":"payload.names","text":"kelvin","case_sensitive":false}}
    ) }};
    const caller: http.AuthenticatedIdentity = .{ .username = @constCast("caller"), .row_filter = &caller_filters };
    for ([_][]const u8{
        \\{"value":{"kind":"contains","field":"payload.content","text":"tion-Ref"}}
        ,
        \\{"bool":{"must":[{"value":{"kind":"matches","field":"payload.content","text":"^Connection-.*$"}}],"must_not":[{"value":{"kind":"equals","field":"payload.content","text":"forbidden"}}]}}
        ,
        \\{"disjuncts":[{"value":{"kind":"equals","field":"payload.content","text":"absent"}},{"value":{"kind":"contains","field":"payload.content","text":"-Refused"}}]}
        ,
    }) |json| {
        var incoming_filters = [_]usermgr.RowFilterEntry{.{ .table = @constCast("*"), .filter = @constCast(json) }};
        const incoming: http.AuthenticatedIdentity = .{ .username = @constCast("delegator"), .row_filter = &incoming_filters };
        const filter = (try prepare(region, .{}, caller, incoming, "nested_view", &columns)).?;
        const owner: *const Filter = @ptrCast(@alignCast(filter.ptr));
        try std.testing.expectEqualSlices(usize, &.{0}, owner.ordinals);
        try std.testing.expect(try filter.matches(filter.ptr, region, &allowed));
        try std.testing.expect(!try filter.matches(filter.ptr, region, &denied));
        allowed[0] = .{};
        try std.testing.expect(!try filter.matches(filter.ptr, region, &allowed));
        allowed[0] = scalar.Datum.json(try std.json.parseFromSliceLeaky(std.json.Value, region,
            \\{"names":["Kelvin"],"content":"Connection-Refused"}
        , .{}));
    }
    const filter = (try prepare(region, .{}, caller, null, "nested_view", &columns)).?;
    allowed[0] = scalar.Datum.json(.null);
    try std.testing.expect(!try filter.matches(filter.ptr, region, &allowed));
}

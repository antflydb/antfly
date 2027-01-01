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

//! Typed relational iterator execution. All physical cursors open together;
//! hash join retains one build side and streams the probe side under quota.

/// Search requests and graph predicate operands bind per invocation, including
/// mutation captures. Never write parameter values into the immutable plan.
pub fn bindSearchScans(a: Allocator, input_scans: []const catalog.StatementScan, parameters: []const std.json.Value) ![]const catalog.StatementScan {
    const needs_binding = for (input_scans) |scan| {
        if (scan.request.graph != null or scan.request.text_predicate != null or scan.request.search != null or scan.request.graph_conditions.len != 0 or scan.request.graph_predicates.len != 0) break true;
    } else false;
    return if (needs_binding) bound: {
        const bound_scans = try a.dupe(catalog.StatementScan, input_scans);
        for (bound_scans) |*scan| if (scan.request.graph) |original| {
            const graph = try a.create(@import("ast.zig").Graph);
            graph.* = original.*;
            if (graph.start == .parameter) {
                if (graph.start.parameter == 0 or graph.start.parameter > parameters.len) return error.InvalidSqlParameters;
                const value = parameters[graph.start.parameter - 1];
                if (value != .string) return error.InvalidSqlParameters;
                graph.start = .{ .string = value.string };
            }
            scan.request.graph = graph;
        };
        for (bound_scans) |*scan| if (scan.request.text_predicate) |original| {
            const selection = try a.create(catalog.Scan.TextPredicate);
            selection.* = original.*;
            var text: std.Io.Writer.Allocating = .init(a);
            defer text.deinit();
            for (original.expressions, 0..) |value, i| {
                const input = if (value == .parameter) blk: {
                    if (value.parameter == 0 or value.parameter > parameters.len) return error.InvalidSqlParameters;
                    break :blk parameters[value.parameter - 1];
                } else try describe.bindLiteral(a, value, .string);
                if (input != .string or input.string.len == 0 or input.string.len > 64 * 1024) return error.InvalidSqlParameters;
                if (i != 0) try text.writer.writeAll(" AND ");
                try text.writer.print("({s})", .{input.string});
                if (text.written().len > 64 * 1024) return error.SqlProgramLimitExceeded;
            }
            selection.query = try a.dupe(u8, text.written());
            scan.request.text_predicate = selection;
        };
        for (bound_scans) |*scan| {
            if (scan.request.graph_conditions.len != 0) {
                var conditions: std.ArrayList(catalog.Condition) = .empty;
                try conditions.appendSlice(a, scan.request.conditions);
                condition_loop: for (scan.request.graph_conditions) |condition| {
                    const operand = condition.operand.evaluateInstruction(a, condition.operand.root, parameters) catch |err| {
                        // Speculation is not an evaluation demand: a residual
                        // may short-circuit or see no rows. Defer data errors
                        // and speculative work ceilings to that original plan.
                        if (err == error.SqlProgramLimitExceeded or std.mem.startsWith(u8, @import("errors.zig").describe(err).code, "22")) continue;
                        return err;
                    };
                    // Binding may discover duplicates across separate SQL
                    // conjuncts or inner/outer pushdown passes. Do not inflate
                    // graph expression depth and execution work with them.
                    for (conditions.items) |existing| {
                        if (existing.op == condition.op and std.mem.eql(u8, existing.column, condition.column) and sameGraphOperand(existing.datum(), operand)) continue :condition_loop;
                    }
                    try conditions.append(a, .{ .column = condition.column, .op = condition.op, .value = operand.value, .operand = operand });
                }
                scan.request.conditions = try conditions.toOwnedSlice(a);
                scan.request.graph_conditions = &.{};
            }
            if (scan.request.graph_predicates.len != 0) {
                var filters: std.ArrayList(catalog.Scan.GraphFilter) = .empty;
                try filters.appendSlice(a, scan.request.graph_filters);
                for (scan.request.graph_predicates) |predicate| {
                    const filter = bindGraphPredicate(a, predicate, parameters) catch |err| {
                        if (err == error.SqlProgramLimitExceeded or std.mem.startsWith(u8, @import("errors.zig").describe(err).code, "22")) continue;
                        return err;
                    };
                    try filters.append(a, filter);
                }
                scan.request.graph_filters = try filters.toOwnedSlice(a);
                scan.request.graph_predicates = &.{};
            }
            if (scan.request.search) |original| {
                const search = try a.create(catalog.Scan.Search);
                search.* = original.*;
                scan.request.search = search;
                const expression = search.expression;
                const request = if (expression.request == .parameter) parameters[expression.request.parameter - 1] else try describe.bindLiteral(a, expression.request, .string);
                if (request != .string) return error.InvalidSqlParameters;
                search.request_text = request.string;
                if (std.mem.indexOf(u8, scan.table.index_catalog_json, "_index_aliases") != null and
                    std.mem.startsWith(u8, std.mem.trimStart(u8, request.string, " \t\r\n"), "{"))
                {
                    const aliases = @import("../api/index_aliases.zig");
                    const root = try std.json.parseFromSliceLeaky(std.json.Value, a, scan.table.index_catalog_json, .{});
                    const body = try aliases.parseBoundQuery(a, root, request.string);
                    search.request_text = try std.json.Stringify.valueAlloc(a, body, .{});
                }
                if (expression.limit) |input| {
                    const limit = if (input == .parameter) parameters[input.parameter - 1] else try describe.bindLiteral(a, input, .integer);
                    const number = if (limit == .integer) limit.integer else if (limit == .string) std.fmt.parseInt(i64, limit.string, 10) catch return error.InvalidSqlParameters else return error.InvalidSqlParameters;
                    if (number < 1 or number > 10000) return error.InvalidSqlParameters;
                    search.limit = @intCast(number);
                }
            }
        }
        break :bound bound_scans;
    } else input_scans;
}

fn bindGraphPredicate(a: Allocator, predicate: catalog.Scan.GraphPredicate, parameters: []const std.json.Value) anyerror!catalog.Scan.GraphFilter {
    return switch (predicate) {
        .comparison => |condition| blk: {
            const value = try condition.operand.evaluateInstruction(a, condition.operand.root, parameters);
            break :blk .{ .comparison = .{ .column = condition.column, .op = condition.op, .value = value.value, .operand = value } };
        },
        .all, .any => |children| blk: {
            const filters = try a.alloc(catalog.Scan.GraphFilter, children.len);
            for (children, filters) |child, *filter| filter.* = try bindGraphPredicate(a, child, parameters);
            break :blk if (predicate == .all) .{ .all = filters } else .{ .any = filters };
        },
    };
}

// Deduplication is deliberately representation preserving: cross-domain SQL
// promotions can be non-transitive. Exact NUMERIC/array payloads and structured
// JSON stay in residual evaluation rather than acquiring an approximate key.
fn sameGraphOperand(left: scalar.Datum, right: scalar.Datum) bool {
    if (left.sql_null or right.sql_null) return left.sql_null and right.sql_null;
    if (left.numeric != null or right.numeric != null or left.array != null or right.array != null or left.extension_kind != .none or right.extension_kind != .none) return false;
    if (std.meta.activeTag(left.value) != std.meta.activeTag(right.value)) return false;
    return switch (left.value) {
        .integer => |value| value == right.value.integer,
        .bool => |value| value == right.value.bool,
        .float => |value| @as(u64, @bitCast(value)) == @as(u64, @bitCast(right.value.float)),
        .string => |value| std.mem.eql(u8, value, right.value.string),
        .number_string => |value| std.mem.eql(u8, value, right.value.number_string),
        else => false,
    };
}

test "graph condition deduplication preserves exact operand domains and NULL semantics" {
    try std.testing.expect(sameGraphOperand(scalar.Datum.fromJson(.{ .integer = 1 }), scalar.Datum.fromJson(.{ .integer = 1 })));
    try std.testing.expect(!sameGraphOperand(scalar.Datum.fromJson(.{ .integer = 1 }), scalar.Datum.fromJson(.{ .float = 1 })));
    try std.testing.expect(!sameGraphOperand(scalar.Datum.fromJson(.{ .float = 0.0 }), scalar.Datum.fromJson(.{ .float = -0.0 })));
    try std.testing.expect(sameGraphOperand(scalar.Datum.fromJson(.null), scalar.Datum.fromJson(.null)));
    try std.testing.expect(!sameGraphOperand(scalar.Datum.fromJson(.null), scalar.Datum.json(.null)));
    try std.testing.expect(!sameGraphOperand(scalar.Datum.fromJson(.{ .string = "1" }), scalar.Datum.fromJson(.{ .number_string = "1" })));
}

/// The enclosing SELECT owns a predicate outside the relation's source tree.
/// Attach that predicate at the same execution-local boundary as inner WHEREs.
/// Mutation captures use this helper before their shared read cut is opened.
pub fn outerGraphScans(a: Allocator, relation: *const binding.Bound, predicate: ?scalar.Program) ![]const catalog.StatementScan {
    const program = predicate orelse return relation.scans;
    const has_graph = for (relation.scans) |scan| {
        if ((scan.table.graph != null or scan.request.search != null) and !scan.request.graph_source_ordinals) break true;
    } else false;
    if (!has_graph) return relation.scans;
    const scans = try a.dupe(catalog.StatementScan, relation.scans);
    try binding.attachGraphConditions(a, relation.root, program, scans);
    return scans;
}

const std = @import("std");
const catalog = @import("catalog.zig");
const binding = @import("relation_binding.zig");
const scalar = @import("scalar.zig");
const operators = @import("operators.zig");
const describe = @import("describe.zig");
const Datum = scalar.Datum;
const Allocator = std.mem.Allocator;
const Worklist = @import("recursive_worklist.zig").Worklist;
const Replay = @import("replay_rows.zig").Replay;

const costs = @import("cost_model.zig");

/// Compute demand per alias. Opening fewer columns never narrows the
/// authorization revision or makes a derived dynamic filter public.
pub fn scanProtection(node: *const binding.Node, scans: []const catalog.StatementScan) costs.Protection {
    const scan = node.operation.scan;
    var physical = costs.Protection.fromTable(scans[scan.index].table);
    const demanded = node.retainedDemand() orelse return physical;
    physical.private_cells = 0;
    for (node.columns, demanded) |column, required| {
        if (required and column.private_sources != 0) physical.private_cells += 1;
    }
    return physical;
}

fn scanCarriesPrivateValues(node: *const binding.Node, scans: []const catalog.StatementScan) bool {
    return scanProtection(node, scans).private_cells != 0;
}

fn dependsOn(node: *const binding.Node, id: usize) bool {
    return switch (node.operation) {
        .recursive_ref => |reference| reference == id,
        .materialized_ref => |source| dependsOn(source, id),
        .query => |query| dependsOn(query.source, id),
        .unnest => |function| dependsOn(function.source, id),
        .join => |join| dependsOn(join.left, id) or dependsOn(join.right, id),
        .apply => |apply| dependsOn(apply.left, id) or dependsOn(apply.right, id),
        .set => |set| dependsOn(set.left, id) or dependsOn(set.right, id),
        .values => |arms| for (arms) |arm| {
            if (dependsOn(arm, id)) break true;
        } else false,
        else => false,
    };
}

fn outerMask(node: *const binding.Node) u32 {
    return switch (node.operation) {
        .outer_ref => |id| @as(u32, 1) << @intCast(id),
        .materialized_ref => |source| outerMask(source),
        .query => |query| outerMask(query.source),
        .unnest => |function| outerMask(function.source),
        .join => |join| outerMask(join.left) | outerMask(join.right),
        .apply => |apply| (outerMask(apply.left) | outerMask(apply.right)) & ~(@as(u32, 1) << @intCast(apply.id)),
        .set => |set| outerMask(set.left) | outerMask(set.right),
        .recursive => |part| outerMask(part.seed) | outerMask(part.step),
        .values => |arms| blk: {
            var mask: u32 = 0;
            for (arms) |arm| mask |= outerMask(arm);
            break :blk mask;
        },
        else => 0,
    };
}

const SetTestBackend = struct {
    checkpoints: usize = 0,
    cancel_after: usize = std.math.maxInt(usize),
    fn resolve(_: *anyopaque, _: Allocator, _: @import("ast.zig").Name, _: catalog.Action) !catalog.Table {
        return error.UnexpectedBackendCall;
    }
    fn scan(_: *anyopaque, _: Allocator, _: catalog.Table, _: catalog.Scan) !catalog.Page {
        return error.UnexpectedBackendCall;
    }
    fn mutate(_: *anyopaque, _: Allocator, _: std.mem.Allocator, _: catalog.Table, _: []const catalog.Mutation) !catalog.MutationOutcome {
        return error.UnexpectedBackendCall;
    }
    fn checkpoint(ptr: *anyopaque) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        self.checkpoints += 1;
        if (self.checkpoints > self.cancel_after) return error.Canceled;
    }
    fn backend(self: *@This()) catalog.Backend {
        return .{ .ptr = self, .vtable = &.{ .resolve = resolve, .scan = scan, .mutate = mutate, .checkpoint = checkpoint } };
    }
};

test "SQL weighted relational operators retain bags and unwind failed negotiation" {
    // Retain leak/safety checks and every fault position without collecting
    // allocation/free stack traces on the successful allocation path.
    var checked = try @import("antfly_platform").allocator.CheckedTestAllocator.init();
    defer checked.deinit();
    const Fixture = struct {
        const This = @This();
        fn checkpoint(_: *anyopaque) !void {}
        saturated: bool = false,
        dimension_count: usize = 3,
        weighted_dimension: bool = false,
        opened: usize = 0,
        closed: usize = 0,
        const table: catalog.Table = .{ .id = 1, .physical_name = "docs", .schema_version = 1, .columns = &.{.{ .name = "v", .path = "v", .type = .integer, .element_type = .int64, .nullable = false }} };
        fn resolve(_: *anyopaque, _: Allocator, name: @import("ast.zig").Name, _: catalog.Action) !catalog.Table {
            var result = table;
            result.physical_name = name.table;
            return result;
        }
        fn scan(_: *anyopaque, _: Allocator, _: catalog.Table, _: catalog.Scan) !catalog.Page {
            return error.UnexpectedBackendCall;
        }
        const State = struct {
            a: Allocator,
            owner: *This,
            position: usize = 0,
            weighted: bool = false,
            dimension: bool = false,
            fn enable(ptr: *anyopaque, _: catalog.Multiplicity) !bool {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                if (self.position != 0) return false;
                self.weighted = true;
                return true;
            }
            fn next(ptr: *anyopaque, a: Allocator, limit: u32) !catalog.Page {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                const count = if (self.dimension) self.owner.dimension_count else if (self.weighted) @as(usize, 1) else 100;
                const wanted = @min(limit, count - self.position);
                const rows = try a.alloc(catalog.Row, wanted);
                const weights = try a.alloc(u64, wanted);
                for (rows, weights, 0..) |*row, *weight, index| {
                    const cells = try a.alloc(Datum, 1);
                    cells[0] = if (self.dimension and self.owner.dimension_count == 3 and self.position + index == 2) .{} else Datum.json(.{ .integer = if (self.dimension) @intCast(2 + (self.position + index) % 2) else 2 });
                    row.* = try catalog.Row.fromDatums(a, "row", try catalog.Row.TypedLayout.init(a, &.{"v"}), cells);
                    weight.* = if (self.weighted) (if (self.owner.saturated) @as(u64, std.math.maxInt(i64)) + 1 else 100) else 1;
                }
                self.position += wanted;
                return .{ .rows = rows, .multiplicities = if (self.weighted) weights else null, .after = if (self.position < count) "next" else null };
            }
            fn close(ptr: *anyopaque) void {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                self.owner.closed += 1;
                self.a.destroy(self);
            }
        };
        fn open(ptr: *anyopaque, a: Allocator, input: catalog.Table, _: catalog.Scan) !?catalog.Cursor {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const state = try a.create(State);
            state.* = .{ .a = a, .owner = self, .dimension = std.mem.eql(u8, input.physical_name, "dim") };
            self.opened += 1;
            return .{ .ptr = state, .next = State.next, .close = State.close, .enable_weights = if (state.dimension and !self.weighted_dimension) null else State.enable };
        }
        const Statement = struct {
            a: Allocator,
            cursors: []catalog.Cursor,
            fn close(ptr: *anyopaque) void {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                for (self.cursors) |cursor| cursor.close(cursor.ptr);
                self.a.free(self.cursors);
                self.a.destroy(self);
            }
        };
        fn openStatement(ptr: *anyopaque, a: Allocator, scans: []const catalog.StatementScan) !catalog.StatementRead {
            const state = try a.create(Statement);
            errdefer a.destroy(state);
            const cursors = try a.alloc(catalog.Cursor, scans.len);
            errdefer a.free(cursors);
            var opened: usize = 0;
            errdefer for (cursors[0..opened]) |cursor| cursor.close(cursor.ptr);
            for (scans, cursors) |input, *cursor| {
                cursor.* = (try open(ptr, a, input.table, input.request)).?;
                opened += 1;
            }
            state.* = .{ .a = a, .cursors = cursors };
            return .{ .ptr = state, .cursors = cursors, .close = Statement.close };
        }
        fn expectRow(sql: []const u8, expected: []const []const u8, row: []const std.json.Value) !void {
            errdefer std.debug.print("weighted SQL {s} expected {f}, got {f}\n", .{ sql, std.json.fmt(expected, .{}), std.json.fmt(row, .{}) });
            try std.testing.expectEqual(expected.len, row.len);
            for (expected, row) |text, value| {
                try std.testing.expect(value == .string);
                try std.testing.expectEqualStrings(text, value.string);
            }
        }
        fn spillRun(a: Allocator, weighted: bool) !void {
            var self: @This() = .{ .dimension_count = 4096, .weighted_dimension = weighted };
            var manager: @import("spill.zig").Manager = .{ .alloc = a, .io = std.testing.io, .context = &self, .checkpoint = checkpoint, .async_writes = false };
            defer manager.deinit();
            const backend: catalog.Backend = .{ .ptr = &self, .spill_manager = &manager, .pinned_statement_snapshot = true, .vtable = &.{ .resolve = resolve, .scan = scan, .open_scan = open, .open_statement = openStatement, .mutate = SetTestBackend.mutate, .checkpoint = checkpoint } };
            var compiled = try @import("compiler.zig").compile(a, "SELECT sum(d.v),count(*) FROM docs d FULL JOIN dim x ON d.v=x.v", .{});
            defer compiled.deinit();
            var result = try @import("runtime.zig").execute(a, backend, &compiled, &.{}, .{ .retained_bytes = 2 * 1024 * 1024, .scan_rows = 5000 });
            defer result.deinit();
            try expectRow("spilled full join", &.{ if (weighted) "40960000" else "409600", if (weighted) "20684800" else "206848" }, result.output.rows[0]);
            try std.testing.expect(manager.written_bytes > 0);
            try std.testing.expectEqual(@as(usize, 0), manager.files);
            try std.testing.expectEqual(self.opened, self.closed);
        }
        const cases = [_]struct { sql: []const u8, sum: []const u8, count: []const u8 }{
            .{ .sql = "SELECT sum(d.v),count(*) FROM (SELECT v FROM docs ORDER BY v) d", .sum = "200", .count = "100" },
            .{ .sql = "SELECT sum(d.v),count(*) FROM (SELECT v FROM docs WHERE v>=2) d", .sum = "200", .count = "100" },
            .{ .sql = "SELECT sum(d.v),count(*) FROM (SELECT v FROM docs UNION ALL SELECT v FROM docs) d", .sum = "400", .count = "200" },
            .{ .sql = "SELECT sum(d.v),count(*) FROM (SELECT v FROM docs UNION ALL SELECT CAST(3 AS BIGINT) AS v) d", .sum = "203", .count = "101" },
            .{ .sql = "SELECT sum(d.v*x.k),count(*) FROM docs d CROSS JOIN (SELECT 3 AS k) x", .sum = "600", .count = "100" },
            .{ .sql = "SELECT sum(d.v*x.k),count(*) FROM (SELECT 3 AS k) x CROSS JOIN docs d", .sum = "600", .count = "100" },
            .{ .sql = "SELECT sum(d.v*x.k),count(*) FROM docs d CROSS JOIN (SELECT 3 AS k UNION ALL SELECT 4 AS k) x", .sum = "1400", .count = "200" },
            .{ .sql = "SELECT sum(d.v),count(*) FROM (SELECT 3 AS k UNION ALL SELECT 4 AS k) x CROSS JOIN docs d", .sum = "400", .count = "200" },
            .{ .sql = "SELECT sum(d.v),count(*) FROM (SELECT v FROM docs ORDER BY v DESC LIMIT 3 OFFSET 5) d", .sum = "6", .count = "3" },
            .{ .sql = "SELECT sum(d.v),count(*) FROM (SELECT v FROM docs LIMIT 3 OFFSET 5) d", .sum = "6", .count = "3" },
            .{ .sql = "SELECT sum(d.v),count(*) FROM docs d JOIN (SELECT 2 AS k UNION ALL SELECT 2 AS k UNION ALL SELECT NULL AS k) x ON d.v=x.k", .sum = "400", .count = "200" },
            .{ .sql = "SELECT sum(d.v),count(*) FROM docs d LEFT JOIN (SELECT 3 AS k) x ON d.v=x.k", .sum = "200", .count = "100" },
            .{ .sql = "SELECT sum(d.v),count(*) FROM (SELECT 3 AS k) x RIGHT JOIN docs d ON d.v=x.k", .sum = "200", .count = "100" },
            .{ .sql = "SELECT sum(d.v),count(*) FROM docs d JOIN dim x ON d.v=x.v", .sum = "200", .count = "100" },
            // The probe's only live column is the ON key. A preflight that
            // requests the dead output misses compression, samples x.v=2
            // and cannot hand the advanced cursor to another iterator.
            .{ .sql = "SELECT sum(x.v),count(*) FROM (SELECT v,1/(v-2) AS unused FROM docs ORDER BY v) d JOIN dim x ON d.v=x.v", .sum = "200", .count = "100" },
            .{ .sql = "SELECT sum(d.v),count(*) FROM dim x JOIN docs d ON d.v=x.v", .sum = "200", .count = "100" },
            .{ .sql = "SELECT sum(d.v),count(*) FROM docs d FULL JOIN dim x ON d.v=x.v", .sum = "200", .count = "102" },
            .{ .sql = "SELECT sum(d.v),count(*) FROM docs d WHERE d.v IN(SELECT v FROM dim)", .sum = "200", .count = "100" },
            .{ .sql = "WITH cached AS MATERIALIZED(SELECT v FROM docs) SELECT sum(v),count(*) FROM cached", .sum = "200", .count = "100" },
            // Uncompressed replay would exceed the ten-row scan budget. A
            // reader cannot force a dead expression or prune another alias.
            .{ .sql = "WITH cached AS MATERIALIZED(SELECT 1/(v-2) AS unused,v FROM docs) SELECT sum(v),count(*) FROM cached", .sum = "200", .count = "100" },
            .{ .sql = "WITH cached AS MATERIALIZED(SELECT v,1/(v-2) AS unused,v+1 AS other FROM docs) SELECT sum(d.n),count(*) FROM (SELECT v AS n FROM cached UNION ALL SELECT other AS n FROM cached) d", .sum = "500", .count = "200" },
            .{ .sql = "WITH cached AS MATERIALIZED(SELECT v FROM docs) SELECT sum(v),count(*) FROM (SELECT v FROM cached UNION ALL SELECT v FROM cached) d", .sum = "400", .count = "200" },
            .{ .sql = "SELECT sum(d.v),count(*) FROM docs d JOIN docs x ON d.v=x.v", .sum = "20000", .count = "10000" },
            .{ .sql = "SELECT sum(d.v),count(*) FROM docs d FULL JOIN docs x ON d.v=x.v AND d.v=3", .sum = "200", .count = "200" },
            .{ .sql = "SELECT sum(d.v),count(*) FROM docs d CROSS JOIN docs x", .sum = "20000", .count = "10000" },
            .{ .sql = "SELECT sum(d.v),count(*) FROM docs d JOIN (SELECT v FROM docs UNION ALL SELECT v FROM docs) x ON d.v=x.v", .sum = "40000", .count = "20000" },
        };
        fn run(a: Allocator, only: ?usize) !void {
            var self: @This() = .{};
            const backend: catalog.Backend = .{ .ptr = &self, .pinned_statement_snapshot = true, .vtable = &.{ .resolve = resolve, .scan = scan, .open_scan = open, .open_statement = openStatement, .mutate = SetTestBackend.mutate, .checkpoint = checkpoint } };
            for (cases, 0..) |case, index| {
                if (only) |selected| if (selected != index) continue;
                var compiled = try @import("compiler.zig").compile(a, case.sql, .{});
                defer compiled.deinit();
                var result = try @import("runtime.zig").execute(a, backend, &compiled, &.{}, .{ .page_rows = 1, .scan_rows = 10 });
                defer result.deinit();
                try expectRow(case.sql, &.{ case.sum, case.count }, result.output.rows[0]);
            }
            if (only == null or only.? == cases.len) {
                self.weighted_dimension = true;
                defer self.weighted_dimension = false;
                var compiled = try @import("compiler.zig").compile(a, "SELECT sum(d.v),sum(x.v),count(*),count(DISTINCT x.v) FROM docs d FULL JOIN dim x ON d.v=x.v", .{});
                defer compiled.deinit();
                var result = try @import("runtime.zig").execute(a, backend, &compiled, &.{}, .{ .page_rows = 1, .scan_rows = 10 });
                defer result.deinit();
                try expectRow("weighted full join with distinct", &.{ "20000", "20300", "10200", "2" }, result.output.rows[0]);
            }
            if (only == null or only.? == cases.len + 1) {
                var compiled = try @import("compiler.zig").compile(a, "SELECT count(*) FROM (SELECT 1/(v-2) AS bad FROM docs LIMIT 1 OFFSET 100) d", .{});
                defer compiled.deinit();
                var result = try @import("runtime.zig").execute(a, backend, &compiled, &.{}, .{ .page_rows = 1, .scan_rows = 100 });
                defer result.deinit();
                try expectRow("count after offset", &.{"0"}, result.output.rows[0]);
            }
            self.saturated = true;
            if (only == null or only.? == cases.len + 2) {
                var compiled = try @import("compiler.zig").compile(a, "SELECT d.v FROM docs d CROSS JOIN (SELECT 1 AS k UNION ALL SELECT 2 AS k) x ORDER BY d.v DESC LIMIT 3 OFFSET 5", .{});
                defer compiled.deinit();
                var result = try @import("runtime.zig").execute(a, backend, &compiled, &.{}, .{ .page_rows = 1, .scan_rows = 10 });
                defer result.deinit();
                try std.testing.expectEqual(@as(usize, 3), result.output.rows.len);
                for (result.output.rows) |row| try expectRow("saturated cross join", &.{"2"}, row);
            }
            try std.testing.expectEqual(self.opened, self.closed);
        }
    };
    try Fixture.run(checked.allocator(), null);
    try Fixture.spillRun(checked.allocator(), false);
    try Fixture.spillRun(checked.allocator(), true);
    // Each query owns a separate statement and cursor cohort. Enumerate every
    // allocation failure per query, avoiding quadratic replay of earlier cases.
    for (0..Fixture.cases.len + 3) |index|
        try @import("antfly_platform").allocator.checkAllAllocationFailures(checked.allocator(), Fixture.run, .{@as(?usize, index)});
}

test "SQL row membership executes captured typed relations with NULL-aware truth and query boundaries" {
    const Case = struct { sql: []const u8, rows: []const u8 };
    const Fixture = struct {
        fn run(a: Allocator) !void {
            for ([_]Case{
                .{ .sql = "SELECT (1,2) IN (SELECT 1,2), (1,2) NOT IN (SELECT 1,2)", .rows = "[[true,false]]" },
                .{ .sql = "SELECT (NULL,1) IN (SELECT 2,2), (NULL,1) IN (SELECT 2,1)", .rows = "[[false,null]]" },
                .{ .sql = "SELECT (NULL,NULL) IN (SELECT 1,2 WHERE false), (NULL,NULL) NOT IN (SELECT 1,2 WHERE false)", .rows = "[[false,true]]" },
                .{ .sql = "SELECT (1,2) IN (SELECT a,b FROM (VALUES(1,2),(1,2),(NULL,2)) s(a,b))", .rows = "[[true]]" },
                .{ .sql = "SELECT (1,2) IN (SELECT a,b FROM (VALUES(1,2),(1,3)) s(a,b) ORDER BY b DESC LIMIT 1)", .rows = "[[false]]" },
                .{ .sql = "SELECT (1,2) IN (SELECT a,count(*) FROM (VALUES(1),(1)) s(a) GROUP BY a)", .rows = "[[true]]" },
                .{ .sql = "SELECT (ARRAY[1,NULL]::int8[],1) IN (SELECT ARRAY[1,NULL]::int8[],1)", .rows = "[[true]]" },
                .{ .sql = "SELECT ROW(1) IN (SELECT 1), ROW(1,2) IN (SELECT 1,2)", .rows = "[[true,true]]" },
                .{ .sql = "SELECT ('null'::jsonb,1) IN (SELECT 'null'::jsonb,1), (NULL::jsonb,1) IN (SELECT 'null'::jsonb,1)", .rows = "[[true,null]]" },
                .{ .sql = "SELECT CASE WHEN false THEN (1,2) IN (SELECT 1/0,2) ELSE false END", .rows = "[[false]]" },
                .{ .sql = "SELECT CASE WHEN t.k THEN (t.a,t.b) IN (SELECT a,b FROM (VALUES(1,2),(1,NULL)) s(a,b)) ELSE false END FROM (VALUES(1,2,true),(1,3,true)) t(a,b,k)", .rows = "[[true],[null]]" },
                .{ .sql = "SELECT (t.a,t.b) IN (SELECT s.a,s.b FROM (VALUES(1,2,7),(1,NULL,8),(1,2,NULL)) s(a,b,k) WHERE s.k=t.k) FROM (VALUES(1,2,7),(1,2,8),(1,2,NULL)) t(a,b,k)", .rows = "[[true],[null],[false]]" },
                .{ .sql = "SELECT (t.a,t.b) IN (SELECT 1/s.x,2 FROM (VALUES(1,7),(0,8)) s(x,k) WHERE s.k=t.k) FROM (VALUES(1,2,7)) t(a,b,k)", .rows = "[[true]]" },
                .{ .sql = "SELECT (t.a,t.b) IN (SELECT s.a,s.b FROM (VALUES(1,2,7),(1,3,7)) s(a,b,k) WHERE s.k=t.k ORDER BY b DESC LIMIT 1) FROM (VALUES(1,2,7),(1,3,7)) t(a,b,k)", .rows = "[[false],[true]]" },
            }) |case| {
                var backend: SetTestBackend = .{};
                var compiled = try @import("compiler.zig").compile(a, case.sql, .{});
                defer compiled.deinit();
                var result = try @import("runtime.zig").execute(a, backend.backend(), &compiled, &.{}, .{});
                defer result.deinit();
                const rows = try std.json.Stringify.valueAlloc(a, result.output.rows, .{});
                defer a.free(rows);
                try std.testing.expectEqualStrings(case.rows, rows);
                for (result.output.columns) |column| try std.testing.expectEqual(@import("ast.zig").ColumnType.boolean, column.type);
            }
        }
    };
    try Fixture.run(std.testing.allocator);
}

test "SQL row membership retained Apply builds unwind every allocation failure" {
    const Fixture = struct {
        fn run(a: Allocator) !void {
            var backend: SetTestBackend = .{};
            var compiled = try @import("compiler.zig").compile(a, "SELECT CASE WHEN t.k THEN (t.a,t.b) IN (SELECT a,b FROM (VALUES(1,2),(1,NULL)) s(a,b)) ELSE false END FROM (VALUES(1,2,true),(1,3,true)) t(a,b,k)", .{});
            defer compiled.deinit();
            var result = try @import("runtime.zig").execute(a, backend.backend(), &compiled, &.{}, .{});
            defer result.deinit();
            try std.testing.expectEqual(@as(usize, 2), result.output.rows.len);
            try std.testing.expect(result.output.rows[0][0].bool);
            try std.testing.expect(result.output.sql_nulls.?[1][0]);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{});
}

test "SQL row membership rejects unequal arity and incompatible operator signatures before opening sources" {
    for ([_]struct { sql: []const u8, err: anyerror }{
        .{ .sql = "SELECT (1,2) IN (SELECT 1)", .err = error.InvalidSqlSyntax },
        .{ .sql = "SELECT (1,2) IN (SELECT 1,2,3)", .err = error.InvalidSqlSyntax },
        .{ .sql = "SELECT (ARRAY[1]::int2[],1) IN (SELECT ARRAY[1]::int8[],1)", .err = error.SqlUndefinedOperator },
        .{ .sql = "SELECT (1,2) IN (SELECT true,2)", .err = error.SqlUndefinedOperator },
    }) |case| {
        var backend: SetTestBackend = .{};
        var compiled = try @import("compiler.zig").compile(std.testing.allocator, case.sql, .{});
        defer compiled.deinit();
        try std.testing.expectError(case.err, @import("runtime.zig").execute(std.testing.allocator, backend.backend(), &compiled, &.{}, .{}));
    }
}

test "SQL typed array rows survive scalar join and grouped relation adapters" {
    const Fixture = struct {
        const State = struct {
            emitted: bool = false,
            fn next(raw: *anyopaque, a: Allocator, limit: u32) !catalog.Page {
                const self: *@This() = @ptrCast(@alignCast(raw));
                if (self.emitted or limit == 0) return .{ .rows = &.{} };
                self.emitted = true;
                const rows = try a.alloc(catalog.Row, 1);
                var array = try @import("array/value.zig").Value.init(.int64, &.{.{ .length = 2, .lower = -3 }}, &.{ Datum.json(.{ .integer = 9007199254740993 }), .{} }, .{});
                rows[0] = try catalog.Row.fromDatums(a, "row", try catalog.Row.TypedLayout.init(a, &.{"a"}), &.{Datum.typedArray(&array)});
                return .{ .rows = rows };
            }
            fn close(_: *anyopaque) void {}
        };
        const Owner = struct {
            arena: std.heap.ArenaAllocator,
            backing: Allocator,
            fn close(raw: *anyopaque) void {
                const self: *@This() = @ptrCast(@alignCast(raw));
                const a = self.backing;
                self.arena.deinit();
                a.destroy(self);
            }
        };
        fn resolve(_: *anyopaque, _: Allocator, name: @import("ast.zig").Name, _: catalog.Action) !catalog.Table {
            return .{ .id = 1, .physical_name = name.table, .schema_version = 1, .columns = &.{.{ .name = "a", .path = "a", .type = .array, .element_type = .int64 }} };
        }
        fn scan(_: *anyopaque, a: Allocator, _: catalog.Table, request: catalog.Scan) !catalog.Page {
            var state: State = .{};
            return State.next(&state, a, request.limit);
        }
        fn checkpoint(_: *anyopaque) !void {}
        fn capture(_: *anyopaque, a: Allocator, scans: []const catalog.StatementScan) !catalog.StatementRead {
            const owner = try a.create(Owner);
            owner.* = .{ .arena = .init(a), .backing = a };
            errdefer Owner.close(owner);
            const states = try owner.arena.allocator().alloc(State, scans.len);
            const cursors = try owner.arena.allocator().alloc(catalog.Cursor, scans.len);
            for (states, cursors) |*state, *cursor| {
                state.* = .{};
                cursor.* = .{ .ptr = state, .next = State.next, .close = State.close };
            }
            return .{ .ptr = owner, .cursors = cursors, .close = Owner.close };
        }
        fn run(a: Allocator) !void {
            var dummy: u8 = 0;
            const backend: catalog.Backend = .{ .ptr = &dummy, .vtable = &.{ .resolve = resolve, .scan = scan, .mutate = SetTestBackend.mutate, .checkpoint = checkpoint, .open_statement = capture } };
            const Case = struct { sql: []const u8, expected: []const u8 };
            for ([_]Case{
                .{ .sql = "SELECT cardinality(a), array_lower(a, 1), array_upper(a, 1), 9007199254740993 = ANY(a), 9007199254740992 = ANY(a) FROM items", .expected = "[[\"2\",\"-3\",\"-2\",true,null]]" },
                .{ .sql = "SELECT cardinality(t.a), array_lower(t.a, 1), 9007199254740993 = ANY(t.a) FROM items t CROSS JOIN items u", .expected = "[[\"2\",\"-3\",true]]" },
                .{ .sql = "SELECT sum(cardinality(t.a)) FROM items t CROSS JOIN items u", .expected = "[[\"2\"]]" },
            }) |case| {
                var compiled = try @import("compiler.zig").compile(a, case.sql, .{});
                defer compiled.deinit();
                var result = try @import("runtime.zig").execute(a, backend, &compiled, &.{}, .{});
                defer result.deinit();
                const encoded = try std.json.Stringify.valueAlloc(a, result.output.rows, .{});
                defer a.free(encoded);
                try std.testing.expectEqualStrings(case.expected, encoded);
            }
            var array_output = try @import("compiler.zig").compile(a, "SELECT a FROM items", .{});
            defer array_output.deinit();
            var result = try @import("runtime.zig").execute(a, backend, &array_output, &.{}, .{});
            defer result.deinit();
            try std.testing.expectEqual(@as(usize, 1), result.output.rows.len);
            const envelope = result.output.rows[0][0];
            try std.testing.expectEqualStrings("9007199254740993", envelope.object.get("values").?.array.items[0].string);
            try std.testing.expect(envelope.object.get("sql_nulls").?.array.items[1].bool);
            try std.testing.expectEqual(@as(i64, -3), envelope.object.get("dimensions").?.array.items[0].object.get("lower_bound").?.integer);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{});
}

test "SQL DISTINCT boundaries preserve typed outputs nulls priority and post deduplication pagination" {
    const Case = struct { sql: []const u8, expected: []const u8 };
    for ([_]bool{ false, true }) |with_io| {
        var fixture: SetTestBackend = .{};
        var backend = fixture.backend();
        backend.execution_io = if (with_io) std.testing.io else null;
        for ([_]Case{
            .{ .sql = "SELECT DISTINCT x FROM (VALUES(2),(1),(2),(NULL),(NULL)) q(x) ORDER BY x NULLS LAST", .expected = "[[\"1\"],[\"2\"],[null]]" },
            .{ .sql = "SELECT DISTINCT x FROM (VALUES(2),(1),(2)) q(x) ORDER BY x DESC LIMIT 1 OFFSET 1", .expected = "[[\"1\"]]" },
            .{ .sql = "SELECT DISTINCT x FROM (VALUES(2),(1),(2)) q(x) ORDER BY q.x", .expected = "[[\"1\"],[\"2\"]]" },
            .{ .sql = "SELECT DISTINCT lower(t) FROM (VALUES('B'),('A'),('a')) q(t) ORDER BY lower(q.t)", .expected = "[[\"a\"],[\"b\"]]" },
            .{ .sql = "SELECT DISTINCT lower(t) FROM (VALUES('B'),('A'),('a')) q(t) ORDER BY pg_catalog.lower(q.t)", .expected = "[[\"a\"],[\"b\"]]" },
            .{ .sql = "SELECT DISTINCT * FROM (VALUES(2),(1),(2)) q(x) ORDER BY 1", .expected = "[[\"1\"],[\"2\"]]" },
            .{ .sql = "SELECT DISTINCT * FROM (VALUES(2),(1),(2)) q(x) ORDER BY q.x", .expected = "[[\"1\"],[\"2\"]]" },
            .{ .sql = "SELECT count(*) FROM (SELECT DISTINCT x FROM (VALUES(2),(1),(2)) q(x)) d", .expected = "[[\"2\"]]" },
            .{ .sql = "SELECT DISTINCT count(*) AS n FROM (VALUES(1),(2),(3)) q(x) GROUP BY x ORDER BY n", .expected = "[[\"1\"]]" },
            .{ .sql = "SELECT DISTINCT ON (g) g,v FROM (VALUES(1,2),(1,3),(2,4)) q(g,v) ORDER BY g,v DESC", .expected = "[[\"1\",\"3\"],[\"2\",\"4\"]]" },
            .{ .sql = "SELECT DISTINCT ON (g) g,v FROM (VALUES(1,2),(1,3),(2,4)) q(g,v) ORDER BY q.g,v DESC", .expected = "[[\"1\",\"3\"],[\"2\",\"4\"]]" },
            .{ .sql = "SELECT DISTINCT ON (g) * FROM (VALUES(1,2),(1,3),(2,4)) q(g,v) ORDER BY g,v DESC LIMIT 1 OFFSET 1", .expected = "[[\"2\",\"4\"]]" },
            .{ .sql = "SELECT DISTINCT ON (lower(t)) id,lower(t) AS k FROM (VALUES(1,'A',1),(2,'a',2),(3,'B',3)) q(id,t,at) ORDER BY lower(t),at DESC", .expected = "[[\"2\",\"a\"],[\"3\",\"b\"]]" },
            .{ .sql = "SELECT DISTINCT ON (k) id,lower(t) AS k FROM (VALUES(1,'A',1),(2,'a',2),(3,'B',3)) q(id,t,at) ORDER BY k,at DESC", .expected = "[[\"2\",\"a\"],[\"3\",\"b\"]]" },
            .{ .sql = "SELECT DISTINCT ON (2) id,lower(t) AS k FROM (VALUES(1,'A',1),(2,'a',2),(3,'B',3)) q(id,t,at) ORDER BY 2,at DESC", .expected = "[[\"2\",\"a\"],[\"3\",\"b\"]]" },
            .{ .sql = "SELECT DISTINCT ON (k) 2 AS k FROM (VALUES(1),(2)) q(x)", .expected = "[[\"2\"]]" },
            .{ .sql = "SELECT DISTINCT ON (g) 10/v AS late FROM (VALUES(1,0),(1,1)) q(g,v) ORDER BY g,v DESC", .expected = "[[\"10\"]]" },
        }) |case| {
            errdefer std.debug.print("DISTINCT query failed: {s}\n", .{case.sql});
            var compiled = try @import("compiler.zig").compile(std.testing.allocator, case.sql, .{});
            defer compiled.deinit();
            var result = try @import("runtime.zig").execute(std.testing.allocator, backend, &compiled, &.{}, .{ .page_rows = 1 });
            defer result.deinit();
            const encoded = try std.json.Stringify.valueAlloc(std.testing.allocator, result.output.rows, .{});
            defer std.testing.allocator.free(encoded);
            try std.testing.expectEqualStrings(case.expected, encoded);
        }
        for ([_][]const u8{
            "SELECT DISTINCT x FROM (VALUES(1,2)) q(x,y) ORDER BY y",
            "SELECT DISTINCT ON (x) x FROM (VALUES(1,2)) q(x,y) ORDER BY y,x",
            "SELECT DISTINCT ON (0) x FROM (VALUES(1)) q(x)",
            "SELECT DISTINCT ON (-1) x FROM (VALUES(1)) q(x)",
            "SELECT DISTINCT ON (1.0) x FROM (VALUES(1)) q(x)",
        }, [_]anyerror{ error.SqlDistinctOrderMismatch, error.SqlDistinctOnOrderMismatch, error.SqlDistinctOrderMismatch, error.SqlDistinctOrderMismatch, error.InvalidSqlSyntax }) |sql, expected| {
            var compiled = try @import("compiler.zig").compile(std.testing.allocator, sql, .{});
            defer compiled.deinit();
            try std.testing.expectError(expected, @import("runtime.zig").execute(std.testing.allocator, backend, &compiled, &.{}, .{}));
        }
    }
}

test "SQL internal array query boundaries preserve values in memory and spill execution" {
    const Case = struct { sql: []const u8, expected: []const u8 };
    for ([_]bool{ false, true }) |with_io| {
        var fixture: SetTestBackend = .{};
        var backend = fixture.backend();
        backend.execution_io = if (with_io) std.testing.io else null;
        for ([_]Case{
            .{ .sql = "WITH q AS (SELECT ARRAY[1,NULL,3]::bigint[] a) SELECT cardinality(a), array_length(a,1) FROM q", .expected = "[[\"3\",\"3\"]]" },
            .{ .sql = "WITH q AS MATERIALIZED (SELECT ARRAY[1,NULL,3]::bigint[] a) SELECT cardinality(a), array_lower(a,1) FROM q", .expected = "[[\"3\",\"1\"]]" },
            .{ .sql = "SELECT cardinality(a) FROM (SELECT ARRAY[1,NULL,3]::bigint[] a ORDER BY 1) q", .expected = "[[\"3\"]]" },
            .{ .sql = "SELECT cardinality(a) FROM (SELECT ARRAY[1,NULL,3]::bigint[] a UNION ALL SELECT ARRAY[4]::bigint[]) q ORDER BY 1", .expected = "[[\"1\"],[\"3\"]]" },
            .{ .sql = "SELECT cardinality(p), array_length(p,1), 1.5 = ANY(p), 2.5 = ANY(p), 2.0 = ANY(p) FROM (SELECT percentile_cont(ARRAY[0.25,NULL,0.75]) WITHIN GROUP (ORDER BY x) p FROM (SELECT 1.0 x UNION ALL SELECT 3.0 x) t) q", .expected = "[[\"3\",\"3\",true,true,null]]" },
            .{ .sql = "SELECT cardinality(a), row_number() OVER (ORDER BY cardinality(a)) FROM (SELECT ARRAY[1,2]::bigint[] a UNION ALL SELECT ARRAY[3]::bigint[]) q ORDER BY 1", .expected = "[[\"1\",\"1\"],[\"2\",\"2\"]]" },
            .{ .sql = "SELECT cardinality((SELECT ARRAY[1,NULL,3]::bigint[]))", .expected = "[[\"3\"]]" },
        }) |case| {
            var compiled = try @import("compiler.zig").compile(std.testing.allocator, case.sql, .{});
            defer compiled.deinit();
            var result = try @import("runtime.zig").execute(std.testing.allocator, backend, &compiled, &.{}, .{ .page_rows = 1 });
            defer result.deinit();
            const encoded = try std.json.Stringify.valueAlloc(std.testing.allocator, result.output.rows, .{});
            defer std.testing.allocator.free(encoded);
            try std.testing.expectEqualStrings(case.expected, encoded);
        }
    }
}

test "SQL typed blocking query boundaries unwind allocation failures" {
    const Scenario = struct {
        fn run(a: Allocator, with_io: bool) !void {
            var fixture: SetTestBackend = .{};
            var backend = fixture.backend();
            backend.execution_io = if (with_io) std.testing.io else null;
            for ([_][]const u8{
                "SELECT cardinality((SELECT ARRAY[1,NULL,3]::bigint[]))",
                "SELECT cardinality(a), row_number() OVER (ORDER BY cardinality(a)) FROM (SELECT ARRAY[1,2]::bigint[] a UNION ALL SELECT ARRAY[3]::bigint[]) q ORDER BY 1",
            }) |sql| {
                var compiled = try @import("compiler.zig").compile(a, sql, .{});
                defer compiled.deinit();
                var result = try @import("runtime.zig").execute(a, backend, &compiled, &.{}, .{ .page_rows = 1 });
                defer result.deinit();
                try std.testing.expect(result.output.rows.len != 0);
            }
        }
    };
    for ([_]bool{ false, true }) |with_io| try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Scenario.run, .{with_io});
}

test "SQL public array results preserve descriptors through constant set window and scalar paths" {
    const arrays = @import("array/value.zig");
    const Case = struct { sql: []const u8, kind: arrays.ElementType, expected: ?[]const u8 };
    const a = std.testing.allocator;
    for ([_]bool{ false, true }) |with_io| for ([_]Case{
        .{ .sql = "SELECT ARRAY[-9223372036854775808,NULL,9223372036854775807]::bigint[]", .kind = .int64, .expected = "{-9223372036854775808,NULL,9223372036854775807}" },
        .{ .sql = "SELECT '[0:1][3:4]={{1,NULL},{3,4}}'::int4[]", .kind = .int32, .expected = "[0:1][3:4]={{1,NULL},{3,4}}" },
        .{ .sql = "SELECT ARRAY[]::text[]", .kind = .text, .expected = "{}" },
        .{ .sql = "SELECT NULL::int4[]", .kind = .int32, .expected = null },
        .{ .sql = "SELECT ARRAY['null'::jsonb,NULL,'{\"a\":[1,2]}'::jsonb]::jsonb[]", .kind = .jsonb, .expected = "{\"null\",NULL,\"{\\\"a\\\":[1,2]}\"}" },
        .{ .sql = "SELECT a FROM (SELECT ARRAY[1,NULL]::int2[] a UNION SELECT ARRAY[1,NULL]::int8[]) q ORDER BY 1", .kind = .int64, .expected = "{1,NULL}" },
        .{ .sql = "SELECT a FROM (VALUES(ARRAY[1,NULL]::int2[]),(ARRAY[1,NULL]::float8[])) q(a) LIMIT 1", .kind = .float64, .expected = "{1,NULL}" },
        .{ .sql = "SELECT a,row_number() OVER (ORDER BY cardinality(a)) FROM (SELECT ARRAY[1,NULL]::int4[] a) q", .kind = .int32, .expected = "{1,NULL}" },
        .{ .sql = "SELECT (SELECT ARRAY[1,NULL]::int4[])", .kind = .int32, .expected = "{1,NULL}" },
    }) |entry| {
        var fixture: SetTestBackend = .{};
        var backend = fixture.backend();
        backend.execution_io = if (with_io) std.testing.io else null;
        var compiled = try @import("compiler.zig").compile(a, entry.sql, .{});
        defer compiled.deinit();
        var result = try @import("runtime.zig").execute(a, backend, &compiled, &.{}, .{ .page_rows = 1 });
        defer result.deinit();
        try std.testing.expectEqual(@as(usize, 1), result.output.rows.len);
        try std.testing.expectEqual(@import("ast.zig").ColumnType.array, result.output.columns[0].type);
        try std.testing.expectEqual(entry.kind, result.output.columns[0].element_type.?);
        const cell = result.output.rows[0][0];
        const flag = result.output.sql_nulls.?[0][0];
        if (entry.expected) |text| {
            try std.testing.expect(!flag);
            var decoded = try @import("array/wire.zig").decode(a, entry.kind, cell, .{});
            defer decoded.deinit();
            var expected = try @import("array/text.zig").decode(a, entry.kind, text, .{});
            defer expected.deinit();
            var work: arrays.Budget = .{};
            try std.testing.expectEqual(std.math.Order.eq, try expected.value.compare(decoded.value, &work));
        } else try std.testing.expect(flag and cell == .null);
    };
}

test "SQL common array types are applied before pairwise set identity and VALUES emission" {
    const Case = struct { sql: []const u8, expected: []const u8 };
    for ([_]bool{ false, true }) |with_io| {
        var fixture: SetTestBackend = .{};
        var backend = fixture.backend();
        backend.execution_io = if (with_io) std.testing.io else null;
        for ([_]Case{
            .{ .sql = "SELECT count(*) FROM (SELECT ARRAY[1,NULL]::int2[] a UNION SELECT ARRAY[1,NULL]::int8[]) q", .expected = "[[\"1\"]]" },
            .{ .sql = "SELECT count(*) FROM (SELECT ARRAY[1]::int4[] a INTERSECT SELECT ARRAY[1]::float8[]) q", .expected = "[[\"1\"]]" },
            .{ .sql = "SELECT count(*) FROM (SELECT ARRAY[1]::int4[] a EXCEPT SELECT ARRAY[1]::float8[]) q", .expected = "[[\"0\"]]" },
            .{ .sql = "SELECT cardinality(a),2.5=ANY(a) FROM (VALUES(ARRAY[1]::int2[]),(ARRAY[2.5]::float4[])) q(a) ORDER BY 1,2", .expected = "[[\"1\",false],[\"1\",true]]" },
            .{ .sql = "SELECT count(*) FROM ((SELECT ARRAY[16777216]::int8[] a UNION SELECT ARRAY[16777217]::int8[]) UNION ALL SELECT ARRAY[1]::float4[]) q", .expected = "[[\"3\"]]" },
            .{ .sql = "SELECT count(*) FROM (SELECT ARRAY[16777216]::int8[] a UNION SELECT ARRAY[16777217]::float4[]) q", .expected = "[[\"1\"]]" },
            .{ .sql = "SELECT cardinality(a),1=ANY(a) FROM (SELECT '{1,NULL}' a UNION SELECT ARRAY[1,NULL]::int4[]) q", .expected = "[[\"2\",true]]" },
            .{ .sql = "SELECT count(*) FROM (SELECT NULL::int2[] a UNION SELECT NULL::float8[]) q", .expected = "[[\"1\"]]" },
            .{ .sql = "SELECT x FROM (VALUES(NULL),(NULL),(1)) q(x) ORDER BY x", .expected = "[[\"1\"],[null],[null]]" },
        }) |case| {
            errdefer std.debug.print("common type query: {s}, io: {}\n", .{ case.sql, with_io });
            var compiled = try @import("compiler.zig").compile(std.testing.allocator, case.sql, .{});
            defer compiled.deinit();
            var result = try @import("runtime.zig").execute(std.testing.allocator, backend, &compiled, &.{}, .{ .page_rows = 1 });
            defer result.deinit();
            const encoded = try std.json.Stringify.valueAlloc(std.testing.allocator, result.output.rows, .{});
            defer std.testing.allocator.free(encoded);
            try std.testing.expectEqualStrings(case.expected, encoded);
        }
    }
}

test "SQL common array coercions release every partial set and VALUES allocation" {
    const Fixture = struct {
        fn run(a: Allocator, with_io: bool) !void {
            var fixture: SetTestBackend = .{};
            var backend = fixture.backend();
            backend.execution_io = if (with_io) std.testing.io else null;
            for ([_][]const u8{
                "SELECT cardinality(a) FROM (SELECT ARRAY[1,NULL]::int2[] a UNION SELECT ARRAY[1,NULL]::int8[]) q",
                "SELECT cardinality(a) FROM (VALUES(ARRAY[1,NULL]::int2[]),(ARRAY[1,NULL]::float8[])) q(a)",
            }) |sql| {
                var compiled = try @import("compiler.zig").compile(a, sql, .{});
                defer compiled.deinit();
                var result = try @import("runtime.zig").execute(a, backend, &compiled, &.{}, .{ .page_rows = 1 });
                defer result.deinit();
                try std.testing.expect(result.output.rows.len != 0);
            }
        }
    };
    for ([_]bool{ false, true }) |with_io| try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{with_io});
}

test "SQL materialized relation replay spills once and shares a single statement capture" {
    const Fixture = struct {
        offset: usize = 0,
        captures: usize = 0,
        closes: usize = 0,
        cursors: [1]catalog.Cursor = undefined,
        const count = 4096;
        fn resolve(_: *anyopaque, _: Allocator, name: @import("ast.zig").Name, _: catalog.Action) !catalog.Table {
            return .{ .id = 1, .physical_name = name.table, .schema_version = 1, .columns = &.{.{ .name = "n", .path = "n", .type = .integer }} };
        }
        fn next(raw: *anyopaque, a: Allocator, limit: u32) !catalog.Page {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const length = @min(@as(usize, limit), count - self.offset);
            const rows = try a.alloc(catalog.Row, length);
            for (rows, 0..) |*row, i| {
                var object: std.json.ObjectMap = .empty;
                try object.put(a, "n", .{ .integer = @intCast(self.offset + i) });
                row.* = .{ .id = "row", .version = 1, .value = .{ .object = object } };
            }
            self.offset += length;
            return .{ .rows = rows, .after = if (self.offset == count) null else "more" };
        }
        fn capture(raw: *anyopaque, _: Allocator, scans: []const catalog.StatementScan) !catalog.StatementRead {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqual(@as(usize, 1), scans.len);
            self.captures += 1;
            self.cursors[0] = .{ .ptr = self, .next = next, .close = undefined };
            return .{ .ptr = self, .cursors = &self.cursors, .close = close };
        }
        fn close(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.closes += 1;
        }
        fn checkpoint(_: *anyopaque) !void {}
    };
    const a = std.testing.allocator;
    for ([_]bool{ false, true }) |to_disk| {
        var fixture: Fixture = .{};
        var manager: @import("spill.zig").Manager = .{ .alloc = a, .io = std.testing.io, .context = &fixture, .checkpoint = Fixture.checkpoint };
        defer manager.deinit();
        const backend: catalog.Backend = .{ .ptr = &fixture, .spill_manager = if (to_disk) &manager else null, .vtable = &.{ .resolve = Fixture.resolve, .scan = SetTestBackend.scan, .mutate = SetTestBackend.mutate, .checkpoint = Fixture.checkpoint, .open_statement = Fixture.capture } };
        var compiled = try @import("compiler.zig").compile(a, "WITH cached AS MATERIALIZED (SELECT n FROM items) SELECT count(*) FROM cached a JOIN cached b ON a.n=b.n", .{});
        defer compiled.deinit();
        const start = std.Io.Clock.now(.awake, std.testing.io).nanoseconds;
        var result = try @import("runtime.zig").execute(a, backend, &compiled, &.{}, .{ .retained_bytes = 2 * 1024 * 1024, .scan_rows = 16384 });
        defer result.deinit();
        try std.testing.expectEqualStrings("4096", result.output.rows[0][0].string);
        try std.testing.expectEqual(@as(usize, 1), fixture.captures);
        try std.testing.expectEqual(@as(usize, 1), fixture.closes);
        try std.testing.expectEqual(@as(usize, Fixture.count), fixture.offset);
        try std.testing.expectEqual(to_disk, manager.written_bytes > 0);
        try std.testing.expectEqual(@as(usize, 0), manager.files);
        try std.testing.expectEqual(@as(u64, 0), manager.live_bytes);
        std.debug.print("SQL materialized replay: input_rows=4096 captures=1 peak_memory={} spill_written={} elapsed_ns={}\n", .{ result.peakMemoryBytes(), manager.written_bytes, std.Io.Clock.now(.awake, std.testing.io).nanoseconds - start });
    }
}

test "SQL _pg_expandarray expands a shared projection in key order" {
    const a = std.testing.allocator;
    var fixture: SetTestBackend = .{};
    const sql = "SELECT r.id, r.n, (r.keys).x AS x FROM " ++
        "(SELECT s.id, (information_schema._pg_expandarray(s.a)).n AS n, " ++
        "information_schema._pg_expandarray(s.a) AS keys " ++
        "FROM (VALUES (1,'[0:1]={2,1}'::smallint[]),(2,ARRAY[7]::smallint[]),(3,ARRAY[]::smallint[])) s(id,a) " ++
        "WHERE s.id <> 2) r ORDER BY r.id,r.n";
    var compiled = try @import("compiler.zig").compile(a, sql, .{});
    defer compiled.deinit();
    var result = try @import("runtime.zig").execute(a, fixture.backend(), &compiled, &.{}, .{ .page_rows = 1 });
    defer result.deinit();
    const actual = try std.json.Stringify.valueAlloc(a, result.output.rows, .{});
    defer a.free(actual);
    try std.testing.expectEqualStrings("[[\"1\",\"1\",\"2\"],[\"1\",\"2\",\"1\"]]", actual);
}

test "SQL generate_series accepts expression bounds and alias columns" {
    const allocator = std.testing.allocator;
    var backend: SetTestBackend = .{};
    const Case = struct { sql: []const u8, expected: []const i64 };
    for ([_]Case{
        .{ .sql = "SELECT s.r FROM generate_series(1, array_upper(ARRAY['public','misc'], 1)) AS s(r) ORDER BY s.r", .expected = &.{ 1, 2 } },
        .{ .sql = "SELECT n FROM pg_catalog.generate_series(5, 0, -2) AS n ORDER BY n DESC", .expected = &.{ 5, 3, 1 } },
        .{ .sql = "SELECT generate_series FROM generate_series(2, 1)", .expected = &.{} },
        .{ .sql = "SELECT generate_series FROM generate_series(NULL, 1, 0)", .expected = &.{} },
        .{ .sql = "SELECT generate_series FROM generate_series(9223372036854775807, 9223372036854775807)", .expected = &.{9223372036854775807} },
    }) |case| {
        errdefer std.debug.print("generate_series SQL failed: {s}\n", .{case.sql});
        var compiled = try @import("compiler.zig").compile(allocator, case.sql, .{});
        defer compiled.deinit();
        var result = try @import("runtime.zig").execute(allocator, backend.backend(), &compiled, &.{}, .{});
        defer result.deinit();
        try std.testing.expectEqual(case.expected.len, result.output.rows.len);
        for (result.output.rows, case.expected) |row, value| try std.testing.expectEqual(value, try std.fmt.parseInt(i64, row[0].string, 10));
    }
    var zero = try @import("compiler.zig").compile(allocator, "SELECT n FROM generate_series(2, 1, 0) AS n", .{});
    defer zero.deinit();
    try std.testing.expectError(error.SqlZeroSeriesStep, @import("runtime.zig").execute(allocator, backend.backend(), &zero, &.{}, .{}));
}

test "SQL array_agg retains scalar types, duplicates, and nulls" {
    const a = std.testing.allocator;
    var backend: SetTestBackend = .{};
    var spill: @import("spill.zig").Manager = .{ .alloc = a, .io = std.testing.io, .context = &backend, .checkpoint = SetTestBackend.checkpoint };
    defer spill.deinit();
    const Case = struct { sql: []const u8, expected: []const u8 };
    for ([_]Case{
        .{ .sql = "SELECT a.items[1], a.items[2], a.items[3] FROM (SELECT array_agg(t.label) AS items FROM (VALUES ('a'),(NULL),('a')) t(label)) a", .expected = "[[\"a\",null,\"a\"]]" },
        .{ .sql = "SELECT array_agg(n) IS NULL FROM (SELECT 1 AS n WHERE false) t", .expected = "[[true]]" },
        .{ .sql = "SELECT e.id, e.labels[1] FROM (SELECT t.enumtypid AS id, array_agg(t.enumlabel) AS labels FROM (VALUES (3,'label')) t(enumtypid,enumlabel) GROUP BY id) e", .expected = "[[\"3\",\"label\"]]" },
    }) |case| {
        var compiled = try @import("compiler.zig").compile(a, case.sql, .{});
        defer compiled.deinit();
        for ([_]bool{ false, true }) |use_spill| {
            var source = backend.backend();
            source.spill_manager = if (use_spill) &spill else null;
            var result = try @import("runtime.zig").execute(a, source, &compiled, &.{}, .{ .page_rows = 1 });
            defer result.deinit();
            const json = try std.json.Stringify.valueAlloc(a, result.output.rows, .{});
            defer a.free(json);
            try std.testing.expectEqualStrings(case.expected, json);
        }
    }
}

test "SQL derived GROUP BY resolves output aliases after source fields" {
    const a = std.testing.allocator;
    var backend: SetTestBackend = .{};
    for ([_][]const u8{
        "SELECT e.id, e.label_count FROM (SELECT t.enumtypid AS id, count(t.enumlabel) AS label_count FROM (VALUES (3,'label')) t(enumtypid,enumlabel) GROUP BY id) e",
        "SELECT e.id, e.label_count FROM (SELECT t.enumtypid AS id, count(t.enumlabel) AS label_count FROM (VALUES (3,'label')) t(enumtypid,enumlabel) GROUP BY t.enumtypid) e",
    }) |sql| {
        var compiled = try @import("compiler.zig").compile(a, sql, .{});
        defer compiled.deinit();
        var result = try @import("runtime.zig").execute(a, backend.backend(), &compiled, &.{}, .{});
        defer result.deinit();
        try std.testing.expectEqual(@as(usize, 1), result.output.rows.len);
        try std.testing.expectEqualStrings("3", result.output.rows[0][0].string);
        try std.testing.expectEqualStrings("1", result.output.rows[0][1].string);
    }
}

test "SQL JOIN USING merges shared keys and preserves qualified inputs" {
    const allocator = std.testing.allocator;
    var backend: SetTestBackend = .{};
    const Case = struct { sql: []const u8, rows: []const u8 };
    for ([_]Case{
        .{ .sql = "SELECT * FROM (VALUES (1,'left'),(2,'match')) l(k,a) FULL JOIN (VALUES (2,'exact'),(3,'right')) r(k,b) USING (k) ORDER BY k", .rows = "[[\"1\",\"left\",null],[\"2\",\"match\",\"exact\"],[\"3\",null,\"right\"]]" },
        .{ .sql = "SELECT k,l.*,r.* FROM (VALUES (1,'left')) l(k,a) RIGHT JOIN (VALUES (2,'right')) r(k,b) USING (k)", .rows = "[[\"2\",null,null,\"2\",\"right\"]]" },
        .{ .sql = "SELECT k, a FROM (VALUES (1,'keep'),(2,'drop')) l(k,a) JOIN (VALUES (1),(2)) r(k) USING (k) JOIN (VALUES (1),(3)) t(k) USING (k)", .rows = "[[\"1\",\"keep\"]]" },
        .{ .sql = "SELECT * FROM (VALUES (1,2,'left')) l(a,b,x) JOIN (VALUES (1,2,'right'),(1,3,'drop')) r(a,b,y) USING (b,a)", .rows = "[[\"2\",\"1\",\"left\",\"right\"]]" },
        .{ .sql = "SELECT count(*) FROM (VALUES (NULL::integer)) l(k) JOIN (VALUES (NULL::integer)) r(k) USING (k)", .rows = "[[\"0\"]]" },
    }) |case| {
        errdefer std.debug.print("JOIN USING SQL failed: {s}\n", .{case.sql});
        var compiled = try @import("compiler.zig").compile(allocator, case.sql, .{});
        defer compiled.deinit();
        var result = try @import("runtime.zig").execute(allocator, backend.backend(), &compiled, &.{}, .{ .page_rows = 1 });
        defer result.deinit();
        const rows = try std.json.Stringify.valueAlloc(allocator, result.output.rows, .{});
        defer allocator.free(rows);
        try std.testing.expectEqualStrings(case.rows, rows);
    }
}

const DerivedResult = struct { sql: []const u8, expected: []const i64 };

fn checkDerivedResults(cases: []const DerivedResult) !void {
    const a = std.testing.allocator;
    var backend: SetTestBackend = .{};
    for (cases) |case| {
        errdefer std.debug.print("derived query failed for {s}\n", .{case.sql});
        var compiled = try @import("compiler.zig").compile(a, case.sql, .{});
        defer compiled.deinit();
        var result = try @import("runtime.zig").execute(a, backend.backend(), &compiled, &.{}, .{ .page_rows = 1 });
        defer result.deinit();
        try std.testing.expectEqual(case.expected.len, result.output.rows.len);
        for (result.output.rows, case.expected) |row, expected| {
            try std.testing.expectEqual(1, row.len);
            try std.testing.expect(row[0] == .string);
            try std.testing.expectEqual(expected, try std.fmt.parseInt(i64, row[0].string, 10));
        }
    }
}

test "SQL derived demand keeps DISTINCT keys bound across grouped and ranked stages" {
    try checkDerivedResults(&.{
        .{ .sql = "SELECT count(*) FROM (SELECT DISTINCT k FROM (VALUES (1),(2),(1)) s(k)) d", .expected = &.{2} },
        .{ .sql = "SELECT n FROM (SELECT DISTINCT k FROM (VALUES (1),(2),(1)) s(k)) AS d(n) ORDER BY n", .expected = &.{ 1, 2 } },
        .{ .sql = "WITH source(k) AS (VALUES (1),(2),(1)), d AS MATERIALIZED (SELECT DISTINCT k FROM source) SELECT count(*) FROM d", .expected = &.{2} },
        .{ .sql = "SELECT count(*) FROM (SELECT DISTINCT a,b FROM (VALUES (1,1),(1,2),(1,1),(2,NULL),(2,NULL)) s(a,b)) d", .expected = &.{3} },
        .{ .sql = "SELECT count(*) FROM (SELECT DISTINCT * FROM (VALUES (1,1),(1,2),(1,1)) s(a,b)) d", .expected = &.{2} },
        .{ .sql = "SELECT k FROM (SELECT DISTINCT v+1 AS k FROM (VALUES (1),(2),(1),(3)) t(v) ORDER BY k DESC LIMIT 2 OFFSET 1) d ORDER BY k", .expected = &.{ 2, 3 } },
        .{ .sql = "SELECT count(*) FROM (SELECT DISTINCT v FROM (VALUES (1),(2),(1)) s(v) UNION ALL SELECT 3) d", .expected = &.{3} },
        .{ .sql = "SELECT count(*) FROM (SELECT DISTINCT v FROM (VALUES (1),(2),(1)) s(v) INTERSECT ALL SELECT 1) d", .expected = &.{1} },
        .{ .sql = "SELECT b FROM (SELECT DISTINCT ON (a) b FROM (VALUES (1,3),(2,5),(1,4)) s(a,b) ORDER BY a,b DESC) d ORDER BY b", .expected = &.{ 4, 5 } },
        .{ .sql = "SELECT n FROM (SELECT DISTINCT count(*) AS n FROM (VALUES (1),(2),(1),(3)) s(k) GROUP BY k) d ORDER BY n", .expected = &.{ 1, 2 } },
        .{ .sql = "SELECT count(*) FROM (SELECT DISTINCT a.k FROM (VALUES (1),(1),(2)) a(k) JOIN (VALUES (1),(2)) b(k) ON a.k=b.k) d", .expected = &.{2} },
        .{ .sql = "SELECT count(*) FROM (SELECT DISTINCT k FROM (VALUES (1),(1),(2)) s(k) WHERE k < 1) d", .expected = &.{0} },
        .{ .sql = "SELECT count(*) FROM (SELECT DISTINCT k FROM (VALUES (1),(1),(2)) s(k) WHERE k > 1) d", .expected = &.{1} },
    });
}

test "SQL derived demand checks scalar cardinality after DISTINCT and pagination" {
    try checkDerivedResults(&.{
        .{ .sql = "SELECT (SELECT DISTINCT d.v FROM (VALUES (3),(3)) d(v) WHERE d.v=3)", .expected = &.{3} },
        .{ .sql = "SELECT (SELECT DISTINCT d.v FROM (VALUES (1),(1),(2),(2)) d(v) WHERE d.v=r.k) FROM (VALUES (1),(2)) r(k) ORDER BY r.k", .expected = &.{ 1, 2 } },
        .{ .sql = "SELECT coalesce((SELECT DISTINCT d.v FROM (VALUES (3),(3)) d(v) WHERE d.v>3),-1)", .expected = &.{-1} },
        .{ .sql = "SELECT (SELECT DISTINCT d.v FROM (VALUES (1),(1),(2)) d(v) ORDER BY d.v LIMIT 1 OFFSET 1)", .expected = &.{2} },
        .{ .sql = "SELECT (SELECT DISTINCT count(*) FROM (VALUES (1),(1),(2),(2)) d(v) GROUP BY d.v)", .expected = &.{2} },
        .{ .sql = "SELECT k FROM (VALUES (1),(2)) r(k) WHERE EXISTS (SELECT DISTINCT 1/(d.v-d.v) FROM (VALUES (1),(1)) d(v) WHERE d.v=r.k)", .expected = &.{1} },
        .{ .sql = "SELECT k FROM (VALUES (1),(2)) r(k) WHERE EXISTS (SELECT DISTINCT d.v FROM (VALUES (1),(1),(2)) d(v) WHERE d.v=r.k OFFSET 1)", .expected = &.{} },
    });
    var backend: SetTestBackend = .{};
    const a = std.testing.allocator;
    for ([_][]const u8{
        "SELECT (SELECT DISTINCT d.v FROM (VALUES (3),(3),(4)) d(v) WHERE d.v>0)",
        "SELECT (SELECT d.v FROM (VALUES (3),(3)) d(v) WHERE d.v=3)",
    }) |sql| {
        var compiled = try @import("compiler.zig").compile(a, sql, .{});
        defer compiled.deinit();
        try std.testing.expectError(error.SqlCardinalityViolation, @import("runtime.zig").execute(a, backend.backend(), &compiled, &.{}, .{ .page_rows = 1 }));
    }
}

test "SQL derived demand keeps DISTINCT membership keys in the correct outer scope" {
    try checkDerivedResults(&.{
        .{ .sql = "SELECT k FROM (VALUES (1),(2),(3)) r(k) WHERE k IN (SELECT DISTINCT d.v FROM (VALUES (1),(1),(3)) d(v)) ORDER BY k", .expected = &.{ 1, 3 } },
        .{ .sql = "SELECT k FROM (VALUES (1),(2),(3)) r(k) WHERE k NOT IN (SELECT DISTINCT d.v FROM (VALUES (1),(1),(NULL)) d(v))", .expected = &.{} },
        .{ .sql = "SELECT k FROM (VALUES (1),(2),(3)) r(k) WHERE k > ANY (SELECT DISTINCT d.v FROM (VALUES (1),(1)) d(v)) ORDER BY k", .expected = &.{ 2, 3 } },
        .{ .sql = "SELECT k FROM (VALUES (1),(2),(3)) r(k) WHERE k = ANY (SELECT DISTINCT d.v FROM (VALUES (1),(1),(3)) d(v) WHERE d.v=r.k) ORDER BY k", .expected = &.{ 1, 3 } },
        // Only the hidden key refers to the outer scope. No predicate or
        // output reference can tell the planner that it needs an Apply.
        .{ .sql = "SELECT k FROM (VALUES (1),(2)) r(k) WHERE k = ANY (SELECT DISTINCT ON (r.k) d.v FROM (VALUES (2),(2)) d(v))", .expected = &.{2} },
        .{ .sql = "SELECT k FROM (VALUES (1),(2)) r(k) WHERE (k,k) IN (SELECT DISTINCT ON (r.k) d.v,d.w FROM (VALUES (2,2),(2,2)) d(v,w))", .expected = &.{2} },
    });
}

test "SQL derived demand keeps set output separate from correlated lexical inputs" {
    try checkDerivedResults(&.{
        .{ .sql = "SELECT k FROM (VALUES (1,11),(2,12),(3,13)) r(k,z) WHERE k IN (SELECT v FROM (VALUES (1),(2)) s(v) UNION ALL SELECT 3) ORDER BY k", .expected = &.{ 1, 2, 3 } },
        .{ .sql = "SELECT k FROM (VALUES (1),(2),(3)) r(k) WHERE k IN (SELECT v FROM (VALUES (1),(2)) s(v) EXCEPT SELECT 2) ORDER BY k", .expected = &.{1} },
        .{ .sql = "SELECT k FROM (VALUES (1),(2),(3)) r(k) WHERE k IN (SELECT v FROM (VALUES (1),(2)) s(v) INTERSECT SELECT r.k) ORDER BY k", .expected = &.{ 1, 2 } },
        .{ .sql = "SELECT k FROM (VALUES (1),(2),(3)) r(k) WHERE k IN (SELECT k FROM (VALUES (1),(2)) s(k) EXCEPT SELECT r.k) ORDER BY k", .expected = &.{} },
        .{ .sql = "SELECT k FROM (VALUES (1),(2),(3)) r(k) WHERE k NOT IN (SELECT v FROM (VALUES (1),(2)) s(v) UNION ALL SELECT NULL) ORDER BY k", .expected = &.{} },
        .{ .sql = "SELECT k FROM (VALUES (1),(2),(3)) r(k) WHERE k IN (SELECT 8 UNION SELECT r.k) ORDER BY k", .expected = &.{ 1, 2, 3 } },
        .{ .sql = "SELECT k FROM (VALUES (1),(2),(3)) r(k) WHERE k IN (SELECT 1 UNION SELECT r.k + 1) ORDER BY k", .expected = &.{1} },
        .{ .sql = "SELECT k FROM (VALUES (1),(2),(3)) r(k) WHERE k > ALL (SELECT v FROM (VALUES (1),(2)) s(v) UNION SELECT 2) ORDER BY k", .expected = &.{3} },
    });
}

test "SQL derived demand preserves existence after set comparisons grouping and paging" {
    try checkDerivedResults(&.{
        .{ .sql = "SELECT k FROM (VALUES (1),(2),(3)) r(k) WHERE EXISTS (SELECT 1/(v-v) FROM (VALUES (1),(1),(NULL)) s(v) WHERE v<>r.k) ORDER BY k", .expected = &.{ 2, 3 } },
        .{ .sql = "SELECT k FROM (VALUES (1),(2),(3)) r(k) WHERE NOT EXISTS (SELECT 1 FROM (VALUES (1,1),(2,3),(3,NULL)) s(v,w) WHERE s.v=r.k AND s.w<>r.k) ORDER BY k", .expected = &.{ 1, 3 } },
        .{ .sql = "SELECT k FROM (VALUES (1),(2),(3)) r(k) WHERE EXISTS (SELECT 1 FROM (VALUES (1),(3)) s(v) WHERE s.v>r.k-1 AND s.v<r.k+1) ORDER BY k", .expected = &.{ 1, 3 } },
        .{ .sql = "SELECT k FROM (VALUES (1),(2),(3)) r(k) WHERE EXISTS (SELECT r.k FROM (VALUES (1),(3)) s(v) WHERE v=r.k) ORDER BY k", .expected = &.{ 1, 3 } },
        .{ .sql = "SELECT k FROM (VALUES (1),(2),(3)) r(k) WHERE EXISTS (SELECT v FROM (VALUES (1),(2)) s(v) INTERSECT SELECT r.k) ORDER BY k", .expected = &.{ 1, 2 } },
        .{ .sql = "SELECT k FROM (VALUES (1),(2),(3)) r(k) WHERE NOT EXISTS (SELECT r.k EXCEPT SELECT v FROM (VALUES (1),(2)) s(v)) ORDER BY k", .expected = &.{ 1, 2 } },
        .{ .sql = "SELECT k FROM (VALUES (1),(2),(3)) r(k) WHERE EXISTS (SELECT v FROM (VALUES (1),(2)) s(v) UNION ALL SELECT r.k) ORDER BY k", .expected = &.{ 1, 2, 3 } },
        .{ .sql = "SELECT k FROM (VALUES (1),(2),(3)) r(k) WHERE EXISTS (SELECT count(*) FROM (VALUES (1)) s(v) WHERE v=r.k) ORDER BY k", .expected = &.{ 1, 2, 3 } },
        .{ .sql = "SELECT k FROM (VALUES (1),(2),(3)) r(k) WHERE EXISTS (SELECT count(*) FROM (VALUES (1),(1),(2)) s(v) WHERE v=r.k HAVING count(*)>1)", .expected = &.{1} },
        .{ .sql = "SELECT k FROM (VALUES (1),(2),(3)) r(k) WHERE EXISTS (SELECT v FROM (VALUES (1),(1),(2)) s(v) WHERE v=r.k ORDER BY v LIMIT 1 OFFSET 1)", .expected = &.{1} },
        .{ .sql = "SELECT k FROM (VALUES (1),(2),(3)) r(k) WHERE EXISTS (WITH q(v) AS (VALUES (1),(3)) SELECT v FROM q WHERE v=r.k) ORDER BY k", .expected = &.{ 1, 3 } },
        .{ .sql = "SELECT k FROM (VALUES (1),(2),(3)) r(k) WHERE EXISTS (SELECT 1 LIMIT 0)", .expected = &.{} },
        .{ .sql = "SELECT k FROM (VALUES (1),(2),(3)) r(k) WHERE CASE WHEN k=1 THEN true ELSE EXISTS (SELECT v FROM (VALUES (1),(3)) s(v) WHERE v=r.k LIMIT 1) END ORDER BY k", .expected = &.{ 1, 3 } },
        .{ .sql = "SELECT k FROM (VALUES (1),(2),(3)) r(k) WHERE EXISTS (SELECT 1/(v-v) FROM (VALUES (1),(2)) s(v) WHERE v=r.k LIMIT 1) ORDER BY k", .expected = &.{ 1, 2 } },
    });
}

test "SQL set operations preserve multiplicities precedence and output ordering" {
    const runtime = @import("runtime.zig");
    const compiler = @import("compiler.zig");
    const Case = struct { sql: []const u8, expected: []const i64 };
    var backend: SetTestBackend = .{};
    for ([_]Case{
        .{ .sql = "SELECT 1 AS x UNION ALL SELECT 1 UNION ALL SELECT 2 ORDER BY x DESC", .expected = &.{ 2, 1, 1 } },
        .{ .sql = "SELECT 1 AS x UNION SELECT 1 UNION SELECT 2 ORDER BY x", .expected = &.{ 1, 2 } },
        .{ .sql = "SELECT x FROM (SELECT 1 AS x,2 AS unused UNION ALL SELECT 1 AS y,3 AS other) d", .expected = &.{ 1, 1 } },
        .{ .sql = "SELECT x FROM (SELECT 1 AS x,2 AS hidden UNION SELECT 1 AS y,3 AS other) d", .expected = &.{ 1, 1 } },
        .{ .sql = "SELECT x FROM (SELECT 1 AS x,2 AS hidden INTERSECT ALL SELECT 1 AS y,3 AS other) d", .expected = &.{} },
        .{ .sql = "SELECT x FROM (SELECT 1 AS x,2 AS hidden EXCEPT ALL SELECT 1 AS y,3 AS other) d", .expected = &.{1} },
        .{ .sql = "SELECT 1 AS x UNION SELECT 2 INTERSECT SELECT 2 ORDER BY x", .expected = &.{ 1, 2 } },
        .{ .sql = "SELECT 1 AS x UNION ALL SELECT 1 EXCEPT ALL SELECT 1", .expected = &.{1} },
        .{ .sql = "SELECT 1 AS x UNION ALL SELECT 1 EXCEPT SELECT 1", .expected = &.{} },
        .{ .sql = "SELECT 1 AS x UNION ALL SELECT 1 INTERSECT ALL SELECT 1", .expected = &.{ 1, 1 } },
        .{ .sql = "SELECT 1 AS x INTERSECT (SELECT 1 UNION ALL SELECT 1)", .expected = &.{1} },
        .{ .sql = "SELECT x FROM (SELECT 1 AS x UNION ALL SELECT 1) AS l INTERSECT ALL (SELECT 1 UNION ALL SELECT 1)", .expected = &.{ 1, 1 } },
        .{ .sql = "SELECT x FROM (SELECT 1 AS x UNION ALL SELECT 1) AS l INTERSECT (SELECT 1 UNION ALL SELECT 1)", .expected = &.{1} },
        .{ .sql = "SELECT x FROM (SELECT 1 AS x UNION ALL SELECT 1 UNION ALL SELECT 2) AS l EXCEPT ALL (SELECT 1 UNION ALL SELECT 1)", .expected = &.{2} },
        .{ .sql = "SELECT 3 AS x UNION ALL SELECT 1 UNION ALL SELECT 2 ORDER BY x LIMIT 1 OFFSET 1", .expected = &.{2} },
        .{ .sql = "SELECT 1 AS x WHERE TRUE UNION SELECT 2 WHERE FALSE", .expected = &.{1} },
        .{ .sql = "(SELECT 1 AS x UNION SELECT 2 LIMIT 1) UNION SELECT 3 ORDER BY x", .expected = &.{ 1, 3 } },
        .{ .sql = "((SELECT 1 AS x UNION SELECT 2)) EXCEPT SELECT 2", .expected = &.{1} },
    }) |case| {
        var compiled = try compiler.compile(std.testing.allocator, case.sql, .{});
        defer compiled.deinit();
        var result = try runtime.execute(std.testing.allocator, backend.backend(), &compiled, &.{}, .{});
        defer result.deinit();
        try std.testing.expectEqual(case.expected.len, result.output.rows.len);
        for (result.output.rows, case.expected) |row, expected| try std.testing.expectEqual(expected, try std.fmt.parseInt(i64, row[0].string, 10));
    }
}

test {
    _ = @import("set_spill.zig");
}

test "SQL small sets preserve the hash and UNION ALL fast paths without temporary files" {
    const a = std.testing.allocator;
    var fixture: SetTestBackend = .{};
    var manager: @import("spill.zig").Manager = .{ .alloc = a, .io = std.testing.io, .context = &fixture, .checkpoint = SetTestBackend.checkpoint };
    defer manager.deinit();
    var backend = fixture.backend();
    backend.spill_manager = &manager;
    for ([_]struct { sql: []const u8, count: usize }{
        .{ .sql = "SELECT 1 n UNION SELECT 1 UNION SELECT 2", .count = 2 },
        .{ .sql = "SELECT 1 n UNION ALL SELECT 1 UNION ALL SELECT 2", .count = 3 },
        .{ .sql = "SELECT 1 n INTERSECT SELECT 1", .count = 1 },
        .{ .sql = "SELECT 1 n EXCEPT SELECT 2", .count = 1 },
    }) |case| {
        var compiled = try @import("compiler.zig").compile(a, case.sql, .{});
        defer compiled.deinit();
        var result = try @import("runtime.zig").execute(a, backend, &compiled, &.{}, .{});
        defer result.deinit();
        try std.testing.expectEqual(case.count, result.output.rows.len);
    }
    try std.testing.expectEqual(@as(u64, 0), manager.written_bytes);
    try std.testing.expectEqual(@as(usize, 0), manager.files);
}

test "SQL set promotion bounds high cardinality memory without replaying prior output" {
    const Fixture = struct {
        const count = 16384;
        const Cursor = struct {
            offset: usize = 0,
            fn next(raw: *anyopaque, a: Allocator, limit: u32) !catalog.Page {
                const self: *@This() = @ptrCast(@alignCast(raw));
                const length = @min(@as(usize, limit), count - self.offset);
                const rows = try a.alloc(catalog.Row, length);
                for (rows, 0..) |*row, i| {
                    var object: std.json.ObjectMap = .empty;
                    try object.put(a, "n", .{ .integer = @intCast((self.offset + i) / 2) });
                    row.* = .{ .id = "row", .version = 1, .value = .{ .object = object } };
                }
                self.offset += length;
                return .{ .rows = rows, .after = if (self.offset == count) null else "more" };
            }
        };
        inputs: [2]Cursor = .{ .{}, .{} },
        cursors: [2]catalog.Cursor = undefined,
        captures: usize = 0,
        closes: usize = 0,
        fn resolve(_: *anyopaque, _: Allocator, name: @import("ast.zig").Name, _: catalog.Action) !catalog.Table {
            return .{ .id = 1, .physical_name = name.table, .schema_version = 1, .columns = &.{.{ .name = "n", .path = "n", .type = .integer }} };
        }
        fn capture(raw: *anyopaque, _: Allocator, scans: []const catalog.StatementScan) !catalog.StatementRead {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqual(@as(usize, 2), scans.len);
            self.captures += 1;
            for (&self.cursors, &self.inputs) |*cursor, *input| cursor.* = .{ .ptr = input, .next = Cursor.next, .close = undefined };
            return .{ .ptr = self, .cursors = &self.cursors, .close = close };
        }
        fn close(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.closes += 1;
        }
        fn checkpoint(_: *anyopaque) !void {}
    };
    var allocator_state = try @import("allocation_test_support.zig").CheckedAllocator.init();
    defer allocator_state.deinit();
    const a = allocator_state.allocator();
    const Case = struct { sql: []const u8, expected: []const u8, sum: []const u8, maximum: usize, multiplicity: u16 };
    const profile = try std.json.parseFromSlice(struct { format: u8, input_rows: usize, entries: []const Case }, a, @import("parity_fixtures.zig").set_spill_reference, .{});
    defer profile.deinit();
    try std.testing.expectEqual(@as(u8, 1), profile.value.format);
    try std.testing.expectEqual(@as(usize, Fixture.count), profile.value.input_rows);
    try std.testing.expectEqual(@as(usize, 5), profile.value.entries.len);
    for (profile.value.entries) |case| {
        for ([_]bool{ false, true }) |with_sum| {
            for ([_]bool{ false, true }) |with_spill| {
                if (!with_spill and with_sum) continue;
                var fixture: Fixture = .{};
                var quota: @import("memory_budget.zig") = .{ .backing = a, .limit = 2 * 1024 * 1024 };
                defer std.debug.assert(quota.live == 0);
                var manager: @import("spill.zig").Manager = .{ .alloc = quota.allocator(), .io = std.testing.io, .context = &fixture, .checkpoint = Fixture.checkpoint };
                defer manager.deinit();
                const backend: catalog.Backend = .{ .ptr = &fixture, .spill_manager = if (with_spill) &manager else null, .vtable = &.{ .resolve = Fixture.resolve, .scan = SetTestBackend.scan, .mutate = SetTestBackend.mutate, .checkpoint = Fixture.checkpoint, .open_statement = Fixture.capture } };
                const sql = try std.fmt.allocPrint(a, "SELECT {s} FROM ({s}) q", .{ if (with_sum) "count(*),sum(n)" else "count(*)", case.sql });
                defer a.free(sql);
                var compiled = try @import("compiler.zig").compile(a, sql, .{});
                defer compiled.deinit();
                const start = std.Io.Clock.now(.awake, std.testing.io).nanoseconds;
                var result = @import("runtime.zig").execute(quota.allocator(), backend, &compiled, &.{}, .{ .retained_bytes = 2 * 1024 * 1024, .scan_rows = 65536 }) catch |err| {
                    if (!with_spill and (err == error.SqlProgramLimitExceeded or err == error.SqlWorkingMemoryLimitExceeded)) {
                        std.debug.print("SQL set no-spill baseline exceeded 2 MiB: {s}\n", .{case.sql});
                        continue;
                    }
                    std.debug.print("SQL set load failure: {s} peak={} spilled={} consumed={}/{}\n", .{ case.sql, quota.peak, manager.written_bytes, fixture.inputs[0].offset, fixture.inputs[1].offset });
                    return err;
                };
                defer result.deinit();
                try std.testing.expectEqualStrings(case.expected, result.output.rows[0][0].string);
                if (with_sum) try std.testing.expectEqualStrings(case.sum, result.output.rows[0][1].string);
                try std.testing.expectEqual(@as(usize, 1), fixture.captures);
                try std.testing.expectEqual(@as(usize, 1), fixture.closes);
                try std.testing.expectEqual(with_spill, manager.written_bytes > 0);
                try std.testing.expect(quota.peak <= 2 * 1024 * 1024);
                try std.testing.expectEqual(@as(usize, 0), manager.files);
                try std.testing.expectEqual(@as(u64, 0), manager.live_bytes);
                std.debug.print("SQL bounded set: spill={} input_rows=32768 output_rows={s} peak_memory={} spill_written={} elapsed_ns={}\n", .{ with_spill, case.expected, quota.peak, manager.written_bytes, std.Io.Clock.now(.awake, std.testing.io).nanoseconds - start });
            }
        }
        const Observer = struct {
            counts: [8192]u16 = @splat(0),
            fn append(raw: *anyopaque, values: []const Datum) !void {
                const self: *@This() = @ptrCast(@alignCast(raw));
                try std.testing.expectEqual(@as(usize, 1), values.len);
                try std.testing.expect(!values[0].sql_null);
                try std.testing.expect(values[0].value == .integer);
                const n = std.math.cast(usize, values[0].value.integer) orelse return error.UnexpectedSetValue;
                try std.testing.expect(n < self.counts.len);
                self.counts[n] = std.math.add(u16, self.counts[n], 1) catch return error.UnexpectedSetMultiplicity;
            }
        };
        var observer: Observer = .{};
        var fixture: Fixture = .{};
        var quota: @import("memory_budget.zig") = .{ .backing = a, .limit = 2 * 1024 * 1024 };
        defer std.debug.assert(quota.live == 0);
        var manager: @import("spill.zig").Manager = .{ .alloc = quota.allocator(), .io = std.testing.io, .context = &fixture, .checkpoint = Fixture.checkpoint };
        defer manager.deinit();
        const backend: catalog.Backend = .{ .ptr = &fixture, .spill_manager = &manager, .vtable = &.{ .resolve = Fixture.resolve, .scan = SetTestBackend.scan, .mutate = SetTestBackend.mutate, .checkpoint = Fixture.checkpoint, .open_statement = Fixture.capture } };
        var compiled = try @import("compiler.zig").compile(a, case.sql, .{});
        defer compiled.deinit();
        var arena = std.heap.ArenaAllocator.init(quota.allocator());
        defer arena.deinit();
        const bound = try @import("describe.zig").bind(arena.allocator(), backend, &compiled, &.{});
        const context: @import("runtime.zig").Context = .{ .alloc = quota.allocator(), .arena = arena.allocator(), .backend = backend, .binding = bound, .parameters = &.{}, .spill = &manager, .limits = .{ .retained_bytes = 2 * 1024 * 1024, .scan_rows = 65536, .result_rows = 65536 } };
        try context.selectInto(compiled.statement.select, .{ .ptr = &observer, .append = Observer.append });
        for (observer.counts, 0..) |count, n| try std.testing.expectEqual(if (n <= case.maximum) case.multiplicity else @as(u16, 0), count);
        try std.testing.expectEqual(@as(usize, 1), fixture.captures);
        try std.testing.expectEqual(@as(usize, 1), fixture.closes);
        try std.testing.expect(manager.written_bytes > 0);
        try std.testing.expectEqual(@as(usize, 0), manager.files);
        try std.testing.expectEqual(@as(u64, 0), manager.live_bytes);
    }
}

test "SQL set inference respects pairwise and derived type boundaries" {
    const runtime = @import("runtime.zig");
    const compiler = @import("compiler.zig");
    var backend: SetTestBackend = .{};
    for ([_][]const u8{
        "SELECT $1 AS x UNION SELECT 1",
        "SELECT 1 AS x UNION SELECT $1",
        "(SELECT $1 AS x) UNION SELECT 1",
        "(SELECT $1 AS x LIMIT 1) UNION SELECT 1",
        "SELECT COALESCE($1::bigint, NULL) AS x UNION SELECT 1",
        "SELECT NULL::bigint AS x UNION SELECT NULL UNION SELECT $1 UNION SELECT 1",
        "WITH n AS (SELECT NULL::bigint AS x) SELECT COALESCE(n.x,$1) AS x FROM n UNION SELECT 1",
    }) |sql| {
        var compiled = try compiler.compile(std.testing.allocator, sql, .{});
        defer compiled.deinit();
        var result = try runtime.execute(std.testing.allocator, backend.backend(), &compiled, &.{.{ .integer = 1 }}, .{});
        defer result.deinit();
        try std.testing.expectEqual(@import("ast.zig").ColumnType.integer, result.output.columns[0].type);
    }
    var numeric_query = try compiler.compile(std.testing.allocator, "SELECT CASE WHEN TRUE THEN SUM($1::bigint) ELSE 0 END AS x UNION SELECT 1", .{});
    defer numeric_query.deinit();
    var numeric_result = try runtime.execute(std.testing.allocator, backend.backend(), &numeric_query, &.{.{ .integer = 1 }}, .{});
    defer numeric_result.deinit();
    try std.testing.expectEqual(@import("ast.zig").ColumnType.number, numeric_result.output.columns[0].type);
    try std.testing.expectEqual(@as(?@import("array/value.zig").ElementType, .numeric), numeric_result.output.columns[0].element_type);
    var predicate_query = try compiler.compile(std.testing.allocator, "SELECT $1 AS x WHERE $1=1 UNION ALL SELECT 1.5", .{});
    defer predicate_query.deinit();
    var predicate_result = try runtime.execute(std.testing.allocator, backend.backend(), &predicate_query, &.{.{ .integer = 1 }}, .{});
    defer predicate_result.deinit();
    try std.testing.expectEqual(@as(usize, 2), predicate_result.output.rows.len);
    try std.testing.expectEqual(@import("ast.zig").ColumnType.number, predicate_result.output.columns[0].type);
    for ([_][]const u8{ "SELECT $1 AS x UNION SELECT 1 UNION SELECT 1.5", "SELECT 1.5 AS x UNION SELECT 1 UNION SELECT $1" }, 0..) |sql, index| {
        var compiled = try compiler.compile(std.testing.allocator, sql, .{});
        defer compiled.deinit();
        var result = try runtime.execute(std.testing.allocator, backend.backend(), &compiled, &.{if (index == 0) .{ .integer = 2 } else .{ .float = 2.5 }}, .{});
        defer result.deinit();
        try std.testing.expectEqual(@import("ast.zig").ColumnType.number, result.output.columns[0].type);
        try std.testing.expectEqual(@as(usize, 3), result.output.rows.len);
    }
}

test "SQL sets distinguish typed JSON null and SQL NULL and release every allocation" {
    const runtime = @import("runtime.zig");
    const compiler = @import("compiler.zig");
    const Fixture = struct {
        fn run(alloc: Allocator) !void {
            var backend: SetTestBackend = .{};
            var compiled = try compiler.compile(alloc, "SELECT CAST('null' AS JSON) AS x UNION SELECT NULL UNION SELECT CAST('null' AS JSON)", .{});
            defer compiled.deinit();
            var result = try runtime.execute(alloc, backend.backend(), &compiled, &.{}, .{});
            defer result.deinit();
            try std.testing.expectEqual(@as(usize, 2), result.output.rows.len);
            try std.testing.expect(!result.output.sql_nulls.?[0][0]);
            try std.testing.expect(result.output.sql_nulls.?[1][0]);
        }
    };
    try Fixture.run(std.testing.allocator);
    // SafeAllocator can grow the last bucket allocation depending on prior
    // tests. Force allocate/copy growth so every OOM run visits the same sites,
    // while retaining the backing allocator's leak and ownership checks.
    var no_resize = std.testing.FailingAllocator.init(std.testing.allocator, .{ .resize_fail_index = 0 });
    try std.testing.checkAllAllocationFailures(no_resize.allocator(), Fixture.run, .{});
}

test "SQL set admission rejects incompatible shapes and enforces the shared memory budget" {
    const runtime = @import("runtime.zig");
    const compiler = @import("compiler.zig");
    var backend: SetTestBackend = .{};
    for ([_][]const u8{
        "SELECT 1 UNION SELECT TRUE",
        "SELECT 1 UNION SELECT 1, 2",
        "SELECT NULL UNION SELECT NULL UNION SELECT 1",
        "SELECT '1'::text UNION SELECT 1",
        "SELECT ARRAY[1]::int4[] UNION SELECT 1",
        "SELECT x FROM (SELECT NULL x) q UNION SELECT 1",
    }) |sql| {
        var compiled = try compiler.compile(std.testing.allocator, sql, .{});
        defer compiled.deinit();
        const expected = if (std.mem.eql(u8, sql, "SELECT 1 UNION SELECT 1, 2")) error.SqlSetColumnCountMismatch else error.SqlSetTypeMismatch;
        try std.testing.expectError(expected, runtime.execute(std.testing.allocator, backend.backend(), &compiled, &.{}, .{}));
    }
    for ([_][]const u8{
        "SELECT ARRAY[1]::int4[] UNION SELECT ARRAY[TRUE]::boolean[]",
        "SELECT ARRAY[1]::int4[] UNION SELECT ARRAY['1']::text[]",
    }) |sql| {
        var incompatible = try compiler.compile(std.testing.allocator, sql, .{});
        defer incompatible.deinit();
        try std.testing.expectError(error.SqlCannotCoerce, runtime.execute(std.testing.allocator, backend.backend(), &incompatible, &.{}, .{}));
    }
    var compiled = try compiler.compile(std.testing.allocator, "SELECT 'long retained payload' AS x UNION SELECT 'another retained payload'", .{});
    defer compiled.deinit();
    try std.testing.expectError(error.SqlWorkingMemoryLimitExceeded, runtime.execute(std.testing.allocator, backend.backend(), &compiled, &.{}, .{ .retained_bytes = 1024 }));
    backend = .{ .cancel_after = 12 };
    try std.testing.expectError(error.Canceled, runtime.execute(std.testing.allocator, backend.backend(), &compiled, &.{}, .{}));
}

fn Engine(comptime Context: type) type {
    return struct {
        const Self = @This();
        context: Context,
        // Only managed inputs require the smaller decoded-page budget and
        // streaming probe strategy. Ordinary encrypted runs can partition.
        managed_plaintext: bool = false,
        managed_sources: bool = false,
        // Runtime filters disclose build-side membership to the target
        // provider. This is distinct from pushing explicit public literals.
        allow_runtime_filters: bool = true,
        cursors: []const catalog.Cursor,
        ordered_scan: ?usize = null,
        visited: usize = 0,
        expanded_rows: usize = 0,
        work: usize = 0,
        cache_arena: std.heap.ArenaAllocator,
        ordered_effects: ?@import("statement_effects.zig").Effects = null,
        planning_budget: @import("memory_budget.zig") = undefined,
        planning_arena: ?std.heap.ArenaAllocator = null,
        static_rows: std.AutoHashMapUnmanaged(*const binding.Node, *Replay) = .empty,
        static_hashes: std.AutoHashMapUnmanaged(*const binding.Node, *operators.HashJoin) = .empty,
        static_memberships: std.AutoHashMapUnmanaged(*const binding.Node, *operators.TupleMembership) = .empty,
        recursions: [32]?*Recursion = @splat(null),
        recursion_scopes: [32]?usize = @splat(null),
        outer_values: [32]?[]const Datum = @splat(null),
        outer_replays: [32]std.AutoHashMapUnmanaged(*const binding.Node, *Replay) = @splat(.empty),

        const Recursion = struct {
            node: *const binding.Node,
            worklist: Worklist,
            scratch: std.heap.ArenaAllocator,
            iterator: ?*Iterator = null,
            phase: enum { seed, step } = .seed,
            advancing: bool = false,
            failure: ?anyerror = null,

            fn stop(self: *Recursion) void {
                const iterator = self.iterator;
                self.iterator = null;
                if (iterator) |owned| owned.deinit();
            }

            fn advance(self: *Recursion, engine: *Self, index: usize) anyerror!void {
                const plan = self.node.operation.recursive;
                while (index >= self.worklist.rows.items.len and !self.worklist.complete) {
                    try engine.checkpoint();
                    if (self.iterator == null) {
                        self.iterator = if (self.phase == .seed)
                            try Iterator.create(engine, plan.seed)
                        else
                            try Iterator.createRecursive(engine, plan.step, plan.id);
                        self.iterator.?.markPrefixProducer();
                    }
                    if (!self.scratch.reset(.{ .retain_with_limit = 16 * 1024 })) return error.OutOfMemory;
                    const a = self.scratch.allocator();
                    if (try self.iterator.?.nextDemand(a, 1)) |values| {
                        const normalized = try normalize(a, self.node.columns, values);
                        try self.worklist.append(engine, normalized, engine.context.limits.scan_rows);
                        continue;
                    }
                    self.stop();
                    // Freeze each complete delta before opening its recursive
                    // step. Newly yielded rows cannot feed that same step.
                    self.worklist.begin = if (self.phase == .seed) 0 else self.worklist.end;
                    self.worklist.end = self.worklist.rows.items.len;
                    self.phase = .step;
                    self.worklist.complete = self.worklist.begin == self.worklist.end;
                }
            }
        };

        pub fn checkpoint(self: *Self) !void {
            try self.context.checkpoint();
            self.work += 1;
            if (self.work > self.context.limits.scan_rows *| 64) return error.SqlProgramLimitExceeded;
        }

        pub fn deinit(self: *Self) void {
            // Suspended recursive steps can retain cached replay readers.
            for (0..self.recursions.len) |id| if (self.recursions[id]) |state| state.stop();
            // Lazy producers can retain readers of other cached inputs. Join
            // every producer before destroying any of those shared owners.
            var producers = self.static_rows.valueIterator();
            while (producers.next()) |replay| replay.*.closeProducer();
            for (0..self.outer_replays.len) |id| self.closeOuterProducers(id);
            for (0..self.outer_replays.len) |id| {
                self.clearOuter(id);
                self.outer_replays[id].deinit(self.context.alloc);
            }
            for (0..self.recursions.len) |id| self.closeRecursion(id);
            var hashes = self.static_hashes.valueIterator();
            while (hashes.next()) |join| join.*.deinit();
            var memberships = self.static_memberships.valueIterator();
            while (memberships.next()) |index| index.*.deinit();
            var rows = self.static_rows.valueIterator();
            while (rows.next()) |replay| replay.*.deinit();
            self.cache_arena.deinit();
            if (self.planning_arena) |*arena| {
                arena.deinit();
                std.debug.assert(self.planning_budget.live == 0);
            }
        }

        fn closeOuterProducers(self: *Self, id: usize) void {
            var entries = self.outer_replays[id].valueIterator();
            while (entries.next()) |replay| replay.*.closeProducer();
        }

        fn clearOuter(self: *Self, id: usize) void {
            // Stop recursive steps first so they release replay readers, but
            // retain worklist rows until every scoped consumer has closed.
            for (self.recursion_scopes, 0..) |scope, recursion_id| if (scope == id) {
                if (self.recursions[recursion_id]) |state| state.stop();
            };
            // Scoped materializations can borrow one another. Retire every
            // producer before freeing any replay or its captured outer values.
            self.closeOuterProducers(id);
            for (self.recursion_scopes, 0..) |scope, recursion_id| if (scope == id) self.closeRecursion(recursion_id);
            var entries = self.outer_replays[id].valueIterator();
            while (entries.next()) |replay| replay.*.deinit();
            self.outer_replays[id].clearRetainingCapacity();
            self.outer_values[id] = null;
        }

        fn closeRecursion(self: *Self, id: usize) void {
            if (self.recursions[id]) |state| {
                // Relinquish ownership before nested iterator cleanup can
                // retire another lexical scope or revisit this slot.
                self.recursions[id] = null;
                self.recursion_scopes[id] = null;
                state.stop();
                state.worklist.deinit();
                state.scratch.deinit();
                self.context.alloc.destroy(state);
            }
        }

        fn prefixRows(self: *Self, node: *const binding.Node) anyerror!*Replay {
            const mask = outerMask(node);
            const outer_id: usize = if (mask != 0) 31 - @clz(mask) else 0;
            const cache = if (mask != 0) &self.outer_replays[outer_id] else &self.static_rows;
            if (cache.get(node)) |rows| return rows;
            const memory_bytes = if (self.context.spill != null) self.context.limits.retained_bytes / 16 else self.context.limits.retained_bytes;
            const replay = try Replay.create(self.context.alloc, node.columns.len, memory_bytes, self.context.spill);
            errdefer replay.deinit();
            const plan = if (mask == 0 and WeightedReader.Plan.replayOrderSafe(node, 0)) blk: {
                const request = try WeightedReader.Plan.replayRequest(self.context.arena, node);
                break :blk try WeightedReader.Plan.init(self.context.arena, node, &.{request}, self.cursors);
            } else null;
            if (plan != null and WeightedReader.hasProducer(self, plan.?)) {
                const producer = try self.context.alloc.create(WeightedReplayProducer);
                errdefer self.context.alloc.destroy(producer);
                producer.* = .{ .alloc = self.context.alloc, .reader = try WeightedReader.create(self, plan.?), .node = node, .arena = .init(self.context.alloc) };
                errdefer {
                    producer.reader.deinit();
                    producer.arena.deinit();
                }
                try replay.attachProducer(.{ .ptr = producer, .pull_weighted = WeightedReplayProducer.pull, .close = WeightedReplayProducer.close }, self.context.limits.scan_rows);
            } else {
                const iterator = try Iterator.createContext(self, node, null, mask != 0);
                iterator.markPrefixProducer();
                // attachProducer transfers iterator ownership only on success.
                replay.attachProducer(.{ .ptr = iterator, .pull = prefixPull, .close = prefixClose }, self.context.limits.scan_rows) catch |err| {
                    iterator.deinit();
                    return err;
                };
            }
            try cache.put(if (mask != 0) self.context.alloc else self.cache_arena.allocator(), node, replay);
            return replay;
        }
        fn prefixPull(raw: *anyopaque, a: Allocator) anyerror!?[]const Datum {
            const iterator: *Iterator = @ptrCast(@alignCast(raw));
            // Projection demand is one row; physical cursors retain their
            // existing page admission and are never reopened for a reader.
            return iterator.nextDemand(a, 1);
        }
        fn prefixClose(raw: *anyopaque) void {
            const iterator: *Iterator = @ptrCast(@alignCast(raw));
            iterator.deinit();
        }

        fn recursive(self: *Self, node: *const binding.Node, index: usize) anyerror!*Worklist {
            const plan = node.operation.recursive;
            const state = self.recursions[plan.id] orelse blk: {
                const created = try self.context.alloc.create(Recursion);
                created.* = .{ .node = node, .worklist = .init(self.context.alloc, plan.all), .scratch = .init(self.context.alloc) };
                self.recursions[plan.id] = created;
                const mask = outerMask(node);
                self.recursion_scopes[plan.id] = if (mask != 0) 31 - @clz(mask) else null;
                break :blk created;
            };
            if (index < state.worklist.rows.items.len or state.worklist.complete) return &state.worklist;
            if (state.failure) |err| return err;
            if (state.advancing) return error.UnsupportedSqlShape;
            state.advancing = true;
            defer state.advancing = false;
            state.advance(self, index) catch |err| {
                state.failure = err;
                state.stop();
                return err;
            };
            return &state.worklist;
        }

        fn normalize(alloc: Allocator, columns: []const binding.Column, values: []const Datum) ![]const Datum {
            if (columns.len != values.len) return error.SqlTypeMismatch;
            const result = try alloc.alloc(Datum, values.len);
            for (values, columns, result) |value, column, *out| out.* = try describe.coerceDatumTyped(alloc, value, scalar.columnType(column));
            return result;
        }

        fn estimate(self: *Self, node: *const binding.Node) ?u64 {
            return switch (node.operation) {
                .scan => |scan| blk: {
                    const cursor = self.cursors[scan.index];
                    const estimate_rows = cursor.estimated_filtered_rows orelse cursor.estimated_rows orelse
                        if (cursor.estimated_bytes) |bytes| bytes / @max(@as(u64, 16), @as(u64, @intCast(node.columns.len)) * 8) else null;
                    if (cursor.row_upper_bound) |cap| break :blk @min(cap, estimate_rows orelse cap);
                    break :blk estimate_rows;
                },
                .singleton => 1,
                .literal_rows => |rows| rows.len,
                .values => |arms| total: {
                    var rows: u64 = 0;
                    for (arms) |arm| rows = std.math.add(u64, rows, self.estimate(arm) orelse break :total null) catch break :total null;
                    break :total rows;
                },
                .prepared_rows => if (self.context.returning_cursor) |cursor| cursor.count() else self.context.returning_rows.len,
                .query => |query| blk: {
                    const source = if (self.estimate(query.source)) |rows| (if (query.binding.scalars.predicate) |predicate| binding.JoinPlanning.filteredRows(rows, predicate) else rows) else null;
                    if (query.statement.limit) |limit| {
                        const count = query.statement.capRows(self.context.count(limit, std.math.maxInt(usize)) catch break :blk source);
                        break :blk if (source) |rows| @min(rows, count) else count;
                    }
                    break :blk source;
                },
                .materialized_ref => |source| self.estimate(source),
                .join => |join| join.estimated_rows,
                else => null,
            };
        }
        fn publicLineage(self: *Self, node: *const binding.Node, position: usize) ?binding.ScanColumn {
            if (position >= node.columns.len or node.columns[position].private_sources != 0 or node.private_rows != 0) return null;
            const lineage = binding.scanColumn(node, position) orelse return null;
            // Independently check the physical field before using source
            // statistics or negotiating a filter, including rebuilt plans.
            if (self.managed_sources) {
                const relation = self.context.binding.relation orelse return null;
                if (lineage.scan_index >= relation.scans.len) return null;
                const table = relation.scans[lineage.scan_index].table;
                if (lineage.position < table.columns.len and table.isManagedPrivateColumn(table.columns[lineage.position])) return null;
            }
            return lineage;
        }
        fn columnStatistics(self: *Self, node: *const binding.Node, position: usize) ?catalog.ColumnStatistics {
            const lineage = self.publicLineage(node, position) orelse return null;
            for (self.cursors[lineage.scan_index].column_statistics) |statistics| if (std.mem.eql(u8, statistics.name, lineage.name)) return statistics;
            if (std.mem.eql(u8, lineage.name, "_id")) return .{ .name = lineage.name, .unique = true };
            return null;
        }
        fn estimateBytes(self: *Self, node: *const binding.Node) ?u64 {
            if (node.operation == .query) return self.buildInput(node).input.payload;
            const row_count = self.estimate(node) orelse return null;
            return row_count *| self.rowWidth(node, self.protectionFor(node));
        }
        fn rowWidth(self: *Self, node: *const binding.Node, protection: costs.Protection) u64 {
            var width: u64 = 0;
            var private_bytes: u64 = 0;
            const demand = node.retainedDemand();
            for (node.columns, 0..) |column, i| {
                if (demand) |required| if (!required[i]) continue;
                const statistics = self.columnStatistics(node, i);
                const bytes: u64 = if (statistics != null and statistics.?.average_bytes != null) statistics.?.average_bytes.? else switch (column.type) {
                    .boolean => @as(u64, 1),
                    .integer, .datetime => 8,
                    .number => if (column.element_type == .numeric) @as(u64, 16) else 8,
                    .string => 32,
                    else => 64,
                };
                width +|= bytes;
                if (column.private_sources != 0) private_bytes +|= bytes;
            }
            // Cost the private value and authenticated transport, using only
            // types and demand. The allocator enforces actual live bytes.
            width +|= protection.transientBytes(private_bytes);
            return @max(8, width);
        }
        fn protectionFor(self: *Self, node: *const binding.Node) costs.Protection {
            if (node.operation != .scan) {
                // A computed value retains private bytes but carries no
                // additional authenticated frame after the physical scan.
                var private_cells: u64 = 0;
                const demand = node.retainedDemand();
                for (node.columns, 0..) |column, i| {
                    if (demand) |required| if (!required[i]) continue;
                    if (column.private_sources != 0) private_cells += 1;
                }
                return .{ .managed = private_cells != 0 or node.private_rows != 0, .private_cells = private_cells };
            }
            const relation = self.context.binding.relation orelse return .{};
            return scanProtection(node, relation.scans);
        }
        fn hashBudget(self: *Self, shared: bool) usize {
            const retained = self.context.limits.retained_bytes;
            if (self.managed_plaintext) {
                const available = @import("memory_budget.zig").headroom(self.context.alloc) orelse retained;
                return @min(available / 4, retained / 4, 4 * 1024 * 1024);
            }
            if (!shared and self.context.spill != null) return retained - retained / 4;
            return retained;
        }
        fn scratchCost(self: *Self) ?costs.ProtectedSpill {
            return if (self.context.spill != null) @import("spill.zig").protected_cost else null;
        }
        const BuildEstimate = struct {
            width: u64,
            input: costs.BuildInput,
        };
        fn buildInput(self: *Self, node: *const binding.Node) BuildEstimate {
            if (node.operation == .query) {
                // Use the originating scan's demand and hard bound only for
                // identity frames. USING and NATURAL can also introduce a
                // proven one-to-one projection above a physical join.
                const query = node.operation.query;
                const source = if (query.elidable_projection) query.source else binding.rowPreservingSource(node);
                if (source) |origin| {
                    var child = self.buildInput(origin);
                    child.width = @max(child.width, self.rowWidth(node, .{}));
                    if (child.input.rows) |rows| child.input.payload = rows *| child.width;
                    return child;
                }
            }
            if (node.operation == .join) {
                const join = node.operation.join;
                if (join.membership == null and !join.correlation) {
                    const left = self.buildInput(join.left);
                    const right = self.buildInput(join.right);
                    // Account for each alias's frame size and actual column
                    // demand once, even after logical output permutation.
                    const width = left.width +| right.width;
                    const upper = binding.JoinPlanning.pairBound(join.kind, left.input.upper, right.input.upper);
                    const estimate_rows = binding.JoinPlanning.nestedRows(join, left.input.rows, right.input.rows);
                    const rows = if (upper) |cap| @min(cap, estimate_rows orelse cap) else estimate_rows;
                    return .{ .width = width, .input = .{
                        .rows = rows,
                        .upper = upper,
                        .payload = if (rows) |count| count *| width else null,
                        .protection = .{
                            .managed = left.input.protection.managed or right.input.protection.managed,
                            .private_cells = left.input.protection.private_cells +| right.input.protection.private_cells,
                        },
                    } };
                }
            }
            const protection = self.protectionFor(node);
            const width = self.rowWidth(node, protection);
            const rows = self.estimate(node);
            return .{ .width = width, .input = .{
                .rows = rows,
                .upper = switch (node.operation) {
                    .scan => |scan| self.cursors[scan.index].row_upper_bound,
                    .singleton, .outer_ref => 1,
                    .literal_rows => |values| values.len,
                    else => null,
                },
                .payload = if (rows) |count| count *| width else null,
                .protection = protection,
            } };
        }
        fn probeColumns(self: *Self, node: *const binding.Node, programs: []const scalar.Program, columns: []@import("dynamic_filter.zig").Column) ?usize {
            if (!self.allow_runtime_filters or programs.len == 0 or columns.len != programs.len) return null;
            var scan_index: ?usize = null;
            for (programs, columns) |program, *column| {
                if (program.instructions.len != 1 or program.root != 0 or program.instructions[0].operation != .column) return null;
                const instruction = program.instructions[0];
                const lineage = self.publicLineage(node, instruction.operation.column) orelse return null;
                if (scan_index != null and scan_index.? != lineage.scan_index) return null;
                scan_index = lineage.scan_index;
                const kind = instruction.type.kind orelse return null;
                switch (kind) {
                    .integer, .number, .string, .boolean => {},
                    else => return null,
                }
                column.* = .{ .name = lineage.name, .type = kind, .element_type = instruction.type.element_type };
            }
            return scan_index;
        }
        fn exactProbe(self: *Self, node: *const binding.Node, keys_: []const scalar.Program) !bool {
            if (keys_.len > 64) return false;
            var columns: [64]@import("dynamic_filter.zig").Column = undefined;
            const index = self.probeColumns(node, keys_, columns[0..keys_.len]) orelse return false;
            const cursor = self.cursors[index];
            const wants = cursor.wants_exact_filter orelse return false;
            if (cursor.set_dynamic_filter == null) return false;
            return wants(cursor.ptr, columns[0..keys_.len]);
        }
        fn hasOrderedEffects(self: *Self, node: *const binding.Node) !bool {
            if (self.ordered_effects == null) self.ordered_effects = .{ .a = self.cache_arena.allocator(), .ordered_only = true };
            return self.ordered_effects.?.node(node, 0);
        }
        fn preferLeftBuild(self: *Self, join: @FieldType(@FieldType(binding.Node, "operation"), "join")) !bool {
            const left = join.left;
            const right = join.right;
            // Keep an ordered producer on the probe side. Eagerly building
            // it would consume future sequence/default effects before an
            // enclosing mutation or RETURNING expression can fail.
            const left_ordered = try self.hasOrderedEffects(left);
            const right_ordered = try self.hasOrderedEffects(right);
            if (left_ordered != right_ordered) return right_ordered;
            // A native exact probe avoids opening source pages altogether.
            // Preserve that access path before comparing scan/build sizes;
            // scan-only estimates do not price index seeks or covering payloads.
            const paired = binding.JoinPlanning.hasPairedHashKey(join);
            const left_probe = paired and join.kind != .left and join.kind != .full and try self.exactProbe(left, join.left_keys);
            const right_probe = paired and join.kind != .right and join.kind != .full and try self.exactProbe(right, join.right_keys);
            if (left_probe != right_probe) return right_probe;
            if (self.managed_sources) {
                const lhs = self.buildInput(left).input;
                const rhs = self.buildInput(right).input;
                if (lhs.preferLeft(rhs, self.hashBudget(false), self.scratchCost())) |choice| return choice;
            }
            if (self.estimate(left)) |l| {
                if (self.estimate(right)) |r| {
                    const left_bytes = (self.estimateBytes(left) orelse l *| @as(u64, @intCast(@max(16, left.columns.len * 16)))) +| l *| 32;
                    const right_bytes = (self.estimateBytes(right) orelse r *| @as(u64, @intCast(@max(16, right.columns.len * 16)))) +| r *| 32;
                    return left_bytes < right_bytes;
                }
                // A compiler-owned singleton/constant frame is a bounded
                // build even when a physical source has no row estimate.
                // Building the unknown side would eagerly consume the entire
                // source before a scalar/EXISTS/LIMIT consumer can stop it.
                if (l <= 1) return true;
            }
            // Compressed source bytes are a secondary estimate, used only when
            // neither side provides snapshot-local cardinality information.
            if (left.operation == .scan and right.operation == .scan) {
                const l = self.cursors[left.operation.scan.index].estimated_bytes orelse return false;
                const r = self.cursors[right.operation.scan.index].estimated_bytes orelse return false;
                return l < r;
            }
            return false;
        }

        const Iterator = struct {
            profile_id: ?usize = null,
            profile_depth: usize = 0,
            engine: *Self,
            node: *const binding.Node,
            arena: std.heap.ArenaAllocator,
            scratch: std.heap.ArenaAllocator,
            filter_arena: std.heap.ArenaAllocator,
            projection_arena: std.heap.ArenaAllocator,
            left: ?*Iterator = null,
            right: ?*Iterator = null,
            page: ?catalog.Page = null,
            column_page: ?catalog.ColumnPage = null,
            page_index: usize = 0,
            pages: usize = 0,
            eof: bool = false,
            emitted: bool = false,
            remote_join: ?catalog.RelationCursor = null,
            hash_join: ?*operators.HashJoin = null,
            membership_index: ?*operators.TupleMembership = null,
            borrowed_membership: bool = false,
            partition_join: ?*@import("partition_join.zig").Join = null,
            join_view: ?@import("parallel_output.zig").Pipe.View = null,
            probe: ?operators.HashJoin.Probe = null,
            scalar_row: @import("execution_batch.zig").ScalarRow = .{},
            probe_arena: std.heap.ArenaAllocator,
            probe_payload: @import("execution_batch.zig").Batch = .{ .rows = &.{} },
            probe_batch: []operators.HashJoin.Probe = &.{},
            probe_index: usize = 0,
            probe_errors: []?anyerror = &.{},
            probe_input_error: ?anyerror = null,
            probe_source_exhausted: bool = false,
            scan_filter: ?*@import("dynamic_filter.zig").Filter = null,
            scan_filter_cursor: ?usize = null,
            managed_probe: ?catalog.ManagedProbe = null,
            left_values: ?[]const Datum = null,
            left_matched: bool = false,
            unmatched_index: usize = 0,
            output_index: usize = 0,
            result_cursor: ?*@import("result_cursor.zig").Cursor = null,
            prepared_reader: ?*@import("result_cursor.zig").Cursor.ReplayReader = null,
            query_fields: ?[]const []const u8 = null,
            query_plan: ?QueryPlan = null,
            query_skip: usize = 0,
            query_remaining: usize = 0,
            query_buffer: []const []const Datum = &.{},
            query_buffer_index: usize = 0,
            unnest_values: ?[]const Datum = null,
            armor_headers: ?@import("pgcrypto_armor.zig").HeaderIterator = null,
            unnest_index: usize = 0,
            unnest_count: usize = 0,
            set_entries: std.ArrayList(SetEntry) = .empty,
            set_heads: std.AutoHashMapUnmanaged(u64, usize) = .empty,
            set_ready: bool = false,
            set_external: ?*@import("set_spill.zig").State = null,
            set_external_ready: bool = false,
            values_leaves: []const *const binding.Node = &.{},
            values_leaf_index: usize = 0,
            values_leaf: ?*Iterator = null,
            values_leaf_coerce: bool = false,
            recursive_id: ?usize = null,
            apply_mode: bool = false,
            batch_demand: ?usize = null,
            prefix_producer: bool = false,
            cached_reader: ?*Replay.Reader = null,
            borrowed_hash: bool = false,
            flipped_join: bool = false,
            // A bounded build-side cost sample is replayed before advancing
            // its producer again. Native pages stay borrowed and valid.
            sampled: ?@import("execution_batch.zig").Batch = null,
            sampled_index: usize = 0,
            sample_arena: ?std.heap.ArenaAllocator = null,

            const QueryMap = struct { ordinals: []const usize, types: []const scalar.Type };
            const QueryPlan = struct { input: QueryMap, outputs: QueryMap, forward: ?QueryMap };
            const SetEntry = struct { values: []const Datum, count: usize, next: ?usize };

            fn markPrefixProducer(self: *Iterator) void {
                self.prefix_producer = true;
                if (self.left) |left| left.markPrefixProducer();
                if (self.right) |right| right.markPrefixProducer();
            }

            fn create(engine: *Self, node: *const binding.Node) anyerror!*Iterator {
                return createRecursive(engine, node, null);
            }
            fn createRecursive(engine: *Self, node: *const binding.Node, recursive_id: ?usize) anyerror!*Iterator {
                return createContext(engine, node, recursive_id, false);
            }
            fn createContext(engine: *Self, node: *const binding.Node, recursive_id: ?usize, apply_mode: bool) anyerror!*Iterator {
                const alloc = engine.context.alloc;
                const self = try alloc.create(Iterator);
                self.* = .{ .engine = engine, .node = node, .arena = .init(alloc), .scratch = .init(alloc), .filter_arena = .init(alloc), .projection_arena = .init(alloc), .probe_arena = .init(alloc), .recursive_id = recursive_id, .apply_mode = apply_mode };
                errdefer self.deinit();
                if (engine.context.limits.profile) |profile| {
                    self.profile_id = try profile.register(node, engine.context.binding.relation.?.scans);
                    if (node.operation == .scan) profile.captureAccess(self.profile_id, engine.cursors[node.operation.scan.index]);
                }
                if (recursive_id) |id| if (node.replay_policy != .streaming and !dependsOn(node, id)) {
                    self.cached_reader = try (try engine.prefixRows(node)).openReader();
                    return self;
                };
                // Repeatable expansion plans preserve demand through derived
                // boundaries. Captured and volatile producers retain replay;
                // restarting those could lose rows or repeat external effects.
                if (apply_mode and node.replay_policy != .streaming and outerMask(node) == 0 and (recursive_id == null or !dependsOn(node, recursive_id.?))) {
                    self.cached_reader = try (try engine.prefixRows(node)).openReader();
                    return self;
                }
                switch (node.operation) {
                    .materialized_ref => |source| self.cached_reader = try (try engine.prefixRows(source)).openReader(),
                    .statement_cte => |slot| {
                        const execution = engine.context.backend.statement_effect_execution orelse return error.InvalidSqlBackendResponse;
                        self.cached_reader = try execution.open(execution.ptr, slot.slot);
                    },
                    .join => |join| {
                        // An outer-reference attachment is a proven singleton,
                        // not an estimated small table. Keep it on the right
                        // for direct streaming concatenation; ordinary recursive
                        // joins still probe the delta and build invariant data.
                        const outer_attachment = (join.kind == .inner or join.kind == .cross) and join.membership == null and join.condition == null and join.left_keys.len == 0 and join.right_keys.len == 0 and (join.left.operation == .outer_ref or join.right.operation == .outer_ref);
                        if (engine.allow_runtime_filters and !join.left.selection_order and !outer_attachment and recursive_id == null and !apply_mode and !join.correlation and join.membership == null and binding.JoinPlanning.hasPairedHashKey(join)) {
                            if (engine.context.backend.distributed_join) |remote| {
                                self.remote_join = try remote.open(remote.ptr, alloc, node, engine.context.binding.relation.?.scans, engine.cursors, engine.context.parameters, engine.context.backend.distributed_context);
                                if (self.remote_join != null) return self;
                            }
                        }
                        // A staged ORDER BY (possibly with LIMIT/OFFSET) is
                        // final. Hash build costs, correlation and recursion
                        // cannot move that sequence onto the build side.
                        self.flipped_join = if (join.left.selection_order or join.membership != null)
                            false
                        else if (outer_attachment)
                            join.left.operation == .outer_ref
                        else if (apply_mode and outerMask(node) != 0)
                            outerMask(join.left) == 0 and outerMask(join.right) != 0
                        else if (recursive_id) |id|
                            !dependsOn(join.left, id) and dependsOn(join.right, id)
                        else
                            try engine.preferLeftBuild(join);
                        self.left = try createContext(engine, if (self.flipped_join) join.right else join.left, recursive_id, apply_mode);
                        self.right = try createContext(engine, if (self.flipped_join) join.left else join.right, recursive_id, apply_mode);
                    },
                    .apply => |apply| self.left = try createContext(engine, apply.left, recursive_id, apply_mode),
                    .query => |query| self.left = try createContext(engine, query.source, recursive_id, apply_mode),
                    .unnest => |function| self.left = try createContext(engine, function.source, recursive_id, apply_mode),
                    .set => |set| {
                        self.left = try createContext(engine, set.left, recursive_id, apply_mode);
                        self.right = try createContext(engine, set.right, recursive_id, apply_mode);
                    },
                    .values => |arms| self.values_leaves = arms,
                    else => {},
                }
                return self;
            }
            pub fn deinit(self: *Iterator) void {
                if (self.remote_join) |remote| remote.close(remote.ptr);
                if (self.prepared_reader) |reader| reader.close();
                if (self.cached_reader) |reader| reader.close();
                if (self.result_cursor) |cursor| cursor.close();
                if (self.page) |page| page.deinit();
                if (self.left) |left| left.deinit();
                if (self.right) |right| right.deinit();
                // An invariant Apply can itself be a replay consumer. Only
                // the iterator that installed an active outer row owns its
                // scope; closing a cached consumer must not retire its producer.
                if (self.node.operation == .apply and self.left_values != null) self.engine.clearOuter(self.node.operation.apply.id);
                if (self.values_leaf) |leaf| leaf.deinit();
                if (self.join_view) |view| view.deinit();
                if (self.partition_join) |join| join.close();
                if (self.scan_filter) |filter| filter.close();
                if (!self.borrowed_hash) if (self.hash_join) |join| join.deinit();
                if (!self.borrowed_membership) if (self.membership_index) |index| index.deinit();
                if (self.set_external) |state| state.deinit();
                self.set_entries.deinit(self.engine.context.alloc);
                self.set_heads.deinit(self.engine.context.alloc);
                if (self.sample_arena) |*sample| sample.deinit();
                self.scalar_row.deinit(self.engine.context.alloc);
                self.probe_arena.deinit();
                self.arena.deinit();
                self.scratch.deinit();
                self.filter_arena.deinit();
                self.projection_arena.deinit();
                self.engine.context.alloc.destroy(self);
            }
            pub fn nextBatch(self: *Iterator, a: Allocator, maximum: usize, failure: ?*?anyerror) anyerror!@import("execution_batch.zig").Batch {
                const profile = self.engine.context.limits.profile;
                if (profile == null) return self.nextBatchMeasured(a, maximum, failure);
                const top = self.profile_depth == 0;
                self.profile_depth += 1;
                defer self.profile_depth -= 1;
                const start = if (profile) |p| p.now() else null;
                const result = self.nextBatchMeasured(a, maximum, failure) catch |err| {
                    if (top) if (profile) |p| p.record(self.profile_id, start, 0, false, true);
                    return err;
                };
                if (top) if (profile) |p| p.record(self.profile_id, start, result.len(), result.len() == 0, if (failure) |f| f.* != null else false);
                return result;
            }
            fn nextBatchMeasured(self: *Iterator, a: Allocator, maximum: usize, failure: ?*?anyerror) anyerror!@import("execution_batch.zig").Batch {
                if (maximum == 0) return .{ .rows = &.{} };
                try self.engine.checkpoint();
                if (self.node.row_filter != null) return self.nextRowsBatch(a, maximum, failure);
                // Cost samples borrow the producer's page. Replay them before
                // advancing any producer, including a distributed child join.
                if (self.sampled) |sample| {
                    const count = @min(maximum, sample.len() - self.sampled_index);
                    if (count != 0) {
                        const source = try a.create(@import("execution_batch.zig").Batch);
                        source.* = sample;
                        const selection = try a.alloc(usize, count);
                        for (selection, 0..) |*index, i| index.* = self.sampled_index + i;
                        const result = try source.select(a, selection);
                        self.sampled_index += count;
                        return result;
                    }
                    self.sampled = null;
                }
                if (self.remote_join) |remote| return remote.next(remote.ptr, a, maximum);
                const previous_demand = self.batch_demand;
                self.batch_demand = if (previous_demand) |prior| @min(prior, maximum) else maximum;
                defer self.batch_demand = previous_demand;
                if (self.cached_reader) |reader| return reader.nextBatch(a, maximum) catch |err| {
                    if (failure) |out| {
                        out.* = err;
                        return .{ .rows = &.{} };
                    }
                    return err;
                };
                if (self.node.operation == .prepared_rows) return self.nextPreparedBatch(a, maximum) catch |err| {
                    if (failure) |out| {
                        out.* = err;
                        return .{ .rows = &.{} };
                    }
                    return err;
                };
                if (self.join_view) |view| {
                    view.deinit();
                    self.join_view = null;
                }
                if (self.node.operation == .join and self.node.operation.join.membership == null and
                    self.right.?.node.operation != .outer_ref and
                    !Adapter.hasPatterns(self.node, 0) and
                    (self.node.operation.join.condition == null or !@import("decision_eval.zig").hasExternal(&self.node.operation.join.condition.?)))
                {
                    const join = self.node.operation.join;
                    self.prepareJoin(join) catch |err| {
                        if (failure) |out| {
                            out.* = err;
                            return .{ .rows = &.{} };
                        }
                        return err;
                    };
                    if (self.partition_join == null and self.hash_join.?.disk == null) return self.nextHashJoinBatch(a, maximum, join, failure);
                }
                if (self.partition_join) |owner| if (owner.evaluation != null) {
                    const source = try a.create(@import("execution_batch.zig").Batch);
                    source.* = try owner.nextBatch(a, maximum, failure);
                    if ((!self.flipped_join and self.node.operation.join.output_order == null) or source.len() == 0) return source.*;
                    const ordinals = try a.alloc(usize, self.node.columns.len);
                    const types = try a.alloc(scalar.Type, self.node.columns.len);
                    const selection = try a.alloc(usize, source.len());
                    const width = self.node.operation.join.left.columns.len;
                    for (ordinals, types, self.node.columns, 0..) |*ordinal, *type_, column, index| {
                        const original = if (self.node.operation.join.output_order) |order| order[index] else index;
                        ordinal.* = if (!self.flipped_join) original else if (original < width) self.node.operation.join.right.columns.len + original else original - width;
                        type_.* = scalar.columnType(column);
                    }
                    for (selection, 0..) |*index, i| index.* = i;
                    return .{ .mapped = .{ .source = source, .ordinals = ordinals, .types = types, .selection = selection } };
                };
                if (self.cached_reader == null and self.left != null and self.node.operation == .query) {
                    const query = self.node.operation.query;
                    const decisions = @import("decision_eval.zig");
                    const eligible = blk: {
                        if (query.binding.aggregate != null or query.binding.window != null or query.statement.count_all or query.binding.order_keys.len != 0) break :blk false;
                        if (query.binding.scalars.predicate) |*program| if (decisions.hasExternal(program)) break :blk false;
                        for (query.binding.scalars.projections) |*optional| if (optional.*) |*program| if (decisions.hasExternal(program)) break :blk false;
                        break :blk true;
                    };
                    if (eligible) return self.nextQueryBatch(a, maximum, query, failure);
                }
                if (self.cached_reader == null and !self.prefix_producer and self.node.operation == .scan) {
                    const scan = self.node.operation.scan;
                    const cursor = self.engine.cursors[scan.index];
                    if (cursor.next_columns) |pull| {
                        if (self.eof) return .{ .rows = &.{} };
                        // Never advance a producer while a consumer borrows its page.
                        self.column_page = null;
                        _ = self.arena.reset(.free_all);
                        self.pages += 1;
                        if (self.pages > self.engine.context.limits.scan_pages) return error.SqlProgramLimitExceeded;
                        try self.engine.context.admitScanPage();
                        const page = try pull(cursor.ptr, self.arena.allocator(), @intCast(maximum));
                        try page.validate();
                        if (page.selection.len > maximum or page.selection.len > self.engine.context.limits.scan_rows -| self.engine.visited) return error.SqlProgramLimitExceeded;
                        try self.engine.context.admitScanRows(page.selection.len);
                        self.engine.visited += page.selection.len;
                        self.eof = page.after == null;
                        const definitions = try a.alloc(scalar.Column, self.node.columns.len);
                        for (definitions, scan.source_columns, self.node.columns) |*definition, name, column| definition.* = .{ .name = name, .type = column.type, .element_type = column.element_type, .numeric_modifier = column.numeric_modifier, .enum_view = column.enum_view, .temporal_kind = column.temporal_kind, .nullable = column.nullable };
                        return .{ .columns = .{ .page = page, .definitions = definitions } };
                    }
                }
                return self.nextRowsBatch(a, maximum, failure);
            }
            fn nextRowsBatch(self: *Iterator, a: Allocator, maximum: usize, failure: ?*?anyerror) anyerror!@import("execution_batch.zig").Batch {
                var rows: std.ArrayList([]const Datum) = .empty;
                var retained: usize = 0;
                const limits = self.engine.context.limits;
                var target = limits.retained_bytes / 32;
                // Hidden comparison keys remain live until projection, even
                // when the result contains only public IDs.
                if (self.engine.managed_plaintext) target = @min(target, limits.page_bytes);
                if (self.node.operation == .scan) {
                    if (self.engine.context.binding.relation) |relation| {
                        const scan = relation.scans[self.node.operation.scan.index];
                        if (scan.table.managed_private_projections.len != 0)
                            target = @min(target, limits.page_bytes);
                    }
                }
                while (rows.items.len < maximum) {
                    const values = (self.nextDemand(a, maximum - rows.items.len) catch |err| blk: {
                        if (failure) |out| {
                            out.* = err;
                            break :blk null;
                        }
                        return err;
                    }) orelse break;
                    const owned = try a.alloc(Datum, values.len);
                    for (values, owned) |value, *out| {
                        out.* = try operators.cloneDatum(a, value);
                        retained +|= try operators.datumBytes(value);
                    }
                    try rows.append(a, owned);
                    if (retained >= target) break;
                }
                return .{ .rows = rows.items };
            }
            /// Prepared RETURNING inputs are immutable native cells. Map
            /// ordinals and types lazily rather than cloning a row matrix at
            /// the batch seam; retaining consumers still own their copies.
            fn nextPreparedBatch(self: *Iterator, a: Allocator, maximum: usize) anyerror!@import("execution_batch.zig").Batch {
                const Batch = @import("execution_batch.zig").Batch;
                const names = self.node.operation.prepared_rows;
                if (self.engine.context.returning_cursor) |cursor| {
                    if (self.prepared_reader == null) self.prepared_reader = try cursor.openReplayReader();
                    const source = try a.create(Batch);
                    source.* = try self.prepared_reader.?.nextBatch(a, maximum);
                    if (source.len() == 0) return .{ .rows = &.{} };
                    const layout = self.engine.context.returning_layout orelse return error.InvalidSqlBackendResponse;
                    const ordinals = try a.alloc(usize, names.len);
                    const types = try a.alloc(scalar.Type, names.len);
                    for (names, self.node.columns, ordinals, types) |name, column, *ordinal, *type_| {
                        ordinal.* = layout.ordinals.get(name) orelse return error.InvalidSqlBackendResponse;
                        if (ordinal.* >= source.width()) return error.InvalidSqlBackendResponse;
                        type_.* = scalar.columnType(column);
                    }
                    const selection = try a.alloc(usize, source.len());
                    for (selection, 0..) |*index, lane| index.* = lane;
                    self.output_index += source.len();
                    return .{ .mapped = .{ .source = source, .ordinals = ordinals, .types = types, .selection = selection } };
                }
                const rows = self.engine.context.returning_rows;
                const count = @min(maximum, rows.len - self.output_index);
                if (count == 0) return .{ .rows = &.{} };
                const View = struct {
                    rows: []const catalog.Row,
                    names: []const []const u8,
                    columns: []const binding.Column,
                    fn cell(raw: *anyopaque, alloc: Allocator, row: usize, column: usize) anyerror!Datum {
                        const view: *@This() = @ptrCast(@alignCast(raw));
                        const definition = view.columns[column];
                        return describe.coerceDatumTyped(alloc, try view.rows[row].cell(view.names[column]), scalar.columnType(definition));
                    }
                };
                const view = try a.create(View);
                view.* = .{ .rows = rows[self.output_index..][0..count], .names = names, .columns = self.node.columns };
                self.output_index += count;
                return .{ .reader = .{ .ptr = view, .read = View.cell, .count = count, .width = names.len } };
            }

            pub fn next(self: *Iterator, alloc: Allocator) anyerror!?[]const Datum {
                const profile = self.engine.context.limits.profile;
                if (profile == null) return self.nextMeasured(alloc);
                const top = self.profile_depth == 0;
                self.profile_depth += 1;
                defer self.profile_depth -= 1;
                const start = if (profile) |p| p.now() else null;
                const result = self.nextMeasured(alloc) catch |err| {
                    if (top) if (profile) |p| p.record(self.profile_id, start, 0, false, true);
                    return err;
                };
                if (top) if (profile) |p| p.record(self.profile_id, start, @intFromBool(result != null), result == null, false);
                return result;
            }
            fn nextMeasured(self: *Iterator, alloc: Allocator) anyerror!?[]const Datum {
                const filter = self.node.row_filter orelse return self.nextUnfiltered(alloc);
                while (true) {
                    try self.engine.checkpoint();
                    // Rejected rows must not accumulate in the consumer's
                    // result/batch arena. Accepted cells borrow this region
                    // until the next pull, like native source-page cells.
                    if (!self.filter_arena.reset(.{ .retain_with_limit = 64 * 1024 })) return error.OutOfMemory;
                    const scratch = self.filter_arena.allocator();
                    const values = (try self.nextUnfiltered(scratch)) orelse return null;
                    if (try filter.matches(filter.ptr, scratch, values)) return values;
                }
            }
            fn nextUnfiltered(self: *Iterator, alloc: Allocator) anyerror!?[]const Datum {
                try self.engine.checkpoint();
                if (self.sampled) |sample| {
                    if (self.sampled_index < sample.len()) {
                        const row = try sample.row(alloc, self.sampled_index);
                        self.sampled_index += 1;
                        return row;
                    }
                    self.sampled = null;
                }
                if (self.remote_join) |remote| {
                    const batch = try remote.next(remote.ptr, alloc, 1);
                    return if (batch.len() == 0) null else try batch.row(alloc, 0);
                }
                if (self.cached_reader) |reader| return reader.next();
                return switch (self.node.operation) {
                    .unnest => |function| self.nextUnnest(alloc, function),
                    .materialized_ref, .statement_cte => unreachable,
                    .recursive => blk: {
                        const state = try self.engine.recursive(self.node, self.output_index);
                        if (self.output_index == state.rows.items.len) break :blk null;
                        const values = state.rows.items[self.output_index].values;
                        self.output_index += 1;
                        break :blk values;
                    },
                    .recursive_ref => |id| blk: {
                        const owner = self.engine.recursions[id] orelse return error.InvalidSqlBackendResponse;
                        const state = &owner.worklist;
                        if (state.begin + self.output_index == state.end) break :blk null;
                        const values = state.rows.items[state.begin + self.output_index].values;
                        self.output_index += 1;
                        break :blk values;
                    },
                    .outer_ref => |id| if (self.emitted) null else blk: {
                        const values = self.engine.outer_values[id] orelse return error.InvalidSqlBackendResponse;
                        self.emitted = true;
                        const identity = values.len == self.node.columns.len and for (self.node.columns, 0..) |column, ordinal| {
                            if (column.outer_ordinal != ordinal) break false;
                        } else true;
                        if (identity) break :blk values;
                        const selected = try alloc.alloc(Datum, self.node.columns.len);
                        for (self.node.columns, selected) |column, *out| {
                            const ordinal = column.outer_ordinal orelse return error.InvalidSqlBackendResponse;
                            if (ordinal >= values.len) return error.InvalidSqlBackendResponse;
                            out.* = values[ordinal];
                        }
                        break :blk selected;
                    },
                    .singleton => if (self.emitted) null else blk: {
                        self.emitted = true;
                        break :blk &.{};
                    },
                    .literal_rows => |rows| blk: {
                        if (self.output_index == rows.len) break :blk null;
                        const values = try normalize(alloc, self.node.columns, rows[self.output_index]);
                        self.output_index += 1;
                        break :blk values;
                    },
                    .prepared_rows => |names| blk: {
                        if (self.engine.context.returning_cursor) |cursor| {
                            if (self.prepared_reader == null) self.prepared_reader = try cursor.openReplayReader();
                            const row = (try self.prepared_reader.?.next()) orelse break :blk null;
                            const layout = self.engine.context.returning_layout orelse return error.InvalidSqlBackendResponse;
                            const values = try alloc.alloc(Datum, self.node.columns.len);
                            for (names, self.node.columns, values) |name, column, *out| {
                                const ordinal = layout.ordinals.get(name) orelse return error.InvalidSqlBackendResponse;
                                if (ordinal >= row.len) return error.InvalidSqlBackendResponse;
                                out.* = try operators.cloneDatum(alloc, try describe.coerceDatumTyped(alloc, row[ordinal], scalar.columnType(column)));
                            }
                            self.output_index += 1;
                            break :blk values;
                        }
                        if (self.output_index == self.engine.context.returning_rows.len) break :blk null;
                        const row = self.engine.context.returning_rows[self.output_index];
                        self.output_index += 1;
                        const values = try alloc.alloc(Datum, self.node.columns.len);
                        for (names, self.node.columns, values) |name, column, *out| {
                            const cell = try row.cell(name);
                            out.* = try describe.coerceDatumTyped(alloc, cell, scalar.columnType(column));
                        }
                        break :blk values;
                    },
                    .scan => |scan| blk: {
                        const cursor = self.engine.cursors[scan.index];
                        if (cursor.next_columns) |pull| {
                            while (self.column_page == null or self.page_index == self.column_page.?.selection.len) {
                                if (self.eof) break :blk null;
                                self.column_page = null;
                                _ = self.arena.reset(.free_all);
                                self.pages += 1;
                                if (self.pages > self.engine.context.limits.scan_pages) return error.SqlProgramLimitExceeded;
                                try self.engine.context.admitScanPage();
                                const wanted: u32 = @intCast(@min(if (self.prefix_producer) std.math.maxInt(usize) else self.batch_demand orelse std.math.maxInt(usize), @min(self.engine.context.limits.executionRows(), @max(@as(usize, 1), self.engine.context.limits.retained_bytes / (16 * 1024 + self.node.columns.len * @sizeOf(Datum) * 16)))));
                                self.column_page = try pull(cursor.ptr, self.arena.allocator(), wanted);
                                try self.column_page.?.validate();
                                if (self.column_page.?.selection.len > wanted) return error.InvalidSqlBackendResponse;
                                self.page_index = 0;
                                self.eof = self.column_page.?.after == null;
                            }
                            const page = self.column_page.?;
                            const index = self.page_index;
                            self.page_index += 1;
                            try self.engine.context.admitScanRows(1);
                            self.engine.visited += 1;
                            if (self.engine.visited > self.engine.context.limits.scan_rows) return error.SqlProgramLimitExceeded;
                            const values = try alloc.alloc(Datum, self.node.columns.len);
                            for (scan.source_columns, self.node.columns, values, 0..) |name, column, *out, ordinal| {
                                if (scan.demanded) |mask| if (!mask[ordinal]) {
                                    out.* = .{};
                                    continue;
                                };
                                const cell = try page.typedCell(alloc, index, name, column.element_type == .numeric);
                                // Values borrow the current page until the next pull.
                                // Retaining operators own typed copies at admission.
                                out.* = try describe.coerceDatumTyped(alloc, cell, scalar.columnType(column));
                            }
                            break :blk values;
                        }
                        while (self.page == null or self.page_index == self.page.?.rows.len) {
                            if (self.eof) break :blk null;
                            if (self.page) |page| page.deinit();
                            self.page = null;
                            _ = self.arena.reset(.free_all);
                            self.pages += 1;
                            if (self.pages > self.engine.context.limits.scan_pages) return error.SqlProgramLimitExceeded;
                            try self.engine.context.admitScanPage();
                            const wanted = @min(if (self.prefix_producer) std.math.maxInt(usize) else self.batch_demand orelse std.math.maxInt(usize), @min(self.engine.context.limits.page_rows, @max(@as(usize, 1), self.engine.context.limits.retained_bytes / (16 * 1024 + self.node.columns.len * @sizeOf(Datum) * 16))));
                            self.page = if (self.managed_probe) |local_probe|
                                try cursor.next_managed_probe.?(cursor.ptr, self.arena.allocator(), @intCast(wanted), local_probe)
                            else
                                try cursor.next(cursor.ptr, self.arena.allocator(), @intCast(wanted));
                            if (self.engine.context.limits.profile) |p| p.captureAccess(self.profile_id, cursor);
                            if (self.page.?.rows.len > wanted) return error.InvalidSqlBackendResponse;
                            self.page_index = 0;
                            self.eof = self.page.?.after == null;
                        }
                        const row = self.page.?.rows[self.page_index];
                        self.page_index += 1;
                        try self.engine.context.admitScanRows(1);
                        self.engine.visited += 1;
                        if (self.engine.visited > self.engine.context.limits.scan_rows) return error.SqlProgramLimitExceeded;
                        const values = try alloc.alloc(Datum, self.node.columns.len);
                        for (scan.source_columns, self.node.columns, values, 0..) |name, column, *out, ordinal| {
                            if (scan.demanded) |mask| if (!mask[ordinal]) {
                                out.* = .{};
                                continue;
                            };
                            const cell = try @import("joined_mutation.zig").cell(alloc, row, name);
                            out.* = try describe.coerceDatumTyped(alloc, cell, scalar.columnType(column));
                        }
                        break :blk values;
                    },
                    .join => |join| self.nextJoin(alloc, join),
                    .apply => |apply| self.nextApply(alloc, apply),
                    .set => |set| self.nextSet(alloc, set),
                    .values => self.nextValues(alloc),
                    .query => |query| blk: {
                        // Nonblocking nested queries are pipelines, not hidden
                        // materialization boundaries. Blocking sort/aggregate
                        // nodes retain their bounded operator-specific state.
                        if (query.binding.aggregate == null and query.binding.window == null and !query.statement.count_all and query.binding.order_keys.len == 0)
                            break :blk try self.nextQuery(alloc, query);
                        if (self.result_cursor) |cursor| break :blk try cursor.next(alloc);
                        {
                            var adapter: Adapter = .{ .engine = self.engine, .iterator = self.left.?, .table = query.binding.table.? };
                            var context = self.engine.context;
                            context.backend = adapter.iface();
                            context.sink = null;
                            context.binding = query.binding;
                            context.binding.relation = null;
                            context.arena = self.arena.allocator();
                            const constants = try context.arena.alloc(Datum, query.constant_refs.len);
                            for (query.constant_refs, constants) |reference, *constant| {
                                const values = self.engine.outer_values[reference.frame] orelse return error.InvalidSqlBackendResponse;
                                if (reference.ordinal >= values.len) return error.InvalidSqlBackendResponse;
                                constant.* = values[reference.ordinal];
                            }
                            context.invocation_constants = constants;
                            context.limits.result_rows = context.limits.scan_rows;
                            const cursor = try context.typedQuery(query.statement);
                            errdefer cursor.close();
                            const first = try cursor.next(alloc);
                            self.result_cursor = cursor;
                            break :blk first;
                        }
                    },
                };
            }
            /// Carry a pull's prefetch ceiling through row adapters too. This
            /// does not cap total scan work or truncate a join build.
            fn nextDemand(self: *Iterator, alloc: Allocator, maximum: usize) anyerror!?[]const Datum {
                const previous = self.batch_demand;
                self.batch_demand = if (previous) |prior| @min(prior, maximum) else maximum;
                defer self.batch_demand = previous;
                return self.next(alloc);
            }
            fn pollArmor(raw: ?*anyopaque) anyerror!void {
                const engine: *Self = @ptrCast(@alignCast(raw.?));
                try engine.checkpoint();
            }

            fn nextUnnest(self: *Iterator, alloc: Allocator, function: @FieldType(@FieldType(binding.Node, "operation"), "unnest")) anyerror!?[]const Datum {
                while (true) {
                    try self.engine.checkpoint();
                    if (self.unnest_values == null or self.unnest_index == self.unnest_count) {
                        self.unnest_values = null;
                        self.armor_headers = null;
                        // Retention can consolidate arena blocks and allocate.
                        // Clear borrowed cells first and propagate failure,
                        // including on the final exhaustion pull.
                        if (!self.arena.reset(.{ .retain_with_limit = 16 * 1024 })) return error.OutOfMemory;
                        const input = (try self.left.?.next(self.arena.allocator())) orelse return null;
                        const values = try self.arena.allocator().alloc(Datum, function.arrays.len);
                        self.unnest_count = 0;
                        for (function.arrays, values) |program, *value| {
                            value.* = try self.engine.context.evaluate(self.arena.allocator(), program, input);
                            if (value.sql_null) continue;
                            if (function.armor_headers) {
                                if (value.value != .string) return error.InvalidSqlBackendResponse;
                                var work: @import("numeric/value.zig").Context = .{ .alloc = self.arena.allocator(), .ptr = self.engine, .checkpoint = pollArmor };
                                self.armor_headers = try @import("pgcrypto_armor.zig").HeaderIterator.init(value.value.string, &work);
                                self.unnest_count = self.armor_headers.?.remaining;
                                continue;
                            }
                            const array = value.array orelse return error.InvalidSqlBackendResponse;
                            self.unnest_count = @max(self.unnest_count, array.cardinality());
                        }
                        self.unnest_values = values;
                        self.unnest_index = 0;
                        if (self.unnest_count == 0) continue;
                    }
                    if (self.engine.expanded_rows == self.engine.context.limits.scan_rows) return error.SqlProgramLimitExceeded;
                    self.engine.expanded_rows += 1;
                    const row = try alloc.alloc(Datum, self.node.columns.len);
                    @memset(row, .{});
                    if (self.armor_headers) |*headers| {
                        const header = headers.next() orelse return error.InvalidSqlBackendResponse;
                        row[0] = Datum.fromJson(.{ .string = try alloc.dupe(u8, header.key) });
                        row[1] = Datum.fromJson(.{ .string = try alloc.dupe(u8, header.value) });
                    } else for (self.unnest_values.?, row[0..function.arrays.len]) |value, *out| {
                        if (value.sql_null) continue;
                        const array = value.array orelse return error.InvalidSqlBackendResponse;
                        if (self.unnest_index < array.cardinality()) out.* = try operators.cloneDatum(alloc, array.flatCell(self.unnest_index));
                    }
                    if (function.ordinality) row[row.len - 1] = Datum.fromJson(.{ .integer = @intCast(self.unnest_index + 1) });
                    self.unnest_index += 1;
                    return row;
                }
            }

            fn nextApply(self: *Iterator, alloc: Allocator, apply: @FieldType(@FieldType(binding.Node, "operation"), "apply")) anyerror!?[]const Datum {
                while (true) {
                    try self.engine.checkpoint();
                    if (self.left_values == null) {
                        _ = self.arena.reset(.free_all);
                        const values = (if (apply.kind == .left)
                            try self.left.?.nextDemand(self.arena.allocator(), self.batch_demand orelse std.math.maxInt(usize))
                        else
                            try self.left.?.next(self.arena.allocator())) orelse return null;
                        const owned = try self.arena.allocator().alloc(Datum, values.len);
                        for (values, owned) |value, *out| out.* = try operators.cloneDatum(self.arena.allocator(), value);
                        self.left_values = owned;
                        self.left_matched = false;
                        self.engine.outer_values[apply.id] = owned;
                        if (apply.demand) |program| {
                            const demand = try self.engine.context.evaluate(self.arena.allocator(), program, owned);
                            if (!demand.sql_null and demand.value != .bool) return error.SqlTypeMismatch;
                            if (demand.sql_null or !demand.value.bool) {
                                // Do not create the right iterator: even an
                                // invariant cached producer may fail on first
                                // evaluation. Preserve one NULL-extended row.
                                self.engine.clearOuter(apply.id);
                                self.left_values = null;
                                const output = try alloc.alloc(Datum, self.node.columns.len);
                                @memset(output, .{});
                                for (owned, output[0..owned.len]) |value, *out| out.* = try operators.cloneDatum(alloc, value);
                                return output;
                            }
                        }
                        self.right = try createContext(self.engine, apply.right, self.recursive_id, true);
                        if (self.prefix_producer) self.right.?.markPrefixProducer();
                    }
                    _ = self.scratch.reset(.free_all);
                    if (try self.right.?.nextDemand(self.scratch.allocator(), self.batch_demand orelse std.math.maxInt(usize))) |right| {
                        // A second pull may retire borrowed cursor/cache pages.
                        // Own the first row before checking the cardinality
                        // witness, and never expose a prefix of an invalid row.
                        const row = if (apply.single_row) blk: {
                            const owned = try self.scratch.allocator().alloc(Datum, right.len);
                            for (right, owned) |value, *out| out.* = try operators.cloneDatum(self.scratch.allocator(), value);
                            if (!self.probe_arena.reset(.{ .retain_with_limit = 16 * 1024 })) return error.OutOfMemory;
                            if (try self.right.?.next(self.probe_arena.allocator()) != null) return error.SqlCardinalityViolation;
                            break :blk owned;
                        } else right;
                        const values = try self.scratch.allocator().alloc(Datum, self.node.columns.len);
                        @memcpy(values[0..self.left_values.?.len], self.left_values.?);
                        @memcpy(values[self.left_values.?.len..], row);
                        if (apply.condition) |program| {
                            const accepted = try self.engine.context.evaluate(self.scratch.allocator(), program, values);
                            if (accepted.sql_null) continue;
                            if (accepted.value != .bool) return error.SqlTypeMismatch;
                            if (!accepted.value.bool) continue;
                        }
                        self.left_matched = true;
                        const output = try alloc.alloc(Datum, values.len);
                        for (values, output) |value, *out| out.* = try operators.cloneDatum(alloc, value);
                        if (apply.single_row) {
                            self.right.?.deinit();
                            self.right = null;
                            self.engine.clearOuter(apply.id);
                            self.left_values = null;
                        }
                        return output;
                    }
                    self.right.?.deinit();
                    self.right = null;
                    self.engine.clearOuter(apply.id);
                    const left = self.left_values.?;
                    self.left_values = null;
                    if (apply.kind == .left and !self.left_matched) {
                        const output = try alloc.alloc(Datum, self.node.columns.len);
                        @memset(output, .{});
                        for (left, output[0..left.len]) |value, *out| out.* = try operators.cloneDatum(alloc, value);
                        return output;
                    }
                }
            }

            fn batchProgram(self: *Iterator, a: Allocator, context: @TypeOf(self.engine.context), program: *const scalar.Program, batch: @import("execution_batch.zig").Batch, errors: []?anyerror) ![]const Datum {
                const vector = @import("vector_eval.zig").evaluateBatch(a, program, batch, context.parameters) catch |err| switch (err) {
                    else => if (@import("errors.zig").isRowEvaluationError(err)) null else return err,
                };
                if (vector) |values| return values;
                const values = try a.alloc(Datum, batch.len());
                for (values, 0..) |*value, index| {
                    value.* = context.evaluate(a, program.*, try self.scalar_row.fill(self.engine.context.alloc, a, program, batch, index)) catch |err| blk: {
                        if (err == error.OutOfMemory or err == error.QueryCanceled or err == error.DeadlineExceeded) return err;
                        errors[index] = errors[index] orelse err;
                        break :blk .{};
                    };
                }
                return values;
            }
            // Keep primitive projections encoded across CTE/subquery boundaries.
            // Errors decline to the scalar prefix path below so LIMIT and lazy
            // per-row failures keep their existing delivery contract.
            fn queryEncodedColumns(self: *Iterator, a: Allocator, context: @TypeOf(self.engine.context), query: anytype, bound: *const @import("execution_batch.zig").Batch, input: *const @import("execution_batch.zig").Batch, selected: []const usize) !?@import("execution_batch.zig").Batch {
                const Batch = @import("execution_batch.zig").Batch;
                // JSON forwarding requires the same bound identity proof as
                // the hybrid path. Expressions/casts retain scalar evaluation.
                for (context.binding.columns, self.query_plan.?.outputs.ordinals) |definition, ordinal| {
                    if (definition.type == .json and ordinal == std.math.maxInt(usize)) return null;
                }
                const columns = try a.alloc(Batch, self.query_fields.?.len);
                const names = try a.alloc([]const u8, context.binding.scalars.columns.len);
                for (names, context.binding.scalars.columns) |*name, definition| name.* = definition.name;
                const identity = try a.alloc(usize, selected.len);
                for (identity, 0..) |*index, i| index.* = i;
                const stable_bound = try a.create(Batch);
                stable_bound.* = bound.*;
                const page: @import("catalog.zig").ColumnPage = .{ .native = .{ .values = stable_bound, .names = names }, .selection = identity };
                var programs: std.ArrayList(*const scalar.Program) = .empty;
                var slots: std.ArrayList(usize) = .empty;
                const null_indices = try a.alloc(u32, selected.len);
                @memset(null_indices, 0);
                const null_column: Batch = .{ .dictionary = .{ .values = &.{Datum{}}, .indices = null_indices } };
                for (self.query_fields.?, 0..) |field, column| {
                    if (query.output_needed != null and !query.output_needed.?[column]) {
                        columns[column] = null_column;
                        continue;
                    }
                    const forwarded = self.query_plan.?.outputs.ordinals[column];
                    if (forwarded != std.math.maxInt(usize)) {
                        const source = try a.create(Batch);
                        source.* = try input.select(a, selected);
                        columns[column] = try source.project(a, forwarded);
                        continue;
                    }
                    if (column < context.binding.scalars.projections.len and context.binding.scalars.projections[column] != null) {
                        const program = &context.binding.scalars.projections[column].?;
                        // Kernel dispatch owns capability checks, including exact
                        // decimals. Unsupported and lazy programs decline intact.
                        try programs.append(a, program);
                        try slots.append(a, column);
                    } else {
                        const ordinal = for (query.source.columns, 0..) |source, index| {
                            if (std.mem.eql(u8, source.internal, field)) break index;
                        } else return error.InvalidSqlBackendResponse;
                        const source = try a.create(Batch);
                        source.* = try input.select(a, selected);
                        columns[column] = try source.project(a, ordinal);
                    }
                }
                const outputs = try @import("vector_eval.zig").evaluateColumnsEncodedMany(a, programs.items, page, context.binding.scalars.columns, context.parameters, context.backend.execution_io);
                for (outputs, slots.items) |output, slot| {
                    if (output) |encoded| columns[slot] = encoded else {
                        const errors = try a.alloc(?anyerror, selected.len);
                        @memset(errors, null);
                        const values = try self.batchProgram(a, context, &context.binding.scalars.projections[slot].?, bound.*, errors);
                        for (errors) |cause| if (cause) |err| return err;
                        const vectors = try a.alloc([]const Datum, 1);
                        vectors[0] = values;
                        columns[slot] = .{ .vectors = .{ .values = vectors, .count = selected.len } };
                    }
                }
                for (columns, context.binding.columns, 0..) |*column, definition, index| {
                    if (query.output_needed != null and !query.output_needed.?[index]) continue;
                    const source = try a.create(Batch);
                    source.* = column.*;
                    const types = try a.alloc(scalar.Type, 1);
                    types[0] = scalar.columnType(definition);
                    column.* = .{ .mapped = .{ .source = source, .ordinals = &.{0}, .types = types, .selection = identity } };
                    if (definition.type == .json) continue;
                    if (try column.physicalColumn(a, 0) == null and try column.decimalColumnSelected(a, 0, null) == null) {
                        if (try column.dictionaryColumn(a, 0)) |dictionary| {
                            column.* = dictionary;
                        } else {
                            // Normalize exact scalar outputs before publication
                            // so errors still use the scalar prefix path. Reuse
                            // evaluated vectors instead of repeating expressions.
                            const values = if (source.* == .vectors) @constCast(source.vectors.values[0]) else try a.alloc(Datum, selected.len);
                            for (values, 0..) |*value, row| value.* = try column.cell(a, row, 0);
                            const vectors = try a.alloc([]const Datum, 1);
                            vectors[0] = values;
                            column.* = .{ .vectors = .{ .values = vectors, .count = values.len } };
                        }
                    }
                }
                return try Batch.combine(a, columns, selected.len);
            }
            /// Names/types are immutable for this iterator. Bind once in
            /// linear time, including simple column expressions and aliases.
            fn planQuery(self: *Iterator, query: anytype) !QueryPlan {
                const a = self.arena.allocator();
                var source: std.StringHashMapUnmanaged(usize) = .empty;
                defer source.deinit(a);
                for (query.source.columns, 0..) |column, index| {
                    const entry = try source.getOrPut(a, column.internal);
                    if (!entry.found_existing) entry.value_ptr.* = index;
                }
                const ordinals = try a.alloc(usize, query.binding.scalars.columns.len);
                const types = try a.alloc(scalar.Type, ordinals.len);
                for (query.binding.scalars.columns, ordinals, types) |column, *ordinal, *type_| {
                    ordinal.* = source.get(column.name) orelse std.math.maxInt(usize);
                    type_.* = scalar.columnType(column);
                }
                const projected_ordinals = try a.alloc(usize, query.binding.columns.len);
                const projected_types = try a.alloc(scalar.Type, projected_ordinals.len);
                var forward = self.query_fields.?.len == query.binding.columns.len;
                for (query.binding.columns, projected_ordinals, projected_types, 0..) |column, *ordinal, *type_, index| {
                    ordinal.* = std.math.maxInt(usize);
                    type_.* = scalar.columnType(column);
                    const program = if (index < query.binding.scalars.projections.len) query.binding.scalars.projections[index] else null;
                    if (program) |projection| {
                        if (projection.instructions.len != 1 or projection.instructions[projection.root].operation != .column) {
                            forward = false;
                            continue;
                        }
                        const slot = projection.instructions[projection.root].operation.column;
                        if (slot >= ordinals.len) return error.InvalidSqlBackendResponse;
                        ordinal.* = ordinals[slot];
                    } else ordinal.* = source.get(self.query_fields.?[index]) orelse return error.InvalidSqlBackendResponse;
                    if (ordinal.* >= query.source.columns.len) {
                        forward = false;
                        continue;
                    }
                    const original = query.source.columns[ordinal.*];
                    // Casts and expression effects keep the existing eager
                    // vectors/error-prefix path. Identity projections borrow
                    // native cells and normalize through the shared accessor.
                    if (original.type != column.type or original.element_type != column.element_type or !std.meta.eql(original.numeric_modifier, column.numeric_modifier)) {
                        forward = false;
                        ordinal.* = std.math.maxInt(usize);
                        continue;
                    }
                    type_.* = scalar.columnType(column);
                }
                return .{ .input = .{ .ordinals = ordinals, .types = types }, .outputs = .{ .ordinals = projected_ordinals, .types = projected_types }, .forward = if (forward) .{ .ordinals = projected_ordinals, .types = projected_types } else null };
            }
            const HybridQueryBatch = struct {
                source: @import("execution_batch.zig").Batch,
                columns: []const []const Datum,
                ordinals: []const usize,
                count: usize,
                fn native(self: @This(), column: usize) bool {
                    return self.ordinals[column] != std.math.maxInt(usize);
                }
                fn cell(raw: *anyopaque, a: Allocator, row: usize, column: usize) !Datum {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    return if (self.native(column)) self.source.cell(a, row, column) else self.columns[column][row];
                }
                fn json(raw: *anyopaque, row: usize, column: usize) !?[]const u8 {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    return if (self.native(column)) self.source.encodedJson(row, column) else null;
                }
                fn frozen(raw: *anyopaque, row: usize, column: usize) !?@import("execution_batch.zig").FrozenJson {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    return if (self.native(column)) self.source.frozenJson(row, column) else null;
                }
                fn identity(raw: *anyopaque, row: usize, column: usize) !?u64 {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    return if (self.native(column)) self.source.dictionaryIdentity(row, column) else null;
                }
                fn dictionary(raw: *anyopaque, a: Allocator, column: usize) !?@import("execution_batch.zig").Batch {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    return if (self.native(column)) self.source.dictionaryColumn(a, column) else null;
                }
                fn batch(self: *@This()) @import("execution_batch.zig").Batch {
                    return .{ .reader = .{ .ptr = self, .read = cell, .read_json = json, .read_frozen = frozen, .read_identity = identity, .read_dictionary = dictionary, .count = self.count, .width = self.columns.len } };
                }
            };
            fn nextQueryBatch(self: *Iterator, _: Allocator, maximum: usize, query: @FieldType(@FieldType(binding.Node, "operation"), "query"), failure: ?*?anyerror) anyerror!@import("execution_batch.zig").Batch {
                const Batch = @import("execution_batch.zig").Batch;
                var context = self.engine.context;
                context.binding = query.binding;
                context.binding.relation = null;
                if (self.query_fields == null) {
                    const fields = try self.arena.allocator().alloc([]const u8, query.statement.columns.len);
                    for (query.statement.columns, fields) |column, *field| field.* = if (column.expression != null) "" else column.field;
                    self.query_fields = fields;
                    self.query_skip = try context.offsetCount(query.statement.offset);
                    self.query_remaining = query.statement.capRows(try context.count(query.statement.limit, std.math.maxInt(usize)));
                }
                if (self.query_plan == null) self.query_plan = try self.planQuery(query);
                while (self.query_remaining != 0) {
                    _ = self.projection_arena.reset(.free_all);
                    _ = self.scratch.reset(.free_all);
                    const a = self.scratch.allocator();
                    const input = try a.create(Batch);
                    var upstream_error: ?anyerror = null;
                    input.* = try self.left.?.nextBatch(a, @min(maximum, self.query_remaining +| self.query_skip), &upstream_error);
                    const errors = try a.alloc(?anyerror, input.len());
                    @memset(errors, null);
                    if (input.len() == 0) {
                        if (upstream_error) |err| {
                            if (failure) |out| out.* = err else return err;
                        }
                        return .{ .rows = &.{} };
                    }
                    const ordinals = self.query_plan.?.input.ordinals;
                    const types = self.query_plan.?.input.types;
                    const identity = try a.alloc(usize, input.len());
                    for (identity, 0..) |*index, value| index.* = value;
                    var bound: Batch = .{ .mapped = .{ .source = input, .ordinals = ordinals, .types = types, .selection = identity } };
                    const predicates = if (context.binding.scalars.predicate) |*program| try self.batchProgram(a, context, program, bound, errors) else null;
                    var selected: std.ArrayList(usize) = .empty;
                    for (0..input.len()) |index| {
                        if (selected.items.len == self.query_remaining) {
                            upstream_error = null;
                            break;
                        }
                        if (errors[index]) |err| {
                            upstream_error = err;
                            break;
                        }
                        if (predicates) |values| {
                            if (values[index].sql_null) continue;
                            if (values[index].value != .bool) {
                                upstream_error = error.SqlTypeMismatch;
                                break;
                            }
                            if (!values[index].value.bool) continue;
                        }
                        if (self.query_skip != 0) {
                            self.query_skip -= 1;
                            continue;
                        }
                        try selected.append(a, index);
                    }
                    if (selected.items.len == 0) {
                        if (upstream_error) |err| {
                            if (failure) |out| out.* = err else return err;
                            return .{ .rows = &.{} };
                        }
                        continue;
                    }
                    bound.mapped.selection = selected.items;
                    if (self.query_plan.?.forward) |plan| {
                        if (selected.items.len == self.query_remaining) upstream_error = null;
                        if (upstream_error) |err| {
                            if (failure) |out| out.* = err else return err;
                        }
                        self.query_remaining -= selected.items.len;
                        return .{ .mapped = .{ .source = input, .ordinals = plan.ordinals, .types = plan.types, .selection = selected.items } };
                    }
                    const encoded = self.queryEncodedColumns(self.projection_arena.allocator(), context, query, &bound, input, selected.items) catch |err| switch (err) {
                        else => if (@import("errors.zig").isRowEvaluationError(err)) null else return err,
                    };
                    if (encoded) |output| {
                        if (selected.items.len == self.query_remaining) upstream_error = null;
                        if (upstream_error) |err| {
                            if (failure) |out| out.* = err else return err;
                        }
                        self.query_remaining -= selected.items.len;
                        return output;
                    }
                    _ = self.projection_arena.reset(.free_all);
                    const output_errors = try a.alloc(?anyerror, selected.items.len);
                    @memset(output_errors, null);
                    const columns = try a.alloc([]const Datum, self.query_fields.?.len);
                    for (self.query_fields.?, context.binding.columns, columns, 0..) |field, definition, *values, column| {
                        if (query.output_needed != null and !query.output_needed.?[column]) {
                            const nulls = try a.alloc(Datum, selected.items.len);
                            @memset(nulls, .{});
                            values.* = nulls;
                            continue;
                        }
                        if (self.query_plan.?.outputs.ordinals[column] != std.math.maxInt(usize)) {
                            values.* = &.{};
                            continue;
                        }
                        const projected = if (column < context.binding.scalars.projections.len) context.binding.scalars.projections[column] else null;
                        if (projected) |*program| {
                            values.* = try self.batchProgram(a, context, program, bound, output_errors);
                        } else {
                            const ordinal = for (query.source.columns, 0..) |source, index| {
                                if (std.mem.eql(u8, source.internal, field)) break index;
                            } else return error.InvalidSqlBackendResponse;
                            const vector = try a.alloc(Datum, selected.items.len);
                            for (selected.items, vector) |index, *value| value.* = try input.cell(a, index, ordinal);
                            values.* = vector;
                        }
                        for (@constCast(values.*), output_errors) |*value, *err| value.* = describe.coerceDatumTyped(a, value.*, scalar.columnType(definition)) catch |cause| blk: {
                            if (cause == error.OutOfMemory) return cause;
                            err.* = err.* orelse cause;
                            break :blk .{};
                        };
                    }
                    var prefix = selected.items.len;
                    for (output_errors, 0..) |cause, index| if (cause) |err| {
                        prefix = index;
                        upstream_error = err;
                        break;
                    };
                    if (prefix == self.query_remaining and prefix == selected.items.len) upstream_error = null;
                    if (upstream_error) |err| {
                        if (failure) |out| out.* = err else return err;
                    }
                    for (columns, self.query_plan.?.outputs.ordinals) |*column, ordinal| if (ordinal == std.math.maxInt(usize)) {
                        column.* = column.*[0..prefix];
                    };
                    self.query_remaining -= prefix;
                    const view = try a.create(HybridQueryBatch);
                    view.* = .{ .source = .{ .mapped = .{ .source = input, .ordinals = self.query_plan.?.outputs.ordinals, .types = self.query_plan.?.outputs.types, .selection = selected.items[0..prefix] } }, .columns = columns, .ordinals = self.query_plan.?.outputs.ordinals, .count = prefix };
                    return view.batch();
                }
                return .{ .rows = &.{} };
            }
            fn nextQuery(self: *Iterator, alloc: Allocator, query: @FieldType(@FieldType(binding.Node, "operation"), "query")) anyerror!?[]const Datum {
                var context = self.engine.context;
                context.binding = query.binding;
                context.binding.relation = null;
                context.typed_output = true;
                if (self.query_fields == null) {
                    const fields = try self.arena.allocator().alloc([]const u8, query.statement.columns.len);
                    for (query.statement.columns, fields) |column, *field| field.* = if (column.expression != null) "" else column.field;
                    self.query_fields = fields;
                    self.query_skip = try context.offsetCount(query.statement.offset);
                    self.query_remaining = query.statement.capRows(try context.count(query.statement.limit, std.math.maxInt(usize)));
                }
                if (self.query_remaining == 0) return null;
                while (self.query_buffer_index == self.query_buffer.len) {
                    // Keep only one page of input, provider scratch and output.
                    // next() may lend an upstream page until its next pull.
                    // Own buffered cells before advancing across that page.
                    if (!self.scratch.reset(.retain_capacity)) return error.OutOfMemory;
                    const scratch = self.scratch.allocator();
                    self.query_buffer = &.{};
                    self.query_buffer_index = 0;
                    var page_bytes: usize = 0;
                    var rows: std.ArrayList(catalog.Row) = .empty;
                    var cells: std.ArrayList([]const Datum) = .empty;
                    const names = try scratch.alloc([]const u8, query.source.columns.len);
                    for (query.source.columns, names) |column, *name| name.* = column.internal;
                    const layout = try catalog.Row.TypedLayout.init(scratch, names);
                    // Each nested stage leaves room for upstream pages, bindings and spill operators.
                    var ordered_effects = if (context.binding.scalars.predicate) |*program| program.orderedEffects() else false;
                    for (context.binding.scalars.projections) |optional| if (optional) |*program| {
                        ordered_effects = ordered_effects or program.orderedEffects();
                    };
                    const wanted = @min(if (ordered_effects) @as(usize, 1) else self.batch_demand orelse std.math.maxInt(usize), @min(@min(context.limits.page_rows, @max(@as(usize, 1), context.limits.retained_bytes / (16 * 1024 + query.source.columns.len * @sizeOf(Datum) * 16))), self.query_remaining +| self.query_skip));
                    while (rows.items.len < wanted) {
                        // Pure expansion has no physical I/O to amortize.
                        // Keep evaluation prefix-bounded even under residual
                        // filtering; rejected rows continue pulling normally.
                        const input = (if (context.binding.scalars.predicate == null or query.source.replay_policy == .streaming or self.engine.ordered_scan != null)
                            try self.left.?.nextDemand(scratch, wanted - rows.items.len)
                        else
                            try self.left.?.next(scratch)) orelse break;
                        try self.engine.checkpoint();
                        const row = try catalog.Row.fromDatums(scratch, "", layout, input);
                        try rows.append(scratch, row);
                        try cells.append(scratch, try context.binding.scalars.cells(scratch, row));
                        for (input) |cell| page_bytes +|= try operators.datumBytes(cell);
                        if (page_bytes >= context.limits.page_bytes) break;
                    }
                    if (rows.items.len == 0) return null;
                    const predicates = if (context.binding.scalars.predicate) |*program|
                        try @import("decision_eval.zig").evaluateBatchWithLimits(scratch, context.backend.decision_provider, program, cells.items, context.parameters, @import("decision_eval.zig").limitsFor(context.backend))
                    else
                        null;
                    var selected_rows: std.ArrayList(catalog.Row) = .empty;
                    var selected_cells: std.ArrayList([]const Datum) = .empty;
                    for (rows.items, cells.items, 0..) |row, row_cells, index| {
                        if (predicates) |values| {
                            const value = values[index];
                            if (value.sql_null) continue;
                            if (value.value != .bool) return error.SqlTypeMismatch;
                            if (!value.value.bool) continue;
                        }
                        if (self.query_skip != 0) {
                            self.query_skip -= 1;
                            continue;
                        }
                        if (selected_rows.items.len == self.query_remaining) break;
                        try selected_rows.append(scratch, row);
                        try selected_cells.append(scratch, row_cells);
                    }
                    self.query_buffer = try context.projectValuesBatchDemand(scratch, selected_rows.items, self.query_fields.?, selected_cells.items, query.output_needed);
                }
                const values = self.query_buffer[self.query_buffer_index];
                const owned = try alloc.alloc(Datum, values.len);
                for (values, owned) |value, *out| out.* = try operators.cloneDatum(alloc, value);
                self.query_buffer_index += 1;
                self.query_remaining -= 1;
                return owned;
            }

            fn setValues(self: *Iterator, alloc: Allocator, values: []const Datum) ![]const Datum {
                const result = try alloc.alloc(Datum, values.len);
                for (values, result, self.node.columns) |value, *out, column| out.* = try describe.coerceDatumTyped(alloc, value, scalar.columnType(column));
                return result;
            }
            fn nextValues(self: *Iterator, alloc: Allocator) anyerror!?[]const Datum {
                while (self.values_leaf_index < self.values_leaves.len) {
                    if (self.values_leaf == null) {
                        const leaf = self.values_leaves[self.values_leaf_index];
                        if (leaf.columns.len != self.node.columns.len) return error.InvalidSqlBackendResponse;
                        self.values_leaf_coerce = false;
                        for (leaf.columns, self.node.columns) |source, target| {
                            if (source.type != target.type) self.values_leaf_coerce = true;
                        }
                        self.values_leaf = try createContext(self.engine, leaf, self.recursive_id, self.apply_mode);
                        if (self.prefix_producer) self.values_leaf.?.markPrefixProducer();
                    }
                    if (try self.values_leaf.?.next(alloc)) |values| {
                        if (values.len != self.node.columns.len) return error.InvalidSqlBackendResponse;
                        return if (self.values_leaf_coerce) try self.setValues(alloc, values) else values;
                    }
                    self.values_leaf.?.deinit();
                    self.values_leaf = null;
                    self.values_leaf_index += 1;
                }
                return null;
            }
            fn setSlot(self: *Iterator, values: []const Datum, insert: bool) !?usize {
                var hasher = std.hash.Wyhash.init(0);
                for (values) |value| {
                    var bytes: [9]u8 = undefined;
                    bytes[0] = @intFromBool(value.sql_null);
                    std.mem.writeInt(u64, bytes[1..9], if (value.sql_null) 0 else try scalar.semanticHashDatum(value), .little);
                    hasher.update(&bytes);
                }
                const hash = hasher.final();
                var cursor = self.set_heads.get(hash);
                while (cursor) |index| {
                    try self.engine.checkpoint();
                    const entry = self.set_entries.items[index];
                    var equal = true;
                    for (entry.values, values) |a, b| if (a.sql_null != b.sql_null or (!a.sql_null and try scalar.compareDatums(a, b) != .eq)) {
                        equal = false;
                        break;
                    };
                    if (equal) return index;
                    cursor = entry.next;
                }
                if (!insert) return null;
                if (self.set_entries.items.len >= self.engine.context.limits.scan_rows) return error.SqlProgramLimitExceeded;
                const owned = self.arena.allocator();
                const copied = try owned.alloc(Datum, values.len);
                for (values, copied) |value, *out| out.* = try operators.cloneDatum(owned, value);
                const index = self.set_entries.items.len;
                try self.set_entries.append(self.engine.context.alloc, .{ .values = copied, .count = 0, .next = self.set_heads.get(hash) });
                try self.set_heads.put(self.engine.context.alloc, hash, index);
                return index;
            }
            fn nextSet(self: *Iterator, alloc: Allocator, set: @FieldType(@FieldType(binding.Node, "operation"), "set")) anyerror!?[]const Datum {
                if (self.set_external_ready) return self.set_external.?.next(alloc);
                const scratch = &self.scratch;
                if (!self.set_ready) {
                    if (set.kind != .@"union") {
                        while (try self.right.?.next(scratch.allocator())) |values| {
                            const normalized = try self.setValues(scratch.allocator(), values);
                            try self.prepareSetCapacity(normalized, set);
                            if (self.set_external) |state| {
                                try state.add(normalized, true, 1);
                            } else {
                                const index = (try self.setSlot(normalized, true)).?;
                                self.set_entries.items[index].count = std.math.add(usize, self.set_entries.items[index].count, 1) catch return error.SqlProgramLimitExceeded;
                            }
                            if (!scratch.reset(.{ .retain_with_limit = 16 * 1024 })) return error.OutOfMemory;
                        }
                        // Retain only distinct keys/counts after the build side
                        // is consumed, not its materialized projection pages.
                        self.right.?.deinit();
                        self.right = null;
                    }
                    self.set_ready = true;
                }
                while (true) {
                    if (!scratch.reset(.{ .retain_with_limit = 16 * 1024 })) return error.OutOfMemory;
                    const source = if (self.eof) self.right.? else self.left.?;
                    const input = try source.next(scratch.allocator()) orelse {
                        if (!self.eof and set.kind == .@"union") {
                            self.left.?.deinit();
                            self.left = null;
                            self.eof = true;
                            continue;
                        }
                        if (self.set_external) |state| {
                            self.set_external_ready = true;
                            return state.next(alloc);
                        }
                        return null;
                    };
                    const values = try self.setValues(scratch.allocator(), input);
                    var emit = !set.comparesRows();
                    if (!emit) {
                        try self.prepareSetCapacity(values, set);
                        if (self.set_external) |state| {
                            try state.add(values, false, 1);
                            continue;
                        }
                        if (set.kind == .@"union" or (set.kind == .except and !set.all)) {
                            const index = (try self.setSlot(values, true)).?;
                            const entry = &self.set_entries.items[index];
                            emit = entry.count == 0;
                            entry.count = 1;
                        } else if (try self.setSlot(values, false)) |index| {
                            const entry = &self.set_entries.items[index];
                            emit = if (set.kind == .intersect) entry.count != 0 else entry.count == 0;
                            if (entry.count != 0) entry.count = if (set.all) entry.count - 1 else 0;
                        } else emit = set.kind == .except;
                    }
                    if (emit) {
                        const result = try alloc.alloc(Datum, values.len);
                        for (values, result) |value, *out| out.* = try operators.cloneDatum(alloc, value);
                        return result;
                    }
                }
            }

            fn prepareSetCapacity(self: *Iterator, values: []const Datum, set: @FieldType(@FieldType(binding.Node, "operation"), "set")) !void {
                if (self.set_external != null) return;
                const manager = self.engine.context.spill orelse return;
                // Hash state, spill construction and surrounding operators
                // share a single budget. Promote before shared headroom is
                // exhausted even when this set is below its local allowance.
                const alloc = self.engine.context.alloc;
                const workspace = self.engine.context.limits.retained_bytes / 4;
                const available = @import("memory_budget.zig").headroom(alloc) orelse workspace * 2;
                const limit = @min(workspace, available / 2);
                var needed: usize = @sizeOf(SetEntry) + 128;
                for (values) |value| needed +|= try operators.datumBytes(value);
                const retained = self.arena.queryCapacity() +| (self.set_entries.capacity *| @sizeOf(SetEntry)) +| (self.set_heads.capacity() *| 32);
                if (retained +| needed < limit) return;
                const state = try @import("set_spill.zig").State.create(self.engine.context.alloc, manager, switch (set.kind) {
                    .@"union" => .@"union",
                    .intersect => .intersect,
                    .except => .except,
                }, set.all, self.node.columns.len, limit, self.engine.context.limits.scan_rows);
                errdefer state.deinit();
                for (self.set_entries.items) |entry| {
                    try self.engine.checkpoint();
                    try state.add(entry.values, true, entry.count);
                }
                self.set_entries.deinit(self.engine.context.alloc);
                self.set_entries = .empty;
                self.set_heads.deinit(self.engine.context.alloc);
                self.set_heads = .empty;
                _ = self.arena.reset(.free_all);
                self.set_external = state;
            }

            fn keys(self: *Iterator, alloc: Allocator, programs: []const scalar.Program, values: []const Datum) ![]const Datum {
                const result = try alloc.alloc(Datum, programs.len);
                for (programs, result) |program, *out| out.* = try self.engine.context.evaluate(alloc, program, values);
                return result;
            }
            fn keyBatch(self: *Iterator, a: Allocator, programs: []const scalar.Program, batch: @import("execution_batch.zig").Batch, errors: ?[]?anyerror) ![]const []const Datum {
                const count = batch.len();
                const keys_ = try a.alloc([]const Datum, count);
                if (programs.len == 0) {
                    // One local chain, no coercion or key material. Both probe
                    // paths charge every candidate and evaluate the original
                    // ON predicate before recording an outer-join match.
                    @memset(keys_, &.{});
                    return keys_;
                }
                const cells = try a.alloc(Datum, count * programs.len);
                @memset(cells, .{});
                for (keys_, 0..) |*row, index| row.* = cells[index * programs.len ..][0..programs.len];
                const native_values = if (batch == .columns) blk: {
                    const pointers = try a.alloc(*const scalar.Program, programs.len);
                    for (programs, pointers) |*program, *pointer| pointer.* = program;
                    break :blk @import("vector_eval.zig").evaluateColumnsManyScheduled(a, pointers, batch.columns.page, batch.columns.definitions, self.engine.context.parameters, self.engine.context.backend.execution_io) catch |err| {
                        if (errors == null) return err;
                        break :blk null;
                    };
                } else null;
                for (programs, 0..) |*program, slot| {
                    const values = (switch (batch) {
                        .rows => |rows| @import("vector_eval.zig").evaluate(a, program, rows, self.engine.context.parameters),
                        .columns => if (native_values) |vectors| vectors[slot] else null,
                        else => @import("vector_eval.zig").evaluateBatch(a, program, batch, self.engine.context.parameters),
                    }) catch |err| blk: {
                        if (errors == null) return err;
                        break :blk null;
                    };
                    for (0..count) |index| {
                        if (errors) |flags| if (flags[index] != null) continue;
                        cells[index * programs.len + slot] = if (values) |vector| vector[index] else self.engine.context.evaluate(a, program.*, try self.scalar_row.fill(self.engine.context.alloc, a, program, batch, index)) catch |err| blk: {
                            if (errors) |flags| {
                                flags[index] = err;
                                break :blk .{};
                            }
                            return err;
                        };
                    }
                }
                return keys_;
            }
            fn fillProbes(self: *Iterator, programs: []const scalar.Program) !bool {
                if (self.probe_input_error) |err| return err;
                if (self.probe_source_exhausted) return false;
                _ = self.probe_arena.reset(.free_all);
                const a = self.probe_arena.allocator();
                const count = @min(self.batch_demand orelse std.math.maxInt(usize), @min(self.engine.context.limits.executionRows(), @max(@as(usize, 1), self.engine.context.limits.retained_bytes / (16 * 1024 + self.left.?.node.columns.len * @sizeOf(Datum) * 16))));
                self.probe_payload = self.left.?.nextBatch(a, count, &self.probe_input_error) catch |err| blk: {
                    self.probe_input_error = err;
                    break :blk .{ .rows = &.{} };
                };
                self.probe_index = 0;
                if (self.probe_payload.len() == 0) {
                    self.probe_source_exhausted = true;
                    if (self.probe_input_error) |err| return err;
                    return false;
                }
                self.probe_errors = try a.alloc(?anyerror, self.probe_payload.len());
                @memset(self.probe_errors, null);
                const keys_ = try self.keyBatch(a, programs, self.probe_payload, self.probe_errors);
                self.probe_batch = self.hash_join.?.probeBatch(a, keys_) catch blk: {
                    const probes = try a.alloc(operators.HashJoin.Probe, keys_.len);
                    for (keys_, probes, self.probe_errors) |keys__, *probe_, *failure| {
                        probe_.* = self.hash_join.?.probe(keys__) catch |err| inner: {
                            failure.* = failure.* orelse err;
                            break :inner .{ .owner = self.hash_join.?, .keys = keys__, .cursor = null };
                        };
                    }
                    break :blk probes;
                };
                return true;
            }
            fn combine(self: *Iterator, alloc: Allocator, left: ?[]const Datum, right: ?[]const Datum) ![]const Datum {
                const width = self.node.operation.join.left.columns.len;
                const values = try alloc.alloc(Datum, self.node.columns.len);
                @memset(values, .{});
                if (if (self.flipped_join) right else left) |cells| @memcpy(values[0..width], cells);
                if (if (self.flipped_join) left else right) |cells| @memcpy(values[width..], cells);
                if (self.node.operation.join.output_order) |order| {
                    const logical = try alloc.alloc(Datum, values.len);
                    for (logical, order) |*value, ordinal| value.* = values[ordinal];
                    return logical;
                }
                return values;
            }
            fn nextPartitionJoin(self: *Iterator, alloc: Allocator, join: @FieldType(@FieldType(binding.Node, "operation"), "join")) anyerror!?[]const Datum {
                const owner = self.partition_join.?;
                while (try owner.next()) |pair| {
                    try self.engine.checkpoint();
                    _ = self.scratch.reset(.free_all);
                    const values = try self.combine(self.scratch.allocator(), pair.left, pair.right);
                    if (pair.match) |index| {
                        if (join.condition) |program| {
                            const accepted = try self.engine.context.evaluate(self.scratch.allocator(), program, values);
                            if (accepted.sql_null) continue;
                            if (accepted.value != .bool) return error.SqlTypeMismatch;
                            if (!accepted.value.bool) continue;
                        }
                        try owner.accept(index);
                    }
                    const result = try alloc.alloc(Datum, values.len);
                    for (values, result) |value, *out| out.* = try operators.cloneDatum(alloc, value);
                    return result;
                }
                return null;
            }
            pub fn sampleReduction(self: *Iterator, key_columns: []const u32) !bool {
                // Cost sampling must not derive a distinct count from
                // protected keys or from a privately selected population.
                if (self.node.private_rows != 0) return false;
                if (self.engine.managed_sources) for (key_columns) |position| {
                    if (self.engine.publicLineage(self.node, position) == null) return false;
                };
                std.debug.assert(self.sampled == null and self.sample_arena == null);
                self.sample_arena = .init(self.engine.context.alloc);
                const a = self.sample_arena.?.allocator();
                const batch = try self.nextBatch(a, @min(128, self.engine.context.limits.executionRows()), null);
                self.sampled = batch;
                self.sampled_index = 0;
                if (batch.len() == 0) return false;
                var distinct: std.AutoHashMapUnmanaged(u64, void) = .empty;
                defer distinct.deinit(a);
                // Hashes guide costs only; exact reducers still compare keys.
                for (0..batch.len()) |row| {
                    var hash = std.hash.Wyhash.init(0);
                    for (key_columns) |column| {
                        const value = try batch.cell(a, row, column);
                        var bytes: [9]u8 = undefined;
                        bytes[0] = @intFromBool(value.sql_null);
                        std.mem.writeInt(u64, bytes[1..9], if (value.sql_null) 0 else try scalar.semanticHashDatum(value), .little);
                        hash.update(&bytes);
                    }
                    try distinct.put(a, hash.final(), {});
                }
                return distinct.count() * 4 <= batch.len() * 3;
            }
            /// Only direct public keys from the captured scans can
            /// eliminate rows before field decryption.
            fn publicJoinColumn(self: *Iterator, source: *const binding.Node, program: scalar.Program) ?catalog.Column {
                if (source.operation != .scan or program.instructions.len != 1 or program.root != 0) return null;
                const ins = program.instructions[0];
                if (ins.operation != .column) return null;
                const origin = self.engine.publicLineage(source, ins.operation.column) orelse return null;
                const relation = self.engine.context.binding.relation orelse return null;
                const table = relation.scans[origin.scan_index].table;
                const column = table.column(origin.name) catch return null;
                if (table.isManagedPrivateColumn(column) or column.type != ins.type.kind or
                    column.domain_view != null or column.enum_view != null or column.numeric_modifier != null or
                    ins.type.domain_binding != null or ins.type.enum_view != null or ins.type.enum_reference != null) return null;
                const canonical = @import("index_access.zig").canonicalElement;
                const element = canonical(column.type, column.element_type);
                if (element != canonical(column.type, ins.type.element_type)) return null;
                switch (column.type) {
                    .string => if (element != .text) return null,
                    .integer, .boolean => {},
                    else => return null,
                }
                return column;
            }

            fn prepareManagedProbe(self: *Iterator, join: JoinPlan) !void {
                if (self.recursive_id != null or self.apply_mode or join.correlation or join.membership != null or
                    self.scan_filter != null or self.partition_join != null or self.engine.allow_runtime_filters) return;
                const probe_input = self.left.?;
                if (probe_input.node.operation != .scan or probe_input.cached_reader != null or self.right.?.node.operation != .scan) return;
                const cursor = self.engine.cursors[probe_input.node.operation.scan.index];
                const access = cursor.managed_access orelse return;
                if (access.private_cells_per_row == 0 or access.candidate_limit_per_shard != 0) return;
                const probe_keys = if (self.flipped_join) join.right_keys else join.left_keys;
                const build_keys = if (self.flipped_join) join.left_keys else join.right_keys;
                if (probe_keys.len > catalog.ManagedProbe.max_keys or probe_keys.len != build_keys.len) return;
                var fields: [catalog.ManagedProbe.max_keys][]const u8 = undefined;
                for (probe_keys, build_keys, 0..) |lhs, rhs, i| {
                    const l = self.publicJoinColumn(probe_input.node, lhs) orelse return;
                    const r = self.publicJoinColumn(self.right.?.node, rhs) orelse return;
                    const canonical = @import("index_access.zig").canonicalElement;
                    if (l.type != r.type or canonical(l.type, l.element_type) != canonical(r.type, r.element_type)) return;
                    fields[i] = if (std.mem.eql(u8, l.name, "_id")) "_id" else l.path;
                }
                const candidates = self.hash_join.?.candidateKeys(probe_keys.len) orelse return;
                // The statement has already admitted, captured and confirmed
                // both sides. An empty or all-NULL public build admits no
                // match anywhere, even for a remote reader. Satisfy the
                // probe locally and release its untouched snapshot normally.
                if (candidates.empty()) {
                    try self.engine.checkpoint();
                    probe_input.eof = true;
                    return;
                }
                if (cursor.next_managed_probe == null or cursor.next_columns != null) return;
                probe_input.managed_probe = .{
                    .columns = try self.engine.cache_arena.allocator().dupe([]const u8, fields[0..probe_keys.len]),
                    .candidates = candidates,
                };
            }
            pub fn prepareScanFilter(self: *Iterator, programs: []const scalar.Program) !void {
                const columns = try self.engine.context.alloc.alloc(@import("dynamic_filter.zig").Column, programs.len);
                defer self.engine.context.alloc.free(columns);
                const index = self.engine.probeColumns(self.left.?.node, programs, columns) orelse return;
                const cursor = self.engine.cursors[index];
                if (cursor.set_dynamic_filter == null) return;
                self.scan_filter_cursor = index;
                const exact = if (cursor.wants_exact_filter) |wants| try wants(cursor.ptr, columns) else false;
                self.scan_filter = try @import("dynamic_filter.zig").Filter.createWithSpill(self.engine.context.alloc, columns, self.engine.context.limits.retained_bytes / 32, if (exact) self.engine.context.spill else null);
            }
            fn membershipCheckpoint(raw: *anyopaque) !void {
                const engine: *Self = @ptrCast(@alignCast(raw));
                try engine.checkpoint();
            }
            fn nextMembership(self: *Iterator, alloc: Allocator, join: @FieldType(@FieldType(binding.Node, "operation"), "join")) anyerror!?[]const Datum {
                const correlations = join.membership.?.correlations;
                const shared = (self.recursive_id != null or self.apply_mode) and outerMask(join.right) == 0 and (self.recursive_id == null or !dependsOn(join.right, self.recursive_id.?));
                if (self.membership_index == null and shared) if (self.engine.static_memberships.get(self.node)) |index| {
                    self.membership_index = index;
                    self.borrowed_membership = true;
                };
                if (self.membership_index == null) {
                    self.membership_index = try operators.TupleMembership.create(self.engine.context.alloc, join.right_keys.len, .{ .rows = self.engine.context.limits.scan_rows, .bytes = self.engine.context.limits.retained_bytes, .work = self.engine.context.limits.scan_rows *| 64 }, .{ .ptr = self.engine, .call = membershipCheckpoint });
                    while (true) {
                        try self.engine.checkpoint();
                        if (!self.scratch.reset(.retain_capacity)) return error.OutOfMemory;
                        const a = self.scratch.allocator();
                        const row = try self.right.?.next(a) orelse break;
                        const keys_ = try self.keys(a, join.right_keys, row);
                        const null_correlation = for (keys_[0..correlations]) |key| {
                            if (key.sql_null) break true;
                        } else false;
                        if (!null_correlation) try self.membership_index.?.add(keys_);
                    }
                    try self.membership_index.?.seal();
                    self.right.?.deinit();
                    self.right = null;
                    if (shared) {
                        try self.engine.static_memberships.put(self.engine.cache_arena.allocator(), self.node, self.membership_index.?);
                        self.borrowed_membership = true;
                    }
                }
                const row = try self.left.?.next(alloc) orelse return null;
                if (!self.scratch.reset(.retain_capacity)) return error.OutOfMemory;
                const keys_ = try self.keys(self.scratch.allocator(), join.left_keys, row);
                const null_correlation = for (keys_[0..correlations]) |key| {
                    if (key.sql_null) break true;
                } else false;
                const truth = if (null_correlation) .no else try self.membership_index.?.probe(keys_);
                const output = try alloc.alloc(Datum, row.len + 1);
                @memcpy(output[0..row.len], row);
                output[row.len] = switch (truth) {
                    .yes => Datum.json(.{ .bool = true }),
                    .no => Datum.json(.{ .bool = false }),
                    .unknown => .{},
                };
                return output;
            }
            const JoinRow = struct { probe: ?usize, build: ?usize };
            /// The iterator pins one probe cohort and its sealed build relation
            /// until the next pull. Only bounded row-pair descriptors are staged.
            const JoinBatch = struct {
                probe: @import("execution_batch.zig").Batch,
                build: *const @import("typed_store.zig").Store,
                rows: []const JoinRow,
                left_width: usize,
                width: usize,
                flipped: bool,
                output_order: ?[]const usize = null,
                probe_complete: bool = true,
                build_complete: bool = true,
                const Location = struct { build: bool, index: ?usize, column: usize };
                fn locate(self: @This(), row: usize, column: usize) !Location {
                    if (row >= self.rows.len or column >= self.width) return error.InvalidSqlBackendResponse;
                    const original = if (self.output_order) |order| order[column] else column;
                    const build = (original < self.left_width) == self.flipped;
                    return .{ .build = build, .index = if (build) self.rows[row].build else self.rows[row].probe, .column = if (original < self.left_width) original else original - self.left_width };
                }
                fn cell(raw: *anyopaque, a: Allocator, row: usize, column: usize) anyerror!Datum {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    const source = try self.locate(row, column);
                    const index = source.index orelse return .{};
                    return if (source.build) self.build.cell(a, index, source.column) else self.probe.cell(a, index, source.column);
                }
                fn json(raw: *anyopaque, row: usize, column: usize) anyerror!?[]const u8 {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    const source = try self.locate(row, column);
                    const index = source.index orelse return null;
                    return if (source.build) self.build.encodedJson(index, source.column) else self.probe.encodedJson(index, source.column);
                }
                fn frozen(raw: *anyopaque, row: usize, column: usize) anyerror!?@import("execution_batch.zig").FrozenJson {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    const source = try self.locate(row, column);
                    const index = source.index orelse return null;
                    return if (source.build) self.build.frozenJson(index, source.column) else self.probe.frozenJson(index, source.column);
                }
                fn identity(raw: *anyopaque, row: usize, column: usize) anyerror!?u64 {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    const source = try self.locate(row, column);
                    // Identity availability must be uniform across the batch.
                    // A producer may use every u64 identity, so an outer NULL
                    // cannot safely borrow an otherwise unused sentinel.
                    if (!(if (source.build) self.build_complete else self.probe_complete)) return null;
                    const index = source.index orelse return null;
                    return if (source.build) self.build.dictionaryId(index, source.column) else self.probe.dictionaryIdentity(index, source.column);
                }
                fn bytes(self: @This(), a: Allocator, row: usize) !usize {
                    var total: usize = 0;
                    for (0..self.width) |column| {
                        const source = try self.locate(row, column);
                        const index = source.index orelse continue;
                        total +|= if (source.build) try self.build.cellBytes(a, index, source.column) else try self.probe.cellBytes(a, index, source.column);
                    }
                    return total;
                }
                fn physical(raw: *anyopaque, a: Allocator, column: usize, selected: ?[]const usize) anyerror!?@import("execution_batch.zig").PhysicalColumn {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    const count = if (selected) |indices| indices.len else self.rows.len;
                    if (count == 0) return null;
                    const source = try self.locate(if (selected) |indices| indices[0] else 0, column);
                    const positions = try a.alloc(usize, count);
                    for (positions, 0..) |*position, lane| {
                        const location = try self.locate(if (selected) |indices| indices[lane] else lane, column);
                        position.* = location.index orelse return null;
                    }
                    if (!source.build) return self.probe.physicalColumnSelected(a, source.column, positions);
                    const retained_batch: @import("execution_batch.zig").Batch = .{ .retained = .{ .store = self.build, .begin = 0, .count = self.build.len } };
                    return retained_batch.physicalColumnSelected(a, source.column, positions);
                }
                fn decimal(raw: *anyopaque, a: Allocator, column: usize, selected: ?[]const usize) anyerror!?@import("execution_batch.zig").DecimalColumn {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    const count = if (selected) |indices| indices.len else self.rows.len;
                    if (count == 0) return null;
                    const source = try self.locate(if (selected) |indices| indices[0] else 0, column);
                    const positions = try a.alloc(usize, count);
                    for (positions, 0..) |*position, lane| {
                        const location = try self.locate(if (selected) |indices| indices[lane] else lane, column);
                        position.* = location.index orelse return null;
                    }
                    const build: @import("execution_batch.zig").Batch = .{ .retained = .{ .store = self.build, .begin = 0, .count = self.build.len } };
                    return (if (source.build) build else self.probe).decimalColumnSelected(a, source.column, positions);
                }
                fn batch(self: *@This()) @import("execution_batch.zig").Batch {
                    return .{ .reader = .{ .ptr = self, .read = cell, .read_json = json, .read_frozen = frozen, .read_identity = identity, .read_decimal_selected = decimal, .read_physical_selected = physical, .count = self.rows.len, .width = self.width } };
                }
            };
            fn physicalJoinKind(self: *const Iterator, join: JoinPlan) @FieldType(JoinPlan, "kind") {
                return if (self.flipped_join) switch (join.kind) {
                    .right => .left,
                    .left => .right,
                    else => join.kind,
                } else join.kind;
            }
            fn acceptMatch(self: *Iterator, join: JoinPlan, index: usize) !void {
                self.left_matched = true;
                // Only unmatched build output consumes the flag. Marking
                // every inner match rewrites a whole authenticated spill page.
                const kind = self.physicalJoinKind(join);
                if (kind == .right or kind == .full) try self.hash_join.?.markMatched(index);
            }
            fn nextJoinRow(self: *Iterator, join: JoinPlan, may_advance: bool) anyerror!?JoinRow {
                const kind = self.physicalJoinKind(join);
                while (true) {
                    try self.engine.checkpoint();
                    if (self.probe) |*probe| {
                        while (try probe.next()) |match| {
                            try self.engine.checkpoint();
                            const pair: JoinRow = .{ .probe = self.probe_index - 1, .build = match.index };
                            if (join.condition == null) {
                                try self.acceptMatch(join, match.index);
                            }
                            return pair;
                        }
                        // Residual admission must run before deciding whether
                        // this probe needs an outer NULL row. Keep the probe
                        // cohort pinned until its staged candidates are checked.
                        if (join.condition != null and !may_advance) return null;
                        self.probe = null;
                        if (!self.left_matched and (kind == .left or kind == .full))
                            return .{ .probe = self.probe_index - 1, .build = null };
                    }
                    if (self.eof) {
                        if (kind == .right or kind == .full) if (try self.hash_join.?.unmatched(&self.unmatched_index)) |match|
                            return .{ .probe = null, .build = match.index };
                        return null;
                    }
                    if (self.probe_index == self.probe_payload.len()) {
                        // Previously delivered pairs still borrow this cohort.
                        if (!may_advance) return null;
                        if (!try self.fillProbes(if (self.flipped_join) join.right_keys else join.left_keys)) {
                            self.eof = true;
                            continue;
                        }
                    }
                    if (self.probe_errors[self.probe_index]) |err| return err;
                    self.left_values = null;
                    self.left_matched = false;
                    self.probe = self.probe_batch[self.probe_index];
                    self.probe_index += 1;
                }
            }
            fn nextHashJoinBatch(self: *Iterator, a: Allocator, maximum: usize, join: JoinPlan, failure: ?*?anyerror) anyerror!@import("execution_batch.zig").Batch {
                while (true) {
                    _ = self.projection_arena.reset(.retain_capacity);
                    const work = self.projection_arena.allocator();
                    var rows: std.ArrayList(JoinRow) = .empty;
                    var upstream_error: ?anyerror = null;
                    while (rows.items.len < maximum) {
                        const pair = (self.nextJoinRow(join, rows.items.len == 0) catch |err| blk: {
                            upstream_error = err;
                            break :blk null;
                        }) orelse break;
                        try rows.append(work, pair);
                        // Only pair descriptors are retained. Borrowed payloads
                        // remain charged to the pinned probe/build owners.
                        if (rows.items.len * @sizeOf(JoinRow) >= self.engine.context.limits.retained_bytes / 32) break;
                    }
                    const staged = rows.items.len;
                    var candidate: JoinBatch = .{ .probe = self.probe_payload, .build = &self.hash_join.?.value_columns, .rows = rows.items, .left_width = join.left.columns.len, .width = self.node.columns.len, .flipped = self.flipped_join, .output_order = join.output_order };
                    for (candidate.rows) |pair| {
                        if (pair.probe == null) candidate.probe_complete = false;
                        if (pair.build == null) candidate.build_complete = false;
                    }
                    if (join.condition) |*program| if (staged != 0) {
                        var inner: std.ArrayList(usize) = .empty;
                        for (candidate.rows, 0..) |pair, row| if (pair.probe != null and pair.build != null) try inner.append(work, row);
                        const errors = try work.alloc(?anyerror, inner.items.len);
                        @memset(errors, null);
                        const input = try candidate.batch().select(work, inner.items);
                        const accepted = if (inner.items.len != 0) try self.batchProgram(work, self.engine.context, program, input, errors) else &.{};
                        var lane: usize = 0;
                        var count: usize = 0;
                        for (rows.items) |pair| {
                            // Null-extended rows never evaluate ON expressions.
                            if (pair.probe != null and pair.build != null) {
                                const cause = errors[lane];
                                const value = accepted[lane];
                                lane += 1;
                                if (cause) |err| {
                                    upstream_error = err;
                                    break;
                                }
                                if (value.sql_null) continue;
                                if (value.value != .bool) {
                                    upstream_error = error.SqlTypeMismatch;
                                    break;
                                }
                                if (!value.value.bool) continue;
                                try self.acceptMatch(join, pair.build.?);
                            }
                            rows.items[count] = pair;
                            count += 1;
                        }
                        rows.items.len = count;
                    };
                    if (upstream_error) |err| {
                        if (failure) |out| out.* = err else return err;
                    }
                    if (rows.items.len == 0 and staged != 0 and upstream_error == null) continue;
                    const view = try a.create(JoinBatch);
                    view.* = candidate;
                    view.rows = try a.dupe(JoinRow, rows.items);
                    for (view.rows) |row| {
                        if (row.probe == null) view.probe_complete = false;
                        if (row.build == null) view.build_complete = false;
                    }
                    return view.batch();
                }
            }
            const JoinPlan = @FieldType(@FieldType(binding.Node, "operation"), "join");
            fn prepareJoin(self: *Iterator, join: JoinPlan) anyerror!void {
                const kind = self.physicalJoinKind(join);
                const build = if (self.flipped_join) join.left else join.right;
                const shared = (self.recursive_id != null or self.apply_mode) and outerMask(build) == 0 and (self.recursive_id == null or !dependsOn(build, self.recursive_id.?)) and kind != .right and kind != .full;
                if (self.hash_join == null and shared) if (self.engine.static_hashes.get(self.node)) |cached| {
                    self.hash_join = cached;
                    self.borrowed_hash = true;
                };
                if (self.partition_join != null) return;
                if (self.hash_join == null) {
                    // A full build table must still be exportable: partition metadata,
                    // encoded spill buffers and the borrowed input batch coexist
                    // until its last retained row has been transferred. Reserve
                    // that lane before admitting build payloads, not after OOM.
                    // Protected joins also retain decoded private pages and ciphertext
                    // during transfer. Leave room for both scans under the live
                    // transport budget, which can be below the statement limit.
                    const protected = self.engine.managed_plaintext;
                    const build_bytes = self.engine.hashBudget(shared);
                    if (self.engine.context.limits.profile) |profile| if (self.profile_id) |index| {
                        profile.nodes.items[index].hash_build = if (self.flipped_join) .left else .right;
                        profile.nodes.items[index].hash_budget_bytes = build_bytes;
                    };
                    self.hash_join = try operators.HashJoin.create(self.engine.context.alloc, .{ .rows = self.engine.context.limits.scan_rows, .bytes = build_bytes, .spill = self.engine.context.spill, .widen_control = .{ .ptr = self.engine.context.backend.ptr, .check = self.engine.context.backend.vtable.checkpoint } });
                    const paired = binding.JoinPlanning.hasPairedHashKey(join);
                    if (paired and !shared and kind != .left and kind != .full) try self.prepareScanFilter(if (self.flipped_join) join.right_keys else join.left_keys);
                    var scratch = std.heap.ArenaAllocator.init(self.engine.context.alloc);
                    defer scratch.deinit();
                    while (true) {
                        _ = scratch.reset(.free_all);
                        const a = scratch.allocator();
                        const count = @min(self.engine.context.limits.executionRows(), @max(@as(usize, 1), self.engine.context.limits.retained_bytes / (16 * 1024 + self.right.?.node.columns.len * @sizeOf(Datum) * 16)));
                        const batch = try self.right.?.nextBatch(a, count, null);
                        if (batch.len() == 0) break;
                        const keys_ = try self.keyBatch(a, if (self.flipped_join) join.left_keys else join.right_keys, batch, null);
                        // Keep the probe side streaming for managed joins. A
                        // partitioned join would spool both private inputs and
                        // split the bounded workspace across multiple workers.
                        // Partitioning a residual-only comparison cannot reduce
                        // the build and would also spool the streaming probe.
                        // Partitioning also destroys probe order. The normal
                        // hash spill keeps the left stream in selection order.
                        if (paired and !protected and !shared and !join.left.selection_order and self.engine.context.spill != null) {
                            if (self.partition_join) |owner| {
                                try owner.addBatch(true, batch, keys_, 0);
                            } else {
                                const consumed = try self.hash_join.?.addBatchUntilFull(a, batch, keys_);
                                if (consumed != batch.len()) {
                                    // The partition workspace coexists with input decode,
                                    // the enclosing operator, and result delivery. Reserve
                                    // a statement lane for those consumers before assigning
                                    // the remaining workspace to serial or parallel builds.
                                    const workspace = build_bytes;
                                    const owner = try @import("partition_join.zig").Join.create(self.engine.context.alloc, self.engine.context.spill.?, workspace, self.engine.context.limits.scan_rows, self.engine.context.limits.retained_bytes / 8, kind == .left or kind == .full, kind == .right or kind == .full);
                                    self.partition_join = owner;
                                    var transfer = std.heap.ArenaAllocator.init(self.engine.context.alloc);
                                    defer transfer.deinit();
                                    var index: usize = 0;
                                    while (try self.hash_join.?.unmatched(&index)) |match| {
                                        _ = transfer.reset(.retain_capacity);
                                        try owner.addBatch(true, try match.valuesBatch(transfer.allocator()), &.{try match.materializeKeys(transfer.allocator())}, 0);
                                    }
                                    self.hash_join.?.deinit();
                                    self.hash_join = null;
                                    try owner.addBatch(true, batch, keys_, consumed);
                                }
                            }
                        } else try self.hash_join.?.addBatch(a, batch, keys_);
                        if (self.scan_filter) |filter| for (keys_) |key_values| try filter.add(key_values);
                    }
                    if (self.scan_filter) |filter| {
                        filter.sealed = true;
                        const cursor = self.engine.cursors[self.scan_filter_cursor.?];
                        _ = try cursor.set_dynamic_filter.?(cursor.ptr, filter);
                    }
                    if (self.partition_join) |owner| {
                        if (!Adapter.hasPatterns(self.node, 0) and (join.condition == null or !@import("decision_eval.zig").hasExternal(&join.condition.?))) owner.evaluation = .{
                            .condition = if (self.node.operation.join.condition) |*program| program else null,
                            .parameters = self.engine.context.parameters,
                            .limits = @import("decision_eval.zig").limitsFor(self.engine.context.backend),
                            .left_width = self.left.?.node.columns.len,
                            .right_width = self.right.?.node.columns.len,
                            .flipped = self.flipped_join,
                            .output_order = join.output_order,
                        };
                        while (true) {
                            if (!scratch.reset(.retain_capacity)) return error.OutOfMemory;
                            const a = scratch.allocator();
                            const count = @min(self.engine.context.limits.executionRows(), @max(@as(usize, 1), self.engine.context.limits.retained_bytes / (16 * 1024 + self.left.?.node.columns.len * @sizeOf(Datum) * 16)));
                            const batch = try self.left.?.nextBatch(a, count, null);
                            if (batch.len() == 0) break;
                            const keys_ = try self.keyBatch(a, if (self.flipped_join) join.right_keys else join.left_keys, batch, null);
                            try owner.addBatch(false, batch, keys_, 0);
                        }
                        if (self.hash_join) |hash| hash.deinit();
                        self.hash_join = null;
                        self.partition_join = owner;
                        // Both inputs now belong to the spill files. Release their
                        // decode arena before building or probing a partition;
                        // return expressions execute before deferred cleanup.
                        _ = scratch.reset(.free_all);
                        return;
                    }
                    // Only the unpreserved probe may lose rows. A local
                    // owner borrows the completed build for one page at a
                    // time, before it opens private cells. No RPC sees it.
                    if (paired and !shared and kind != .left and kind != .full)
                        try self.prepareManagedProbe(join);
                    if (shared) {
                        try self.engine.static_hashes.put(self.engine.cache_arena.allocator(), self.node, self.hash_join.?);
                        self.borrowed_hash = true;
                    }
                }
            }
            fn nextJoin(self: *Iterator, alloc: Allocator, join: JoinPlan) anyerror!?[]const Datum {
                if ((join.kind == .inner or join.kind == .cross) and join.membership == null and join.condition == null and join.left_keys.len == 0 and join.right_keys.len == 0 and self.right.?.node.operation == .outer_ref) {
                    if (!self.emitted) {
                        self.left_values = try self.right.?.next(self.arena.allocator());
                        self.emitted = true;
                    }
                    if (self.left_values == null) return null;
                    const input = (try self.left.?.nextDemand(alloc, self.batch_demand orelse std.math.maxInt(usize))) orelse return null;
                    const row = try self.combine(alloc, input, self.left_values);
                    for (@constCast(row)) |*cell| cell.* = try operators.cloneDatum(alloc, cell.*);
                    return row;
                }
                if (join.membership != null) return self.nextMembership(alloc, join);
                try self.prepareJoin(join);
                if (self.partition_join != null) return self.nextPartitionJoin(alloc, join);
                const kind = self.physicalJoinKind(join);
                while (true) {
                    try self.engine.checkpoint();
                    if (self.probe) |*probe| {
                        while (try probe.next()) |match| {
                            try self.engine.checkpoint();
                            // Reuse the working set across this probe batch.
                            // Only accepted rows transfer payload ownership to the caller.
                            if (!self.scratch.reset(.retain_capacity)) return error.OutOfMemory;
                            if (self.left_values == null) self.left_values = try self.probe_payload.row(self.probe_arena.allocator(), self.probe_index - 1);
                            const values = try self.combine(self.scratch.allocator(), self.left_values, try match.materializeValues(self.scratch.allocator()));
                            if (join.condition) |program| {
                                const accepted = try self.engine.context.evaluate(self.scratch.allocator(), program, values);
                                if (accepted.sql_null) continue;
                                if (accepted.value != .bool) return error.SqlTypeMismatch;
                                if (!accepted.value.bool) continue;
                            }
                            try self.acceptMatch(join, match.index);
                            const owned = try alloc.alloc(Datum, values.len);
                            for (values, owned) |value, *cell| cell.* = try operators.cloneDatum(alloc, value);
                            return owned;
                        }
                        self.probe = null;
                        if (!self.left_matched and (kind == .left or kind == .full)) {
                            const left = self.left_values orelse try self.probe_payload.row(self.probe_arena.allocator(), self.probe_index - 1);
                            const row = try self.combine(alloc, left, null);
                            for (@constCast(row)) |*cell| cell.* = try operators.cloneDatum(alloc, cell.*);
                            return row;
                        }
                    }
                    if (self.eof) {
                        if (kind == .right or kind == .full) {
                            if (try self.hash_join.?.unmatched(&self.unmatched_index)) |match| {
                                if (!self.scratch.reset(.retain_capacity)) return error.OutOfMemory;
                                const right = try match.materializeValues(self.scratch.allocator());
                                const row = try self.combine(alloc, null, right);
                                for (@constCast(row)) |*cell| cell.* = try operators.cloneDatum(alloc, cell.*);
                                return row;
                            }
                        }
                        return null;
                    }
                    if (self.probe_index == self.probe_payload.len()) {
                        // Release exceptional scratch growth at batch boundaries,
                        // where it cannot cause repeated allocation per candidate.
                        if (!self.scratch.reset(.{ .retain_with_limit = 64 * 1024 })) return error.OutOfMemory;
                        if (!try self.fillProbes(if (self.flipped_join) join.right_keys else join.left_keys)) {
                            self.eof = true;
                            continue;
                        }
                    }
                    if (self.probe_errors[self.probe_index]) |err| return err;
                    self.left_values = null;
                    self.left_matched = false;
                    self.probe = self.probe_batch[self.probe_index];
                    self.probe_index += 1;
                }
            }
        };

        // The weighted producer is demand-driven just like unit-row replay:
        // immutable source bags retain compression without eagerly evaluating
        // a discarded SQL tail or consuming later statement effects.
        const WeightedReplayProducer = struct {
            alloc: Allocator,
            reader: *WeightedReader,
            node: *const binding.Node,
            arena: std.heap.ArenaAllocator,
            page: ?catalog.Page = null,
            index: usize = 0,
            fn pull(raw: *anyopaque, a: Allocator) !?Replay.Producer.Weighted {
                const self: *@This() = @ptrCast(@alignCast(raw));
                while (self.page == null or self.index == self.page.?.rows.len) {
                    if (self.page) |*page| page.deinit();
                    self.page = null;
                    _ = self.arena.reset(.free_all);
                    if (self.reader.done) return null;
                    self.page = try self.reader.next(self.arena.allocator(), 1);
                    self.index = 0;
                    const slots = self.page.?.aggregate_slots orelse return error.InvalidSqlBackendResponse;
                    if (slots.len != 1 or slots[0] != 0) return error.InvalidSqlBackendResponse;
                }
                const index = self.index;
                self.index += 1;
                const values = try a.alloc(Datum, self.node.columns.len);
                for (self.node.columns, values) |column, *value| value.* = try self.page.?.rows[index].cell(column.internal);
                return .{ .values = values, .count = self.page.?.weight(index) };
            }
            fn close(raw: *anyopaque) void {
                const self: *@This() = @ptrCast(@alignCast(raw));
                if (self.page) |*page| page.deinit();
                self.reader.deinit();
                self.arena.deinit();
                self.alloc.destroy(self);
            }
        };

        const WeightedReader = struct {
            const Plan = @import("weighted_relation.zig").Plan;
            engine: *Self,
            plan: Plan,
            left: ?*WeightedReader = null,
            right: ?*WeightedReader = null,
            ordinary: ?*Iterator = null,
            fallback: bool = false,
            side_count: usize = 0,
            side_weight: catalog.Count = catalog.Count.init(0),
            replay_reader: ?*Replay.Reader = null,
            membership_index: ?*operators.TupleMembership = null,
            unmatched_index: usize = 0,
            graph_done: bool = false,
            cross_arena: ?std.heap.ArenaAllocator = null,
            join_scratch: ?std.heap.ArenaAllocator = null,
            cross_page: ?catalog.Page = null,
            cross_row: usize = 0,
            join_hash: ?*operators.HashJoin = null,
            join_probe: ?operators.HashJoin.Probe = null,
            join_matched: bool = false,
            window_cursor: ?*@import("result_cursor.zig").Cursor = null,
            singleton_ready: bool = false,
            tagged: bool = false,
            compressed: bool = false,
            pending_error: ?anyerror = null,
            done: bool = false,
            closed: bool = false,
            slots: []const usize,

            /// Native compressed producers take precedence over a join
            /// reduction that would consume unit rows. Inspect capability
            /// metadata only: sampling a join arm would advance its graph
            /// cursor and make later weight negotiation impossible.
            fn hasProducer(engine: *Self, plan: Plan) bool {
                return switch (plan.terminal) {
                    .ordinary => false,
                    .scan => blk: {
                        const cursor = engine.cursors[plan.source.operation.scan.index];
                        break :blk cursor.enable_weights != null or cursor.enable_aggregate_weights != null;
                    },
                    .cross => |join| hasProducer(engine, join.child.*) or hasProducer(engine, join.build.*),
                    .replay => |replay| hasProducer(engine, replay.child.*),
                    .window => |window| hasProducer(engine, window.child.*),
                    .union_all => |set| hasProducer(engine, set.left.*) or hasProducer(engine, set.right.*),
                };
            }
            fn create(engine: *Self, plan: Plan) anyerror!*WeightedReader {
                const a = engine.context.arena;
                const self = try a.create(WeightedReader);
                const slots = try a.alloc(usize, plan.requests.len);
                for (slots, 0..) |*slot, index| slot.* = index;
                self.* = .{ .engine = engine, .plan = plan, .slots = slots };
                errdefer self.deinit();
                switch (plan.terminal) {
                    .scan => {
                        const cursor = engine.cursors[plan.source.operation.scan.index];
                        self.tagged = if (cursor.enable_aggregate_weights) |enable| try enable(cursor.ptr, plan.physical) else false;
                        const exact = for (plan.physical) |request| {
                            if (request.multiplicity == .exact) break true;
                        } else false;
                        const capped = for (plan.physical) |request| {
                            if (request.multiplicity == .capped) break true;
                        } else false;
                        const weighted = self.tagged or if (cursor.enable_weights) |enable| try enable(cursor.ptr, if (exact) .exact else if (capped) .capped else .presence) else false;
                        self.compressed = weighted;
                        if (!weighted) self.fallback = true;
                    },
                    .ordinary => self.fallback = true,
                    .replay => |replay| {
                        self.compressed = hasProducer(engine, replay.child.*);
                        self.replay_reader = try (try engine.prefixRows(plan.source.operation.materialized_ref)).openReader();
                    },
                    .union_all => |set| {
                        self.left = try create(engine, set.left.*);
                        self.right = try create(engine, set.right.*);
                        self.compressed = self.left.?.compressed or self.right.?.compressed;
                    },
                    .window => |window| {
                        var context = engine.context;
                        context.binding = plan.source.operation.query.binding;
                        if (!try context.hasRowLimit(plan.source.operation.query.statement.limit)) {
                            self.fallback = true;
                            return self;
                        }
                        self.left = try create(engine, window.child.*);
                        self.compressed = self.left.?.compressed;
                    },
                    .cross => |join| {
                        self.left = try create(engine, join.child.*);
                        self.right = try create(engine, join.build.*);
                        self.compressed = self.left.?.compressed or self.right.?.compressed;
                    },
                }
                return self;
            }
            fn deinit(self: *WeightedReader) void {
                if (self.closed) return;
                self.closed = true;
                if (self.left) |child| child.deinit();
                if (self.right) |child| child.deinit();
                if (self.ordinary) |iterator| iterator.deinit();
                if (self.replay_reader) |reader| reader.close();
                if (self.membership_index) |index| index.deinit();
                if (self.window_cursor) |cursor| cursor.close();
                if (self.join_hash) |hash| hash.deinit();
                if (self.cross_page) |*page| page.deinit();
                if (self.cross_arena) |*arena| arena.deinit();
                if (self.join_scratch) |*arena| arena.deinit();
            }
            fn buildWeight(a: Allocator, values: []const Datum) !catalog.Count {
                const cell = values[values.len - 2];
                if (cell.sql_null) return error.InvalidSqlBackendResponse;
                if (cell.value == .string) return catalog.Count.parse(a, cell.value.string);
                const low = values[values.len - 1];
                if (cell.value != .integer or low.sql_null or low.value != .integer or cell.value.integer < 0 or low.value.integer < 0 or cell.value.integer > 0xffffffff or low.value.integer > 0xffffffff) return error.InvalidSqlBackendResponse;
                return catalog.Count.init((@as(u64, @intCast(cell.value.integer)) << 32) | @as(u64, @intCast(low.value.integer)));
            }
            fn combineWeight(self: *WeightedReader, left: catalog.Count, right: catalog.Count, add: bool, active: []const usize) !catalog.Count {
                const exact = for (active) |slot| {
                    if (self.plan.requests[slot].multiplicity == .exact) break true;
                } else false;
                if (exact) return if (add) left.add(self.engine.context.arena, right) else left.multiply(self.engine.context.arena, right);
                const cap: u64 = @as(u64, std.math.maxInt(i64)) + 1;
                return catalog.Count.init(@min(cap, if (add) left.cap(cap) +| right.cap(cap) else left.cap(cap) *| right.cap(cap)));
            }
            fn cloneValues(a: Allocator, values: []const Datum) ![]const Datum {
                const result = try a.alloc(Datum, values.len);
                for (values, result) |value, *out| out.* = try operators.cloneDatum(a, value);
                return result;
            }
            fn node(self: *WeightedReader) *const binding.Node {
                return if (self.plan.stages.len != 0) self.plan.stages[0].node else self.plan.source;
            }
            fn row(a: Allocator, columns: []const binding.Column, values: []const Datum) !catalog.Row {
                const names = try a.alloc([]const u8, columns.len);
                for (columns, names) |column, *name| name.* = column.internal;
                return catalog.Row.fromDatums(a, "", try catalog.Row.TypedLayout.init(a, names), values);
            }
            fn next(self: *WeightedReader, a: Allocator, limit: u32) anyerror!catalog.Page {
                try self.engine.context.checkpoint();
                var page = try self.raw(a, limit);
                defer page.deinit();
                try page.validateWeights();
                var rows: std.ArrayList(catalog.Row) = .empty;
                var weights: std.ArrayList(catalog.Count) = .empty;
                var inputs: std.ArrayList(?catalog.AggregateInput) = .empty;
                const slots = page.aggregate_slots orelse return error.InvalidSqlBackendResponse;
                const multiplicities = page.multiplicities orelse return error.InvalidSqlBackendResponse;
                if (page.rows.len != multiplicities.len or page.rows.len > limit) return error.InvalidSqlBackendResponse;
                for (page.rows, 0..) |input, weight_index| {
                    const weight = try page.weight(weight_index).clone(a);
                    try self.engine.context.checkpoint();
                    const projected = (try self.plan.project(a, self.engine.context, input, slots)) orelse continue;
                    try rows.append(a, projected);
                    try weights.append(a, weight);
                    if (page.aggregate_inputs) |arguments| try inputs.append(a, if (arguments[weight_index]) |argument| try argument.clone(a) else null);
                }
                self.done = page.after == null;
                var result = try catalog.Page.counted(a, rows.items, weights.items, try a.dupe(usize, slots), if (self.done) null else "weighted");
                result.aggregate_inputs = if (page.aggregate_inputs != null) inputs.items else null;
                return result;
            }
            fn prepareWindow(self: *WeightedReader) !void {
                const Cursor = @import("result_cursor.zig").Cursor;
                const query = self.plan.source.operation.query;
                var context = self.engine.context;
                context.binding = query.binding;
                context.binding.relation = null;
                const limit = try context.count(query.statement.limit, context.limits.scan_rows);
                var skip = try context.offsetCount(query.statement.offset);
                if (limit > context.limits.scan_rows or skip > context.limits.scan_rows) return error.SqlProgramLimitExceeded;
                const capacity = std.math.add(usize, skip, limit) catch return error.InvalidSqlLimit;
                const cursor = if (context.spill) |manager| try Cursor.create(context.alloc, manager, self.plan.source.columns.len + 1) else try Cursor.createMemory(context.alloc, self.plan.source.columns.len + 1, context.limits.retained_bytes / 4);
                errdefer cursor.close();
                const Sink = struct {
                    cursor: *Cursor,
                    a: Allocator,
                    fn append(ptr: *anyopaque, values: []const Datum, weight: usize) !void {
                        const state: *@This() = @ptrCast(@alignCast(ptr));
                        const stored = try state.a.alloc(Datum, values.len + 1);
                        defer state.a.free(stored);
                        @memcpy(stored[0..values.len], values);
                        stored[values.len] = Datum.json(.{ .integer = @intCast(weight) });
                        try Cursor.append(state.cursor, stored);
                    }
                };
                var sink: Sink = .{ .cursor = cursor, .a = context.alloc };
                const orders = try context.arena.alloc(operators.Order, query.binding.order_keys.len);
                for (query.binding.order_keys, orders) |key, *order| order.* = .{ .descending = key.descending, .nulls_first = key.nulls_first };
                var top: ?operators.TopK = if (orders.len != 0) try operators.TopK.initWithSpill(context.alloc, capacity, orders, context.limits.retained_bytes / 4, context.spill) else null;
                defer if (top) |*operator| operator.deinit();
                var arena = std.heap.ArenaAllocator.init(context.alloc);
                defer arena.deinit();
                var emitted: usize = 0;
                var ordinal: usize = 0;
                while (limit != 0) {
                    _ = arena.reset(.retain_capacity);
                    const a = arena.allocator();
                    var page = try self.left.?.next(a, context.limits.executionRows());
                    defer page.deinit();
                    for (page.rows, page.multiplicities.?) |input, weight| {
                        try context.checkpoint();
                        const cells = try query.binding.scalars.cells(a, input);
                        if (!try query.binding.scalars.matchesWithLimits(a, cells, context.parameters, context.backend.decision_provider, @import("decision_eval.zig").limitsFor(context.backend))) continue;
                        var selected_weight: usize = 0;
                        if (top == null) {
                            const discarded = @min(skip, weight);
                            skip -= discarded;
                            selected_weight = @intCast(@min(weight - discarded, limit - emitted));
                            // SQL does not evaluate an unordered projection
                            // for rows discarded by OFFSET or LIMIT.
                            if (selected_weight == 0) continue;
                        }
                        const values = try a.alloc(Datum, query.statement.columns.len);
                        for (query.statement.columns, query.binding.columns, values, 0..) |column, definition, *value, i| {
                            if (query.output_needed) |live| if (!live[i]) {
                                value.* = .{};
                                continue;
                            };
                            const program = if (i < query.binding.scalars.projections.len) query.binding.scalars.projections[i] else null;
                            const cell = if (program) |p| try context.evaluate(a, p, cells) else try input.cell(column.field);
                            value.* = try describe.coerceDatum(a, cell, definition.type, definition.element_type);
                        }
                        if (top) |*operator| {
                            const keys = try a.alloc(Datum, orders.len);
                            for (query.binding.order_keys, keys) |key, *out| out.* = switch (key.source) {
                                .output => |i| values[i],
                                .column => |column| try describe.coerceDatum(a, try input.cell(column.path), column.type, column.element_type),
                                .expression => |i| try context.evaluate(a, query.binding.scalars.orders[i].?, cells),
                            };
                            try operator.addWeighted(.{ .values = values, .keys = keys, .ordinal = ordinal }, weight);
                            ordinal += 1;
                        } else {
                            try Sink.append(&sink, values, selected_weight);
                            emitted += selected_weight;
                            if (emitted == limit) break;
                        }
                    }
                    if (page.after == null or (top == null and emitted == limit)) break;
                }
                if (top) |*operator| try operator.drainWeightedBags(context.alloc, skip, limit, false, .{ .ptr = &sink, .append = Sink.append });
                self.window_cursor = cursor;
            }
            fn raw(self: *WeightedReader, a: Allocator, limit: u32) anyerror!catalog.Page {
                if (self.done) return .{ .rows = &.{}, .multiplicities = &.{}, .aggregate_slots = self.slots };
                if (self.fallback and self.ordinary == null) self.ordinary = try Iterator.create(self.engine, self.plan.source);
                if (self.ordinary) |iterator| {
                    if (self.pending_error) |err| return err;
                    var failure: ?anyerror = null;
                    const batch = try iterator.nextBatch(a, limit, &failure);
                    if (batch.len() == 0) if (failure) |err| return err;
                    self.pending_error = failure;
                    const rows = try a.alloc(catalog.Row, batch.len());
                    for (rows, 0..) |*output, index| {
                        const values = try a.alloc(Datum, self.plan.source.columns.len);
                        for (values, 0..) |*value, column| value.* = try operators.cloneDatum(a, try batch.cell(a, index, column));
                        output.* = try row(a, self.plan.source.columns, values);
                    }
                    const weights = try a.alloc(u64, rows.len);
                    @memset(weights, 1);
                    return .{ .rows = rows, .multiplicities = weights, .aggregate_slots = self.slots, .after = if (rows.len != 0 or failure != null) "ordinary" else null };
                }
                switch (self.plan.terminal) {
                    .ordinary => unreachable,
                    .scan => {
                        const scan = self.plan.source.operation.scan;
                        const cursor = self.engine.cursors[scan.index];
                        var page = try cursor.next(cursor.ptr, a, limit);
                        defer page.deinit();
                        try page.validateWeights();
                        if (page.rows.len > limit or page.rows.len > self.engine.context.limits.scan_rows -| self.engine.visited) return error.SqlProgramLimitExceeded;
                        self.engine.visited += page.rows.len;
                        if ((page.aggregate_slots != null) != self.tagged) return error.InvalidSqlBackendResponse;
                        const weights = page.multiplicities orelse return error.InvalidSqlBackendResponse;
                        const rows = try a.alloc(catalog.Row, page.rows.len);
                        for (page.rows, rows) |input, *output| {
                            const values = try a.alloc(Datum, self.plan.source.columns.len);
                            for (scan.source_columns, self.plan.source.columns, values, 0..) |name, column, *value, ordinal| {
                                if (scan.demanded) |mask| if (!mask[ordinal]) {
                                    value.* = .{};
                                    continue;
                                };
                                const cell = try @import("joined_mutation.zig").cell(a, input, name);
                                value.* = try operators.cloneDatum(a, try describe.coerceDatumTyped(a, cell, scalar.columnType(column)));
                            }
                            output.* = try row(a, self.plan.source.columns, values);
                        }
                        return .{ .rows = rows, .multiplicities = try a.dupe(u64, weights), .exact_multiplicities = try page.cloneWeights(a), .aggregate_inputs = try page.cloneAggregateInputs(a), .aggregate_slots = try a.dupe(usize, page.aggregate_slots orelse self.slots), .after = if (page.after) |after| try a.dupe(u8, after) else null };
                    },
                    .replay => {
                        var rows: std.ArrayList(catalog.Row) = .empty;
                        var weights: std.ArrayList(catalog.Count) = .empty;
                        while (rows.items.len < limit) {
                            const bag = try self.replay_reader.?.nextWeighted() orelse break;
                            try rows.append(a, try row(a, self.plan.source.columns, try cloneValues(a, bag.values)));
                            try weights.append(a, try bag.count.clone(a));
                        }
                        return catalog.Page.counted(a, rows.items, weights.items, self.slots, if (rows.items.len == limit) "replay" else null);
                    },
                    .union_all => {
                        const child = if (!self.left.?.done) self.left.? else self.right.?;
                        var page = try child.next(a, limit);
                        defer page.deinit();
                        const rows = try a.alloc(catalog.Row, page.rows.len);
                        for (page.rows, rows) |input, *output| {
                            const values = try a.alloc(Datum, self.plan.source.columns.len);
                            for (child.node().columns, self.plan.source.columns, values) |source, target, *value| {
                                value.* = try describe.coerceDatum(a, try input.cell(source.internal), target.type, target.element_type);
                            }
                            output.* = try row(a, self.plan.source.columns, values);
                        }
                        return .{ .rows = rows, .multiplicities = try a.dupe(u64, page.multiplicities.?), .exact_multiplicities = try page.cloneWeights(a), .aggregate_inputs = try page.cloneAggregateInputs(a), .aggregate_slots = try a.dupe(usize, page.aggregate_slots.?), .after = if (self.left.?.done and self.right.?.done) null else "union" };
                    },
                    .window => {
                        if (self.window_cursor == null) try self.prepareWindow();
                        var rows: std.ArrayList(catalog.Row) = .empty;
                        var weights: std.ArrayList(catalog.Count) = .empty;
                        while (rows.items.len < limit) {
                            const values = try self.window_cursor.?.next(a) orelse break;
                            const weight = values[values.len - 1];
                            if (weight.sql_null or weight.value != .integer or weight.value.integer <= 0) return error.InvalidSqlBackendResponse;
                            try rows.append(a, try row(a, self.plan.source.columns, try cloneValues(a, values[0 .. values.len - 1])));
                            try weights.append(a, catalog.Count.init(@intCast(weight.value.integer)));
                        }
                        return catalog.Page.counted(a, rows.items, weights.items, self.slots, if (rows.items.len == limit) "window" else null);
                    },
                    .cross => |join| {
                        const operation = self.plan.source.operation.join;
                        const graph_outer = operation.kind == .full or (operation.kind == .left and join.graph_left) or (operation.kind == .right and !join.graph_left);
                        const build_outer = operation.kind == .full or (operation.kind == .left and !join.graph_left) or (operation.kind == .right and join.graph_left);
                        if (!self.singleton_ready) {
                            // Build the pinned dimension before advancing the
                            // graph. HashJoin owns admitted memory and spills;
                            // temporary decoded rows never accumulate in the
                            // statement arena.
                            if (operation.membership != null) {
                                self.membership_index = try operators.TupleMembership.create(self.engine.context.alloc, operation.right_keys.len, .{ .rows = self.engine.context.limits.scan_rows, .bytes = self.engine.context.limits.retained_bytes / 16, .work = self.engine.context.limits.scan_rows *| 64 }, .{ .ptr = self.engine, .call = Iterator.membershipCheckpoint });
                            } else if (!join.factor_only) {
                                self.join_hash = try operators.HashJoin.create(self.engine.context.alloc, .{ .rows = self.engine.context.limits.scan_rows, .bytes = self.engine.context.limits.retained_bytes / 16, .spill = self.engine.context.spill, .widen_control = .{ .ptr = self.engine.context.backend.ptr, .check = self.engine.context.backend.vtable.checkpoint } });
                            }
                            var page_arena = std.heap.ArenaAllocator.init(self.engine.context.alloc);
                            defer page_arena.deinit();
                            var scratch = std.heap.ArenaAllocator.init(self.engine.context.alloc);
                            defer scratch.deinit();
                            while (true) {
                                _ = page_arena.reset(.free_all);
                                var build_page = try self.right.?.next(page_arena.allocator(), @min(self.engine.context.limits.page_rows, 256));
                                defer build_page.deinit();
                                for (build_page.rows, 0..) |build_row, build_index| {
                                    const build_weight = build_page.weight(build_index);
                                    _ = scratch.reset(.free_all);
                                    const temporary = scratch.allocator();
                                    const values = try temporary.alloc(Datum, join.singleton.columns.len);
                                    for (join.singleton.columns, values) |column, *value| value.* = try build_row.cell(column.internal);
                                    try self.engine.checkpoint();
                                    if (self.side_count >= self.engine.context.limits.scan_rows) return error.SqlProgramLimitExceeded;
                                    self.side_count += 1;
                                    if (join.factor_only) self.side_weight = try (try self.combineWeight(self.side_weight, build_weight, true, self.slots)).clone(self.engine.context.arena);
                                    if (join.factor_only) continue;
                                    const programs = if (join.graph_left) operation.right_keys else operation.left_keys;
                                    const keys = try temporary.alloc(Datum, programs.len);
                                    for (programs, keys) |program, *key| key.* = try self.engine.context.evaluate(temporary, program, values);
                                    if (self.membership_index) |index| {
                                        const correlations = operation.membership.?.correlations;
                                        const null_correlation = for (keys[0..correlations]) |key| {
                                            if (key.sql_null) break true;
                                        } else false;
                                        if (!null_correlation) try index.add(keys);
                                    } else {
                                        // Two unsigned 32-bit limbs survive Datum's signed
                                        // integer codec, including the overflow sentinel.
                                        const payload = try temporary.alloc(Datum, values.len + 2);
                                        @memcpy(payload[0..values.len], values);
                                        if (build_weight.exact()) |small| {
                                            payload[values.len] = Datum.json(.{ .integer = @intCast(small >> 32) });
                                            payload[values.len + 1] = Datum.json(.{ .integer = @intCast(small & 0xffffffff) });
                                        } else {
                                            payload[values.len] = Datum.json(.{ .string = try build_weight.text(temporary) });
                                            payload[values.len + 1] = .{};
                                        }
                                        try self.join_hash.?.add(payload, keys);
                                    }
                                }
                                if (build_page.after == null) break;
                            }
                            if (self.membership_index) |index| try index.seal();
                            self.right.?.deinit();
                            self.singleton_ready = true;
                        }
                        var rows: std.ArrayList(catalog.Row) = .empty;
                        var weights: std.ArrayList(catalog.Count) = .empty;
                        if (self.graph_done) {
                            if (build_outer) while (rows.items.len < limit) {
                                const match = try self.join_hash.?.unmatched(&self.unmatched_index) orelse break;
                                const side = try match.materializeValues(a);
                                const values = try a.alloc(Datum, self.plan.source.columns.len);
                                @memset(values, .{});
                                for (self.plan.source.columns, values) |column, *value| {
                                    for (join.singleton.columns, 0..) |source, i| if (std.mem.eql(u8, source.internal, column.internal)) {
                                        value.* = try operators.cloneDatum(a, side[i]);
                                        break;
                                    };
                                }
                                try rows.append(a, try row(a, self.plan.source.columns, values));
                                try weights.append(a, try buildWeight(a, side));
                            };
                            return catalog.Page.counted(a, rows.items, weights.items, self.slots, if (rows.items.len == limit) "unmatched" else null);
                        }
                        if (self.side_count == 0 and !graph_outer and operation.membership == null) return .{ .rows = &.{}, .multiplicities = &.{}, .aggregate_slots = self.slots };
                        if (self.cross_page == null) {
                            if (self.cross_arena == null) self.cross_arena = std.heap.ArenaAllocator.init(self.engine.context.alloc);
                            _ = self.cross_arena.?.reset(.retain_capacity);
                            self.cross_page = try self.left.?.next(self.cross_arena.?.allocator(), limit);
                            self.cross_row = 0;
                        }
                        const page = &self.cross_page.?;
                        while (self.cross_row < page.rows.len and rows.items.len < limit) {
                            try self.engine.checkpoint();
                            if (self.join_scratch == null) self.join_scratch = .init(self.engine.context.alloc);
                            _ = self.join_scratch.?.reset(.retain_capacity);
                            const candidate = self.join_scratch.?.allocator();
                            const input = page.rows[self.cross_row];
                            const graph_values = try candidate.alloc(Datum, self.left.?.node().columns.len);
                            for (self.left.?.node().columns, graph_values) |column, *value| value.* = try input.cell(column.internal);
                            if (self.membership_index) |index| {
                                const keys = try candidate.alloc(Datum, operation.left_keys.len);
                                for (operation.left_keys, keys) |program, *key| key.* = try self.engine.context.evaluate(candidate, program, graph_values);
                                const null_correlation = for (keys[0..operation.membership.?.correlations]) |key| {
                                    if (key.sql_null) break true;
                                } else false;
                                const truth = if (null_correlation) .no else try index.probe(keys);
                                const values = try candidate.alloc(Datum, graph_values.len + 1);
                                @memcpy(values[0..graph_values.len], graph_values);
                                values[graph_values.len] = switch (truth) {
                                    .yes => Datum.json(.{ .bool = true }),
                                    .no => Datum.json(.{ .bool = false }),
                                    .unknown => .{},
                                };
                                try rows.append(a, try row(a, self.plan.source.columns, try cloneValues(a, values)));
                                try weights.append(a, try page.weight(self.cross_row).clone(a));
                                self.cross_row += 1;
                                continue;
                            }
                            var single: ?[]const Datum = null;
                            var match_index: ?usize = null;
                            if (self.join_hash) |hash| {
                                if (self.join_probe == null) {
                                    const temporary = self.cross_arena.?.allocator();
                                    const programs = if (join.graph_left) operation.left_keys else operation.right_keys;
                                    const keys = try temporary.alloc(Datum, programs.len);
                                    for (programs, keys) |program, *key| key.* = try self.engine.context.evaluate(temporary, program, graph_values);
                                    self.join_probe = try hash.probe(keys);
                                }
                                if (try self.join_probe.?.next()) |match| {
                                    single = try match.materializeValues(candidate);
                                    match_index = match.index;
                                }
                            }
                            if (!join.factor_only and single == null and (!graph_outer or self.join_matched)) {
                                self.join_probe = null;
                                self.join_matched = false;
                                self.cross_row += 1;
                                continue;
                            }
                            const values = try candidate.alloc(Datum, self.plan.source.columns.len);
                            for (self.plan.source.columns, values) |column, *value| {
                                const cell = for (join.singleton.columns, 0..) |source, i| {
                                    if (std.mem.eql(u8, source.internal, column.internal)) break if (single) |items| items[i] else Datum{};
                                } else try input.cell(column.internal);
                                value.* = cell;
                            }
                            if (single != null) {
                                if (operation.condition) |program| {
                                    const accepted = try self.engine.context.evaluate(candidate, program, values);
                                    if (accepted.sql_null) continue;
                                    if (accepted.value != .bool) return error.SqlTypeMismatch;
                                    if (!accepted.value.bool) continue;
                                }
                                self.join_matched = true;
                                if (build_outer) try self.join_hash.?.markMatched(match_index.?);
                            }
                            try rows.append(a, try row(a, self.plan.source.columns, try cloneValues(a, values)));
                            const weight = page.weight(self.cross_row);
                            const factor = if (join.factor_only) self.side_weight else if (single) |items| try buildWeight(candidate, items) else catalog.Count.one;
                            const multiplied = try self.combineWeight(weight, factor, false, page.aggregate_slots.?);
                            try weights.append(a, try multiplied.clone(a));
                            if (single == null) {
                                self.join_probe = null;
                                self.join_matched = false;
                                self.cross_row += 1;
                            }
                        }
                        const slots = try a.dupe(usize, page.aggregate_slots.?);
                        const exhausted = self.cross_row == page.rows.len;
                        const done = exhausted and page.after == null;
                        if (exhausted) {
                            page.deinit();
                            self.cross_page = null;
                        }
                        self.graph_done = done;
                        return catalog.Page.counted(a, rows.items, weights.items, slots, if (done and !build_outer) null else "cross");
                    },
                }
            }
        };

        const Adapter = struct {
            engine: *Self,
            ordered_input: bool = false,
            iterator: *Iterator,
            table: catalog.Table,
            ordinal: u64 = 0,
            opened: bool = false,
            pending_failure: ?anyerror = null,
            weighted: bool = false,
            partitioned: bool = false,
            weighted_reader: ?*WeightedReader = null,
            requested_fields: ?[]const []const u8 = null,
            ordered: []const catalog.Scan.Order = &.{},

            fn iface(self: *Adapter) catalog.Backend {
                return .{ .statement_ctes = self.engine.context.backend.statement_ctes, .statement_cte_visibility = self.engine.context.backend.statement_cte_visibility, .statement_effect_execution = self.engine.context.backend.statement_effect_execution, .clock_values = self.engine.context.backend.clock_values, .statement_clock = self.engine.context.backend.statement_clock, .clock_source = self.engine.context.backend.clock_source, .transaction_start = self.engine.context.backend.transaction_start, .regex_execution = self.engine.context.backend.regex_execution, .scalar_control = self.engine.context.backend.scalar_control, .execution_io = self.engine.context.backend.execution_io, .spill_manager = self.engine.context.spill, .ptr = self, .routine_resolver = self.engine.context.backend.routine_resolver, .sequence_resolver = self.engine.context.backend.sequence_resolver, .sequence_provider = self.engine.context.backend.sequence_provider, .advisory_provider = self.engine.context.backend.advisory_provider, .decision_provider = self.engine.context.backend.decision_provider, .pinned_statement_snapshot = true, .vtable = &.{ .resolve = resolve, .scan = scan, .supports_scan_order = true, .open_scan = open, .mutate = mutate, .checkpoint = Adapter.checkpoint, .aggregate_partials = openAggregatePartials } };
            }
            fn openAggregatePartials(ptr: *anyopaque, a: Allocator, _: catalog.Table, recipe: @import("aggregate_materialization.zig").Recipe) !?catalog.AggregatePartialCursor {
                const self: *Adapter = @ptrCast(@alignCast(ptr));
                // A distributed relation already owns its join. This shortcut may
                // inspect local build/probe children only for local iterators.
                if (self.opened or self.iterator.remote_join != null or self.iterator.apply_mode or self.iterator.recursive_id != null or outerMask(self.iterator.node) != 0) return null;
                const plan = (try @import("join_aggregate.zig").Plan.prove(self.engine.context.arena, self.iterator.node, recipe)) orelse return null;
                if (self.hasWeightProducer()) {
                    // Probe with the reducer's actual demand. Requesting every
                    // join column here includes pruned and virtual fields and
                    // can hide a weighted producer behind an ordinary child.
                    // The weighted planner adds ON and child dependencies.
                    const arena = self.engine.context.arena;
                    const fields = try arena.alloc([]const u8, recipe.keys.len + recipe.inputs.len);
                    for (recipe.keys, 0..) |key, index| fields[index] = key.path;
                    var used = recipe.keys.len;
                    for (recipe.inputs) |input| if (input.column) |column| {
                        fields[used] = column.path;
                        used += 1;
                    };
                    if (try WeightedReader.Plan.initWithParameters(arena, self.iterator.node, &.{.{ .fields = fields[0..used], .multiplicity = .exact }}, self.engine.cursors, self.engine.context.parameters)) |weighted_plan|
                        if (WeightedReader.hasProducer(self.engine, weighted_plan)) return null;
                }
                const build_side: u1 = if (self.iterator.flipped_join) 0 else 1;
                if (!try self.iterator.right.?.sampleReduction(plan.keys[build_side])) return null;
                const cursor = try @import("join_aggregate.zig").open(a, self.engine, self.iterator, plan);
                self.opened = true;
                return cursor;
            }
            fn resolve(ptr: *anyopaque, _: Allocator, _: @import("ast.zig").Name, _: catalog.Action) !catalog.Table {
                const self: *Adapter = @ptrCast(@alignCast(ptr));
                return self.table;
            }
            fn scan(_: *anyopaque, _: Allocator, _: catalog.Table, _: catalog.Scan) !catalog.Page {
                return error.InvalidSqlBackendResponse;
            }
            fn mutate(_: *anyopaque, _: Allocator, _: std.mem.Allocator, _: catalog.Table, _: []const catalog.Mutation) !catalog.MutationOutcome {
                return error.UnsupportedSqlExecution;
            }
            fn checkpoint(ptr: *anyopaque) !void {
                const self: *Adapter = @ptrCast(@alignCast(ptr));
                try self.engine.checkpoint();
            }
            fn hasPatterns(node: *const binding.Node, depth: usize) bool {
                if (depth == 64) return true;
                // The primitive column-page codec cannot carry typed arrays.
                // Native ColumnPage readers carry complete Datums, including
                // typed arrays. Only owner-bound pattern handles need rows.
                return switch (node.operation) {
                    .query => |query| blk: {
                        if (query.binding.aggregate) |aggregate| for (aggregate.specs) |spec| if (spec.kind == .pattern_set) break :blk true;
                        break :blk hasPatterns(query.source, depth + 1);
                    },
                    .join => |join| hasPatterns(join.left, depth + 1) or hasPatterns(join.right, depth + 1),
                    .apply => |apply| hasPatterns(apply.left, depth + 1) or hasPatterns(apply.right, depth + 1),
                    .set => |set| hasPatterns(set.left, depth + 1) or hasPatterns(set.right, depth + 1),
                    .values => |arms| for (arms) |arm| {
                        if (hasPatterns(arm, depth + 1)) break true;
                    } else false,
                    .materialized_ref => |source| hasPatterns(source, depth + 1),
                    .unnest => |function| hasPatterns(function.source, depth + 1),
                    .recursive, .recursive_ref => true,
                    else => false,
                };
            }
            /// Preserve columns across a relational adapter instead of building
            /// a JSON object per joined/projected row for the next operator.
            fn nextColumns(ptr: *anyopaque, a: Allocator, limit: u32) anyerror!catalog.ColumnPage {
                const self: *Adapter = @ptrCast(@alignCast(ptr));
                if (self.pending_failure) |err| return err;
                const wanted = @min(if (self.ordered_input) @min(limit, 1) else limit, @max(@as(usize, 1), self.engine.context.limits.retained_bytes / (16 * 1024 + self.iterator.node.columns.len * @sizeOf(Datum) * 16)));
                var failure: ?anyerror = null;
                const batch = try self.iterator.nextBatch(a, wanted, &failure);
                self.pending_failure = failure;
                if (batch.len() == 0) if (failure) |err| return err;
                const values = try a.create(@import("execution_batch.zig").Batch);
                values.* = batch;
                const names = try a.alloc([]const u8, self.iterator.node.columns.len);
                for (self.iterator.node.columns, names) |definition, *name| name.* = definition.internal;
                const selection = try a.alloc(usize, batch.len());
                for (selection, 0..) |*index, offset| index.* = offset;
                self.ordinal += batch.len();
                return .{ .native = .{ .values = values, .names = names }, .selection = selection, .after = if (batch.len() != 0) try std.fmt.allocPrint(a, "{d}", .{self.ordinal}) else null };
            }
            fn untouched(self: *Adapter) bool {
                // A declined join reduction can leave a prefix on its build
                // iterator. Only that iterator can replay it. A fresh weighted
                // reader would resume the cursor after those sampled rows.
                if (self.iterator.right) |build| if (build.sampled != null) return false;
                return self.ordinal == 0 and self.pending_failure == null and self.iterator.pages == 0 and
                    !self.iterator.apply_mode and self.iterator.recursive_id == null;
            }
            fn hasWeightProducer(self: *const Adapter) bool {
                for (self.engine.cursors) |cursor| {
                    if (cursor.enable_weights != null or cursor.enable_aggregate_weights != null) return true;
                }
                return false;
            }
            fn enableWeights(ptr: *anyopaque, multiplicity: catalog.Multiplicity) !bool {
                const self: *Adapter = @ptrCast(@alignCast(ptr));
                if (!self.untouched() or !self.hasWeightProducer()) return false;
                const a = self.engine.context.arena;
                const fields = self.requested_fields orelse blk: {
                    const names = try a.alloc([]const u8, self.iterator.node.columns.len);
                    for (self.iterator.node.columns, names) |column, *name| name.* = column.internal;
                    break :blk names;
                };
                const plan = (try @import("weighted_relation.zig").Plan.init(a, self.iterator.node, &.{.{ .fields = fields, .multiplicity = multiplicity }}, self.engine.cursors)) orelse return false;
                const reader = try WeightedReader.create(self.engine, plan);
                if (!reader.compressed) {
                    reader.deinit();
                    return false;
                }
                self.weighted_reader = reader;
                self.weighted = true;
                return self.weighted;
            }
            fn enableGroups(ptr: *anyopaque, requests: []const catalog.AggregateWeight, orders: []const @import("cypher").runtime.NodeCursor.GroupOrder, grouped: *operators.Grouped) !bool {
                const self: *Adapter = @ptrCast(@alignCast(ptr));
                if (!self.untouched() or self.engine.cursors.len == 0) return false;
                const plan = (try @import("weighted_relation.zig").Plan.initWithParameters(self.engine.context.arena, self.iterator.node, requests, self.engine.cursors, self.engine.context.parameters)) orelse return false;
                if (plan.terminal != .scan) return false;
                for (plan.physical) |request| if (request.observer == null) return false;
                const cursor = self.engine.cursors[plan.source.operation.scan.index];
                const enable = cursor.enable_groups orelse return false;
                return enable(cursor.ptr, plan.physical, orders, grouped);
            }
            fn enableAggregateWeights(ptr: *anyopaque, requests: []const catalog.AggregateWeight) !bool {
                const self: *Adapter = @ptrCast(@alignCast(ptr));
                if (!self.untouched() or !self.hasWeightProducer()) return false;
                const plan = (try @import("weighted_relation.zig").Plan.initWithParameters(self.engine.context.arena, self.iterator.node, requests, self.engine.cursors, self.engine.context.parameters)) orelse return false;
                const reader = try WeightedReader.create(self.engine, plan);
                if (!reader.compressed) {
                    reader.deinit();
                    return false;
                }
                self.weighted_reader = reader;
                self.partitioned = true;
                self.weighted = true;
                return true;
            }
            fn nextWeighted(self: *Adapter, a: Allocator, limit: u32) !catalog.Page {
                const reader = self.weighted_reader orelse return error.InvalidSqlBackendResponse;
                self.iterator.pages += 1;
                if (self.iterator.pages > self.engine.context.limits.scan_pages) return error.SqlProgramLimitExceeded;
                const wanted: u32 = @intCast(@min(limit, @max(@as(usize, 1), self.engine.context.limits.retained_bytes / (16 * 1024 + reader.plan.width * @sizeOf(Datum) * 16))));
                var page = try reader.next(a, wanted);
                const rows = try a.dupe(catalog.Row, page.rows);
                page.rows = rows;
                for (rows) |*output| {
                    self.ordinal += 1;
                    output.id = try std.fmt.allocPrint(a, "{d}", .{self.ordinal});
                }
                if (!self.partitioned) page.aggregate_slots = null;
                if (page.after != null) page.after = try std.fmt.allocPrint(a, "weighted:{d}", .{self.iterator.pages});
                return page;
            }
            fn countRows(ptr: *anyopaque) !?u64 {
                const self: *Adapter = @ptrCast(@alignCast(ptr));
                // Only an untouched physical scan is transparent to exact
                // cardinality. Filters, joins, derived projections and other
                // operators must retain their own row/error semantics.
                if (self.ordinal != 0 or self.pending_failure != null or self.iterator.pages != 0 or self.iterator.apply_mode or self.iterator.recursive_id != null or self.iterator.node.operation != .scan) return null;
                const scan_node = self.iterator.node.operation.scan;
                const cursor = self.engine.cursors[scan_node.index];
                return if (cursor.count_rows) |count_rows| try count_rows(cursor.ptr) else null;
            }
            fn open(ptr: *anyopaque, _: Allocator, _: catalog.Table, request: catalog.Scan) !?catalog.Cursor {
                const self: *Adapter = @ptrCast(@alignCast(ptr));
                if (self.opened) return error.InvalidSqlBackendResponse;
                self.opened = true;
                self.requested_fields = try self.engine.context.arena.dupe([]const u8, request.fields);
                const ordered = request.order.len != 0 and request.order.len == self.ordered.len and same: {
                    for (request.order, self.ordered) |requested, known| {
                        if (!std.mem.eql(u8, requested.column, known.column) or requested.descending != known.descending or requested.nulls_first != known.nulls_first) break :same false;
                    }
                    break :same true;
                };
                return .{ .order_satisfied = ordered, .ptr = self, .next = next, .next_columns = if (hasPatterns(self.iterator.node, 0)) null else nextColumns, .count_rows = countRows, .enable_weights = enableWeights, .enable_groups = enableGroups, .enable_aggregate_weights = enableAggregateWeights, .close = close };
            }
            fn close(ptr: *anyopaque) void {
                const self: *Adapter = @ptrCast(@alignCast(ptr));
                if (self.weighted_reader) |reader| reader.deinit();
            }
            fn next(ptr: *anyopaque, alloc: Allocator, limit: u32) !catalog.Page {
                const self: *Adapter = @ptrCast(@alignCast(ptr));
                if (self.weighted) return self.nextWeighted(alloc, limit);
                // Row adapters share the same memory-aware demand ceiling as
                // typed pages; an aggregate does not need oversized row pages.
                const wanted = @min(if (self.ordered_input) @min(limit, 1) else limit, @max(@as(usize, 1), self.engine.context.limits.retained_bytes / (16 * 1024 + self.iterator.node.columns.len * @sizeOf(Datum) * 16)));
                var rows: std.ArrayList(catalog.Row) = .empty;
                var bytes: usize = 0;
                var stopped_for_bytes = false;
                const names = try alloc.alloc([]const u8, self.iterator.node.columns.len);
                for (self.iterator.node.columns, names) |column, *name| name.* = column.internal;
                const layout = try catalog.Row.TypedLayout.init(alloc, names);
                while (rows.items.len < wanted) {
                    const values = try self.iterator.nextDemand(alloc, wanted - rows.items.len) orelse break;
                    for (values) |value| bytes +|= try operators.datumBytes(value);
                    self.ordinal += 1;
                    const id = try std.fmt.allocPrint(alloc, "{d}", .{self.ordinal});
                    try rows.append(alloc, try catalog.Row.fromDatums(alloc, id, layout, values));
                    const statement_alloc = self.engine.context.alloc;
                    const available = @import("memory_budget.zig").headroom(statement_alloc) orelse std.math.maxInt(usize);
                    // The parent must still bind/evaluate this decoded page.
                    // Yield a prefix instead of retaining an oversized page
                    // while a blocking child owns most of the statement quota.
                    const parent_workspace = 4096 +| (bytes +| rows.items.len *| @sizeOf(catalog.Row)) *| 2;
                    if (bytes >= self.engine.context.limits.page_bytes or available <= parent_workspace) {
                        stopped_for_bytes = true;
                        break;
                    }
                }
                const more = rows.items.len == wanted or stopped_for_bytes;
                return .{ .rows = try rows.toOwnedSlice(alloc), .after = if (more) try std.fmt.allocPrint(alloc, "{d}", .{self.ordinal}) else null };
            }
        };
    };
}

fn Source(comptime Context: type) type {
    return struct {
        const Self = @This();
        alloc: Allocator,
        read: ?catalog.StatementRead = null,
        regex_execution: @import("regex_execution.zig"),
        single: ?catalog.Cursor = null,
        single_list: [1]catalog.Cursor = undefined,
        engine: Engine(Context),
        iterator: ?*Engine(Context).Iterator = null,
        adapter: Engine(Context).Adapter = undefined,

        fn create(context: Context) !*Self {
            return createProjected(context, false, false);
        }

        // The physical reader can return a bounded set of candidates in
        // primary-key order. The SQL operator still owns the final order,
        // tie ordinals and OFFSET across shards. A filtered scan must
        // retain the exact conditions bound for this invocation.
        fn managedCandidates(self: *Self, scans: []const catalog.StatementScan, order: []const catalog.Scan.Order, plan: @import("relation_access.zig").PreparedPlan) ?catalog.Scan.ManagedCandidates {
            const context = &self.engine.context;
            const relation = context.binding.relation orelse return null;
            const s = relation.statement;
            if (scans.len != 1 or s.limit == null or s.scalar_cardinality_limit or s.selection_prefix or
                s.locking != null or s.distinct != null or s.invocation_constants.len != 0 or
                !binding.managedCandidateOutputs(&context.binding, s.columns)) return null;
            const source = binding.rowPreservingSource(relation.root) orelse return null;
            if (source.operation.scan.index != 0 or !scanCarriesPrivateValues(source, scans)) return null;
            const scan = scans[0];
            const request = scan.request;
            const bounds = request.managed_primary_bounds;
            if (s.predicate != null or context.binding.scalars.predicate != null) {
                if (context.binding.scalars.predicate == null or !plan.covers(scans)) return null;
            } else if (request.conditions.len != 0 or bounds.lower != null or bounds.upper != null) return null;
            const limit = context.count(s.limit, std.math.maxInt(usize)) catch return null;
            const skip = context.offsetCount(s.offset) catch return null;
            if (limit == 0 or limit > context.limits.result_rows or skip +| limit > context.limits.scan_rows) return null;
            return catalog.Scan.ManagedCandidates.planScan(scan.table, &request, order, skip +| limit);
        }

        fn createProjected(context: Context, complete_query: bool, force_prefix: bool) !*Self {
            const relation = context.binding.relation orelse return error.InvalidSqlBackendResponse;
            const self = try context.alloc.create(Self);
            self.* = .{ .alloc = context.alloc, .regex_execution = .init(context.alloc, @min(16 * 1024 * 1024, context.limits.retained_bytes)), .engine = .{ .context = context, .managed_plaintext = context.spill != null and context.binding.projectsManagedPlaintext(), .allow_runtime_filters = !context.binding.projectsManagedPlaintext(), .cursors = &.{}, .cache_arena = .init(context.alloc) } };
            errdefer self.close();
            self.engine.managed_sources = for (relation.scans) |scan| {
                if (scan.table.managed_relational != null) break true;
            } else false;
            if (self.engine.context.backend.regex_execution == null) self.engine.context.backend.regex_execution = &self.regex_execution;
            var search_arena = std.heap.ArenaAllocator.init(context.alloc);
            defer search_arena.deinit();
            const access = @import("relation_access.zig");
            const prepared: access.PreparedPlan = if (context.statement_capture != null)
                .{ .scans = relation.scans }
            else
                try access.preparePlan(search_arena.allocator(), context.alloc, context.backend, &context.binding, context.parameters);
            const prepared_scans = prepared.scans;
            var hinted_relation = relation.*;
            hinted_relation.scans = prepared_scans;
            const graph_scans = if (context.statement_capture != null) prepared_scans else try outerGraphScans(search_arena.allocator(), &hinted_relation, context.binding.scalars.predicate);
            var scans = try bindSearchScans(search_arena.allocator(), graph_scans, context.parameters);
            // Negotiate before capturing the statement cut. Never reopen a
            // captured cursor or propagate order through joins/derived errors.
            var ordered: []const catalog.Scan.Order = &.{};
            var ordered_scan: ?usize = null;
            if (context.statement_capture == null and context.backend.vtable.supports_scan_order and context.binding.aggregate == null and context.binding.window == null and !relation.statement.count_all) negotiate: {
                const requested = try describe.scanOrder(context.arena, context.binding, relation.statement);
                if (requested.len == 0) break :negotiate;
                const physical = try search_arena.allocator().alloc(catalog.Scan.Order, requested.len);
                var scan_index: ?usize = null;
                for (requested, physical) |key, *out| {
                    const index = for (relation.root.columns, 0..) |column, index| {
                        if (std.mem.eql(u8, column.internal, key.column)) break index;
                    } else break :negotiate;
                    const origin = self.engine.publicLineage(relation.root, index) orelse break :negotiate;
                    if (scan_index) |known| if (known != origin.scan_index) break :negotiate;
                    scan_index = origin.scan_index;
                    out.* = key;
                    out.column = origin.name;
                    const table = scans[origin.scan_index].table;
                    if (table.managed_relational != null) {
                        const column = table.column(origin.name) catch break :negotiate;
                        if (table.isManagedPrivateColumn(column)) break :negotiate;
                        out.column = column.path;
                    }
                }
                const index = scan_index orelse break :negotiate;
                if (scans[index].table.managed_relational != null) {
                    if (force_prefix) break :negotiate;
                    const candidates = self.managedCandidates(scans, physical, prepared) orelse break :negotiate;
                    const managed = try search_arena.allocator().dupe(catalog.StatementScan, scans);
                    managed[index].request.order = physical;
                    managed[index].request.row_goal = candidates.count;
                    managed[index].request.managed_candidates = candidates;
                    scans = managed;
                    // The cursor returns a set, never an ordered prefix.
                    break :negotiate;
                }
                // A search scan may also attest order: the hierarchy
                // navigation scan behind `_hierarchy_parent`/`_hierarchy_level`
                // predicates already returns `_hierarchy_position` order
                // (`docs/design/query-api.md` "Hierarchy"). Whether it truly
                // does is the cursor's own `order_satisfied` below, not this
                // request-shape check, so proposing the order here is never
                // unsound even for an ordinary (non-hierarchy) search.
                if (scans[index].table.graph == null and scans[index].request.search == null) break :negotiate;
                const changed = try search_arena.allocator().dupe(catalog.StatementScan, scans);
                changed[index].request.order = physical;
                // A costing row_goal is never a source cap. Grant a separate
                // exact-prefix proof across identity frames and a completely
                // consumed predicate, without fallible outputs or cardinality observers.
                // The graph-predicate certificate below assumes a graph table;
                // a search scan never attempts it (search has no comparable
                // exact-filter proof), so it only ever gains the plain order
                // attestation, never the extra `ordered_window` truncation.
                license: {
                    if (scans[index].table.graph == null) break :license;
                    if (relation.statement.limit == null or relation.statement.scalar_cardinality_limit or binding.rowPreservingScan(relation.root) != index) break :license;
                    for (context.binding.scalars.projections) |program| if (program) |value| {
                        if (value.instructions.len != 1 or value.root != 0) break :license;
                        switch (value.instructions[0].operation) {
                            .column, .literal => {},
                            else => break :license,
                        }
                    };
                    if (context.binding.scalars.predicate) |program| {
                        const certificate = (try binding.orderedGraphPredicate(search_arena.allocator(), relation.root, program, index)) orelse break :license;
                        const filter = bindGraphPredicate(search_arena.allocator(), certificate, context.parameters) catch |err| {
                            if (err == error.SqlProgramLimitExceeded or std.mem.startsWith(u8, @import("errors.zig").describe(err).code, "22")) break :license;
                            return err;
                        };
                        changed[index].request.exact_graph_filter = filter;
                    } else if (relation.statement.predicate != null) break :license;
                    const request = changed[index].request;
                    if (request.primary_key != null or request.after != null or request.graph_source_ordinals) break :license;
                    if (request.exact_graph_filter == null and (request.conditions.len != 0 or request.graph_filters.len != 0 or request.graph_conditions.len != 0 or request.graph_predicates.len != 0)) break :license;
                    const skip = self.engine.context.offsetCount(relation.statement.offset) catch break :license;
                    const limit = self.engine.context.count(relation.statement.limit, std.math.maxInt(usize)) catch break :license;
                    const maximum = skip +| limit;
                    if (maximum == 0 or maximum > context.limits.scan_rows) break :license;
                    changed[index].request.ordered_window = maximum;
                }
                ordered_scan = index;
                scans = changed;
                ordered = requested;
            }
            if (scans.len != 0) {
                if (self.engine.managed_sources and context.statement_capture == null)
                    scans = try catalog.StatementScan.withManagedBudget(search_arena.allocator(), scans, context.limits.managed_read);
                if (context.statement_capture) |capture| {
                    self.engine.cursors = try capture.cursors(relation);
                } else if (context.backend.vtable.open_statement) |open| {
                    self.read = try open(context.backend.ptr, context.alloc, scans);
                    self.engine.cursors = self.read.?.cursors;
                    if (self.engine.cursors.len != relation.scans.len) return error.InvalidSqlBackendResponse;
                } else if (relation.scans.len == 1) {
                    const open = context.backend.vtable.open_scan orelse return error.SqlStatementSnapshotRequired;
                    self.single = (try open(context.backend.ptr, context.alloc, scans[0].table, scans[0].request)) orelse return error.SqlStatementSnapshotRequired;
                    self.single_list[0] = self.single.?;
                    self.engine.cursors = &self.single_list;
                } else return error.SqlStatementSnapshotRequired;
            }
            for (self.engine.cursors) |cursor| {
                if (cursor.managed_meter) |meter| meter.remaining.constrain(context.limits.managed_read);
            }
            if (ordered_scan) |index| {
                if (self.engine.cursors[index].order_satisfied) self.engine.ordered_scan = index else ordered = &.{};
            }
            const Estimate = struct {
                fn rows(raw: *anyopaque, node: *const binding.Node) ?u64 {
                    const engine: *Engine(Context) = @ptrCast(@alignCast(raw));
                    return engine.estimate(node);
                }
                fn column(raw: *anyopaque, node: *const binding.Node, position: usize) ?catalog.ColumnStatistics {
                    const engine: *Engine(Context) = @ptrCast(@alignCast(raw));
                    return engine.columnStatistics(node, position);
                }
                fn bytes(raw: *anyopaque, node: *const binding.Node) ?u64 {
                    const engine: *Engine(Context) = @ptrCast(@alignCast(raw));
                    return engine.estimateBytes(node);
                }
                fn indexed(raw: *anyopaque, node: *const binding.Node, position: usize) bool {
                    const engine: *Engine(Context) = @ptrCast(@alignCast(raw));
                    if (!engine.allow_runtime_filters) return false;
                    const lineage = engine.publicLineage(node, position) orelse return false;
                    const cursor = engine.cursors[lineage.scan_index];
                    const wants = cursor.wants_exact_filter orelse return false;
                    if (cursor.set_dynamic_filter == null) return false;
                    const kind = node.columns[position];
                    return wants(cursor.ptr, &.{.{ .name = lineage.name, .type = kind.type, .element_type = kind.element_type }}) catch false;
                }
            };
            self.engine.planning_budget = .{ .backing = context.alloc, .limit = @min(512 * 1024, context.limits.retained_bytes / 16) };
            self.engine.planning_arena = .init(self.engine.planning_budget.allocator());
            const root = binding.JoinPlanning.optimize(self.engine.planning_arena.?.allocator(), relation.root, .{ .ptr = &self.engine, .rows = Estimate.rows, .column = Estimate.column, .bytes = Estimate.bytes, .indexed = Estimate.indexed, .memory_bytes = self.engine.hashBudget(false), .protected_spill = self.engine.scratchCost() }) catch |err| fallback: {
                if (err != error.OutOfMemory or !self.engine.planning_budget.isExhausted()) return err;
                _ = self.engine.planning_arena.?.reset(.free_all);
                break :fallback relation.root;
            };
            var cursor_root = root;
            if (complete_query) {
                const a = self.engine.cache_arena.allocator();
                const columns = try a.alloc(binding.Column, context.binding.columns.len);
                for (context.binding.columns, columns, 0..) |column, *out, index| out.* = .{
                    .name = column.name,
                    .internal = try std.fmt.allocPrint(a, "\x00query_cursor_{d}", .{index}),
                    .qualifier = "",
                    .type = column.type,
                    .temporal_kind = column.temporal_kind,
                    .element_type = column.element_type,
                    .numeric_modifier = column.numeric_modifier,
                    .enum_view = column.enum_view,
                    .domain_view = column.domain_view,
                    .nullable = true,
                    .untyped_null = column.untyped_null,
                };
                const projected = try a.create(binding.Node);
                projected.* = .{ .columns = columns, .operation = .{ .query = .{ .source = root, .statement = relation.statement, .binding = context.binding } } };
                cursor_root = projected;
            }
            // close() treats a published iterator as an initialized adapter.
            // Resolve fallible effect metadata first, so allocation failure
            // cannot inspect an undefined weighted-reader pointer in teardown.
            const ordered_input = try self.engine.hasOrderedEffects(cursor_root);
            self.iterator = try Engine(Context).Iterator.create(&self.engine, cursor_root);
            self.adapter = .{ .engine = &self.engine, .iterator = self.iterator.?, .table = relation.table, .ordered_input = ordered_input, .ordered = ordered };
            // Ordering applies to expression effects, not immutable raw-page
            // I/O. Keep physical prefetch bounded at its normal batch size.
            if (force_prefix or self.adapter.ordered_input) self.iterator.?.markPrefixProducer();
            return self;
        }
        fn close(self: *Self) void {
            if (self.iterator) |iterator| {
                if (self.adapter.weighted_reader) |reader| reader.deinit();
                iterator.deinit();
            }
            self.engine.deinit();
            if (self.read) |read| read.close(read.ptr);
            if (self.single) |cursor| cursor.close(cursor.ptr);
            self.regex_execution.deinit();
            self.alloc.destroy(self);
        }
        fn next(raw: *anyopaque, alloc: Allocator, limit: u32) !catalog.Page {
            const self: *Self = @ptrCast(@alignCast(raw));
            return Engine(Context).Adapter.next(&self.adapter, alloc, limit);
        }
        fn nextColumns(raw: *anyopaque, alloc: Allocator, limit: u32) !catalog.ColumnPage {
            const self: *Self = @ptrCast(@alignCast(raw));
            return Engine(Context).Adapter.nextColumns(&self.adapter, alloc, limit);
        }
        fn enableWeights(raw: *anyopaque, multiplicity: catalog.Multiplicity) !bool {
            const self: *Self = @ptrCast(@alignCast(raw));
            return Engine(Context).Adapter.enableWeights(&self.adapter, multiplicity);
        }
        fn enableGroups(raw: *anyopaque, requests: []const catalog.AggregateWeight, orders: []const @import("cypher").runtime.NodeCursor.GroupOrder, grouped: *operators.Grouped) !bool {
            const self: *Self = @ptrCast(@alignCast(raw));
            return Engine(Context).Adapter.enableGroups(&self.adapter, requests, orders, grouped);
        }
        fn enableAggregateWeights(raw: *anyopaque, requests: []const catalog.AggregateWeight) !bool {
            const self: *Self = @ptrCast(@alignCast(raw));
            return Engine(Context).Adapter.enableAggregateWeights(&self.adapter, requests);
        }
        fn countRows(raw: *anyopaque) !?u64 {
            const self: *Self = @ptrCast(@alignCast(raw));
            return Engine(Context).Adapter.countRows(&self.adapter);
        }
        fn closeCursor(raw: *anyopaque) void {
            const self: *Self = @ptrCast(@alignCast(raw));
            self.close();
        }
    };
}

/// Pull the complete bound SELECT, including projection and blocking operators,
/// while retaining the original physical capture identity. No synthetic scan
/// or independently refreshed read is introduced for a mutation producer.
pub fn openQueryCursor(context: anytype) !catalog.Cursor {
    const owner = try Source(@TypeOf(context)).createProjected(context, true, false);
    return .{ .ptr = owner, .next = @TypeOf(owner.*).next, .next_columns = if (Engine(@TypeOf(context)).Adapter.hasPatterns(owner.iterator.?.node, 0)) null else @TypeOf(owner.*).nextColumns, .close = @TypeOf(owner.*).closeCursor };
}

/// Mutation arms may be ordered even when their input expressions are pure.
/// Preserve physical page batching independently of logical one-row demand.
pub fn openMutationCursor(context: anytype) !catalog.Cursor {
    const owner = try Source(@TypeOf(context)).createProjected(context, true, true);
    return .{ .ptr = owner, .next = @TypeOf(owner.*).next, .next_columns = if (Engine(@TypeOf(context)).Adapter.hasPatterns(owner.iterator.?.node, 0)) null else @TypeOf(owner.*).nextColumns, .close = @TypeOf(owner.*).closeCursor };
}

pub fn openCursor(context: anytype) !catalog.Cursor {
    const owner = try Source(@TypeOf(context)).create(context);
    return .{ .ptr = owner, .next = @TypeOf(owner.*).next, .next_columns = if (Engine(@TypeOf(context)).Adapter.hasPatterns(owner.iterator.?.node, 0)) null else @TypeOf(owner.*).nextColumns, .count_rows = @TypeOf(owner.*).countRows, .enable_weights = @TypeOf(owner.*).enableWeights, .enable_groups = @TypeOf(owner.*).enableGroups, .enable_aggregate_weights = @TypeOf(owner.*).enableAggregateWeights, .close = @TypeOf(owner.*).closeCursor };
}

pub fn execute(context: anytype) anyerror!@import("runtime.zig").Output {
    const owner = try Source(@TypeOf(context)).create(context);
    defer owner.close();
    var lowered = owner.engine.context;
    lowered.backend = owner.adapter.iface();
    lowered.binding.relation = null;
    return lowered.select(context.binding.relation.?.statement);
}

test "external lake native NUMERIC scan declarations survive exact hash joins" {
    const Fixture = struct {
        offset: usize = 0,
        fn resolve(_: *anyopaque, _: Allocator, name: @import("ast.zig").Name, _: catalog.Action) !catalog.Table {
            return .{ .id = 1, .physical_name = name.table, .schema_version = 1, .columns = &.{.{ .name = "n", .path = "n", .type = .number, .element_type = .numeric }} };
        }
        fn columns(raw: *anyopaque, a: Allocator, limit: u32) !catalog.ColumnPage {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const end = @min(@as(usize, 3), self.offset + limit);
            const selection = try a.alloc(usize, end - self.offset);
            for (selection, 0..) |*value, index| value.* = self.offset + index;
            self.offset = end;
            return .{ .batch = .{ .snapshot = .{ .table_id = "numeric", .snapshot_id = "one" }, .row_refs = &.{ .{ .relational_key = "one" }, .{ .relational_key = "two" }, .{ .relational_key = "three" } }, .columns = &.{.{ .name = "n", .values = .{ .i64 = &.{ 9007199254740993, 9007199254740992, 4095 } } }} }, .selection = selection, .after = if (end < 3) "more" else null };
        }
        fn rows(_: *anyopaque, _: Allocator, _: u32) !catalog.Page {
            return error.UnexpectedRowAdapter;
        }
        fn checkpoint(_: *anyopaque) !void {}
        fn close(_: *anyopaque) void {}
        fn open(raw: *anyopaque, _: Allocator, _: catalog.Table, _: catalog.Scan) !?catalog.Cursor {
            @as(*@This(), @ptrCast(@alignCast(raw))).offset = 0;
            return .{ .ptr = raw, .next = rows, .next_columns = columns, .close = close };
        }
    };
    const a = std.testing.allocator;
    for ([_][]const u8{ "p.n", "p.n+CAST('0' AS NUMERIC)" }) |operand| {
        var fixture: Fixture = .{};
        const backend: catalog.Backend = .{ .ptr = &fixture, .vtable = &.{ .resolve = Fixture.resolve, .scan = SetTestBackend.scan, .mutate = SetTestBackend.mutate, .checkpoint = Fixture.checkpoint, .open_scan = Fixture.open } };
        const sql = try std.fmt.allocPrint(a, "SELECT p.n FROM numeric_source p JOIN (VALUES(CAST('9007199254740993' AS NUMERIC)),(CAST('9007199254740993' AS NUMERIC))) b(n) ON {s}=b.n", .{operand});
        defer a.free(sql);
        var compiled = try @import("compiler.zig").compile(a, sql, .{});
        defer compiled.deinit();
        var result = try @import("runtime.zig").execute(a, backend, &compiled, &.{}, .{});
        defer result.deinit();
        try std.testing.expectEqual(@as(usize, 2), result.output.rows.len);
        for (result.output.rows) |row| try std.testing.expectEqualStrings("9007199254740993", if (row[0] == .number_string) row[0].number_string else row[0].string);
    }
}

fn derivedEncodedScenario(a: Allocator) !void {
    var backend: SetTestBackend = .{};
    var compiled = try @import("compiler.zig").compile(a, "SELECT x,y,arr FROM (SELECT a+1 AS x,b*2 AS y,ARRAY[a,b]::int8[] AS arr FROM (VALUES(1,3),(2,4),(3,5)) t(a,b)) d", .{});
    defer compiled.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const alloc = arena.allocator();
    const bound = try @import("describe.zig").bind(alloc, backend.backend(), &compiled, &.{});
    const context: @import("runtime.zig").Context = .{ .alloc = a, .arena = alloc, .backend = backend.backend(), .binding = bound, .parameters = &.{}, .limits = .{} };
    const cursor = try openCursor(context);
    defer cursor.close(cursor.ptr);
    const next = cursor.next_columns.?;
    for (0..3) |i| {
        const page = try next(cursor.ptr, alloc, 1);
        try std.testing.expectEqual(@as(usize, 1), page.selection.len);
        const batch = page.native.?.values.*;
        const x = (try batch.physicalColumn(alloc, 0)).?;
        const y = (try batch.physicalColumn(alloc, 1)).?;
        try std.testing.expectEqual(@as(i64, @intCast(i + 2)), (try x.cell(0)).value.integer);
        try std.testing.expectEqual(@as(i64, @intCast(2 * (i + 3))), (try y.cell(0)).value.integer);
        const array = (try batch.cell(alloc, 0, 2)).array.?;
        try std.testing.expectEqual(@as(usize, 2), array.cardinality());
        try std.testing.expectEqual(@as(i64, @intCast(i + 1)), array.flatCell(0).value.integer);
        try std.testing.expect(try batch.physicalColumn(alloc, 2) == null);
    }
    try std.testing.expectEqual(@as(usize, 0), (try next(cursor.ptr, alloc, 1)).selection.len);
}
test "SQL derived primitive projections retain native payloads across pulls and allocation failures" {
    try derivedEncodedScenario(std.testing.allocator);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, derivedEncodedScenario, .{});
}

test "SQL derived encoded projections preserve lazy errors limits and sparse aggregates" {
    const cases = [_]struct { sql: []const u8, expected: []const u8 }{
        .{ .sql = "SELECT v FROM (SELECT 10/x AS v FROM (VALUES(2),(0)) t(x)) d LIMIT 1", .expected = "[[5]]" },
        .{ .sql = "SELECT x,y FROM (SELECT a+1 AS x,b*2 AS y FROM (VALUES(1,3),(2,4),(3,5)) t(a,b)) d WHERE x>2", .expected = "[[3,8],[4,10]]" },
        .{ .sql = "SELECT SUM(v) FILTER (WHERE v>2),SUM(1/(v-v)) FILTER (WHERE false) FROM (SELECT x+1 AS v FROM (VALUES(1),(2),(3)) t(x)) d", .expected = "[[7,null]]" },
    };
    for (cases) |case| {
        var backend: SetTestBackend = .{};
        var compiled = try @import("compiler.zig").compile(std.testing.allocator, case.sql, .{});
        defer compiled.deinit();
        var result = try @import("runtime.zig").execute(std.testing.allocator, backend.backend(), &compiled, &.{}, .{ .native_result = true });
        defer result.deinit();
        var expected = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, case.expected, .{});
        defer expected.deinit();
        const rows = result.output.native_rows.?;
        try std.testing.expectEqual(expected.value.array.items.len, rows.len);
        for (expected.value.array.items, rows) |wanted, actual| {
            try std.testing.expectEqual(wanted.array.items.len, actual.len);
            for (wanted.array.items, actual) |value, cell| {
                if (value == .null) try std.testing.expect(cell.sql_null) else try std.testing.expectEqualDeep(value, cell.value);
            }
        }
    }
}

test "SQL derived mixed projections fit a bounded working memory budget" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const alloc = arena.allocator();
    var fields: std.ArrayList(u8) = .empty;
    for (0..48) |index| {
        if (index != 0) try fields.appendSlice(alloc, ",");
        try fields.appendSlice(alloc, try std.fmt.allocPrint(alloc, "x+{d} AS c{d}", .{ index, index }));
    }
    try fields.appendSlice(alloc, ",ARRAY[x,x+1]::int8[] AS arr");
    const sql = try std.fmt.allocPrint(alloc, "SELECT SUM(c0),COUNT(arr) FROM (SELECT {s} FROM (VALUES(1),(2),(3),(4)) t(x)) d", .{fields.items});
    var backend: SetTestBackend = .{};
    var compiled = try @import("compiler.zig").compile(a, sql, .{});
    defer compiled.deinit();
    var result = try @import("runtime.zig").execute(a, backend.backend(), &compiled, &.{}, .{ .native_result = true, .retained_bytes = 448 * 1024 });
    defer result.deinit();
    try std.testing.expectEqual(@as(i64, 10), result.output.native_rows.?[0][0].value.integer);
    try std.testing.expectEqual(@as(i64, 4), result.output.native_rows.?[0][1].value.integer);
}
test "SQL derived demand prunes unused expressions and preserves shared positional domains" {
    const cases = [_]struct { sql: []const u8, expected: []const i64 }{
        .{ .sql = "SELECT a FROM (SELECT x AS a,1/0 AS unused FROM (VALUES(1),(2)) t(x)) d", .expected = &.{ 1, 2 } },
        .{ .sql = "SELECT a FROM (SELECT x AS a,1/(x-1) AS unused FROM (VALUES(1),(2)) t(x) UNION ALL SELECT x AS b,1/(x-3) AS other FROM (VALUES(3),(4)) u(x)) d", .expected = &.{ 1, 2, 3, 4 } },
        .{ .sql = "WITH d AS MATERIALIZED (SELECT x AS a,x+2 AS b FROM (VALUES(1),(2)) t(x)) SELECT a FROM d UNION ALL SELECT b FROM d", .expected = &.{ 1, 2, 3, 4 } },
        .{ .sql = "WITH d AS MATERIALIZED (SELECT x AS a,x+2 AS b,1/(x-1) AS unused FROM (VALUES(1),(2)) t(x)),e AS MATERIALIZED (SELECT a,b FROM d) SELECT a FROM d UNION ALL SELECT b FROM e", .expected = &.{ 1, 2, 3, 4 } },
        .{ .sql = "WITH d AS (SELECT x AS a,x+2 AS b,1/(x-1) AS unused FROM (VALUES(1),(2)) t(x)) SELECT b FROM d UNION ALL SELECT a FROM d", .expected = &.{ 3, 4, 1, 2 } },
        .{ .sql = "SELECT q.a FROM (SELECT x+2 AS n FROM (VALUES(1),(2)) t(x)) p CROSS JOIN LATERAL (WITH d AS MATERIALIZED (SELECT p.n AS a,p.n+2 AS b,1/(p.n-3) AS unused) SELECT a FROM d UNION ALL SELECT b FROM d) q ORDER BY q.a", .expected = &.{ 3, 4, 5, 6 } },
        .{ .sql = "SELECT a FROM (SELECT x AS a,x+2 AS b FROM (VALUES(1),(2)) t(x) UNION SELECT x AS a,x+3 AS b FROM (VALUES(1),(2)) t(x)) d ORDER BY a", .expected = &.{ 1, 1, 2, 2 } },
    };
    for (cases) |case| {
        var backend: SetTestBackend = .{};
        var compiled = try @import("compiler.zig").compile(std.testing.allocator, case.sql, .{});
        defer compiled.deinit();
        var result = try @import("runtime.zig").execute(std.testing.allocator, backend.backend(), &compiled, &.{}, .{ .native_result = true });
        defer result.deinit();
        try std.testing.expectEqual(case.expected.len, result.output.native_rows.?.len);
        for (case.expected, result.output.native_rows.?) |expected, row| try std.testing.expectEqual(expected, row[0].value.integer);
    }
}

test "SQL derived demand reaches physical scan planning before opening readers" {
    const Fixture = struct {
        fn check(_: *anyopaque) !void {}
        fn resolve(_: *anyopaque, _: Allocator, name: @import("ast.zig").Name, _: catalog.Action) !catalog.Table {
            return .{ .id = 1, .physical_name = name.table, .schema_version = 1, .columns = &.{
                .{ .name = "n", .path = "n", .type = .integer },
                .{ .name = "cold", .path = "cold", .type = .string },
            } };
        }
    };
    var fixture: u8 = 0;
    const backend: catalog.Backend = .{ .ptr = &fixture, .vtable = &.{ .resolve = Fixture.resolve, .scan = SetTestBackend.scan, .mutate = SetTestBackend.mutate, .checkpoint = Fixture.check } };
    const a = std.testing.allocator;
    var compiled = try @import("compiler.zig").compile(a, "SELECT v FROM (SELECT n+1 AS v,upper(cold) AS unused FROM physical_source WHERE n>0) d", .{});
    defer compiled.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const bound = try describe.bind(arena.allocator(), backend, &compiled, &.{});
    const scans = bound.relation.?.scans;
    try std.testing.expectEqual(@as(usize, 1), scans.len);
    try std.testing.expectEqual(@as(usize, 1), scans[0].request.fields.len);
    try std.testing.expectEqualStrings("n", scans[0].request.fields[0]);
}

test "SQL managed qualified top K keeps ties and OFFSET above the candidate scan" {
    const Fixture = struct {
        const keys = [_][]const u8{ "a", "b", "c", "d", "e" };
        const blobs = [_]scalar.ByteaValue{ .{ .bytes = "a" }, .{ .bytes = "" }, .{ .bytes = "\x00\xff" }, .{ .bytes = "d" }, .{ .bytes = "e" } };
        const scores = [_]i64{ 0, 4, 4, 1, 5 };
        const all = [_]usize{ 0, 1, 2, 3, 4 };
        const winners = [_]usize{ 1, 2, 4 };
        cursor: catalog.Cursor = undefined,
        candidate: bool = false,
        expect_interval: bool = false,
        binary: bool = false,
        opened: bool = false,
        offset: usize = 0,

        fn resolve(raw: *anyopaque, _: Allocator, name: @import("ast.zig").Name, _: catalog.Action) !catalog.Table {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return .{
                .id = 1,
                .physical_name = name.table,
                .schema_version = 1,
                .storage_mode = .relational,
                .managed_relational = .{ .policy_id = @splat(1), .generation = 1, .catalog_epoch = 1 },
                .managed_private_columns = &.{"notes"},
                .managed_private_projections = &.{"notes"},
                .columns = if (self.binary) &.{
                    .{ .name = "visits", .path = "visits", .type = .integer, .nullable = false },
                    .{ .name = "notes", .path = "notes", .type = .bytea, .nullable = false },
                } else &.{
                    .{ .name = "visits", .path = "visits", .type = .integer, .nullable = false },
                    .{ .name = "notes", .path = "notes", .type = .string, .nullable = false },
                },
            };
        }
        fn capture(raw: *anyopaque, _: Allocator, scans: []const catalog.StatementScan) !catalog.StatementRead {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expect(!self.opened and scans.len == 1);
            self.opened = true;
            const request = scans[0].request;
            try std.testing.expect(request.ordered_window == null);
            if (self.expect_interval) {
                const bounds = request.managed_primary_bounds;
                const lower = bounds.lower orelse return error.TestExpectedEqual;
                const upper = bounds.upper orelse return error.TestExpectedEqual;
                try std.testing.expectEqualStrings("a", lower.key);
                try std.testing.expectEqualStrings("e", upper.key);
                try std.testing.expect(!lower.inclusive and upper.inclusive);
            }
            if (request.managed_candidates) |order| {
                self.candidate = true;
                try std.testing.expectEqualStrings("visits", order.column);
                try std.testing.expect(order.descending and order.count == winners.len);
                try std.testing.expectEqual(@as(?u64, winners.len), request.row_goal);
                try std.testing.expect(request.order.len == 1 or request.order.len == 2);
                try std.testing.expectEqualStrings("visits", request.order[0].column);
                if (request.order.len == 2) {
                    try std.testing.expectEqualStrings("_id", request.order[1].column);
                    try std.testing.expect(!request.order[1].descending);
                }
            }
            self.cursor = .{ .ptr = self, .next = next, .close = close };
            return .{ .ptr = self, .cursors = @as(*const [1]catalog.Cursor, &self.cursor), .close = close };
        }
        fn next(raw: *anyopaque, a: Allocator, limit: u32) !catalog.Page {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const identities: []const usize = if (self.candidate) &winners else &all;
            const end = @min(identities.len, self.offset + limit);
            const rows = try a.alloc(catalog.Row, end - self.offset);
            const layout = try catalog.Row.TypedLayout.init(a, &.{ "visits", "notes" });
            for (rows, identities[self.offset..end]) |*row, i| {
                const notes = if (self.binary) Datum.typedBytes(&blobs[i]) else Datum.json(.{ .string = keys[i] });
                row.* = try catalog.Row.fromDatums(a, keys[i], layout, &.{ Datum.json(.{ .integer = scores[i] }), notes });
            }
            self.offset = end;
            return .{ .rows = rows, .after = if (end < identities.len) rows[rows.len - 1].id else null };
        }
        fn close(_: *anyopaque) void {}
        fn check(_: *anyopaque) !void {}
    };
    const a = std.testing.allocator;
    const Case = struct { sql: []const u8, candidate: bool = false, interval: bool = false, binary: bool = false, expected: []const []const u8 = &.{ "b", "c" } };
    for ([_]Case{
        .{ .sql = "SELECT d._id, octet_length(d.notes), length(d.notes), bit_length(d.notes) FROM docs d WHERE d.visits >= 1 ORDER BY d.visits DESC LIMIT 2 OFFSET 1", .binary = true, .candidate = true },
        .{ .sql = "SELECT d._id, octet_length(d.notes), length(d.notes), bit_length(d.notes) FROM docs d WHERE octet_length(d.notes) >= 0 ORDER BY d.visits DESC LIMIT 2 OFFSET 1", .binary = true },
        .{ .sql = "SELECT d.notes, octet_length(d.notes) FROM docs d ORDER BY d.visits DESC LIMIT 2 OFFSET 1" },
        .{ .sql = "SELECT d.notes FROM docs d WHERE d._id > 'a' AND d._id <= 'e' ORDER BY d.visits DESC LIMIT 2 OFFSET 1", .candidate = true, .interval = true },
        .{ .sql = "SELECT d.notes FROM docs d WHERE 'a' < d._id AND d.visits > 0 AND 'e' >= d._id ORDER BY d.visits DESC LIMIT 2 OFFSET 1", .candidate = true, .interval = true },
        .{ .sql = "SELECT d.notes FROM docs d WHERE d._id > 'a' AND d._id <= 'e' AND d.notes <> 'e' ORDER BY d.visits DESC LIMIT 2 OFFSET 1", .interval = true, .expected = &.{ "c", "d" } },
        .{ .sql = "SELECT d.notes FROM docs d ORDER BY d.visits DESC LIMIT 2 OFFSET 1", .candidate = true },
        .{ .sql = "SELECT d.notes, d.visits AS hits FROM docs d ORDER BY hits DESC, d._id LIMIT 2 OFFSET 1", .candidate = true },
        .{ .sql = "SELECT d.notes, d.visits FROM docs d ORDER BY 2 DESC LIMIT 2 OFFSET 1", .candidate = true },
        .{ .sql = "SELECT x.note FROM (SELECT d.notes AS note, d.visits AS hits FROM docs d) x ORDER BY x.hits DESC LIMIT 2 OFFSET 1", .candidate = true },
        .{ .sql = "SELECT d.notes FROM docs d WHERE d.visits >= 1 AND d.visits <= 5 ORDER BY d.visits DESC LIMIT 2 OFFSET 1", .candidate = true },
        .{ .sql = "SELECT d.notes FROM docs d WHERE 5 >= d.visits AND d.visits >= CAST(1 AS BIGINT) ORDER BY d.visits DESC LIMIT 2 OFFSET 1", .candidate = true },
        .{ .sql = "SELECT d.notes FROM docs d WHERE d.visits >= 1 AND (d.visits <= 4 OR d.visits = 5) ORDER BY d.visits DESC LIMIT 2 OFFSET 1" },
        .{ .sql = "SELECT d.notes FROM docs d WHERE d.visits >= 1 AND d.notes <> 'e' ORDER BY d.visits DESC LIMIT 2 OFFSET 1", .expected = &.{ "c", "d" } },
        .{ .sql = "SELECT d.notes FROM docs d WHERE d.visits >= 1 AND d.visits+1 < 6 ORDER BY d.visits DESC LIMIT 2 OFFSET 1", .expected = &.{ "c", "d" } },
        .{ .sql = "SELECT d.notes FROM docs d WHERE d.notes <> 'e' ORDER BY d.visits DESC LIMIT 2 OFFSET 1", .expected = &.{ "c", "d" } },
        .{ .sql = "SELECT x.note FROM (SELECT d.notes AS note, d.visits AS hits FROM docs d WHERE d.visits < 5) x ORDER BY x.hits DESC LIMIT 2 OFFSET 1", .expected = &.{ "c", "d" } },
        .{ .sql = "SELECT d.notes FROM docs d ORDER BY d.notes DESC LIMIT 2 OFFSET 1", .expected = &.{ "d", "c" } },
        .{ .sql = "SELECT d.notes FROM docs d ORDER BY d.visits DESC, d._id DESC LIMIT 2 OFFSET 1", .expected = &.{ "c", "b" } },
        .{ .sql = "SELECT d.notes FROM docs d ORDER BY d.visits DESC, d.notes LIMIT 2 OFFSET 1" },
        .{ .sql = "SELECT d.notes, d.visits+1 FROM docs d ORDER BY d.visits DESC LIMIT 2 OFFSET 1" },
        .{ .sql = "SELECT d.notes FROM docs d ORDER BY d.visits DESC LIMIT 2 OFFSET 63", .expected = &.{} },
    }) |case| {
        var fixture: Fixture = .{ .expect_interval = case.interval, .binary = case.binary };
        const backend: catalog.Backend = .{ .ptr = &fixture, .supports_expression_access_hints = true, .vtable = &.{ .resolve = Fixture.resolve, .scan = SetTestBackend.scan, .mutate = SetTestBackend.mutate, .checkpoint = Fixture.check, .supports_scan_order = true, .open_statement = Fixture.capture } };
        var compiled = try @import("compiler.zig").compile(a, case.sql, .{});
        defer compiled.deinit();
        var result = try @import("runtime.zig").execute(a, backend, &compiled, &.{}, .{ .page_rows = 1 });
        defer result.deinit();
        try std.testing.expect(fixture.opened);
        try std.testing.expectEqual(case.candidate, fixture.candidate);
        try std.testing.expectEqual(case.expected.len, result.output.rows.len);
        for (result.output.rows, case.expected) |row, expected| try std.testing.expectEqualStrings(expected, row[0].string);
        if (case.binary) {
            // Public SQL results encode integer columns as lossless text.
            for (result.output.rows, [_][]const u8{ "0", "2" }, [_][]const u8{ "0", "16" }) |row, bytes, bits| {
                try std.testing.expectEqual(4, row.len);
                for (row[1..]) |length| try std.testing.expect(length == .string);
                try std.testing.expectEqualStrings(bytes, row[1].string);
                try std.testing.expectEqualStrings(bytes, row[2].string);
                try std.testing.expectEqualStrings(bits, row[3].string);
            }
        }
    }
}

test "SQL relation access managed aggregate intersection preserves nullable inputs and SQL residuals" {
    const t = std.testing;
    const Fixture = struct {
        const visits = [_]?i64{ null, 3, 5 };
        const keys = [_][]const u8{ "a", "b", "c" };
        expected: []const ?i64,
        honor: bool,
        cursor: catalog.Cursor = undefined,
        selected: [visits.len]usize = undefined,
        count: usize = 0,
        opened: bool = false,
        delivered: usize = 0,

        fn resolve(_: *anyopaque, _: Allocator, name: @import("ast.zig").Name, _: catalog.Action) !catalog.Table {
            return .{
                .id = 1,
                .physical_name = name.table,
                .schema_version = 1,
                .storage_mode = .document,
                .managed_relational = .{ .policy_id = @splat(1), .generation = 1, .catalog_epoch = 1 },
                .managed_private_columns = &.{"amount"},
                .managed_private_projections = &.{"amount"},
                .columns = &.{
                    .{ .name = "visits", .path = "visits", .type = .integer, .nullable = true },
                    .{ .name = "amount", .path = "amount", .type = .integer, .nullable = false },
                },
            };
        }
        fn capture(raw: *anyopaque, _: Allocator, scans: []const catalog.StatementScan) !catalog.StatementRead {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try t.expect(!self.opened and scans.len == 1);
            self.opened = true;
            const scan = scans[0];
            try t.expectEqual(1, scan.table.managed_private_projections.len);
            try t.expectEqualStrings("amount", scan.table.managed_private_projections[0]);
            try t.expect(scan.request.row_goal == null and scan.request.managed_candidates == null);
            const terms = scan.request.conditions;
            try t.expectEqual(self.expected.len, terms.len);
            for (terms, self.expected) |term, wanted| {
                try t.expectEqualStrings("visits", term.column);
                if (wanted) |value| {
                    try t.expectEqual(.eq, term.op);
                    try t.expectEqual(value, term.value.integer);
                } else try t.expectEqual(.is_null, term.op);
            }
            // A fallback owner can return the broader population. The
            // original SQL programs must still give the same answer.
            rows: for (visits, 0..) |value, i| {
                if (self.honor) for (terms) |term| {
                    if (term.op == .is_null) {
                        if (value != null) continue :rows;
                    } else if (value == null or value.? != term.value.integer) continue :rows;
                };
                self.selected[self.count] = i;
                self.count += 1;
            }
            self.cursor = .{ .ptr = self, .next = next, .close = close };
            return .{ .ptr = self, .cursors = @as(*const [1]catalog.Cursor, &self.cursor), .close = close };
        }
        fn next(raw: *anyopaque, a: Allocator, limit: u32) !catalog.Page {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const end = @min(self.count, self.delivered + limit);
            const rows = try a.alloc(catalog.Row, end - self.delivered);
            const layout = try catalog.Row.TypedLayout.init(a, &.{ "visits", "amount" });
            for (rows, self.selected[self.delivered..end]) |*row, i| {
                const value: Datum = if (visits[i]) |v| Datum.json(.{ .integer = v }) else .{};
                row.* = try catalog.Row.fromDatums(a, keys[i], layout, &.{ value, Datum.json(.{ .integer = 7 }) });
            }
            self.delivered = end;
            return .{ .rows = rows, .after = if (end < self.count) rows[rows.len - 1].id else null };
        }
        fn backend(self: *@This()) catalog.Backend {
            return .{ .ptr = self, .supports_expression_access_hints = true, .vtable = &.{ .resolve = resolve, .scan = SetTestBackend.scan, .mutate = SetTestBackend.mutate, .checkpoint = check, .open_statement = capture } };
        }
        fn close(_: *anyopaque) void {}
        fn check(_: *anyopaque) !void {}
    };
    const a = t.allocator;
    const runSql = @import("runtime.zig").execute;
    for ([_][]const u8{
        "SELECT d.n FROM (SELECT count(amount) FILTER (WHERE visits=$1) AS n FROM reports WHERE visits=$2) d",
        "WITH q AS MATERIALIZED (SELECT count(CASE WHEN visits=$1 THEN amount END) AS n FROM reports WHERE visits=$2) SELECT n FROM q",
    }) |sql| {
        var compiled = try @import("compiler.zig").compile(a, sql, .{});
        defer compiled.deinit();
        for ([_]i64{ 3, 5 }) |where| {
            for ([_]bool{ true, false }) |honor| {
                var fixture: Fixture = .{ .expected = &.{ where, 3 }, .honor = honor };
                var result = try runSql(a, fixture.backend(), &compiled, &.{ .{ .integer = 3 }, .{ .integer = where } }, .{ .page_rows = 1 });
                defer result.deinit();
                try t.expect(fixture.opened);
                try t.expectEqual(@as(usize, if (honor) @intFromBool(where == 3) else 3), fixture.delivered);
                try t.expectEqual(1, result.output.rows.len);
                try t.expectEqualStrings(if (where == 3) "1" else "0", result.output.rows[0][0].string);
            }
        }
    }
    var nullable = try @import("compiler.zig").compile(a, "SELECT d.n FROM (SELECT count(amount) FILTER (WHERE visits IS NULL) AS n FROM reports WHERE visits IS NULL) d", .{});
    defer nullable.deinit();
    var nulls: Fixture = .{ .expected = &.{ null, null }, .honor = true };
    var result = try runSql(a, nulls.backend(), &nullable, &.{}, .{ .page_rows = 1 });
    defer result.deinit();
    try t.expectEqual(1, nulls.delivered);
    try t.expectEqual(1, result.output.rows.len);
    try t.expectEqualStrings("1", result.output.rows[0][0].string);

    // Dropping the row with visits=5 before the WHERE residual would
    // incorrectly hide an error from this statement.
    var residual = try @import("compiler.zig").compile(a, "SELECT d.n FROM (SELECT count(amount) FILTER (WHERE visits=3) AS n FROM reports WHERE 10/(visits-5)>0) d", .{});
    defer residual.deinit();
    var errors: Fixture = .{ .expected = &.{}, .honor = true };
    try t.expectError(error.SqlDivisionByZero, runSql(a, errors.backend(), &residual, &.{}, .{ .page_rows = 1 }));
}

test "SQL managed hash join costs private demand per alias including hidden predicates" {
    const Fixture = struct {
        fn check(_: *anyopaque) !void {}
        fn resolve(_: *anyopaque, _: Allocator, name: @import("ast.zig").Name, _: catalog.Action) !catalog.Table {
            return .{
                .id = 1,
                .physical_name = name.table,
                .schema_version = 1,
                .managed_relational = .{ .policy_id = @splat(1), .generation = 1, .catalog_epoch = 1 },
                .managed_private_projections = &.{"notes"},
                .columns = &.{
                    .{ .name = "n", .path = "n", .type = .integer },
                    .{ .name = "notes", .path = "notes", .type = .bytea },
                },
            };
        }
    };
    var fixture: u8 = 0;
    const backend: catalog.Backend = .{ .ptr = &fixture, .supports_expression_access_hints = true, .vtable = &.{ .resolve = Fixture.resolve, .scan = SetTestBackend.scan, .mutate = SetTestBackend.mutate, .checkpoint = Fixture.check } };
    const a = std.testing.allocator;
    for ([_]struct { sql: []const u8, left: bool, right: bool }{
        .{ .sql = "SELECT l._id, r.notes FROM docs l JOIN docs r ON l._id = r._id", .left = false, .right = true },
        .{ .sql = "SELECT r.n FROM docs l JOIN docs r ON l.n = r.n WHERE l.notes IS NOT NULL", .left = true, .right = false },
        .{ .sql = "SELECT r.n FROM docs l JOIN docs r ON l.notes = r.notes", .left = true, .right = true },
    }) |case| {
        var compiled = try @import("compiler.zig").compile(a, case.sql, .{});
        defer compiled.deinit();
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const bound = try describe.bind(arena.allocator(), backend, &compiled, &.{});
        const relation = bound.relation.?;
        const join = relation.root.operation.join;
        try std.testing.expectEqual(case.left, scanCarriesPrivateValues(join.left, relation.scans));
        try std.testing.expectEqual(case.right, scanCarriesPrivateValues(join.right, relation.scans));
        for (relation.scans) |scan| try std.testing.expectEqual(1, scan.table.managed_private_projections.len);
    }
}

const MixedJoinFixture = struct {
    const Input = struct {
        count: usize = 4,
        upper: ?u64 = null,
        estimate: ?u64 = 4,
        offset: usize = 0,
        probe_enabled: bool = false,
        tested: usize = 0,
        retained: usize = 0,

        fn nextProbe(raw: *anyopaque, a: Allocator, limit: u32, probe: catalog.ManagedProbe) !catalog.Page {
            const self: *@This() = @ptrCast(@alignCast(raw));
            var page = try next(raw, a, limit);
            const rows = try a.alloc(catalog.Row, page.rows.len);
            var keep: usize = 0;
            for (page.rows) |row| {
                self.tested += 1;
                if (!try probe.mayMatch(row)) continue;
                rows[keep] = row;
                keep += 1;
            }
            self.retained += keep;
            page.rows = rows[0..keep];
            return page;
        }

        fn next(raw: *anyopaque, a: Allocator, limit: u32) !catalog.Page {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const count = @min(limit, self.count - self.offset);
            const rows = try a.alloc(catalog.Row, count);
            const layout = try catalog.Row.TypedLayout.init(a, &.{ "k", "v" });
            for (rows) |*row| {
                const k: Datum = if (self.offset == 2) .{} else Datum.json(.{ .string = if (self.offset < 2) "tie" else "end" });
                row.* = try catalog.Row.fromDatums(a, "row", layout, &.{ k, Datum.json(.{ .integer = @intCast(self.offset) }) });
                self.offset += 1;
            }
            return .{ .rows = rows, .after = if (self.offset < self.count) "more" else null };
        }
        fn wants(_: *anyopaque, _: []const @import("dynamic_filter.zig").Column) !bool {
            return error.UnexpectedBackendCall;
        }
        fn install(_: *anyopaque, _: *const @import("dynamic_filter.zig").Filter) !bool {
            return error.UnexpectedBackendCall;
        }
    };
    inputs: [3]Input = @splat(.{}),
    cursors: [3]catalog.Cursor = undefined,

    fn resolve(_: *anyopaque, _: Allocator, name: @import("ast.zig").Name, _: catalog.Action) !catalog.Table {
        // An explicit TEXT element and an implicit string have a valid scalar
        // equality, but joinKeys cannot assume their hash domains coincide.
        if (std.mem.eql(u8, name.table, "reports")) return .{
            .id = 1,
            .physical_name = name.table,
            .schema_version = 1,
            .managed_relational = .{ .policy_id = @splat(1), .generation = 1, .catalog_epoch = 1 },
            .managed_private_projections = &.{"k"},
            .managed_frame_bytes = 48,
            .requires_join_equality = true,
            .columns = &.{ .{ .name = "k", .path = "k", .type = .string, .element_type = .text }, .{ .name = "v", .path = "v", .type = .integer } },
        };
        return .{
            .id = 2,
            .physical_name = name.table,
            .schema_version = 1,
            .columns = &.{ .{ .name = "k", .path = "k", .type = .string }, .{ .name = "v", .path = "v", .type = .integer } },
        };
    }
    fn close(_: *anyopaque) void {}
    fn check(_: *anyopaque) !void {}
    fn capture(raw: *anyopaque, _: Allocator, scans: []const catalog.StatementScan) !catalog.StatementRead {
        const self: *@This() = @ptrCast(@alignCast(raw));
        const cursors = self.cursors[0..scans.len];
        for (cursors, self.inputs[0..scans.len]) |*cursor, *input| {
            input.offset = 0;
            cursor.* = .{ .ptr = input, .next = Input.next, .close = close, .estimated_rows = input.estimate, .row_upper_bound = input.upper, .wants_exact_filter = Input.wants, .set_dynamic_filter = Input.install };
            if (input.probe_enabled) {
                cursor.managed_access = .{ .path = .scan, .public_conditions = 0, .private_cells_per_row = 1 };
                cursor.next_managed_probe = Input.nextProbe;
            }
        }
        return .{ .ptr = self, .cursors = cursors, .close = close };
    }
    fn backend(self: *@This()) catalog.Backend {
        return .{ .ptr = self, .vtable = &.{ .resolve = resolve, .scan = SetTestBackend.scan, .mutate = SetTestBackend.mutate, .checkpoint = check, .open_statement = capture } };
    }
};

test "SQL managed hash join costs live grouped ordering slots through shared CTE replay" {
    const a = std.testing.allocator;
    const groups = "SELECT x.v, count(x.k) AS hits, max(length(x.k)) AS unused FROM reports x GROUP BY x.v ORDER BY ";
    const mixed = " g JOIN codes y ON g.v=y.v";
    const Case = struct { sql: []const u8, retained: bool, shared: bool = false };
    for ([_]Case{
        // A projected-away sort value is still retained by the grouped
        // producer. A lexical reference alone never resurrects the input.
        .{ .sql = "SELECT g.v FROM (" ++ groups ++ "hits DESC)" ++ mixed, .retained = true },
        .{ .sql = "SELECT g.v FROM (" ++ groups ++ "1)" ++ mixed, .retained = false },
        .{ .sql = "WITH t AS MATERIALIZED (" ++ groups ++ "2) SELECT g.v FROM t" ++ mixed, .retained = true },
        .{ .sql = "WITH t AS MATERIALIZED (" ++ groups ++ "1) SELECT g.v FROM t" ++ mixed, .retained = false },
        // Both aliases replay the producer's union of demand, even when
        // only the second consumer needs the private count.
        .{ .sql = "WITH t AS MATERIALIZED (" ++ groups ++ "1) SELECT y.hits FROM t g JOIN t y ON g.v=y.v", .retained = true, .shared = true },
    }) |case| {
        errdefer std.debug.print("grouped private demand case {s}\n", .{case.sql});
        var fixture: MixedJoinFixture = .{};
        var compiled = try @import("compiler.zig").compile(a, case.sql, .{});
        defer compiled.deinit();
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const bound = try describe.bind(arena.allocator(), fixture.backend(), &compiled, &.{});
        const owner = try Source(@import("runtime.zig").Context).create(.{ .alloc = a, .arena = arena.allocator(), .backend = fixture.backend(), .binding = bound, .parameters = &.{}, .limits = .{} });
        defer owner.close();
        const relation = bound.relation.?;
        const join = relation.root.operation.join;
        const producer = if (join.left.operation == .materialized_ref) join.left.operation.materialized_ref else join.left;
        const query = producer.operation.query;
        try std.testing.expectEqualSlices(bool, &.{ true, case.retained, false }, query.output_needed.?);
        try std.testing.expectEqual(case.retained, scanCarriesPrivateValues(query.source, relation.scans));
        const estimate = owner.engine.buildInput(join.left);
        try std.testing.expectEqual(@as(u64, @intFromBool(case.retained)), estimate.input.protection.private_cells);
        try std.testing.expectEqual(0, estimate.input.protection.framing());
        try std.testing.expectEqual(owner.engine.buildInput(producer).width, estimate.width);
        if (case.shared) {
            try std.testing.expect(join.right.operation.materialized_ref == producer);
            try std.testing.expectEqual(estimate.width, owner.engine.buildInput(join.right).width);
        }
    }
}

test "SQL integer AVG keeps protected expression inputs through mixed joins and replay" {
    const a = std.testing.allocator;
    const sql =
        \\WITH cached AS MATERIALIZED (
        \\    SELECT v, 1/(v-2) AS unused, length(k) AS n FROM reports
        \\)
        \\SELECT avg(CAST(x.v+x.n AS BIGINT)),sum(x.v+x.n),count(x.n)
        \\FROM cached x JOIN codes y ON x.v=y.v
    ;
    var compiled = try @import("compiler.zig").compile(a, sql, .{});
    defer compiled.deinit();
    for ([_]u32{ 1, 4 }) |page| {
        var fixture: MixedJoinFixture = .{};
        var result = try @import("runtime.zig").execute(a, fixture.backend(), &compiled, &.{}, .{ .page_rows = page });
        defer result.deinit();
        // k is private and NULL at v=2. The other inputs are 3, 4 and 6.
        try std.testing.expectEqual(@as(usize, 1), result.output.rows.len);
        try std.testing.expectEqual(@as(usize, 3), result.output.rows[0].len);
        for (result.output.rows[0], [_][]const u8{ "4.3333333333333333", "13", "3" }) |cell, expected| {
            try std.testing.expectEqualStrings(expected, cell.string);
        }
    }
}

test "SQL managed ordered aggregates retain protected lateral fractions across pages" {
    const a = std.testing.allocator;
    const sql =
        \\SELECT x.v, (SELECT percentile_disc(CASE WHEN x.k IS NULL THEN 0.0 ELSE 1.0 END)
        \\             WITHIN GROUP (ORDER BY y.v) FROM codes y) AS picked
        \\FROM reports x ORDER BY x.v
    ;
    var compiled = try @import("compiler.zig").compile(a, sql, .{});
    defer compiled.deinit();
    for ([_]u32{ 1, 4 }) |page| {
        var fixture: MixedJoinFixture = .{};
        var result = try @import("runtime.zig").execute(a, fixture.backend(), &compiled, &.{}, .{ .page_rows = page });
        defer result.deinit();
        const expected = [_][]const u8{ "3", "3", "0", "3" };
        try std.testing.expectEqual(expected.len, result.output.rows.len);
        for (result.output.rows, expected) |row, picked| {
            try std.testing.expectEqual(2, row.len);
            try std.testing.expectEqualStrings(picked, row[1].string);
        }
    }
}

test "SQL managed hash join skips decryption on public misses without exporting build keys" {
    const a = std.testing.allocator;
    const Case = struct {
        sql: []const u8,
        results: usize,
        matched: ?usize = null,
        build: usize = 1,
    };
    for ([_]Case{
        .{ .sql = "SELECT x.k,y.v FROM reports x JOIN codes y ON x.v=y.v", .results = 1, .matched = 1 },
        .{ .sql = "SELECT x.k,y.v FROM reports x JOIN codes y ON x.v=y.v AND x._id=y._id", .results = 1, .matched = 1 },
        .{ .sql = "SELECT x.k,y.v FROM reports x RIGHT JOIN codes y ON x.v=y.v", .results = 1, .matched = 1 },
        .{ .sql = "SELECT x.k,y.v FROM reports x JOIN codes y ON x.v=y.v", .results = 0, .matched = 0, .build = 0 },
        .{ .sql = "SELECT x.k,y.v FROM reports x LEFT JOIN codes y ON x.v=y.v", .results = 4 },
        .{ .sql = "SELECT x.k,y.v FROM reports x FULL JOIN codes y ON x.v=y.v", .results = 4 },
        .{ .sql = "SELECT x.k,y.v FROM reports x JOIN reports y ON x.v=y.v AND x.k=y.k", .results = 1 },
        .{ .sql = "SELECT x.k,y.v FROM reports x JOIN codes y ON x.v=y.v AND x.v+1=y.v+1", .results = 1 },
    }) |case| {
        errdefer std.debug.print("local public hash probe case {s}\n", .{case.sql});
        var fixture: MixedJoinFixture = .{};
        fixture.inputs[0] = .{ .probe_enabled = true };
        fixture.inputs[1] = .{ .count = case.build, .upper = case.build, .estimate = case.build };
        var query = try @import("compiler.zig").compile(a, case.sql, .{});
        defer query.deinit();
        var arena: std.heap.ArenaAllocator = .init(a);
        defer arena.deinit();
        const sa = arena.allocator();
        const bound = try describe.bind(sa, fixture.backend(), &query, &.{});
        const owner = try Source(@import("runtime.zig").Context).create(.{
            .alloc = a,
            .arena = sa,
            .backend = fixture.backend(),
            .binding = bound,
            .parameters = &.{},
            .limits = .{ .retained_bytes = 2 * 1024 * 1024, .page_rows = 1 },
        });
        defer owner.close();
        try std.testing.expect(!owner.engine.allow_runtime_filters);
        var actual: usize = 0;
        while (true) {
            const batch = try owner.iterator.?.nextBatch(sa, 2, null);
            if (batch.len() == 0) break;
            actual += batch.len();
        }
        try std.testing.expectEqual(case.results, actual);
        const probe = fixture.inputs[0];
        if (case.matched) |matches| {
            if (case.build == 0) {
                try std.testing.expectEqual(0, probe.offset);
                try std.testing.expectEqual(0, probe.tested);
            } else try std.testing.expectEqual(probe.count, probe.tested);
            try std.testing.expectEqual(matches, probe.retained);
        } else try std.testing.expectEqual(0, probe.tested);
    }
}

test "SQL managed residual joins preserve same-key ties NULLs and empty sides under protected spill" {
    const a = std.testing.allocator;
    const Pair = [2]?i64;
    const Case = struct { sql: []const u8, left: usize = 4, right: usize = 4, expected: []const Pair, paired: bool = false };
    for ([_]Case{
        .{ .sql = "SELECT x.v,y.v FROM reports x FULL JOIN codes y ON x.k=y.k", .expected = &.{ .{ 0, 0 }, .{ 0, 1 }, .{ 1, 0 }, .{ 1, 1 }, .{ 2, null }, .{ null, 2 }, .{ 3, 3 } } },
        .{ .sql = "SELECT x.v,y.v FROM reports x LEFT JOIN codes y ON x.k=y.k AND x.v=0", .left = 1, .expected = &.{ .{ 0, 0 }, .{ 0, 1 } } },
        .{ .sql = "SELECT x.v,y.v FROM reports x RIGHT JOIN codes y ON x.k=y.k", .left = 0, .right = 2, .expected = &.{ .{ null, 0 }, .{ null, 1 } } },
        .{ .sql = "SELECT x.v,y.v FROM reports x FULL JOIN codes y ON x.k=y.k", .left = 2, .right = 0, .expected = &.{ .{ 0, null }, .{ 1, null } } },
        .{ .sql = "SELECT x.v,y.v FROM reports x JOIN codes y ON x.k=y.k AND x.v=y.v", .expected = &.{ .{ 0, 0 }, .{ 1, 1 }, .{ 3, 3 } }, .paired = true },
    }) |case| for ([_]bool{ false, true }) |spill| {
        var fixture: MixedJoinFixture = .{};
        fixture.inputs[0] = .{ .count = case.left, .upper = case.left };
        fixture.inputs[1] = .{ .count = case.right, .upper = case.right };
        var compiled = try @import("compiler.zig").compile(a, case.sql, .{});
        defer compiled.deinit();
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const sa = arena.allocator();
        const bound = try describe.bind(sa, fixture.backend(), &compiled, &.{});
        var manager: @import("spill.zig").Manager = .{ .alloc = a, .io = std.testing.io, .context = &fixture, .checkpoint = MixedJoinFixture.check, .async_writes = false };
        defer manager.deinit();
        const owner = try Source(@import("runtime.zig").Context).create(.{
            .alloc = a,
            .arena = sa,
            .backend = fixture.backend(),
            .binding = bound,
            .parameters = &.{},
            .spill = if (spill) &manager else null,
            .limits = .{ .retained_bytes = if (spill) 16 * 1024 else 2 * 1024 * 1024, .page_rows = 2 },
        });
        defer owner.close();
        const iterator = owner.iterator.?;
        const join = iterator.node.operation.join;
        try std.testing.expectEqual(case.paired, binding.JoinPlanning.hasPairedHashKey(join));
        try std.testing.expect(!owner.engine.allow_runtime_filters);
        try std.testing.expectEqual(case.left <= 1, iterator.flipped_join);
        var seen: [7]bool = @splat(false);
        while (true) {
            const batch = try iterator.nextBatch(sa, 2, null);
            if (batch.len() == 0) break;
            for (0..batch.len()) |row| {
                const l = try batch.cell(sa, row, 1);
                const r = try batch.cell(sa, row, join.left.columns.len + 1);
                const pair: Pair = .{ if (l.sql_null) null else l.value.integer, if (r.sql_null) null else r.value.integer };
                for (case.expected, 0..) |expected, i| {
                    if (!std.meta.eql(pair, expected)) continue;
                    try std.testing.expect(!seen[i]);
                    seen[i] = true;
                    break;
                } else return error.TestUnexpectedResult;
            }
        }
        for (seen[0..case.expected.len]) |matched| try std.testing.expect(matched);
        if (spill and case.left > 0 and case.right > 0) {
            try std.testing.expect(iterator.hash_join.?.disk != null);
            try std.testing.expect(manager.written_bytes > 0);
        }
    };
}

test "SQL managed transparent aliases retain private build costs and stop at view boundaries" {
    const a = std.testing.allocator;
    var fixture: MixedJoinFixture = .{};
    fixture.inputs[0] = .{ .count = 1, .upper = 1, .estimate = 30 };
    var compiled = try @import("compiler.zig").compile(a, "SELECT x.n,y.v FROM (SELECT r.k AS tag,r.v AS n FROM reports r) x JOIN codes y ON x.tag=y.k", .{});
    defer compiled.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const bound = try describe.bind(arena.allocator(), fixture.backend(), &compiled, &.{});
    const owner = try Source(@import("runtime.zig").Context).create(.{ .alloc = a, .arena = arena.allocator(), .backend = fixture.backend(), .binding = bound, .parameters = &.{}, .limits = .{} });
    defer owner.close();
    const alias = bound.relation.?.root.operation.join.left;
    try std.testing.expect(alias.operation == .query);
    const source = binding.rowPreservingSource(alias) orelse return error.TestUnexpectedResult;
    const physical = owner.engine.buildInput(source);
    const estimate = owner.engine.buildInput(alias);
    try std.testing.expect(estimate.input.protection.managed);
    try std.testing.expectEqual(1, estimate.input.protection.private_cells);
    try std.testing.expectEqual(48, estimate.input.protection.framing());
    try std.testing.expect(estimate.width >= physical.width);
    try std.testing.expectEqual(@as(?u64, 1), estimate.input.upper);
    try std.testing.expectEqual(@as(?u64, 1), estimate.input.rows);
    try std.testing.expectEqual(estimate.input.payload, owner.engine.estimateBytes(alias));
    try std.testing.expect(owner.engine.publicLineage(alias, 0) == null);
    try std.testing.expect(owner.engine.publicLineage(alias, 1) != null);

    const Filter = struct {
        fn matches(_: *const anyopaque, _: Allocator, _: []const Datum) !bool {
            return error.UnexpectedBackendCall;
        }
    };
    var guarded = alias.*;
    guarded.security_barrier = true;
    try std.testing.expect(binding.rowPreservingScan(&guarded) == null);
    try std.testing.expect(binding.scanColumn(&guarded, 1) == null);
    try std.testing.expect(owner.engine.publicLineage(&guarded, 1) == null);
    try std.testing.expect(owner.engine.columnStatistics(&guarded, 1) == null);
    try std.testing.expect(owner.engine.buildInput(&guarded).input.upper == null);
    var filtered = source.*;
    filtered.row_filter = .{ .ptr = &fixture, .matches = Filter.matches };
    guarded = alias.*;
    guarded.operation.query.source = &filtered;
    try std.testing.expect(binding.rowPreservingScan(&guarded) == null);
    try std.testing.expect(binding.scanColumn(&guarded, 1) == null);
    try std.testing.expect(owner.engine.publicLineage(&guarded, 1) == null);
    try std.testing.expect(owner.engine.columnStatistics(&guarded, 1) == null);
    guarded = alias.*;
    guarded.operation.query.statement.distinct = &.{};
    try std.testing.expect(binding.rowPreservingScan(&guarded) == null);
    try std.testing.expect(binding.scanColumn(&guarded, 1) == null);
    try std.testing.expect(owner.engine.publicLineage(&guarded, 1) == null);
    try std.testing.expect(owner.engine.columnStatistics(&guarded, 1) == null);
}

test "SQL managed hash join preserves selected row order across private scalar projections" {
    const a = std.testing.allocator;
    // The inner inputs look much wider than the selected left side.
    // Choosing the smaller build would group the already sorted outer
    // stream by the inner keys, including across projection attachments.
    for ([_]u32{ 1, 4 }) |page| {
        var fixture: MixedJoinFixture = .{};
        fixture.inputs[0].upper = 4;
        fixture.inputs[1].estimate = 512;
        fixture.inputs[2].estimate = 512;
        const sql =
            \\SELECT x.v, (SELECT COUNT(*) FROM reports a WHERE a.k=x.k),
            \\       (SELECT COUNT(*) FROM reports b WHERE b.k=x.k)
            \\FROM reports x ORDER BY x.v DESC LIMIT 3 OFFSET 1
        ;
        var compiled = try @import("compiler.zig").compile(a, sql, .{});
        defer compiled.deinit();
        var result = try @import("runtime.zig").execute(a, fixture.backend(), &compiled, &.{}, .{ .page_rows = page });
        defer result.deinit();
        const expected = [_][2][]const u8{ .{ "2", "0" }, .{ "1", "2" }, .{ "0", "2" } };
        try std.testing.expectEqual(3, result.output.columns.len);
        try std.testing.expectEqual(expected.len, result.output.rows.len);
        for (result.output.rows, expected) |row, pair| {
            try std.testing.expectEqual(3, row.len);
            try std.testing.expectEqualStrings(pair[0], row[0].string);
            try std.testing.expectEqualStrings(pair[1], row[1].string);
            try std.testing.expectEqualStrings(pair[1], row[2].string);
        }
    }
}

test "SQL managed hash join pagination forwards bound outputs without widening user wildcards" {
    const a = std.testing.allocator;
    const Case = struct { sql: []const u8, width: usize };
    for ([_]Case{
        .{ .sql = "SELECT x.v, (SELECT COUNT(*) FROM reports a WHERE a.k=x.k) AS n FROM reports x LIMIT 1 OFFSET 1", .width = 2 },
        .{ .sql = "(SELECT x.v,x.k FROM reports x) ORDER BY 1 DESC LIMIT 1 OFFSET 2", .width = 2 },
        // The child owns wildcard expansion. Neither a wrapper nor a name
        // matching a generated alias grants access to private wildcard fields.
        .{ .sql = "(SELECT d.* FROM (SELECT x.v,x.k FROM reports x) d) ORDER BY 1 DESC LIMIT 1 OFFSET 2", .width = 1 },
        .{ .sql = "SELECT * FROM (SELECT x.v,x.k FROM reports x) \"$offset_output\" ORDER BY 1 DESC LIMIT 1 OFFSET 2", .width = 1 },
    }) |case| {
        errdefer std.debug.print("managed pagination case {s}\n", .{case.sql});
        var fixture: MixedJoinFixture = .{};
        var compiled = try @import("compiler.zig").compile(a, case.sql, .{});
        defer compiled.deinit();
        var result = try @import("runtime.zig").execute(a, fixture.backend(), &compiled, &.{}, .{ .page_rows = 1 });
        defer result.deinit();
        try std.testing.expectEqual(case.width, result.output.columns.len);
        try std.testing.expectEqual(1, result.output.rows.len);
        try std.testing.expectEqual(case.width, result.output.rows[0].len);
    }
}

test "SQL managed hash join preserves explicit private JSON record fields through materialization" {
    const a = std.testing.allocator;
    const fields = "SELECT x.v,r.k FROM reports x JOIN jsonb_to_record(jsonb_build_object('k',x.k)) AS r(k TEXT) ON x.k=r.k";
    const Case = struct { sql: []const u8, width: usize };
    for ([_]Case{
        .{ .sql = fields ++ " ORDER BY x.v LIMIT 1", .width = 2 },
        .{ .sql = "SELECT * FROM (" ++ fields ++ ") d ORDER BY v LIMIT 1", .width = 1 },
    }) |case| {
        var fixture: MixedJoinFixture = .{};
        var compiled = try @import("compiler.zig").compile(a, case.sql, .{});
        defer compiled.deinit();
        var result = try @import("runtime.zig").execute(a, fixture.backend(), &compiled, &.{}, .{ .page_rows = 1 });
        defer result.deinit();
        try std.testing.expectEqual(case.width, result.output.columns.len);
        try std.testing.expectEqual(1, result.output.rows.len);
        try std.testing.expectEqual(case.width, result.output.rows[0].len);
        try std.testing.expectEqualStrings("0", result.output.rows[0][0].string);
        if (case.width == 2) try std.testing.expectEqualStrings("tie", result.output.rows[0][1].string);
    }
}

test "SQL managed nested build costs distinguish physical bounds from residual estimates" {
    const a = std.testing.allocator;
    var fixture: MixedJoinFixture = .{};
    fixture.inputs[0] = .{ .count = 1, .upper = 1, .estimate = null };
    fixture.inputs[1] = .{ .count = 1, .upper = 1, .estimate = null };
    fixture.inputs[2].estimate = 1;
    var compiled = try @import("compiler.zig").compile(a, "SELECT x.v,y.v,z.v FROM reports x JOIN codes y ON x.k=y.k JOIN codes z ON y.v=z.v", .{});
    defer compiled.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const bound = try describe.bind(arena.allocator(), fixture.backend(), &compiled, &.{});
    const owner = try Source(@import("runtime.zig").Context).create(.{ .alloc = a, .arena = arena.allocator(), .backend = fixture.backend(), .binding = bound, .parameters = &.{}, .limits = .{} });
    defer owner.close();
    const iterator = owner.iterator.?;
    const join = iterator.node.operation.join;
    const nested = owner.engine.buildInput(join.left);
    try std.testing.expect(nested.input.protection.managed);
    try std.testing.expectEqual(1, nested.input.protection.private_cells);
    try std.testing.expect(nested.width >= 48 + 3 * 32);
    try std.testing.expectEqual(@as(?u64, 1), nested.input.upper);
    try std.testing.expect(iterator.flipped_join);
    var alias = join.left.operation.join.left.*;
    const renamed = try arena.allocator().dupe(binding.Column, alias.columns);
    renamed[0].name = "alias";
    renamed[0].private_sources = 0;
    alias.columns = renamed;
    try std.testing.expect(owner.engine.publicLineage(&alias, 0) == null);
    try std.testing.expect(owner.engine.publicLineage(&alias, 1) != null);
    // Without the source bounds, an estimate of one row does not justify
    // preferring the wider private build over a public input of equal size.
    for (fixture.cursors[0..2]) |*cursor| {
        cursor.row_upper_bound = null;
        cursor.estimated_rows = 1;
    }
    const soft = owner.engine.buildInput(join.left);
    try std.testing.expectEqual(@as(?u64, null), soft.input.upper);
    try std.testing.expectEqual(@as(?u64, 1), soft.input.rows);
    try std.testing.expect(!try owner.engine.preferLeftBuild(join));
}

test "SQL derived projection errors preserve valid prefixes before invalid text casts" {
    const a = std.testing.allocator;
    var backend: SetTestBackend = .{};
    var compiled = try @import("compiler.zig").compile(a, "SELECT v FROM (SELECT x::BIGINT AS v FROM (VALUES('1'),('bad')) t(x)) d", .{});
    defer compiled.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const alloc = arena.allocator();
    const bound = try @import("describe.zig").bind(alloc, backend.backend(), &compiled, &.{});
    const context: @import("runtime.zig").Context = .{ .alloc = a, .arena = alloc, .backend = backend.backend(), .binding = bound, .parameters = &.{}, .limits = .{} };
    const cursor = try openCursor(context);
    defer cursor.close(cursor.ptr);
    const next = cursor.next_columns.?;
    const page = try next(cursor.ptr, alloc, 2);
    try std.testing.expectEqual(@as(usize, 1), page.selection.len);
    try std.testing.expectEqual(@as(i64, 1), (try page.native.?.values.cell(alloc, 0, 0)).value.integer);
    try std.testing.expectError(error.SqlInvalidTextRepresentation, next(cursor.ptr, alloc, 2));
}

test "SQL costed inner join execution preserves aliases duplicate keys NULLs and selected output order" {
    const a = std.testing.allocator;
    const Fixture = struct {
        var indexed_installs: usize = 0;
        const Captured = struct {
            a: Allocator,
            arena: std.heap.ArenaAllocator,
            fn close(raw: *anyopaque) void {
                const self: *@This() = @ptrCast(@alignCast(raw));
                self.arena.deinit();
                self.a.destroy(self);
            }
        };
        const Scan = struct {
            table: usize,
            done: bool = false,
            installed: bool = false,
            fn wants(raw: *anyopaque, _: []const @import("dynamic_filter.zig").Column) !bool {
                const self: *@This() = @ptrCast(@alignCast(raw));
                return self.table == 0;
            }
            fn install(raw: *anyopaque, filter: *const @import("dynamic_filter.zig").Filter) !bool {
                const self: *@This() = @ptrCast(@alignCast(raw));
                if (self.table != 0) return false;
                try std.testing.expect(filter.sealed);
                self.installed = true;
                indexed_installs += 1;
                return true;
            }
            fn close(_: *anyopaque) void {}
            fn next(raw: *anyopaque, alloc: Allocator, _: u32) !catalog.Page {
                const self: *@This() = @ptrCast(@alignCast(raw));
                if (self.done) return .{ .rows = &.{} };
                if (self.table == 0 and !self.installed) return error.InvalidSqlBackendResponse;
                self.done = true;
                const count: usize = 3 - self.table;
                const rows = try alloc.alloc(catalog.Row, count);
                for (rows, 0..) |*row, index| {
                    var object = std.json.ObjectMap.empty;
                    try object.put(alloc, "k", if (index + 1 == count and self.table != 2) .null else .{ .integer = 1 });
                    try object.put(alloc, "v", .{ .integer = @intCast((self.table + 1) * 10 + index) });
                    row.* = .{ .id = "row", .version = 1, .value = .{ .object = object } };
                }
                return .{ .rows = rows };
            }
        };
        fn checkpoint(_: *anyopaque) !void {}
        fn resolve(_: *anyopaque, _: Allocator, name: @import("ast.zig").Name, _: catalog.Action) !catalog.Table {
            return .{ .id = name.table[0] - 'a' + 1, .physical_name = name.table, .schema_version = 1, .columns = &.{ .{ .name = "k", .path = "k", .type = .integer }, .{ .name = "v", .path = "v", .type = .integer } } };
        }
        fn capture(_: *anyopaque, alloc: Allocator, scans: []const catalog.StatementScan) !catalog.StatementRead {
            const self = try alloc.create(Captured);
            self.* = .{ .a = alloc, .arena = .init(alloc) };
            errdefer Captured.close(self);
            const ca = self.arena.allocator();
            const cursors = try ca.alloc(catalog.Cursor, scans.len);
            for (cursors, scans) |*cursor, scan| {
                const source = try ca.create(Scan);
                source.* = .{ .table = @intCast(scan.table.id - 1) };
                cursor.* = .{ .ptr = source, .next = Scan.next, .close = Scan.close, .estimated_rows = if (source.table == 2) 1 else (source.table + 1) * 1_000_000, .set_dynamic_filter = Scan.install, .wants_exact_filter = Scan.wants };
            }
            return .{ .ptr = self, .cursors = cursors, .close = Captured.close };
        }
    };
    Fixture.indexed_installs = 0;
    var state: u8 = 0;
    const backend: catalog.Backend = .{ .ptr = &state, .vtable = &.{ .resolve = Fixture.resolve, .scan = SetTestBackend.scan, .mutate = SetTestBackend.mutate, .open_statement = Fixture.capture, .checkpoint = Fixture.checkpoint } };
    var compiled = try @import("compiler.zig").compile(a, "SELECT a.v,b.v,c.v FROM a JOIN b ON a.k=b.k JOIN c ON b.k=c.k ORDER BY a.v", .{});
    defer compiled.deinit();
    var result = try @import("runtime.zig").execute(a, backend, &compiled, &.{}, .{});
    defer result.deinit();
    const text = try std.json.Stringify.valueAlloc(a, result.output.rows, .{});
    defer a.free(text);
    try std.testing.expectEqualStrings("[[\"10\",\"20\",\"30\"],[\"11\",\"20\",\"30\"]]", text);
    var aggregate = try @import("compiler.zig").compile(a, "SELECT SUM(a.v),SUM(b.v),SUM(c.v),COUNT(*) FROM a JOIN b ON a.k=b.k JOIN c ON b.k=c.k", .{});
    defer aggregate.deinit();
    var sums = try @import("runtime.zig").execute(a, backend, &aggregate, &.{}, .{});
    defer sums.deinit();
    const aggregate_text = try std.json.Stringify.valueAlloc(a, sums.output.rows, .{});
    defer a.free(aggregate_text);
    try std.testing.expectEqualStrings("[[\"21\",\"40\",\"60\",\"2\"]]", aggregate_text);
    var pair = try @import("compiler.zig").compile(a, "SELECT a.v,b.v FROM a JOIN b ON a.k=b.k ORDER BY a.v", .{});
    defer pair.deinit();
    var paired = try @import("runtime.zig").execute(a, backend, &pair, &.{}, .{});
    defer paired.deinit();
    const pair_text = try std.json.Stringify.valueAlloc(a, paired.output.rows, .{});
    defer a.free(pair_text);
    try std.testing.expectEqualStrings("[[\"10\",\"20\"],[\"11\",\"20\"]]", pair_text);
    for ([_][]const u8{
        "SELECT a.v,b.v FROM (SELECT v,k AS join_key FROM a WHERE v>0) a JOIN b ON a.join_key=b.k ORDER BY a.v",
        "SELECT a.v,b.v FROM (SELECT v,join_key FROM (SELECT v,k AS join_key FROM a WHERE v>0) inner_a WHERE v<100) a JOIN b ON a.join_key=b.k ORDER BY a.v",
    }) |sql| {
        var derived = try @import("compiler.zig").compile(a, sql, .{});
        defer derived.deinit();
        var filtered = try @import("runtime.zig").execute(a, backend, &derived, &.{}, .{});
        defer filtered.deinit();
        const derived_text = try std.json.Stringify.valueAlloc(a, filtered.output.rows, .{});
        defer a.free(derived_text);
        try std.testing.expectEqualStrings("[[\"10\",\"20\"],[\"11\",\"20\"]]", derived_text);
    }
    try std.testing.expectEqual(@as(usize, 5), Fixture.indexed_installs);
    for ([_]struct { sql: []const u8, transparent: bool }{
        .{ .sql = "SELECT k FROM a WHERE v>0", .transparent = true },
        .{ .sql = "SELECT k FROM a LIMIT 1", .transparent = false },
        .{ .sql = "SELECT k FROM a ORDER BY v", .transparent = false },
        .{ .sql = "SELECT k+1 FROM a", .transparent = false },
        .{ .sql = "SELECT CAST(k AS TEXT) FROM a", .transparent = false },
        .{ .sql = "SELECT k FROM a WHERE 1/0=0", .transparent = false },
        .{ .sql = "SELECT COUNT(*) FROM a", .transparent = false },
    }) |case| {
        const sql = try std.fmt.allocPrint(a, "SELECT * FROM ({s}) AS derived", .{case.sql});
        defer a.free(sql);
        var statement = try @import("compiler.zig").compile(a, sql, .{});
        defer statement.deinit();
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const bound = try describe.bind(arena.allocator(), backend, &statement, &.{});
        try std.testing.expectEqual(case.transparent, binding.scanColumn(bound.relation.?.root, 0) != null);
    }
}

fn derivedDecimalScenario(a: Allocator) !void {
    const Fixture = struct {
        offset: usize = 0,
        fn resolve(_: *anyopaque, _: Allocator, name: @import("ast.zig").Name, _: catalog.Action) !catalog.Table {
            return .{ .id = 1, .physical_name = name.table, .schema_version = 1, .columns = &.{.{ .name = "n", .path = "n", .type = .number, .element_type = .numeric }} };
        }
        fn columns(raw: *anyopaque, alloc: Allocator, limit: u32) !catalog.ColumnPage {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const end = @min(@as(usize, 2), self.offset + limit);
            const selection = try alloc.alloc(usize, end - self.offset);
            for (selection, 0..) |*value, index| value.* = self.offset + index;
            self.offset = end;
            return .{ .batch = .{ .snapshot = .{ .table_id = "numeric", .snapshot_id = "one" }, .row_refs = &.{ .{ .relational_key = "one" }, .{ .relational_key = "two" } }, .columns = &.{.{ .name = "n", .values = .{ .decimal128 = .{ .values = &.{ 123, 234 }, .precision = 38, .scale = 2 } } }} }, .selection = selection, .after = if (end < 2) "more" else null };
        }
        fn rows(_: *anyopaque, _: Allocator, _: u32) !catalog.Page {
            return error.UnexpectedRowAdapter;
        }
        fn checkpoint(_: *anyopaque) !void {}
        fn close(_: *anyopaque) void {}
        fn open(raw: *anyopaque, _: Allocator, _: catalog.Table, _: catalog.Scan) !?catalog.Cursor {
            @as(*@This(), @ptrCast(@alignCast(raw))).offset = 0;
            return .{ .ptr = raw, .next = rows, .next_columns = columns, .close = close };
        }
    };
    var fixture: Fixture = .{};
    const backend: catalog.Backend = .{ .ptr = &fixture, .vtable = &.{ .resolve = Fixture.resolve, .scan = SetTestBackend.scan, .mutate = SetTestBackend.mutate, .checkpoint = Fixture.checkpoint, .open_scan = Fixture.open } };
    var compiled = try @import("compiler.zig").compile(a, "SELECT v FROM (SELECT n+1.25 AS v FROM native_decimal) d", .{});
    defer compiled.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const owned = arena.allocator();
    const bound = try @import("describe.zig").bind(owned, backend, &compiled, &.{});
    const context: @import("runtime.zig").Context = .{ .alloc = a, .arena = owned, .backend = backend, .binding = bound, .parameters = &.{}, .limits = .{} };
    const cursor = try openCursor(context);
    defer cursor.close(cursor.ptr);
    const page = try cursor.next_columns.?(cursor.ptr, owned, 2);
    const decimal = (try page.native.?.values.decimalColumnSelected(owned, 0, null)) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(@as(usize, 2), decimal.physical.len());
    try std.testing.expectEqual(@as(i128, 248), decimal.physical.vector.values.decimal128.values[decimal.physical.rowAt(0)]);
    try std.testing.expectEqual(@as(u16, 2), try decimal.scaleAt(0));
}
test "lake SQL derived decimal expressions retain coefficient capabilities through the relational cursor" {
    try derivedDecimalScenario(std.testing.allocator);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, derivedDecimalScenario, .{});
}

test "SQL prepared native batches avoid row matrices across memory and spill blocks" {
    const Runtime = @import("runtime.zig");
    const Capture = @import("result_cursor.zig").Cursor;
    const Hook = struct {
        fn check(_: *anyopaque) !void {}
    };
    const Mode = enum { rows, resident, disk };
    const Fixture = struct {
        fn run(a: Allocator, mode: Mode, large: bool, project: bool) !void {
            var dummy: u8 = 0;
            const row_count: usize = if (large) 300 else 3;
            const width: usize = if (large) 128 else 3;
            var source = std.heap.ArenaAllocator.init(a);
            defer source.deinit();
            const sa = source.allocator();
            const array = try @import("array/value.zig").Value.init(.int64, &.{.{ .length = 2, .lower = -3 }}, &.{ Datum.json(.{ .integer = 9007199254740993 }), .{} }, .{});
            const layout = try catalog.Row.TypedLayout.init(sa, &.{"a"});
            const rows = try sa.alloc(catalog.Row, row_count);
            for (rows) |*row| row.* = .{ .id = "row", .version = 0, .value = .null, .typed_cells = .{ .layout = layout, .values = &.{Datum.typedArray(&array)} } };
            var manager: @import("spill.zig").Manager = .{ .alloc = a, .io = std.testing.io, .context = &dummy, .checkpoint = Hook.check, .compression = .none, .async_writes = false };
            defer manager.deinit();
            const cursor: ?*Capture = if (mode == .rows) null else if (mode == .disk) try Capture.create(a, &manager, 1) else try Capture.createMemory(a, 1, 8 << 20);
            defer if (cursor) |owner| owner.close();
            if (cursor) |owner| for (rows) |_| try Capture.append(owner, &.{Datum.typedArray(&array)});
            const columns = try sa.alloc(binding.Column, width);
            const names = try sa.alloc([]const u8, width);
            for (columns, names) |*column, *name| {
                column.* = .{ .name = "a", .internal = "a", .qualifier = "", .type = .array, .element_type = .int64, .nullable = true };
                name.* = "a";
            }
            const node: binding.Node = .{ .columns = columns, .operation = .{ .prepared_rows = names } };
            const projections = try sa.alloc(@import("ast.zig").Projection, width);
            const outputs = try sa.alloc(describe.Column, width);
            for (projections, outputs) |*projection, *output| {
                projection.* = .{ .field = "a" };
                output.* = .{ .name = "a", .type = .array, .element_type = .int64 };
            }
            const query: binding.Node = .{ .columns = columns, .operation = .{ .query = .{ .source = &node, .statement = .{ .columns = projections, .offset = .{ .integer = 1 } }, .binding = .{ .table = null, .action = .read, .columns = outputs, .parameter_types = &.{}, .json_literals = .empty } } } };
            var working: @import("memory_budget.zig") = .{ .backing = a, .limit = 128 * 1024 };
            var engine: Engine(Runtime.Context) = .{ .context = .{ .alloc = working.allocator(), .arena = sa, .backend = .{ .ptr = &dummy, .vtable = &.{ .checkpoint = Hook.check, .resolve = undefined, .scan = undefined, .mutate = undefined } }, .binding = undefined, .parameters = &.{}, .limits = .{}, .returning_rows = rows, .returning_cursor = cursor, .returning_layout = layout }, .cursors = &.{}, .cache_arena = .init(a) };
            defer engine.deinit();
            const iterator = try Engine(Runtime.Context).Iterator.create(&engine, if (project) &query else &node);
            defer iterator.deinit();
            var budget: @import("memory_budget.zig") = .{ .backing = a, .limit = 64 * 1024 };
            var page = std.heap.ArenaAllocator.init(budget.allocator());
            defer page.deinit();
            try std.testing.expectEqual(@as(usize, 0), (try iterator.nextBatch(page.allocator(), 0, null)).len());
            var count: usize = 0;
            while (true) {
                _ = page.reset(.free_all);
                const batch = try iterator.nextBatch(page.allocator(), 17, null);
                if (batch.len() == 0) break;
                try std.testing.expect(batch != .rows);
                var none = std.heap.FixedBufferAllocator.init(&.{});
                const cell = try batch.cell(none.allocator(), batch.len() - 1, width - 1);
                try std.testing.expectEqual(@as(i64, 9007199254740993), cell.array.?.flatCell(0).value.integer);
                try std.testing.expect(cell.array.?.flatCell(1).sql_null);
                try std.testing.expectEqual(@as(i32, -3), cell.array.?.dimensions[0].lower);
                count += batch.len();
            }
            try std.testing.expectEqual(row_count - @intFromBool(project), count);
            if (project) try std.testing.expect(iterator.query_plan.?.forward != null);
            if (large) std.debug.print("prepared native batch {s} projected={any}: page peak {d}, operator peak {d}, former 17x128 descriptors alone {d} bytes\n", .{ @tagName(mode), project, budget.peak, working.peak, 17 * 128 * @sizeOf(Datum) });
        }
    };
    for ([_]Mode{ .rows, .resident, .disk }) |mode| {
        for ([_]bool{ false, true }) |project| {
            try Fixture.run(std.testing.allocator, mode, true, project);
            try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{ mode, false, project });
        }
    }
}

const EncodedJoinFixture = struct {
    flip: bool = false,
    allow_scalar: bool = false,
    probe_error_after: ?usize = null,
    scalar_reads: usize = 0,
    frozen_payloads: ?[5]@import("execution_batch.zig").FrozenJson = null,
    opened: usize = 0,
    closed: usize = 0,
    payloads: [5][]const u8 = .{ "{\"side\":\"L0\"}", "{\"side\":\"L1\"}", "{\"side\":\"R0\"}", "{\"side\":\"R1\"}", "{\"side\":\"R2\"}" },
    fn resolve(_: *anyopaque, _: Allocator, name: @import("ast.zig").Name, _: catalog.Action) !catalog.Table {
        return .{ .id = if (std.mem.eql(u8, name.table, "left_docs")) 1 else 2, .physical_name = name.table, .schema_version = 1, .columns = &.{ .{ .name = "k", .path = "k", .type = .integer }, .{ .name = "j", .path = "j", .type = .json } } };
    }
    const Cursor = struct {
        a: Allocator,
        fixture: *EncodedJoinFixture,
        right: bool,
        offset: usize = 0,
        const Window = struct {
            fixture: *EncodedJoinFixture,
            right: bool,
            begin: usize,
            fn payload(self: @This(), row: usize) []const u8 {
                return self.fixture.payloads[self.begin + row + if (self.right) @as(usize, 2) else 0];
            }
            fn cell(raw: *anyopaque, a: Allocator, row: usize, column: usize) !Datum {
                const self: *@This() = @ptrCast(@alignCast(raw));
                if (column == 0) return Datum.json(.{ .integer = if (self.right) ([_]i64{ 1, 1, 3 })[self.begin + row] else ([_]i64{ 1, 2 })[self.begin + row] });
                self.fixture.scalar_reads += 1;
                if (!self.fixture.allow_scalar) return error.UnexpectedScalarMaterialization;
                return Datum.json(try std.json.parseFromSliceLeaky(std.json.Value, a, self.payload(row), .{ .parse_numbers = false }));
            }
            fn identity(raw: *anyopaque, row: usize, column: usize) !?u64 {
                const self: *@This() = @ptrCast(@alignCast(raw));
                if (column != 0) return null;
                return @intCast(if (self.right) ([_]i64{ 1, 1, 3 })[self.begin + row] else ([_]i64{ 1, 2 })[self.begin + row]);
            }
            fn frozen(raw: *anyopaque, row: usize, column: usize) !?@import("execution_batch.zig").FrozenJson {
                const self: *@This() = @ptrCast(@alignCast(raw));
                if (column != 1) return null;
                const values = self.fixture.frozen_payloads orelse return null;
                return values[self.begin + row + if (self.right) @as(usize, 2) else 0];
            }
            fn json(raw: *anyopaque, row: usize, column: usize) !?[]const u8 {
                const self: *@This() = @ptrCast(@alignCast(raw));
                if (column == 1 and self.fixture.frozen_payloads != null) return error.UnexpectedTextMaterialization;
                return if (column == 1) self.payload(row) else null;
            }
        };
        fn columns(raw: *anyopaque, a: Allocator, limit: u32) !catalog.ColumnPage {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const total: usize = if (self.right) 3 else 2;
            const cutoff = if (self.right == self.fixture.flip) self.fixture.probe_error_after else null;
            if (cutoff) |at| if (self.offset >= at) return error.EncodedJoinProbeFailure;
            const end = @min(@min(total, cutoff orelse total), self.offset + @min(limit, 2));
            const window = try a.create(Window);
            window.* = .{ .fixture = self.fixture, .right = self.right, .begin = self.offset };
            const batch = try a.create(@import("execution_batch.zig").Batch);
            batch.* = .{ .reader = .{ .ptr = window, .read = Window.cell, .read_identity = Window.identity, .read_json = Window.json, .read_frozen = Window.frozen, .count = end - self.offset, .width = 2 } };
            const selection = try a.alloc(usize, batch.len());
            for (selection, 0..) |*position, index| position.* = index;
            self.offset = end;
            return .{ .native = .{ .values = batch, .names = &.{ "k", "j" } }, .selection = selection, .after = if (end < total) "more" else null };
        }
        fn rows(_: *anyopaque, _: Allocator, _: u32) !catalog.Page {
            return error.UnexpectedRowAdapter;
        }
        fn close(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.fixture.closed += 1;
            self.a.destroy(self);
        }
    };
    fn open(raw: *anyopaque, a: Allocator, table: catalog.Table, _: catalog.Scan) !?catalog.Cursor {
        const fixture: *@This() = @ptrCast(@alignCast(raw));
        const right = table.id == 2;
        const cursor = try a.create(Cursor);
        cursor.* = .{ .a = a, .fixture = fixture, .right = right };
        fixture.opened += 1;
        return .{ .ptr = cursor, .next = Cursor.rows, .next_columns = Cursor.columns, .close = Cursor.close, .estimated_rows = if (right == fixture.flip) 100 else 1 };
    }
    const Read = struct {
        a: Allocator,
        cursors: []catalog.Cursor,
        fn close(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            for (self.cursors) |cursor| cursor.close(cursor.ptr);
            self.a.free(self.cursors);
            self.a.destroy(self);
        }
    };
    fn capture(raw: *anyopaque, a: Allocator, scans: []const catalog.StatementScan) !catalog.StatementRead {
        const owner = try a.create(Read);
        errdefer a.destroy(owner);
        const cursors = try a.alloc(catalog.Cursor, scans.len);
        errdefer a.free(cursors);
        var opened: usize = 0;
        errdefer for (cursors[0..opened]) |cursor| cursor.close(cursor.ptr);
        for (scans, cursors) |scan, *cursor| {
            cursor.* = (try open(raw, a, scan.table, scan.request)).?;
            opened += 1;
        }
        owner.* = .{ .a = a, .cursors = cursors };
        return .{ .ptr = owner, .cursors = cursors, .close = Read.close };
    }
    fn check(_: *anyopaque) !void {}
    fn backend(self: *@This()) catalog.Backend {
        return .{ .ptr = self, .vtable = &.{ .resolve = resolve, .scan = SetTestBackend.scan, .mutate = SetTestBackend.mutate, .checkpoint = check, .open_scan = open, .open_statement = capture } };
    }
};

test "SQL encoded JSON join batches preserve residual outer rows flips and retained page ownership" {
    const Fixture = struct {
        fn run(a: Allocator, flip: bool, kind: []const u8, pull: u32, reject: bool, frozen_mode: bool) !void {
            var fixture: EncodedJoinFixture = .{ .flip = flip };
            var source = std.heap.ArenaAllocator.init(a);
            defer source.deinit();
            const sa = source.allocator();
            var blocks: std.ArrayList(@import("spill.zig").ColumnarBlock) = .empty;
            defer {
                for (blocks.items) |block| block.deinit();
                blocks.deinit(a);
            }
            if (frozen_mode) {
                var payloads: [5]@import("execution_batch.zig").FrozenJson = undefined;
                for (fixture.payloads, &payloads) |text, *payload| {
                    var root = try std.json.parseFromSliceLeaky(std.json.Value, sa, text, .{});
                    try root.object.put(sa, "native", .{ .integer = 9007199254740993 });
                    const rows = [_]operators.Row{.{ .values = &.{Datum.json(root)}, .keys = &.{}, .ordinal = 0 }};
                    const encoded = try @import("spill.zig").encodeColumnarBlockVersionAlloc(sa, &rows, 1 << 20, .v2);
                    try blocks.ensureUnusedCapacity(a, 1);
                    const block = try @import("spill.zig").decodeColumnarBlockForForwarding(sa, a, encoded, 1 << 20);
                    blocks.appendAssumeCapacity(block);
                    payload.* = (try block.frozenJson(0, 0, false)).?;
                }
                fixture.frozen_payloads = payloads;
            }
            const query = try std.fmt.allocPrint(a, "SELECT l.j AS lj,r.j AS rj FROM left_docs l {s} JOIN right_docs r ON l.k=r.k{s}", .{ kind, if (reject) " AND l.k+r.k>100" else "" });
            defer a.free(query);
            var compiled = try @import("compiler.zig").compile(a, query, .{});
            defer compiled.deinit();
            var mask: u8 = 0;
            var count: usize = 0;
            {
                const stream = (try @import("read_stream.zig").Stream.open(a, fixture.backend(), &compiled, &.{}, .{ .execution_batch_rows = 3, .page_rows = pull })).?;
                defer stream.close();
                var first = try stream.nextBatch(pull);
                defer first.deinit();
                const retained = if (first.values.len() == 0) null else if (try first.values.frozenJson(0, 0)) |value| value.bytes else try first.values.encodedJson(0, 0);
                const Consume = struct {
                    fn page(page_: *@import("read_stream.zig").BatchPage, rows: *usize, seen: *u8) !void {
                        for (0..page_.values.len()) |row| {
                            var labels: [2]?[]const u8 = .{ null, null };
                            for (&labels, 0..) |*label, column| {
                                const text = if (try page_.values.frozenJson(row, column)) |value| try @import("spill.zig").frozenJsonText(page_.arena.allocator(), value) else try page_.values.encodedJson(row, column);
                                if (text) |bytes| {
                                    const parsed = try std.json.parseFromSliceLeaky(std.json.Value, page_.arena.allocator(), bytes, .{});
                                    label.* = parsed.object.get("side").?.string;
                                } else try std.testing.expect((try page_.values.cell(page_.arena.allocator(), row, column)).sql_null);
                            }
                            const bit: u3 = if (labels[0]) |left| if (labels[1]) |right| if (std.mem.eql(u8, right, "R0")) @as(u3, 0) else 1 else if (std.mem.eql(u8, left, "L0")) @as(u3, 4) else 2 else if (std.mem.eql(u8, labels[1].?, "R2")) @as(u3, 3) else if (std.mem.eql(u8, labels[1].?, "R0")) @as(u3, 5) else 6;
                            seen.* |= @as(u8, 1) << bit;
                            rows.* += 1;
                        }
                    }
                };
                try Consume.page(&first, &count, &mask);
                var exhausted = first.exhausted;
                while (!exhausted) {
                    var next = try stream.nextBatch(pull);
                    defer next.deinit();
                    try Consume.page(&next, &count, &mask);
                    exhausted = next.exhausted;
                }
                if (retained) |text| {
                    const current = if (try first.values.frozenJson(0, 0)) |value| value.bytes else (try first.values.encodedJson(0, 0)).?;
                    try std.testing.expectEqualSlices(u8, text, current);
                }
            }
            const expected: u8 = if (reject) 124 else if (std.mem.eql(u8, kind, "FULL")) 15 else if (std.mem.eql(u8, kind, "LEFT")) 7 else if (std.mem.eql(u8, kind, "RIGHT")) 11 else 3;
            try std.testing.expectEqual(expected, mask);
            try std.testing.expectEqual(@as(usize, @popCount(expected)), count);
            try std.testing.expectEqual(@as(usize, 0), fixture.scalar_reads);
            try std.testing.expectEqual(fixture.opened, fixture.closed);
        }
    };
    for ([_]bool{ false, true }) |frozen_mode| for ([_]bool{ false, true }) |flip| for ([_]u32{ 1, 3 }) |pull| {
        for ([_][]const u8{ "INNER", "LEFT", "RIGHT", "FULL" }) |kind| try Fixture.run(std.testing.allocator, flip, kind, pull, false, frozen_mode);
        try Fixture.run(std.testing.allocator, flip, "FULL", pull, true, frozen_mode);
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{ true, @as([]const u8, "FULL"), @as(u32, 3), true, true });
}

test "SQL scalar hash join result owns variable-width cells across pulls and iterator close" {
    const a = std.testing.allocator;
    const Runtime = @import("runtime.zig");
    var fixture: EncodedJoinFixture = .{ .allow_scalar = true };
    var result_arena = std.heap.ArenaAllocator.init(a);
    defer result_arena.deinit();
    const result_alloc = result_arena.allocator();
    const rows = blk: {
        var work = std.heap.ArenaAllocator.init(a);
        defer work.deinit();
        var compiled = try @import("compiler.zig").compile(a, "SELECT l.j,r.j FROM left_docs l JOIN right_docs r ON l.k=r.k", .{});
        defer compiled.deinit();
        const bound = try describe.bind(work.allocator(), fixture.backend(), &compiled, &.{});
        const owner = try Source(Runtime.Context).create(.{ .alloc = a, .arena = work.allocator(), .backend = fixture.backend(), .binding = bound, .parameters = &.{}, .limits = .{ .execution_batch_rows = 4 }, .typed_output = true });
        defer owner.close();
        const iterator = owner.iterator.?;
        try std.testing.expect(iterator.node.operation == .join);
        const first = (try iterator.next(result_alloc)).?;
        const second = (try iterator.next(result_alloc)).?;
        break :blk [2][]const Datum{ first, second };
    };
    var sides: u8 = 0;
    for (rows) |row| {
        var found_left = false;
        var found_right = false;
        for (row) |cell| {
            if (cell.value != .object) continue;
            const side = cell.value.object.get("side").?.string;
            if (std.mem.eql(u8, side, "L0")) found_left = true else if (std.mem.eql(u8, side, "R0")) {
                sides |= 1;
                found_right = true;
            } else if (std.mem.eql(u8, side, "R1")) {
                sides |= 2;
                found_right = true;
            } else return error.TestUnexpectedResult;
        }
        try std.testing.expect(found_left and found_right);
    }
    try std.testing.expectEqual(@as(u8, 3), sides);
}

test "native projection refinements benchmark encoded join output" {
    const Measure = struct {
        const Result = struct { ns: i96, peak: usize, reads: usize, checksum: u64, rows: usize };
        fn now() i96 {
            if (comptime @import("builtin").link_libc and (@import("builtin").os.tag == .macos or @import("builtin").os.tag == .linux)) {
                var stamp: std.c.timespec = undefined;
                if (std.c.clock_gettime(.THREAD_CPUTIME_ID, &stamp) != 0) @panic("thread CPU clock unavailable");
                return @as(i96, stamp.sec) * std.time.ns_per_s + stamp.nsec;
            }
            return @import("antfly_platform").time.monotonicNs();
        }
        fn run(native: bool, payloads: [5][]const u8) !Result {
            const Runtime = @import("runtime.zig");
            var fixture: EncodedJoinFixture = .{ .payloads = payloads, .allow_scalar = !native };
            const a = std.testing.allocator;
            var source = std.heap.ArenaAllocator.init(a);
            defer source.deinit();
            const sa = source.allocator();
            var compiled = try @import("compiler.zig").compile(a, "SELECT l.j,r.j FROM left_docs l JOIN right_docs r ON l.k=r.k", .{});
            defer compiled.deinit();
            const bound = try describe.bind(sa, fixture.backend(), &compiled, &.{});
            var budget: @import("memory_budget.zig") = .{ .backing = a, .limit = 128 << 20 };
            var arena = std.heap.ArenaAllocator.init(budget.allocator());
            defer arena.deinit();
            const start = now();
            const owner = try Source(Runtime.Context).create(.{ .alloc = budget.allocator(), .arena = arena.allocator(), .backend = fixture.backend(), .binding = bound, .parameters = &.{}, .limits = .{ .retained_bytes = 8 << 20, .execution_batch_rows = 4 }, .typed_output = true });
            defer owner.close();
            const iterator = owner.iterator.?;
            try std.testing.expect(iterator.node.operation == .join);
            var page = std.heap.ArenaAllocator.init(budget.allocator());
            defer page.deinit();
            var hash = std.hash.Wyhash.init(0);
            var count: usize = 0;
            while (true) {
                _ = page.reset(.free_all);
                const work = page.allocator();
                if (native) {
                    const batch = try iterator.nextBatch(work, 4, null);
                    if (batch.len() == 0) break;
                    try std.testing.expect(batch != .rows);
                    for (0..batch.len()) |row| {
                        for (iterator.node.columns, 0..) |definition, column| if (definition.type == .json) {
                            const bytes = try batch.encodedJson(row, column);
                            try std.testing.expect(bytes != null);
                            hash.update(bytes.?);
                        };
                        count += 1;
                    }
                } else {
                    // Reference scalar match reconstruction and the deep copy
                    // formerly required by Iterator.nextBatch before delivery.
                    const values = try iterator.next(work) orelse break;
                    const copied = try work.alloc(Datum, values.len);
                    for (values, copied) |value, *out| out.* = try operators.cloneDatum(work, value);
                    for (iterator.node.columns, 0..) |definition, column| if (definition.type == .json) {
                        hash.update(try std.json.Stringify.valueAlloc(work, copied[column].value, .{}));
                    };
                    count += 1;
                }
            }
            const elapsed = now() - start;
            try std.testing.expectEqual(@as(usize, 2), count);
            return .{ .ns = elapsed, .peak = budget.peak, .reads = fixture.scalar_reads, .checksum = hash.final(), .rows = count };
        }
    };
    var input = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer input.deinit();
    const a = input.allocator();
    var payloads: [5][]const u8 = undefined;
    for (&payloads, [_][]const u8{ "L0", "L1", "R0", "R1", "R2" }) |*payload, label| {
        var text: std.Io.Writer.Allocating = .init(a);
        try text.writer.print("{{\"side\":\"{s}\",\"items\":[", .{label});
        for (0..4096) |i| {
            if (i != 0) try text.writer.writeByte(',');
            try text.writer.writeAll("{\"x\":1,\"s\":\"nested value\"}");
        }
        try text.writer.writeAll("]}");
        payload.* = text.written();
    }
    _ = try Measure.run(false, payloads);
    _ = try Measure.run(true, payloads);
    for (0..5) |sample| {
        const first = try Measure.run(sample % 2 != 0, payloads);
        const second = try Measure.run(sample % 2 == 0, payloads);
        const before = if (sample % 2 == 0) first else second;
        const after = if (sample % 2 == 0) second else first;
        try std.testing.expectEqual(before.checksum, after.checksum);
        try std.testing.expectEqual(@as(usize, 0), after.reads);
        try std.testing.expect(after.peak < before.peak);
        std.debug.print("ENCODED_JOIN_OUTPUT sample={d} before_cpu_ns={d} after_cpu_ns={d} before_peak={d} after_peak={d} before_scalar_reads={d} after_scalar_reads={d} rows={d}\n", .{ sample, before.ns, after.ns, before.peak, after.peak, before.reads, after.reads, after.rows });
    }
}

test "SQL encoded JSON join batches distinguish JSON null from outer SQL NULL" {
    const Fixture = struct {
        fn run(a: Allocator, flip: bool) !void {
            var fixture: EncodedJoinFixture = .{ .flip = flip, .allow_scalar = true };
            fixture.payloads[2] = "null";
            var compiled = try @import("compiler.zig").compile(a, "SELECT r.j IS NULL AS missing FROM left_docs l LEFT JOIN right_docs r ON l.k=r.k", .{});
            defer compiled.deinit();
            const stream = (try @import("read_stream.zig").Stream.open(a, fixture.backend(), &compiled, &.{}, .{ .execution_batch_rows = 3 })).?;
            defer stream.close();
            var nulls: usize = 0;
            var present: usize = 0;
            while (true) {
                var page = try stream.nextBatch(3);
                defer page.deinit();
                for (0..page.values.len()) |row| {
                    const value = try page.values.cell(page.arena.allocator(), row, 0);
                    try std.testing.expect(!value.sql_null and value.value == .bool);
                    if (value.value.bool) nulls += 1 else present += 1;
                }
                if (page.exhausted) break;
            }
            try std.testing.expectEqual(@as(usize, 1), nulls);
            try std.testing.expectEqual(@as(usize, 2), present);
        }
    };
    try Fixture.run(std.testing.allocator, false);
    try Fixture.run(std.testing.allocator, true);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{false});
}

test "SQL encoded JSON join batches deliver the successful prefix before probe errors" {
    const Fixture = struct {
        fn run(a: Allocator) !void {
            var fixture: EncodedJoinFixture = .{ .probe_error_after = 1 };
            var compiled = try @import("compiler.zig").compile(a, "SELECT l.j AS lj,r.j AS rj FROM left_docs l JOIN right_docs r ON l.k=r.k", .{});
            defer compiled.deinit();
            const stream = (try @import("read_stream.zig").Stream.open(a, fixture.backend(), &compiled, &.{}, .{ .execution_batch_rows = 4 })).?;
            defer stream.close();
            var page = try stream.nextBatch(7);
            defer page.deinit();
            try std.testing.expectEqual(@as(usize, 2), page.values.len());
            for (0..page.values.len()) |row| try std.testing.expectEqualStrings("{\"side\":\"L0\"}", (try page.values.encodedJson(row, 0)).?);
            const result = stream.nextBatch(7);
            if (result) |value| {
                var unexpected = value;
                unexpected.deinit();
                return error.ExpectedProbeFailure;
            } else |err| {
                if (err == error.OutOfMemory) return err;
                try std.testing.expectEqual(error.EncodedJoinProbeFailure, err);
            }
            try std.testing.expectEqual(@as(usize, 0), fixture.scalar_reads);
        }
    };
    try Fixture.run(std.testing.allocator);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{});
}

test "SQL encoded JSON join batches keep outer dictionary identity availability uniform" {
    const Fixture = struct {
        fn run(a: Allocator, flip: bool) !void {
            var fixture: EncodedJoinFixture = .{ .flip = flip };
            var compiled = try @import("compiler.zig").compile(a, "SELECT l.k,r.k FROM left_docs l FULL JOIN right_docs r ON l.k=r.k", .{});
            defer compiled.deinit();
            const stream = (try @import("read_stream.zig").Stream.open(a, fixture.backend(), &compiled, &.{}, .{ .execution_batch_rows = 3 })).?;
            defer stream.close();
            var count: usize = 0;
            var nulls: usize = 0;
            var sum: i64 = 0;
            while (true) {
                var page = try stream.nextBatch(7);
                defer page.deinit();
                for (0..2) |column| {
                    // A mapped projection asks for a single dictionary and
                    // rejects producers with identities on only some rows.
                    const projected = try page.values.project(page.arena.allocator(), column);
                    for (0..projected.len()) |row| {
                        const value = try projected.cell(page.arena.allocator(), row, 0);
                        if (value.sql_null) nulls += 1 else sum += value.value.integer;
                    }
                }
                count += page.values.len();
                if (page.exhausted) break;
            }
            try std.testing.expectEqual(@as(usize, 4), count);
            try std.testing.expectEqual(@as(usize, 2), nulls);
            try std.testing.expectEqual(@as(i64, 9), sum);
        }
    };
    try Fixture.run(std.testing.allocator, false);
    try Fixture.run(std.testing.allocator, true);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{false});
}

test "SQL shared disk hash builds retain the scalar fallback" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const sa = arena.allocator();
    var text: std.Io.Writer.Allocating = .init(sa);
    try text.writer.writeAll("{\"payload\":\"");
    try text.writer.splatByteAll('x', 12000);
    try text.writer.writeAll("\"}");
    var fixture: EncodedJoinFixture = .{ .allow_scalar = true };
    for (&fixture.payloads) |*value| value.* = text.written();
    var compiled = try @import("compiler.zig").compile(a, "SELECT l.j,r.j FROM left_docs l JOIN right_docs r ON l.k=r.k", .{});
    defer compiled.deinit();
    const bound = try describe.bind(sa, fixture.backend(), &compiled, &.{});
    var dummy: u8 = 0;
    var manager: @import("spill.zig").Manager = .{ .alloc = a, .io = std.testing.io, .context = &dummy, .checkpoint = EncodedJoinFixture.check };
    defer manager.deinit();
    const owner = try Source(@import("runtime.zig").Context).create(.{ .alloc = a, .arena = sa, .backend = fixture.backend(), .binding = bound, .parameters = &.{}, .spill = &manager, .limits = .{ .retained_bytes = 256 << 10 }, .typed_output = true });
    defer owner.close();
    const iterator = owner.iterator.?;
    try std.testing.expect(iterator.node.operation == .join);
    iterator.apply_mode = true;
    const hash = try operators.HashJoin.create(a, .{ .bytes = 256 << 10, .spill = &manager });
    iterator.hash_join = hash;
    const root = try std.json.parseFromSliceLeaky(std.json.Value, sa, text.written(), .{});
    for (0..20) |index| {
        const key: i64 = if (index < 2) 1 else 3;
        const k = Datum.json(.{ .integer = key });
        const values = try sa.alloc(Datum, iterator.right.?.node.columns.len);
        for (iterator.right.?.node.columns, values) |column, *value| value.* = if (column.type == .json) Datum.json(root) else k;
        try hash.add(values, &.{k});
    }
    try std.testing.expect(hash.disk != null);
    try std.testing.expectEqual(@as(usize, 0), hash.value_columns.len);
    var count: usize = 0;
    while (true) {
        const batch = try iterator.nextBatch(sa, 3, null);
        if (batch.len() == 0) break;
        for (0..batch.len()) |row| {
            for (0..batch.width()) |column| _ = try batch.cell(sa, row, column);
        }
        count += batch.len();
    }
    try std.testing.expectEqual(@as(usize, 2), count);
}

test "SQL hybrid projections retain JSON beside computed fields and error prefixes" {
    const Fixture = struct {
        fn run(a: Allocator, fail: bool) !void {
            var fixture: EncodedJoinFixture = .{};
            const sql = if (fail) "SELECT q.j,q.n FROM (SELECT j,10/(2-k) AS n FROM left_docs LIMIT 10) q" else "SELECT q.j,q.n,r.j FROM (SELECT j,k+1 AS n FROM left_docs LIMIT 10) q JOIN right_docs r ON q.n=r.k";
            var compiled = try @import("compiler.zig").compile(a, sql, .{});
            defer compiled.deinit();
            const stream = (try @import("read_stream.zig").Stream.open(a, fixture.backend(), &compiled, &.{}, .{ .execution_batch_rows = 4 })).?;
            defer stream.close();
            var first = try stream.nextBatch(7);
            defer first.deinit();
            try std.testing.expectEqual(@as(usize, 1), first.values.len());
            try std.testing.expectEqualStrings(if (fail) "{\"side\":\"L0\"}" else "{\"side\":\"L1\"}", (try first.values.encodedJson(0, 0)).?);
            const number = try first.values.cell(first.arena.allocator(), 0, 1);
            try std.testing.expectEqual(@as(i64, if (fail) 10 else 3), number.value.integer);
            if (fail) {
                const result = stream.nextBatch(7);
                if (result) |value| {
                    var unexpected = value;
                    unexpected.deinit();
                    return error.ExpectedDivisionFailure;
                } else |err| {
                    if (err == error.OutOfMemory) return err;
                    try std.testing.expectEqual(error.SqlDivisionByZero, err);
                }
            } else {
                try std.testing.expectEqualStrings("{\"side\":\"R2\"}", (try first.values.encodedJson(0, 2)).?);
                var end = try stream.nextBatch(7);
                defer end.deinit();
                try std.testing.expectEqual(@as(usize, 0), end.values.len());
            }
            try std.testing.expectEqual(@as(usize, 0), fixture.scalar_reads);
        }
    };
    for ([_]bool{ false, true }) |fail| {
        try Fixture.run(std.testing.allocator, fail);
        try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{fail});
    }
}

test "native projection refinements benchmark hybrid JSON projections" {
    const Measure = struct {
        const Result = struct { ns: i96, peak: usize, checksum: u64, reads: usize };
        fn now() i96 {
            if (comptime @import("builtin").link_libc and (@import("builtin").os.tag == .macos or @import("builtin").os.tag == .linux)) {
                var stamp: std.c.timespec = undefined;
                if (std.c.clock_gettime(.THREAD_CPUTIME_ID, &stamp) != 0) @panic("thread CPU clock unavailable");
                return @as(i96, stamp.sec) * std.time.ns_per_s + stamp.nsec;
            }
            return @import("antfly_platform").time.monotonicNs();
        }
        fn run(native: bool, text: []const u8) !Result {
            const a = std.testing.allocator;
            var source = std.heap.ArenaAllocator.init(a);
            defer source.deinit();
            const sa = source.allocator();
            var fixture: EncodedJoinFixture = .{ .allow_scalar = !native, .payloads = @splat(text) };
            var compiled = try @import("compiler.zig").compile(a, "SELECT q.j,q.n FROM (SELECT j,k+1 AS n FROM left_docs LIMIT 10) q JOIN right_docs r ON q.n=r.k", .{});
            defer compiled.deinit();
            const bound = try describe.bind(sa, fixture.backend(), &compiled, &.{});
            var budget: @import("memory_budget.zig") = .{ .backing = a, .limit = 128 << 20 };
            var arena = std.heap.ArenaAllocator.init(budget.allocator());
            defer arena.deinit();
            const owner = try Source(@import("runtime.zig").Context).create(.{ .alloc = budget.allocator(), .arena = arena.allocator(), .backend = fixture.backend(), .binding = bound, .parameters = &.{}, .limits = .{}, .typed_output = true });
            defer owner.close();
            const root = owner.iterator.?;
            const iterator = if (root.node.operation == .query) root else if (root.left != null and root.left.?.node.operation == .query) root.left.? else if (root.right != null and root.right.?.node.operation == .query) root.right.? else return error.ExpectedDerivedQuery;
            const query = iterator.node.operation.query;
            const fields = try iterator.arena.allocator().alloc([]const u8, query.statement.columns.len);
            for (query.statement.columns, fields) |column, *field| field.* = if (column.expression != null) "" else column.field;
            iterator.query_fields = fields;
            iterator.query_skip = 0;
            iterator.query_remaining = 10;
            var plan = try iterator.planQuery(query);
            if (!native) {
                // Reference the former all-or-nothing forwarding policy.
                @memset(@constCast(plan.outputs.ordinals), std.math.maxInt(usize));
                plan.forward = null;
            }
            iterator.query_plan = plan;
            var page = std.heap.ArenaAllocator.init(budget.allocator());
            defer page.deinit();
            var hash = std.hash.Wyhash.init(0);
            var count: usize = 0;
            const start = now();
            while (true) {
                _ = page.reset(.free_all);
                const work = page.allocator();
                const batch = try iterator.nextBatch(work, 7, null);
                if (batch.len() == 0) break;
                for (0..batch.len()) |row| {
                    for (iterator.node.columns, 0..) |column, ordinal| {
                        if (column.type == .json) {
                            const text_ = if (try batch.encodedJson(row, ordinal)) |bytes| bytes else try std.json.Stringify.valueAlloc(work, (try batch.cell(work, row, ordinal)).value, .{});
                            hash.update(text_);
                        } else {
                            const number = try batch.cell(work, row, ordinal);
                            var bytes: [8]u8 = undefined;
                            std.mem.writeInt(i64, &bytes, number.value.integer, .little);
                            hash.update(&bytes);
                        }
                    }
                    count += 1;
                }
            }
            const elapsed = now() - start;
            try std.testing.expectEqual(@as(usize, 2), count);
            return .{ .ns = elapsed, .peak = budget.peak, .checksum = hash.final(), .reads = fixture.scalar_reads };
        }
    };
    var source = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer source.deinit();
    var text: std.Io.Writer.Allocating = .init(source.allocator());
    try text.writer.writeByte('[');
    for (0..4096) |index| {
        if (index != 0) try text.writer.writeByte(',');
        try text.writer.writeAll("{\"x\":1,\"s\":\"nested value\"}");
    }
    try text.writer.writeByte(']');
    _ = try Measure.run(false, text.written());
    _ = try Measure.run(true, text.written());
    for (0..5) |sample| {
        const first = try Measure.run(sample % 2 != 0, text.written());
        const second = try Measure.run(sample % 2 == 0, text.written());
        const before = if (sample % 2 == 0) first else second;
        const after = if (sample % 2 == 0) second else first;
        try std.testing.expectEqual(before.checksum, after.checksum);
        try std.testing.expectEqual(@as(usize, 0), after.reads);
        try std.testing.expect(after.peak < before.peak);
        std.debug.print("HYBRID_JSON_PROJECTION sample={d} before_cpu_ns={d} after_cpu_ns={d} before_peak={d} after_peak={d} before_scalar_reads={d} after_scalar_reads={d}\n", .{ sample, before.ns, after.ns, before.peak, after.peak, before.reads, after.reads });
    }
}

test "SQL text predicate parameter bindings never mutate prepared scan programs" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const text: catalog.Scan.TextPredicate = .{ .expressions = &.{.{ .parameter = 1 }} };
    const scan: catalog.StatementScan = .{ .table = .{ .id = 1, .physical_name = "docs", .schema_version = 1, .columns = &.{}, .storage_mode = .document }, .request = .{ .fields = &.{}, .limit = 37, .text_predicate = &text } };
    const first = try bindSearchScans(a, &.{scan}, &.{.{ .string = "body:alpha" }});
    const second = try bindSearchScans(a, &.{scan}, &.{.{ .string = "body:beta" }});
    try std.testing.expect(text.query == null);
    try std.testing.expectEqualStrings("(body:alpha)", first[0].request.text_predicate.?.query.?);
    try std.testing.expectEqualStrings("(body:beta)", second[0].request.text_predicate.?.query.?);
    try std.testing.expectError(error.InvalidSqlParameters, bindSearchScans(a, &.{scan}, &.{.{ .integer = 1 }}));
    try std.testing.expectError(error.InvalidSqlParameters, bindSearchScans(a, &.{scan}, &.{}));
}

test "SQL user aggregate derived CTE joins retain live reduction outputs" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const bindings = @import("routine_bindings.zig");
    const definitions = @import("routine_definition.zig");
    const transition = try definitions.prepare(arena.allocator(), .{ .id = 12, .generation = 1, .definition = .{ .arguments = &.{ .{ .type = .{ .scalar = .int64 } }, .{ .type = .{ .scalar = .int64 } } }, .result = .{ .scalar = .int64 }, .body = "SELECT $1+$2", .owner = .auth_disabled } }, null, null);
    const integer = definitions.runtimeType(.{ .scalar = .int64 });
    var aggregate: bindings.Aggregate = .{ .id = 13, .generation = 1, .arguments = &.{integer}, .state = integer, .output = integer, .transition = transition, .initial = scalar.Datum.json(.{ .integer = 0 }) };
    const Callbacks = struct {
        fn function(_: *anyopaque, _: Allocator, _: []const u8, _: []const bindings.Argument) anyerror!*const bindings.Resolved {
            return error.UndefinedSqlFunction;
        }
        fn resolve(raw: *anyopaque, _: Allocator, _: []const u8, _: []const bindings.Argument) anyerror!?*const bindings.Aggregate {
            return @ptrCast(@alignCast(raw));
        }
    };
    const queries = [_][]const u8{
        "SELECT mixed(id::bigint) AS total FROM (VALUES(1),(2),(3)) t(id)",
        "WITH totals AS (SELECT mixed(id::bigint) AS total FROM (VALUES(1),(2),(3)) t(id)) SELECT total FROM totals",
        "WITH totals AS (SELECT mixed(id::bigint) AS total FROM (VALUES(1),(2),(3)) t(id)) SELECT total FROM (VALUES(1),(2),(3)) t(id) CROSS JOIN totals ORDER BY id",
    };
    for (queries, 0..) |query, index| {
        var fixture: SetTestBackend = .{};
        var backend = fixture.backend();
        backend.routine_resolver = .{ .ptr = &aggregate, .resolve = Callbacks.function, .resolve_aggregate = Callbacks.resolve };
        var compiled = try @import("compiler.zig").compile(a, query, .{});
        defer compiled.deinit();
        var result = try @import("runtime.zig").execute(a, backend, &compiled, &.{}, .{ .native_result = true });
        defer result.deinit();
        try std.testing.expectEqual(if (index == 2) @as(usize, 3) else 1, result.output.native_rows.?.len);
        for (result.output.native_rows.?) |row| {
            if (row[0].sql_null) std.debug.print("aggregate derived query returned NULL: {s}\n", .{query});
            try std.testing.expect(!row[0].sql_null);
            try std.testing.expectEqual(@as(i64, 6), row[0].value.integer);
        }
    }
}

test "SQL database cast view boundaries retain builtin programs and restore caller resolution" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const bindings = @import("routine_bindings.zig");
    const function = try @import("routine_definition.zig").prepare(arena.allocator(), .{ .id = 77, .generation = 1, .definition = .{ .arguments = &.{.{ .type = .{ .scalar = .jsonb } }}, .result = .{ .scalar = .text }, .body = "SELECT 'custom'", .owner = .auth_disabled } }, null, null);
    var view = try @import("compiler.zig").compile(a, "SELECT payload,payload::text AS converted FROM (VALUES('{}'::jsonb)) t(payload)", .{});
    defer view.deinit();
    const Fixture = struct {
        query: *const @import("ast.zig").Select,
        function: *const bindings.Resolved,
        calls: usize = 0,
        fn checkpoint(_: *anyopaque) !void {}
        fn resolve(_: *anyopaque, _: Allocator, _: @import("ast.zig").Name, _: catalog.Action) !catalog.Table {
            return error.UnexpectedPhysicalLookup;
        }
        fn read(raw: *anyopaque, _: Allocator, _: @import("ast.zig").Name) !catalog.ReadRelation {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return .{ .view = .{ .id = 7, .generation = 1, .query = self.query, .columns = &.{ .{ .name = "payload", .path = "payload", .type = .json, .element_type = .jsonb }, .{ .name = "converted", .path = "converted", .type = .string, .element_type = .text } }, .backend = .{ .ptr = self, .binding_scope = 42, .vtable = &.{ .resolve = resolve, .scan = SetTestBackend.scan, .mutate = SetTestBackend.mutate, .checkpoint = checkpoint } }, .security_barrier = false } };
        }
        fn routine(_: *anyopaque, _: Allocator, _: []const u8, _: []const bindings.Argument) anyerror!*const bindings.Resolved {
            return error.UnexpectedFunctionLookup;
        }
        fn cast(raw: *anyopaque, _: Allocator, source: scalar.Type, target: scalar.Type, _: @import("../system_catalog/casts.zig").Context) anyerror!?*const bindings.Resolved {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            return if (source.kind == .json and target.kind == .string) self.function else null;
        }
    };
    for ([_][]const u8{ "SELECT converted FROM v", "SELECT payload::text AS converted FROM v" }, 0..) |sql, index| {
        var fixture: Fixture = .{ .query = &view.statement.select, .function = function };
        const backend: catalog.Backend = .{ .ptr = &fixture, .routine_resolver = .{ .ptr = &fixture, .resolve = Fixture.routine, .resolve_cast = Fixture.cast }, .vtable = &.{ .resolve = Fixture.resolve, .resolve_read = Fixture.read, .scan = SetTestBackend.scan, .mutate = SetTestBackend.mutate, .checkpoint = Fixture.checkpoint } };
        var compiled = try @import("compiler.zig").compile(a, sql, .{});
        defer compiled.deinit();
        var result = try @import("runtime.zig").execute(a, backend, &compiled, &.{}, .{ .native_result = true });
        defer result.deinit();
        try std.testing.expectEqualStrings(if (index == 0) "{}" else "custom", result.output.native_rows.?[0][0].value.string);
        try std.testing.expect(if (index == 0) fixture.calls == 0 else fixture.calls != 0);
    }
}

test "transparent graph relations forward order requests and certificates through SQL execution" {
    const Fixture = struct {
        position: usize = 0,
        examined: usize = 0,
        certify: bool,
        negotiated: bool = false,
        window: ?u64 = null,
        fn resolve(_: *anyopaque, _: Allocator, _: @import("ast.zig").Name, _: catalog.Action) !catalog.Table {
            return error.UnexpectedPhysicalResolve;
        }
        fn graph(_: *anyopaque, a: Allocator, definition: @import("ast.zig").GraphTable) !catalog.Table {
            const graph_binding = try a.create(catalog.graph_relation.Binding);
            graph_binding.* = .{ .catalog_json = "{}", .definition = definition, .graph = .{ .name = "g", .incarnation = 1, .revision = 1, .labels = &.{}, .relationships = &.{} }, .dependencies = &.{} };
            return .{ .id = 1, .physical_name = "graph", .schema_version = 1, .graph = graph_binding, .columns = &.{.{ .name = "score", .path = "score", .type = .integer }} };
        }
        fn open(raw: *anyopaque, _: Allocator, _: catalog.Table, request: catalog.Scan) !?catalog.Cursor {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.negotiated = request.order.len == 1 and std.mem.eql(u8, request.order[0].column, "score") and request.order[0].descending and request.order[0].nulls_first;
            self.position = 0;
            self.window = request.ordered_window;
            return .{ .ptr = self, .next = next, .close = close, .order_satisfied = self.negotiated and self.certify };
        }
        fn next(raw: *anyopaque, a: Allocator, limit: u32) !catalog.Page {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const maximum = if (self.certify and self.negotiated) self.window orelse 13000 else 13000;
            const end = @min(maximum, self.position + limit);
            const rows = try a.alloc(catalog.Row, end - self.position);
            const layout = try catalog.Row.TypedLayout.init(a, &.{"score"});
            for (rows, self.position..) |*row_value, index| row_value.* = try catalog.Row.fromDatums(a, "row", layout, &.{Datum.json(.{ .integer = @intCast(if (self.certify and self.negotiated) 12999 - index else index) })});
            self.examined += rows.len;
            self.position = end;
            return .{ .rows = rows, .after = if (end < maximum) "more" else null };
        }
        fn close(_: *anyopaque) void {}
        fn checkpoint(_: *anyopaque) !void {}
    };
    {
        var fixture: Fixture = .{ .certify = true };
        const backend: catalog.Backend = .{ .ptr = &fixture, .vtable = &.{ .resolve = Fixture.resolve, .resolve_graph = Fixture.graph, .supports_scan_order = true, .scan = SetTestBackend.scan, .open_scan = Fixture.open, .mutate = SetTestBackend.mutate, .checkpoint = Fixture.checkpoint } };
        var compiled = try @import("compiler.zig").compile(std.testing.allocator, "SELECT d.s FROM (SELECT g.score AS s FROM GRAPH_TABLE(g MATCH (n IS D) COLUMNS(n.score AS score)) g) d WHERE d.s IS NOT NULL", .{});
        defer compiled.deinit();
        var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer arena.deinit();
        const a = arena.allocator();
        const bound = try describe.bind(a, backend, &compiled, &.{});
        var relation = bound.relation.?.*;
        const transparent = try outerGraphScans(a, &relation, bound.scalars.predicate);
        try std.testing.expectEqual(1, transparent[0].request.graph_predicates.len);
        var alias = relation.root.*;
        relation.root = &alias;
        alias.security_barrier = true;
        const blocked = try outerGraphScans(a, &relation, bound.scalars.predicate);
        try std.testing.expectEqual(0, blocked[0].request.graph_predicates.len);
        alias.security_barrier = false;
        var source = alias.operation.query.source.*;
        source.security_barrier = true;
        alias.operation.query.source = &source;
        const nested = try outerGraphScans(a, &relation, bound.scalars.predicate);
        try std.testing.expectEqual(0, nested[0].request.graph_predicates.len);
    }
    for ([_][]const u8{
        "SELECT g.score FROM GRAPH_TABLE(g MATCH (n IS D) COLUMNS(n.score AS score)) g ORDER BY g.score DESC LIMIT 5",
        "SELECT g.score FROM GRAPH_TABLE(g MATCH (n IS D) COLUMNS(n.score AS score)) g WHERE g.score>=0 ORDER BY g.score DESC LIMIT 5",
        "SELECT g.score FROM GRAPH_TABLE(g MATCH (n IS D) COLUMNS(n.score AS score)) g WHERE g.score IS NOT NULL ORDER BY g.score DESC LIMIT 5",
        "SELECT g.score FROM GRAPH_TABLE(g MATCH (n IS D) COLUMNS(n.score AS score)) g WHERE g.score IS NULL OR g.score IS NOT NULL ORDER BY g.score DESC LIMIT 5",
        "SELECT g.score FROM GRAPH_TABLE(g MATCH (n IS D) COLUMNS(n.score AS score)) g WHERE g.score IS NOT NULL AND g.score>=0 ORDER BY g.score DESC LIMIT 5",
        "SELECT d.s FROM (SELECT g.score AS s FROM GRAPH_TABLE(g MATCH (n IS D) COLUMNS(n.score AS score)) g) d WHERE d.s>=0 AND d.s<13000 ORDER BY d.s DESC LIMIT 5",
        "SELECT g.score FROM GRAPH_TABLE(g MATCH (n IS D) COLUMNS(n.score AS score)) g WHERE g.score>=0 OR g.score IN (1,2,NULL) ORDER BY g.score DESC LIMIT 5",
        "SELECT d.s FROM (SELECT g.score AS s FROM GRAPH_TABLE(g MATCH (n IS D) COLUMNS(n.score AS score)) g) d ORDER BY d.s DESC LIMIT 5",
        "SELECT d.score FROM (SELECT g.score FROM GRAPH_TABLE(g MATCH (n IS D) COLUMNS(n.score AS score)) g WHERE g.score>=0) d ORDER BY d.score DESC LIMIT 5",
    }) |text| for ([_]bool{ true, false }) |certify| {
        var fixture: Fixture = .{ .certify = certify };
        const backend: catalog.Backend = .{ .ptr = &fixture, .vtable = &.{ .resolve = Fixture.resolve, .resolve_graph = Fixture.graph, .supports_scan_order = true, .scan = SetTestBackend.scan, .open_scan = Fixture.open, .mutate = SetTestBackend.mutate, .checkpoint = Fixture.checkpoint } };
        var compiled = try @import("compiler.zig").compile(std.testing.allocator, text, .{});
        defer compiled.deinit();
        var result = try @import("runtime.zig").execute(std.testing.allocator, backend, &compiled, &.{}, .{});
        defer result.deinit();
        try std.testing.expect(fixture.negotiated);
        try std.testing.expectEqual(@as(?u64, if (std.mem.indexOf(u8, text, "WHERE g.score>=0) d") == null) 5 else null), fixture.window);
        if (fixture.examined != (if (certify) @as(usize, 5) else 13000)) std.debug.print("graph scan examined={d} certified={} window={any}: {s}\n", .{ fixture.examined, certify, fixture.window, text });
        try std.testing.expectEqual(@as(usize, if (certify) 5 else 13000), fixture.examined);
        try std.testing.expectEqual(@as(usize, 5), result.output.rows.len);
        for (result.output.rows, 0..) |row_values, index| {
            const cell = row_values[0];
            const actual = if (cell == .integer) cell.integer else try std.fmt.parseInt(i64, if (cell == .number_string) cell.number_string else cell.string, 10);
            try std.testing.expectEqual(@as(i64, @intCast(12999 - index)), actual);
        }
    };
}

test "SQL scalar observer admission survives filtered identity frames" {
    const Fixture = struct {
        negotiated: bool = false,
        text: []const u8,
        position: usize = 0,
        fn resolve(_: *anyopaque, _: Allocator, _: @import("ast.zig").Name, _: catalog.Action) !catalog.Table {
            return error.UnexpectedPhysicalResolve;
        }
        fn graph(_: *anyopaque, a: Allocator, definition: @import("ast.zig").GraphTable) !catalog.Table {
            const graph_binding = try a.create(catalog.graph_relation.Binding);
            graph_binding.* = .{ .catalog_json = "{}", .definition = definition, .graph = .{ .name = "g", .incarnation = 1, .revision = 1, .labels = &.{}, .relationships = &.{} }, .dependencies = &.{} };
            return .{ .id = 1, .physical_name = "graph", .schema_version = 1, .graph = graph_binding, .columns = &.{.{ .name = "score", .path = "score", .type = .integer }} };
        }
        fn open(raw: *anyopaque, _: Allocator, _: catalog.Table, _: catalog.Scan) !?catalog.Cursor {
            return .{ .ptr = raw, .next = next, .close = close, .enable_aggregate_weights = enable };
        }
        fn filter(input: catalog.Scan.GraphFilter) !void {
            switch (input) {
                .comparison => |condition| try std.testing.expectEqualStrings("score", condition.column),
                .all, .any => |children| for (children) |child| try filter(child),
            }
        }
        fn enable(raw: *anyopaque, requests: []const catalog.AggregateWeight) !bool {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (requests.len == 1 and requests[0].observer == null) {
                // Ordinary weight negotiation retries after the provider
                // declines the complete three-observer plan.
                try std.testing.expect(self.negotiated);
                return false;
            }
            try std.testing.expectEqual(@as(usize, 3), requests.len);
            for (requests) |request| {
                if (request.observer == null or request.observer_filter == null) std.debug.print("missing observer={any} field={s} filter={any}: {s}\n", .{ request.observer, request.observer_field orelse "<none>", request.observer_filter, self.text });
                try std.testing.expect(request.observer != null);
                try std.testing.expectEqualStrings("score", request.observer_field.?);
                try std.testing.expect(request.observer_filter != null);
                try filter(request.observer_filter.?);
            }
            self.negotiated = true;
            // A provider may decline. SQL still applies its original predicate.
            return false;
        }
        fn next(raw: *anyopaque, a: Allocator, limit: u32) !catalog.Page {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const end = @min(3, self.position + limit);
            const rows = try a.alloc(catalog.Row, end - self.position);
            const layout = try catalog.Row.TypedLayout.init(a, &.{"score"});
            for (rows, self.position..) |*row, i| row.* = try catalog.Row.fromDatums(a, "row", layout, &.{Datum.json(.{ .integer = @intCast(i) })});
            self.position = end;
            return .{ .rows = rows, .after = if (end < 3) "more" else null };
        }
        fn close(_: *anyopaque) void {}
        fn checkpoint(_: *anyopaque) !void {}
    };
    for ([_][]const u8{
        "SELECT count(DISTINCT score),min(score),max(score) FROM GRAPH_TABLE(g MATCH(n IS D) COLUMNS(n.score AS score)) q WHERE score>=1",
        "SELECT count(DISTINCT s),min(s),max(s) FROM (SELECT score AS s FROM GRAPH_TABLE(g MATCH(n IS D) COLUMNS(n.score AS score)) q WHERE score>=1) d WHERE s=1 OR s=2",
        "SELECT count(DISTINCT score),min(score),max(score) FROM GRAPH_TABLE(g MATCH(n IS D) COLUMNS(n.score AS score)) q WHERE score>= $1",
        "SELECT count(DISTINCT score),min(score),max(score) FROM GRAPH_TABLE(g MATCH(n IS D) COLUMNS(n.score AS score)) q WHERE score IS NULL OR score>=1",
    }) |text| {
        var fixture: Fixture = .{ .text = text };
        const backend: catalog.Backend = .{ .ptr = &fixture, .vtable = &.{ .resolve = Fixture.resolve, .resolve_graph = Fixture.graph, .scan = SetTestBackend.scan, .open_scan = Fixture.open, .mutate = SetTestBackend.mutate, .checkpoint = Fixture.checkpoint } };
        var compiled = try @import("compiler.zig").compile(std.testing.allocator, text, .{});
        defer compiled.deinit();
        var result = try @import("runtime.zig").execute(std.testing.allocator, backend, &compiled, if (std.mem.indexOf(u8, text, "$1") != null) &.{.{ .integer = 1 }} else &.{}, .{});
        defer result.deinit();
        if (!fixture.negotiated) std.debug.print("not negotiated: {s}\n", .{text});
        try std.testing.expect(fixture.negotiated);
        for (result.output.rows[0], [_][]const u8{ "2", "1", "2" }) |actual, expected| try std.testing.expectEqualStrings(expected, actual.string);
    }
}

test "distributed SQL sampled remote children replay before batch and scalar pulls" {
    const Runtime = @import("runtime.zig");
    const Fixture = struct {
        count: usize,
        position: usize = 0,
        pulls: usize = 0,
        duplicate: bool,
        cells: [256][2]Datum = undefined,
        rows: [256][]const Datum = undefined,
        fn checkpoint(_: *anyopaque) !void {}
        fn close(_: *anyopaque) void {}
        fn next(raw: *anyopaque, _: Allocator, maximum: usize) !@import("execution_batch.zig").Batch {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.pulls += 1;
            const count = @min(maximum, self.count - self.position);
            for (0..count) |index| {
                const ordinal = self.position + index;
                self.cells[index] = .{ Datum.json(.{ .integer = @intCast(if (self.duplicate) ordinal / 10 else ordinal) }), Datum.json(.{ .integer = @intCast(ordinal) }) };
                self.rows[index] = &self.cells[index];
            }
            self.position += count;
            return .{ .rows = self.rows[0..count] };
        }
    };
    const a = std.testing.allocator;
    for ([_]usize{ 0, 3, 300 }) |total| for ([_]bool{ false, true }) |duplicate| for ([_]bool{ false, true }) |scalar_pull| {
        var fixture: Fixture = .{ .count = total, .duplicate = duplicate };
        var source = std.heap.ArenaAllocator.init(a);
        defer source.deinit();
        const node: binding.Node = .{ .columns = &.{}, .operation = .{ .prepared_rows = &.{} } };
        var engine: Engine(Runtime.Context) = .{ .context = .{ .alloc = a, .arena = source.allocator(), .backend = .{ .ptr = &fixture, .vtable = &.{ .checkpoint = Fixture.checkpoint, .resolve = undefined, .scan = undefined, .mutate = undefined } }, .binding = undefined, .parameters = &.{}, .limits = .{} }, .cursors = &.{}, .cache_arena = .init(a) };
        defer engine.deinit();
        const iterator = try Engine(Runtime.Context).Iterator.create(&engine, &node);
        defer iterator.deinit();
        iterator.remote_join = .{ .ptr = &fixture, .next = Fixture.next, .close = Fixture.close };
        const reduced = try iterator.sampleReduction(&.{0});
        try std.testing.expectEqual(total != 0 and duplicate, reduced);
        const sample_count = @min(total, 128);
        try std.testing.expectEqual(sample_count, fixture.position);
        if (sample_count > 0 and !scalar_pull) {
            for (0..3) |fail_index| {
                var failed_work = std.heap.ArenaAllocator.init(a);
                defer failed_work.deinit();
                var failing = std.testing.FailingAllocator.init(failed_work.allocator(), .{ .fail_index = fail_index });
                try std.testing.expectError(error.OutOfMemory, iterator.nextBatch(failing.allocator(), 7, null));
                try std.testing.expectEqual(@as(usize, 0), iterator.sampled_index);
                try std.testing.expectEqual(@as(usize, 1), fixture.pulls);
            }
        }
        var index: usize = 0;
        while (true) {
            if (scalar_pull) {
                const row = try iterator.next(source.allocator()) orelse break;
                try std.testing.expectEqual(@as(i64, @intCast(index)), row[1].value.integer);
                index += 1;
            } else {
                const batch = try iterator.nextBatch(source.allocator(), 7, null);
                if (batch.len() == 0) break;
                for (0..batch.len()) |row| {
                    try std.testing.expectEqual(@as(i64, @intCast(index)), (try batch.cell(source.allocator(), row, 1)).value.integer);
                    index += 1;
                }
            }
            if (index <= sample_count) try std.testing.expectEqual(@as(usize, 1), fixture.pulls);
        }
        try std.testing.expectEqual(total, index);
    };
}

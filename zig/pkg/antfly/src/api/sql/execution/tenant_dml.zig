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

//! Deliberately small document DML grammar. Inspect the complete compiler
//! output before constructing an owner-checked conditional document batch.
const std = @import("std");
const local = @import("antfly_local_sources");
const ast = local.sql_ast;
const docs = @import("tenant_documents.zig");
const Json = std.json.Value;
const S = []const u8;
const A = std.mem.Allocator;

pub fn candidate(statement: S) bool {
    var words = std.mem.tokenizeAny(u8, statement, " \r\n\t");
    const verb = words.next() orelse return false;
    inline for (.{ "insert", "update", "delete" }) |op| if (std.ascii.eqlIgnoreCase(verb, op)) return true;
    return false;
}

fn resolve(value: ast.Value, params: []const Json) !Json {
    return switch (value) {
        .parameter => |i| if (i > 0 and i <= params.len) params[i - 1] else error.InvalidSqlParameters,
        .string => |v| .{ .string = v },
        .integer => |v| .{ .integer = v },
        .number => |v| .{ .float = v },
        .numeric => |v| .{ .number_string = v },
        .boolean => |v| .{ .bool = v },
        .null => .null,
    };
}

fn key(value: Json) !S {
    return if (value == .string and value.string.len != 0) value.string else error.InvalidSqlParameters;
}
fn add(a: A, doc: *Json, name: S, value: Json) !void {
    if (name.len == 0 or name[0] == '_' or doc.object.contains(name)) return error.InvalidSqlParameters;
    try doc.object.put(a, name, value);
}

pub const Plan = struct { route: docs.Route, body: S };
pub fn plan(a: A, sql: *const local.sql_compiler.Compiled, params: []const Json) !Plan {
    if (params.len != sql.parameter_count) return error.InvalidSqlParameters;
    var result = point(a, sql.*, params) catch |err| switch (err) {
        error.Forbidden => try general(sql, params),
        else => return err,
    };
    // A native table must use the SQL plan even for a one-key mutation.
    if (result.route.program == null) {
        result.route.point_program = sql;
        result.route.params = params;
    }
    return result;
}

pub fn general(sql: *const local.sql_compiler.Compiled, params: []const Json) !Plan {
    const name = switch (sql.statement) {
        .insert => |i| if (i.conflict != null) return error.Forbidden else i.table,
        .update => |u| u.table,
        .delete => |d| d.table,
        else => return error.Forbidden,
    };
    if (!std.mem.eql(u8, name.database orelse "default", "default") or !std.mem.eql(u8, name.namespace orelse "public", "public") or sql.uses_sequences or sql.uses_advisory) return error.Forbidden;
    const op: docs.Operation = switch (sql.statement) {
        .insert => .insert,
        .update => .update,
        .delete => .delete,
        else => unreachable,
    };
    return .{ .route = .{ .table = name.table, .op = op, .program = sql, .params = params }, .body = "" };
}

pub fn point(a: A, sql: local.sql_compiler.Compiled, params: []const Json) !Plan {
    if (params.len != sql.parameter_count) return error.InvalidSqlParameters;
    var doc: Json = .{ .object = .empty };
    var id: ?S = null;
    var op: docs.Operation = undefined;
    const name = switch (sql.statement) {
        .insert => |ins| blk: {
            if (ins.alias != null or ins.source != null or ins.implicit_columns or ins.overriding != .none or
                ins.conflict != null or ins.returning != null or ins.rows.len != 1 or ins.columns.len != ins.rows[0].len) return error.Forbidden;
            op = .insert;
            for (ins.columns, ins.rows[0], 0..) |field, v, i| {
                if (ins.isDefault(0, i) or (ins.expressions.len != 0 and ins.expressions[0][i] != null)) return error.Forbidden;
                const cell = try resolve(v, params);
                if (std.mem.eql(u8, field, "_id")) {
                    if (id != null) return error.InvalidSqlParameters;
                    id = try key(cell);
                } else try add(a, &doc, field, cell);
            }
            // Let the bound SQL backend generate a scoped physical key.
            if (id == null) return error.Forbidden;
            break :blk ins.table;
        },
        inline .update, .delete => |change, tag| blk: {
            if (change.alias != null or change.source != null or change.ctes.len != 0 or change.returning != null) return error.Forbidden;
            const where = change.predicate orelse return error.Forbidden;
            if (where.* != .comparison or where.comparison.op != .eq or !std.mem.eql(u8, where.comparison.field, "_id")) return error.Forbidden;
            id = try key(try resolve(where.comparison.value, params));
            op = if (tag == .update) .update else .delete;
            if (tag == .update) for (change.assignments) |item| {
                if (item.expression != null or item.use_default or item.capture_ordinal != null or item.capture_expression != null or item.deferred_scalar) return error.Forbidden;
                try add(a, &doc, item.field, try resolve(item.value, params));
            };
            break :blk change.table;
        },
        else => return error.Forbidden,
    };
    if (!std.mem.eql(u8, name.database orelse "default", "default") or !std.mem.eql(u8, name.namespace orelse "public", "public")) return error.Forbidden;
    return .{ .route = .{ .op = op, .table = name.table, .key = id orelse return error.InvalidSqlParameters }, .body = try std.json.Stringify.valueAlloc(a, doc, .{}) };
}

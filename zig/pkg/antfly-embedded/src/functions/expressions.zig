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

//! `evaluate` stage admission. The JSON vocabulary compiles onto the shared
//! SQL scalar IR (`evaluate_compiler.zig`); this file keeps only the plan
//! metadata admission needs (scope, limits, graph routing, required fields)
//! and the small helpers (`member`, `compare`) `query_eval.zig` still shares
//! with the SQL-compiled execution path.
const std = @import("std");
const d = @import("decisions.zig");
const ec = @import("evaluate_compiler.zig");
const Json = d.Json;
pub const Scope = enum { candidates, matches };
/// Rows aggregations count: those `where` accepts (the default), or every
/// evaluated row, so a post filter narrows hits without narrowing facets.
pub const AggregationScope = enum { accepted, evaluated };
pub const Plan = struct {
    scope: Scope,
    aggregation_scope: AggregationScope = .accepted,
    /// Pure named values (the `select` grammar) computed before inference by
    /// `field_projection.zig`; `compute`, `where`, orders and aggregations may
    /// reference them as `seed` dependencies (see `evaluate_compiler.zig`).
    projection: ?Json = null,
    graph_query: ?[]const u8,
    candidate_count: u32,
    compiled: ec.Compiled,
    required_fields: []const []const u8,
    pub fn parse(a: std.mem.Allocator, value: Json) !Plan {
        const root = try d.object(value);
        try allowedKeys(root, &.{ "scope", "candidate_count", "max_rows", "compute", "where", "order_by", "aggregations", "aggregation_scope", "projection", "graph_query" });
        const aggregation_scope: AggregationScope = if (root.get("aggregation_scope")) |raw_scope|
            std.meta.stringToEnum(AggregationScope, try d.text(raw_scope)) orelse return error.InvalidFunctionExpression
        else
            .accepted;
        const scope = std.meta.stringToEnum(Scope, try d.text(root.get("scope") orelse return error.InvalidFunctionExpression)) orelse return error.InvalidFunctionExpression;
        const limit = root.get(if (scope == .candidates) "candidate_count" else "max_rows") orelse return error.InvalidFunctionExpression;
        if (limit != .integer or limit.integer <= 0 or limit.integer > 10000) return error.DecisionLimitExceeded;
        const projection = root.get("projection");
        const external: std.json.ObjectMap = if (projection) |values| try d.object(values) else .empty;
        if (external.count() > 64) return error.DecisionLimitExceeded;
        const compute = if (root.get("compute")) |values| try d.object(values) else if (external.count() > 0) std.json.ObjectMap.empty else return error.InvalidFunctionExpression;
        if ((compute.count() == 0 and external.count() == 0) or compute.count() > 64) return error.DecisionLimitExceeded;
        for (external.keys()) |name| {
            if (compute.contains(name) or std.mem.indexOfScalar(u8, name, '.') != null) return error.InvalidFunctionExpression;
        }
        // Graph-scoped evaluation reads MATCH bindings, not stored documents.
        if (external.count() > 0 and root.get("graph_query") != null) return error.InvalidFunctionExpression;
        const compiled = try ec.compile(a, root, external.keys());
        return .{
            .graph_query = if (root.get("graph_query")) |name| try d.text(name) else null,
            .scope = scope,
            .candidate_count = @intCast(limit.integer),
            .compiled = compiled,
            .aggregation_scope = aggregation_scope,
            .projection = projection,
            .required_fields = compiled.required_fields,
        };
    }
};
fn allowedKeys(obj: std.json.ObjectMap, allowed: []const []const u8) !void {
    for (obj.keys()) |key| {
        var found = false;
        for (allowed) |name| if (std.mem.eql(u8, name, key)) {
            found = true;
            break;
        };
        if (!found) return error.InvalidFunctionExpression;
    }
}

/// Preflight every `ai_*` call the plan could reach, including untaken
/// AND/OR branches, without running inference.
pub fn validatePlanProviders(a: std.mem.Allocator, plan: Plan, provider: d.DecisionProvider) !void {
    return ec.validateProviders(a, plan.compiled, provider);
}

/// Dotted-path lookup into a stored/computed JSON object. Only objects are
/// traversed (no array indexing); a missing or non-object step yields `null`,
/// which is also what a stripped internal field (`_artifact_...`) resolves to
/// once it is no longer present in the document.
pub fn member(value: Json, path: []const u8) Json {
    var current = value;
    var parts = std.mem.splitScalar(u8, path, '.');
    while (parts.next()) |part| {
        if (current != .object) return .null;
        current = current.object.get(part) orelse return .null;
    }
    return current;
}
pub fn compare(left: Json, right: Json) !std.math.Order {
    if (left == .null or right == .null) return if (left == .null and right == .null) .eq else if (left == .null) .gt else .lt;
    if ((left == .integer or left == .float) and (right == .integer or right == .float)) {
        if (left == .integer and right == .integer) return std.math.order(left.integer, right.integer);
        const l: f128 = if (left == .integer) @floatFromInt(left.integer) else @floatCast(left.float);
        const r: f128 = if (right == .integer) @floatFromInt(right.integer) else @floatCast(right.float);
        if (!std.math.isFinite(l) or !std.math.isFinite(r)) return error.InvalidFunctionExpression;
        return std.math.order(l, r);
    }
    if (left == .string and right == .string) return std.mem.order(u8, left.string, right.string);
    if (left == .bool and right == .bool) return std.math.order(@intFromBool(left.bool), @intFromBool(right.bool));
    return error.FunctionTypeMismatch;
}

test "function bindings reject cycles and unknown names and order dependencies" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const good = try std.json.parseFromSliceLeaky(Json, a, "{\"scope\":\"candidates\",\"candidate_count\":20,\"compute\":{\"second\":{\"ref\":\"first\"},\"first\":{\"field\":\"body\"}}}", .{});
    const plan = try Plan.parse(a, good);
    try std.testing.expectEqualStrings("first", plan.compiled.bindings[0].name);
    try std.testing.expectEqualStrings("second", plan.compiled.bindings[1].name);
    const cyclic = try std.json.parseFromSliceLeaky(Json, a, "{\"scope\":\"matches\",\"max_rows\":20,\"compute\":{\"a\":{\"ref\":\"b\"},\"b\":{\"ref\":\"a\"}}}", .{});
    try std.testing.expectError(error.CyclicFunctionBinding, Plan.parse(a, cyclic));
}

test "decision functions provider preflight treats aggregation names and literals as data" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const Missing = struct {
        fn validate(_: *anyopaque, _: []const u8, _: Json, _: []const u8) !void {
            return error.UnknownDecider;
        }
        fn batch(_: *anyopaque, _: std.mem.Allocator, _: []const d.Request) ![]const Json {
            return error.UnexpectedInference;
        }
    };
    var dummy: u8 = 0;
    const provider: d.DecisionProvider = .{ .ptr = &dummy, .validate_fn = Missing.validate, .evaluate_batch_fn = Missing.batch };
    for ([_][]const u8{ "literal", "field", "ref", "call", "expression", "type" }) |name| {
        const bytes = try std.fmt.allocPrint(a,
            \\{{"scope":"candidates","candidate_count":4,"compute":{{"x":{{"literal":{{"call":"ai_probability","decider":"missing"}}}}}},"aggregations":{{"{s}":{{"type":"avg","expression":{{"call":"ai_probability","input":{{"field":"body"}},"statement":"Refund?","decider":"missing"}}}}}}}}
        , .{name});
        const plan = try Plan.parse(a, try std.json.parseFromSliceLeaky(Json, a, bytes, .{}));
        try std.testing.expectError(error.UnknownDecider, validatePlanProviders(a, plan, provider));
    }
    const literal = try Plan.parse(a, try std.json.parseFromSliceLeaky(Json, a,
        \\{"scope":"candidates","candidate_count":4,"compute":{"x":{"literal":{"call":"ai_probability","decider":"missing"}}}}
    , .{}));
    try validatePlanProviders(a, literal, provider);
}

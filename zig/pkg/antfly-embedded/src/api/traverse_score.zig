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

//! Scores the nodes a `traverse` retriever reaches. A traversal list feeds
//! rank-based fusion, so its score only orders that one list: `path_cost`
//! (the default, 1 / (1 + path distance)), `inverse_depth` (1 / (1 + hops)),
//! or `{"expression": ...}`, a pure computed value over `_traverse.depth`,
//! `_traverse.path_cost`, `_traverse.edge_weight` (the edge that reached the
//! node) and `_traverse.seed_score` (the score of the start node it came
//! from). The last two need the traversal's paths (`include_paths`) and are
//! null without them.

const std = @import("std");
const projection = @import("field_projection.zig");
const graph_query = @import("../graph/query.zig");

const A = std.mem.Allocator;
const V = std.json.Value;

pub const Mode = union(enum) {
    path_cost,
    inverse_depth,
    expression: V,
};

/// The inputs one reached node offers the score.
pub const Inputs = struct {
    depth: u32,
    path_cost: f64,
    edge_weight: ?f64 = null,
    seed_score: ?f64 = null,
};

const input_names = [_][]const u8{ "depth", "path_cost", "edge_weight", "seed_score" };

/// Parses a `score` value: `"path_cost"`, `"inverse_depth"`, or
/// `{"expression": <computed expression>}`. Expressions may read only
/// `_traverse.*`; documents are not loaded for a traversal list.
pub fn parse(a: A, value: V) !Mode {
    switch (value) {
        .string => |name| {
            if (std.mem.eql(u8, name, "path_cost")) return .path_cost;
            if (std.mem.eql(u8, name, "inverse_depth")) return .inverse_depth;
            return error.InvalidQueryRequest;
        },
        .object => |object| {
            if (object.count() != 1) return error.InvalidQueryRequest;
            const expression = object.get("expression") orelse return error.InvalidQueryRequest;
            var plan = try compile(a, expression);
            plan.deinit();
            return .{ .expression = expression };
        },
        else => return error.InvalidQueryRequest,
    }
}

/// `_traverse.<input>` is reserved, so no document field can shadow it; the
/// evaluator reads it from the synthetic row as `traverse.<input>`.
fn rewriteInputs(a: A, value: V, depth: usize) !V {
    if (depth > 64) return error.InvalidQueryRequest;
    return switch (value) {
        .object => |object| blk: {
            var out: std.json.ObjectMap = .empty;
            var it = object.iterator();
            while (it.next()) |entry| {
                if (std.mem.eql(u8, entry.key_ptr.*, "field")) {
                    const path = if (entry.value_ptr.* == .string) entry.value_ptr.string else return error.InvalidQueryRequest;
                    const name = if (std.mem.startsWith(u8, path, "_traverse.")) path["_traverse.".len..] else return error.InvalidQueryRequest;
                    for (input_names) |known| {
                        if (std.mem.eql(u8, name, known)) break;
                    } else return error.InvalidQueryRequest;
                    // Every input is numeric (or null); arithmetic needs the type.
                    if (object.count() != 1) return error.InvalidQueryRequest;
                    var field: std.json.ObjectMap = .empty;
                    try field.put(a, "field", .{ .string = try std.fmt.allocPrint(a, "traverse.{s}", .{name}) });
                    var cast: std.json.ObjectMap = .empty;
                    try cast.put(a, "expression", .{ .object = field });
                    try cast.put(a, "type", .{ .string = "number" });
                    var wrapped: std.json.ObjectMap = .empty;
                    try wrapped.put(a, "cast", .{ .object = cast });
                    break :blk .{ .object = wrapped };
                } else try out.put(a, entry.key_ptr.*, try rewriteInputs(a, entry.value_ptr.*, depth + 1));
            }
            break :blk .{ .object = out };
        },
        .array => |array| blk: {
            var out = std.json.Array.init(a);
            for (array.items) |item| try out.append(try rewriteInputs(a, item, depth + 1));
            break :blk .{ .array = out };
        },
        else => value,
    };
}

fn compile(a: A, expression: V) !projection.Plan {
    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    var binding: std.json.ObjectMap = .empty;
    try binding.put(scratch.allocator(), "name", .{ .string = "score" });
    try binding.put(scratch.allocator(), "expression", try rewriteInputs(scratch.allocator(), expression, 0));
    var plan = projection.Plan.init(a, .{ .fields = &.{V{ .object = binding }} }) catch |err| return switch (err) {
        error.OutOfMemory => error.OutOfMemory,
        else => error.InvalidQueryRequest,
    };
    errdefer plan.deinit();
    // Only the traversal inputs: a traversal list loads no documents.
    var fields = plan.required_fields.keyIterator();
    while (fields.next()) |field| if (!std.mem.startsWith(u8, field.*, "traverse.")) return error.InvalidQueryRequest;
    return plan;
}

/// Scores reached nodes under one mode. Build once per traversal list.
pub const Scorer = struct {
    mode: Mode,
    plan: ?projection.Plan = null,

    pub fn init(a: A, mode: Mode) !Scorer {
        return .{ .mode = mode, .plan = switch (mode) {
            .expression => |expression| try compile(a, expression),
            else => null,
        } };
    }

    pub fn deinit(self: *Scorer) void {
        if (self.plan) |*plan| plan.deinit();
    }

    /// A finite score; an expression that yields null or a non-number
    /// scores 0, the bottom of the list.
    pub fn score(self: *const Scorer, scratch: A, inputs: Inputs) !f64 {
        return switch (self.mode) {
            .path_cost => 1.0 / (1.0 + @max(inputs.path_cost, 0)),
            .inverse_depth => 1.0 / (1.0 + @as(f64, @floatFromInt(inputs.depth))),
            .expression => blk: {
                var traverse: std.json.ObjectMap = .empty;
                try traverse.put(scratch, "depth", .{ .integer = inputs.depth });
                try traverse.put(scratch, "path_cost", .{ .float = inputs.path_cost });
                // Unavailable inputs are absent, which reads as SQL NULL.
                if (inputs.edge_weight) |w| try traverse.put(scratch, "edge_weight", .{ .float = w });
                if (inputs.seed_score) |seed| try traverse.put(scratch, "seed_score", .{ .float = seed });
                var root: std.json.ObjectMap = .empty;
                try root.put(scratch, "traverse", .{ .object = traverse });
                var source: projection.JsonSource = .{ .id = "", .root = .{ .object = root } };
                const output = try self.plan.?.evaluate(scratch, source.source(), null, .{});
                const value = if (output == .object) output.object.get("score") orelse .null else .null;
                const number: f64 = switch (value) {
                    .integer => |n| @floatFromInt(n),
                    .float => |f| f,
                    .number_string => |text| std.fmt.parseFloat(f64, text) catch 0,
                    else => 0,
                };
                break :blk if (std.math.isFinite(number)) std.math.clamp(number, -std.math.floatMax(f32), std.math.floatMax(f32)) else 0;
            },
        };
    }
};

/// One traversal list's scoring: its mode (from the retriever's `score`
/// JSON, empty for the default) and the scores of the list it starts from.
/// Heap-allocated so the callback context stays put.
pub const NodeScoring = struct {
    arena: std.heap.ArenaAllocator,
    scorer: Scorer,
    node_arena: std.heap.ArenaAllocator,
    seeds: std.StringHashMapUnmanaged(f64) = .empty,

    pub fn create(a: A, score_json: []const u8, seeds: anytype) !*NodeScoring {
        const self = try a.create(NodeScoring);
        errdefer a.destroy(self);
        self.* = .{ .arena = .init(a), .node_arena = .init(a), .scorer = undefined };
        errdefer self.arena.deinit();
        const scratch = self.arena.allocator();
        const mode: Mode = if (score_json.len == 0) .path_cost else blk: {
            const value = std.json.parseFromSliceLeaky(V, scratch, score_json, .{}) catch |err| return if (err == error.OutOfMemory) err else error.InvalidQueryRequest;
            break :blk try parse(scratch, value);
        };
        self.scorer = try Scorer.init(scratch, mode);
        if (mode == .expression) for (seeds) |seed| {
            if (seed.score) |score| try self.seeds.put(scratch, seed.id, score);
        };
        return self;
    }

    pub fn destroy(self: *NodeScoring, a: A) void {
        self.node_arena.deinit();
        self.arena.deinit();
        a.destroy(self);
    }

    pub fn callback(self: *const NodeScoring) graph_query.RetrieverScore {
        return .{ .ctx = self, .score = scoreNode };
    }

    fn scoreNode(ctx: *const anyopaque, node: graph_query.GraphResultNode) anyerror!f64 {
        const self: *NodeScoring = @ptrCast(@alignCast(@constCast(ctx)));
        const edges = node.path_edges orelse &.{};
        const path = node.path orelse &.{};
        defer _ = self.node_arena.reset(.retain_capacity);
        return self.scorer.score(self.node_arena.allocator(), .{
            .depth = node.depth,
            .path_cost = node.distance,
            .edge_weight = if (edges.len > 0) edges[edges.len - 1].weight else null,
            .seed_score = if (path.len > 0) self.seeds.get(path[0]) else null,
        });
    }
};

test "api query contract traverse scores use fixed rules or a pure expression" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();

    var path_cost = try Scorer.init(a, try parse(a, .{ .string = "path_cost" }));
    defer path_cost.deinit();
    try std.testing.expectApproxEqAbs(@as(f64, 0.25), try path_cost.score(scratch, .{ .depth = 1, .path_cost = 3 }), 1e-9);
    var depth = try Scorer.init(a, try parse(a, .{ .string = "inverse_depth" }));
    defer depth.deinit();
    try std.testing.expectApproxEqAbs(@as(f64, 1.0 / 3.0), try depth.score(scratch, .{ .depth = 2, .path_cost = 9 }), 1e-9);

    // seed_score / (1 + depth)
    const expression = try std.json.parseFromSlice(V, a,
        \\{"expression":{"divide":[{"field":"_traverse.seed_score"},{"add":[{"literal":1},{"field":"_traverse.depth"}]}]}}
    , .{});
    defer expression.deinit();
    var custom = try Scorer.init(a, try parse(a, expression.value));
    defer custom.deinit();
    try std.testing.expectApproxEqAbs(@as(f64, 2.0), try custom.score(scratch, .{ .depth = 1, .path_cost = 1, .seed_score = 4 }), 1e-9);
    // Without paths the seed score is null, which scores 0.
    try std.testing.expectEqual(@as(f64, 0), try custom.score(scratch, .{ .depth = 1, .path_cost = 1 }));

    for ([_][]const u8{
        \\"closest"
        ,
        \\{"expression":{"field":"body"}}
        ,
        \\{"expression":{"field":"_traverse.cost"}}
        ,
        \\{"expression":{"literal":1},"extra":true}
        ,
    }) |text| {
        const bad = try std.json.parseFromSlice(V, a, text, .{});
        defer bad.deinit();
        try std.testing.expectError(error.InvalidQueryRequest, parse(a, bad.value));
    }
}

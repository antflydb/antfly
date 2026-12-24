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

//! Lower a segment of late-bound backend calls. The result of a node is
//! a dependency token for its entire result tuple. Device tensors, weights,
//! shapes and host arguments belong to the current invocation. Only the
//! dependency graph can survive a rebind.
const std = @import("std");
const Builder = @import("builder.zig").Builder;
const Graph = @import("graph.zig").Graph;
const ir = @import("node.zig");
const Shape = @import("shape.zig").Shape;
const dce = @import("passes/dce.zig");
const Allocator = std.mem.Allocator;
const Id = ir.NodeId;
pub const external = ir.null_node;

pub const Instruction = std.meta.Tag(ir.OpCode);
// A result index identifies one tensor of a multi-output call. Opaque
// tuples still share a single dependency token.
const Edge = struct { call: Id, port: u32 };
fn portOf(source: anytype, i: usize, j: usize) u32 {
    if (comptime @hasDecl(@TypeOf(source), "port")) return source.port(i, j);
    return 0;
}
const Entry = struct {
    results: u8 = 1,
    instruction: Instruction = .fused_backend_call,
    opcode: u32,
    count: u32,
    root: bool,
    live: bool = false,
    // In compact execution order. A single-use producer can fuse directly.
    consumer: Id = external,
};

pub const Schedule = struct {
    entries: []Entry,
    edges: []Edge,
    live: usize,

    pub fn deinit(self: *Schedule, a: Allocator) void {
        a.free(self.entries);
        a.free(self.edges);
        self.* = undefined;
    }

    pub fn clone(self: Schedule, a: Allocator) !Schedule {
        const entries = try a.dupe(Entry, self.entries);
        errdefer a.free(entries);
        return .{ .entries = entries, .edges = try a.dupe(Edge, self.edges), .live = self.live };
    }

    pub fn matches(self: Schedule, source: anytype) bool {
        if (source.len() != self.entries.len) return false;
        var cursor: usize = 0;
        for (self.entries, 0..) |entry, i| {
            if (entry.opcode != source.opcode(i) or entry.root != source.root(i) or entry.count != source.count(i)) return false;
            for (self.edges[cursor..][0..entry.count], 0..) |edge, j| if (edge.call != source.producer(i, j) or edge.port != portOf(source, i, j)) return false;
            cursor += entry.count;
        }
        return true;
    }
};

/// Preserve submission order even between independent effect roots.
/// The graph's four inline operands are sufficient for arbitrary fan-in
/// by chaining dependency joins. Joins never dispatch a backend kernel.
pub fn compile(a: Allocator, scratch: Allocator, source: anytype) !Schedule {
    const n = source.len();
    if (n >= external) return error.TooManyCalls;
    const entries = try a.alloc(Entry, n);
    errdefer a.free(entries);
    var total: usize = 0;
    var max_operands: usize = 0;
    for (entries, 0..) |*entry, i| {
        const count = std.math.cast(u32, source.count(i)) orelse return error.TooManyOperands;
        total = try std.math.add(usize, total, count);
        max_operands = @max(max_operands, count);
        entry.* = .{ .opcode = source.opcode(i), .root = source.root(i), .count = count };
    }
    const edges = try a.alloc(Edge, total);
    errdefer a.free(edges);
    var g = Graph.init(scratch);
    defer g.deinit();
    try g.nodes.ensureTotalCapacityPrecise(scratch, n);
    const ids = try scratch.alloc(Id, n);
    defer scratch.free(ids);
    const workspace = try scratch.alloc(Id, max_operands);
    defer scratch.free(workspace);
    var cursor: usize = 0;
    for (entries, 0..) |*entry, i| {
        var call = ir.Node{ .op = .{ .fused_backend_call = .{ .slot = @intCast(i), .opcode = entry.opcode } }, .output_shape = Shape.init(.u8, &.{}) };
        const operands = workspace[0..entry.count];
        var typed = true;
        for (edges[cursor..][0..entry.count], operands, 0..) |*edge, *operand, j| {
            const from = source.producer(i, j);
            edge.* = .{ .call = from, .port = portOf(source, i, j) };
            operand.* = external;
            if (from != external) {
                if (from >= i) return error.InvalidExecutionSchedule;
                if (entries[from].results > 1 and edge.port >= entries[from].results) return error.InvalidExecutionSchedule;
                operand.* = ids[from] + if (entries[from].results > 1) edge.port else 0;
            } else if (comptime @hasDecl(@TypeOf(source), "binding")) {
                if (source.binding(i, j)) |shape| {
                    var name: [48]u8 = undefined;
                    var builder = Builder.init(&g);
                    operand.* = try builder.parameter(try std.fmt.bufPrint(&name, "arg_{d}_{d}", .{ i, j }), shape);
                }
            }
            if (operand.* == external or g.node(operand.*).op == .fused_backend_call) typed = false;
        }
        cursor += entry.count;
        // An ordered group can expand to adjacent semantic nodes while
        // retaining one backend dispatch. Root every lane so all inputs
        // remain live even when only part of the tuple escapes.
        if (comptime @hasDecl(@TypeOf(source), "expand")) {
            if (typed and entry.root and entry.count >= 2) {
                const first = g.nodeCount();
                if (try source.expand(&g, i, operands)) {
                    entry.results = std.math.cast(u8, g.nodeCount() - first) orelse return error.TooManyOperands;
                    if (entry.results < 2) return error.InvalidExecutionSchedule;
                    ids[i] = @intCast(first);
                    entry.instruction = std.meta.activeTag(g.node(ids[i]).op);
                    for (first..g.nodeCount()) |id| try g.markOutput(@intCast(id));
                    continue;
                }
            }
        }
        for (operands) |operand| {
            if (operand == external) continue;
            if (call.num_inputs == call.inputs.len) {
                var join = call;
                join.op.fused_backend_call.slot = external;
                call.inputs = @splat(external);
                call.inputs[0] = try g.addNode(join);
                call.num_inputs = 1;
            }
            call.inputs[call.num_inputs] = operand;
            call.num_inputs += 1;
        }
        // A semantic lowering must account for every input. Otherwise
        // preserve an opaque call, including its full dependency set.
        if (comptime @hasDecl(@TypeOf(source), "lower")) {
            if (typed and entry.count == call.num_inputs) try source.lower(&g, i, &call);
        }
        entry.instruction = std.meta.activeTag(call.op);
        ids[i] = try g.addNode(call);
        if (call.op == .parameter) try g.parameters.append(scratch, ids[i]);
        if (entry.root) try g.markOutput(ids[i]);
    }
    const reachable = try dce.computeReachable(scratch, &g);
    defer scratch.free(reachable);
    var live: usize = 0;
    cursor = 0;
    for (entries, ids) |*entry, id| {
        entry.live = reachable[id];
        if (entry.live) {
            for (edges[cursor..][0..entry.count]) |src| if (src.call != external) {
                entries[src.call].consumer = @intCast(live);
            };
            live += 1;
        }
        cursor += entry.count;
    }
    return .{ .entries = entries, .edges = edges, .live = live };
}

test "backend schedule handles repeated operands, external bindings and large fan-in" {
    const Source = struct {
        output: bool = false,
        edges: [7]Id = .{ 0, 1, 2, 3, external, 4, 1 },
        pub fn len(_: @This()) usize {
            return 7;
        }
        pub fn opcode(_: @This(), i: usize) u32 {
            return @intCast(i);
        }
        pub fn root(s: @This(), i: usize) bool {
            return i == 6 or (i == 5 and s.output);
        }
        pub fn count(_: @This(), i: usize) usize {
            return if (i == 6) 7 else 0;
        }
        pub fn producer(s: @This(), _: usize, j: usize) Id {
            return s.edges[j];
        }
    };
    const a = std.testing.allocator;
    var s = Source{};
    var schedule = try compile(a, a, s);
    defer schedule.deinit(a);
    try std.testing.expect(schedule.matches(s));
    try std.testing.expectEqual(6, schedule.live);
    try std.testing.expect(!schedule.entries[5].live);
    try std.testing.expectEqual(5, schedule.entries[1].consumer);
    s.output = true;
    try std.testing.expect(!schedule.matches(s));
    s.output = false;
    s.edges[1] = 5;
    try std.testing.expect(!schedule.matches(s));
    s.edges[1] = 6;
    try std.testing.expectError(error.InvalidExecutionSchedule, compile(a, a, s));
}

test "tensor groups bind each output port and preserve an unread sibling's operands" {
    const Fixture = struct {
        port_id: u32 = 1,
        pub fn len(_: @This()) usize {
            return 7;
        }
        pub fn opcode(_: @This(), i: usize) u32 {
            return @intCast(i);
        }
        pub fn root(_: @This(), i: usize) bool {
            return i >= 5;
        }
        pub fn count(_: @This(), i: usize) usize {
            return if (i == 5) 5 else if (i == 6) 1 else 0;
        }
        pub fn producer(_: @This(), i: usize, j: usize) Id {
            return if (i == 6) 5 else @intCast(j);
        }
        pub fn port(s: @This(), i: usize, _: usize) u32 {
            return if (i == 6) s.port_id else 0;
        }
        pub fn lower(_: @This(), _: *Graph, i: usize, node: *ir.Node) !void {
            if (i == 6) {
                try std.testing.expectEqual(6, node.inputs[0]);
                node.op = .{ .fused_relu = {} };
            } else node.op = .{ .fused_from_float32 = {} };
        }
        pub fn expand(_: @This(), g: *Graph, i: usize, args: []const Id) !bool {
            if (i != 5) return false;
            for (0..2) |k| _ = try g.addNode(.{ .op = .{ .fused_linear = .{ .rows = 1, .in_dim = 1, .out_dim = 1 } }, .inputs = .{ args[0], args[1 + k * 2], args[2 + k * 2], external }, .num_inputs = 3, .output_shape = Shape.init(.f32, &.{ 1, 1 }) });
            return true;
        }
    };
    const a = std.testing.allocator;
    var s = Fixture{};
    var plan = try compile(a, a, s);
    defer plan.deinit(a);
    try std.testing.expectEqual(7, plan.live);
    try std.testing.expectEqual(2, plan.entries[5].results);
    try std.testing.expectEqual(Instruction.fused_relu, plan.entries[6].instruction);
    s.port_id = 0;
    try std.testing.expect(!plan.matches(s));
    s.port_id = 2;
    try std.testing.expectError(error.InvalidExecutionSchedule, compile(a, a, s));
}

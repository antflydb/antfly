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

// Common Subexpression Elimination (CSE) pass.
//
// Walks the graph in topological order. For each node, computes a hash
// of (opcode + attributes, resolved inputs). If an identical node was
// already seen, redirects the duplicate to the original.
//
// Does NOT deduplicate parameter or constant nodes (parameters are
// unique by name, constants may have been intentionally duplicated for
// readability).
//
// Run after constant folding and fusion for best results — those passes
// may create new duplicate patterns.

const std = @import("std");
const graph_mod = @import("../graph.zig");
const node_mod = @import("../node.zig");
const shape_mod = @import("../shape.zig");

const Graph = graph_mod.Graph;
const Node = node_mod.Node;
const NodeId = node_mod.NodeId;
const null_node = node_mod.null_node;
const OpCode = node_mod.OpCode;
const Shape = shape_mod.Shape;

pub const CseResult = struct {
    graph: Graph,
    /// old_id -> new_id mapping. Caller must free.
    id_map: []NodeId,
    /// Number of nodes eliminated.
    num_eliminated: u32,

    pub fn deinit(self: *CseResult) void {
        const allocator = self.graph.allocator;
        self.graph.deinit();
        allocator.free(self.id_map);
    }
};

/// Share pure reverse-mode expressions without renumbering forward cut
/// points or returning aliased gradient handles. Rewrite only consumer
/// edges. Ordinary reachability analysis skips the unused producers.
/// Invoke before planning scratch and never across checkpoint replays.
pub fn shareAdjoints(a: std.mem.Allocator, graph: *Graph, first: NodeId) !void {
    if (first > graph.nodeCount()) return error.InvalidTrainingGraph;
    const redirects = try a.alloc(NodeId, graph.nodeCount() - first);
    defer a.free(redirects);
    var seen = std.AutoHashMapUnmanaged(u64, NodeId).empty;
    defer seen.deinit(a);
    for (graph.nodes.items[first..], first..) |*n, i| {
        const id: NodeId = @intCast(i);
        redirects[i - first] = id;
        for (n.inputs[0..n.num_inputs]) |*src| {
            if (src.* == null_node or src.* < first) continue;
            if (src.* >= id) return error.InvalidTrainingGraph;
            src.* = redirects[src.* - first];
        }
        if (n.vjp_alternate != null_node) continue;
        // Only operations with fully typed, deterministic attributes.
        // Explicit parameter, seed and device-specific nodes stay distinct.
        switch (n.op) {
            inline .neg,
            .sqrt,
            .rsqrt,
            .exp,
            .log,
            .tanh,
            .add,
            .sub,
            .mul,
            .div,
            .reduce_sum,
            .reduce_mean,
            .transpose,
            .reshape,
            .broadcast_in_dim,
            .dot_general,
            => |attrs, tag| {
                var hash = std.hash.Wyhash.init(0xa7b3c1d9);
                std.hash.autoHash(&hash, tag);
                if (@TypeOf(attrs) != void) std.hash.autoHash(&hash, attrs);
                std.hash.autoHash(&hash, n.output_shape);
                hash.update(std.mem.sliceAsBytes(n.getInputs()));
                const entry = try seen.getOrPut(a, hash.final());
                if (!entry.found_existing) {
                    entry.value_ptr.* = id;
                    continue;
                }
                const previous = graph.node(entry.value_ptr.*);
                if (previous.op != tag or !std.meta.eql(previous.output_shape, n.output_shape) or
                    !std.mem.eql(NodeId, previous.getInputs(), n.getInputs())) continue;
                if (@TypeOf(attrs) != void and !std.meta.eql(@field(previous.op, @tagName(tag)), attrs)) continue;
                redirects[i - first] = entry.value_ptr.*;
            },
            else => {},
        }
    }
}

/// Apply CSE to the graph.
/// Returns a new graph with duplicate subexpressions eliminated.
pub fn eliminate(allocator: std.mem.Allocator, graph: *const Graph) !CseResult {
    const count = graph.nodeCount();
    if (count == 0) return .{
        .graph = Graph.init(allocator),
        .id_map = try allocator.alloc(NodeId, 0),
        .num_eliminated = 0,
    };

    const redirect = try allocator.alloc(NodeId, count);
    defer allocator.free(redirect);
    for (0..count) |i| redirect[i] = @intCast(i);

    var num_eliminated: u32 = 0;

    // Hash map: node_hash -> first node with that hash.
    var seen = std.AutoHashMapUnmanaged(u64, NodeId).empty;
    defer seen.deinit(allocator);

    for (0..count) |i| {
        const id: NodeId = @intCast(i);
        const n = graph.node(id);

        // Don't deduplicate parameters or constants.
        switch (n.op) {
            .parameter, .constant, .fused_backend_call => continue,
            else => {},
        }

        // Hash: opcode bytes + resolved input IDs.
        const h = nodeHash(n, redirect);

        const entry = try seen.getOrPut(allocator, h);
        if (entry.found_existing) {
            // Verify it's a true match (not just a hash collision).
            const existing_id = entry.value_ptr.*;
            if (nodesEqual(graph, existing_id, id, redirect)) {
                redirect[i] = existing_id;
                num_eliminated += 1;
                continue;
            }
            // Hash collision — keep both. The first one wins the slot;
            // the second is not deduplicated. This is conservative but
            // correct, and collisions are rare with 64-bit hashes.
        } else {
            entry.value_ptr.* = id;
        }
    }

    const result = try rebuild(allocator, graph, redirect, num_eliminated);
    return result;
}

// ── Hashing ───────────────────────────────────────────────────────────

/// Hashes a value through its defined parts only: a tagged union's active
/// tag and payload, a struct's fields, an array's elements. The bytes of a
/// union past its active payload and a struct's padding are undefined, so
/// hashing the raw bytes made equal ops hash apart and CSE nondeterministic.
/// Floats hash by bit pattern; pointers and slices by address, as
/// `std.meta.eql` compares them.
fn hashValue(h: *std.hash.Wyhash, value: anytype) void {
    const T = @TypeOf(value);
    switch (@typeInfo(T)) {
        .@"struct" => |info| inline for (info.field_names) |name| hashValue(h, @field(value, name)),
        .@"union" => |info| {
            if (info.tag_type == null) @compileError("CSE cannot hash an untagged union: " ++ @typeName(T));
            std.hash.autoHash(h, std.meta.activeTag(value));
            switch (value) {
                inline else => |payload| hashValue(h, payload),
            }
        },
        .array => for (value) |element| hashValue(h, element),
        .optional => if (value) |inner| {
            std.hash.autoHash(h, true);
            hashValue(h, inner);
        } else std.hash.autoHash(h, false),
        .float => std.hash.autoHash(h, @as(@Int(.unsigned, @bitSizeOf(T)), @bitCast(value))),
        .pointer => |info| if (info.size == .slice) {
            std.hash.autoHash(h, @intFromPtr(value.ptr));
            std.hash.autoHash(h, value.len);
        } else std.hash.autoHash(h, @intFromPtr(value)),
        else => std.hash.autoHash(h, value),
    }
}

fn nodeHash(n: *const Node, redirect: []const NodeId) u64 {
    var h = std.hash.Wyhash.init(0xa7b3c1d9);

    // Hash the opcode (tag + payload bytes).
    if (n.op == .fused_training) {
        // The unused part of a tagged union is undefined. Hash only the
        // active discriminator and its typed result for training regions.
        std.hash.autoHash(&h, n.op.fused_training);
        std.hash.autoHash(&h, n.output_shape);
    } else hashValue(&h, n.op);

    // Hash resolved inputs.
    for (n.getInputs()) |inp| {
        const resolved = resolve(redirect, inp);
        h.update(std.mem.asBytes(&resolved));
    }

    return h.final();
}

fn nodesEqual(graph: *const Graph, a_id: NodeId, b_id: NodeId, redirect: []const NodeId) bool {
    const a = graph.node(a_id);
    const b = graph.node(b_id);

    // Same opcode (tag + attributes)?
    if (a.op == .fused_training or b.op == .fused_training) {
        if (a.op != .fused_training or b.op != .fused_training or
            a.op.fused_training != b.op.fused_training or !std.meta.eql(a.output_shape, b.output_shape)) return false;
    } else if (!std.meta.eql(a.op, b.op)) return false;

    // Same number of inputs?
    if (a.num_inputs != b.num_inputs) return false;

    // Same resolved inputs?
    for (0..a.num_inputs) |i| {
        if (resolve(redirect, a.inputs[i]) != resolve(redirect, b.inputs[i])) return false;
    }

    return true;
}

// ── Helpers ───────────────────────────────────────────────────────────

fn resolve(redirect: []const NodeId, id: NodeId) NodeId {
    if (id == null_node) return id;
    if (id >= redirect.len) return id;
    var cur = id;
    var depth: u32 = 0;
    while (cur < redirect.len and redirect[cur] != cur and depth < 100) : (depth += 1) {
        cur = redirect[cur];
    }
    return cur;
}

// ── Rebuild ───────────────────────────────────────────────────────────

fn rebuild(
    allocator: std.mem.Allocator,
    graph: *const Graph,
    redirect: []const NodeId,
    num_eliminated: u32,
) !CseResult {
    const count = graph.nodeCount();

    // Mark reachable from outputs.
    const reachable = try allocator.alloc(bool, count);
    defer allocator.free(reachable);
    @memset(reachable, false);

    for (graph.outputs.items) |out_id| {
        markReachable(graph, reachable, redirect, resolve(redirect, out_id));
    }

    // Build new graph with only reachable nodes.
    const id_map = try allocator.alloc(NodeId, count);
    @memset(id_map, null_node);

    var new_graph = Graph.init(allocator);
    errdefer {
        new_graph.deinit();
        allocator.free(id_map);
    }

    try new_graph.string_table.appendSlice(allocator, graph.string_table.items);
    try new_graph.constant_pool.appendSlice(allocator, graph.constant_pool.items);

    for (0..count) |i| {
        if (!reachable[i]) continue;

        const old_node = graph.node(@intCast(i));
        var new_node = old_node.*;

        for (0..new_node.num_inputs) |j| {
            const old_input = new_node.inputs[j];
            if (old_input != null_node) {
                const redir = resolve(redirect, old_input);
                new_node.inputs[j] = id_map[redir];
            }
        }

        if (new_node.vjp_alternate != null_node) {
            const redir = resolve(redirect, new_node.vjp_alternate);
            if (redir < count and reachable[redir]) {
                new_node.vjp_alternate = id_map[redir];
            } else {
                new_node.vjp_alternate = null_node;
            }
        }

        id_map[i] = try new_graph.addNode(new_node);
    }

    for (graph.outputs.items) |old_out| {
        const redir = resolve(redirect, old_out);
        try new_graph.outputs.append(allocator, id_map[redir]);
    }

    for (graph.parameters.items) |old_param| {
        const redir = resolve(redirect, old_param);
        if (id_map[redir] != null_node) {
            try new_graph.parameters.append(allocator, id_map[redir]);
        }
    }

    // External bindings follow redirects too. Representatives redirect to
    // themselves, so their final IDs remain stable during this in-place fill.
    for (0..count) |i| id_map[i] = id_map[resolve(redirect, @intCast(i))];

    return .{ .graph = new_graph, .id_map = id_map, .num_eliminated = num_eliminated };
}

fn markReachable(graph: *const Graph, reachable: []bool, redirect: []const NodeId, id: NodeId) void {
    if (id == null_node or id >= reachable.len) return;
    if (reachable[id]) return;

    reachable[id] = true;

    const n = graph.node(id);
    for (n.getInputs()) |input_id| {
        if (input_id != null_node) {
            markReachable(graph, reachable, redirect, resolve(redirect, input_id));
        }
    }

    if (n.vjp_alternate != null_node) {
        markReachable(graph, reachable, redirect, resolve(redirect, n.vjp_alternate));
    }
}

// ── Tests ─────────────────────────────────────────────────────────────

const Builder = @import("../builder.zig").Builder;

test "eliminate duplicate unary ops" {
    const allocator = std.testing.allocator;
    var g = Graph.init(allocator);
    var b = Builder.init(&g);

    // Build: gelu(x) twice — should be deduplicated.
    const x = try b.parameter("x", Shape.init(.f32, &.{ 2, 4 }));
    const g1 = try b.gelu(x);
    const g2 = try b.gelu(x);
    // Use both as outputs to keep them alive.
    try g.markOutput(g1);
    try g.markOutput(g2);

    var result = try eliminate(allocator, &g);
    defer result.deinit();
    g.deinit();

    // Two gelu calls duplicate (a) the outer fused_gelu node and (b) the
    // ~9 nodes in each gelu's vjp_alternate primitive shadow that CSE
    // also dedupes transitively. Assert the floor: at least the fused
    // op itself collapses and the two outputs end up identical.
    try std.testing.expect(result.num_eliminated >= 1);
    try std.testing.expectEqual(result.graph.outputs.items[0], result.graph.outputs.items[1]);
}

test "does not eliminate distinct ops" {
    const allocator = std.testing.allocator;
    var g = Graph.init(allocator);
    var b = Builder.init(&g);

    // Build: gelu(x) and relu(x) — different ops, keep both.
    const x = try b.parameter("x", Shape.init(.f32, &.{ 2, 4 }));
    const g1 = try b.gelu(x);
    const r1 = try b.relu(x);
    try g.markOutput(g1);
    try g.markOutput(r1);

    var result = try eliminate(allocator, &g);
    defer result.deinit();
    g.deinit();

    try std.testing.expectEqual(@as(u32, 0), result.num_eliminated);
    try std.testing.expect(result.graph.outputs.items[0] != result.graph.outputs.items[1]);
}

test "eliminate duplicate binary ops" {
    const allocator = std.testing.allocator;
    var g = Graph.init(allocator);
    var b = Builder.init(&g);

    const x = try b.parameter("x", Shape.init(.f32, &.{4}));
    const y = try b.parameter("y", Shape.init(.f32, &.{4}));

    // Two identical adds of the same inputs.
    const a1 = try b.add(x, y);
    const a2 = try b.add(x, y);
    try g.markOutput(a1);
    try g.markOutput(a2);

    var result = try eliminate(allocator, &g);
    defer result.deinit();
    g.deinit();

    try std.testing.expectEqual(@as(u32, 1), result.num_eliminated);
    try std.testing.expectEqual(result.graph.outputs.items[0], result.graph.outputs.items[1]);
}

test "does not eliminate parameters" {
    const allocator = std.testing.allocator;
    var g = Graph.init(allocator);
    var b = Builder.init(&g);

    // Two parameters with different names — should NOT be merged.
    const x = try b.parameter("x", Shape.init(.f32, &.{4}));
    const y = try b.parameter("y", Shape.init(.f32, &.{4}));
    try g.markOutput(x);
    try g.markOutput(y);

    var result = try eliminate(allocator, &g);
    defer result.deinit();
    g.deinit();

    try std.testing.expectEqual(@as(u32, 0), result.num_eliminated);
}

test "transitive dedup: same subexpression tree" {
    const allocator = std.testing.allocator;
    var g = Graph.init(allocator);
    var b = Builder.init(&g);

    const x = try b.parameter("x", Shape.init(.f32, &.{4}));
    // Build neg(gelu(x)) twice.
    const g1 = try b.gelu(x);
    const n1 = try b.neg(g1);
    const g2 = try b.gelu(x);
    const n2 = try b.neg(g2);
    try g.markOutput(n1);
    try g.markOutput(n2);

    var result = try eliminate(allocator, &g);
    defer result.deinit();
    g.deinit();

    // gelu and neg dedupe at minimum; gelu's primitive vjp_alternate
    // also has identical structure between the two copies and CSE
    // collapses those transitively.
    try std.testing.expect(result.num_eliminated >= 2);
    try std.testing.expectEqual(result.graph.outputs.items[0], result.graph.outputs.items[1]);
}

test "empty graph" {
    const allocator = std.testing.allocator;
    var g = Graph.init(allocator);

    var result = try eliminate(allocator, &g);
    defer result.deinit();
    g.deinit();

    try std.testing.expectEqual(@as(u32, 0), result.num_eliminated);
}

test "adjoint sharing preserves cut points and gradient output identity" {
    const a = std.testing.allocator;
    var g = Graph.init(a);
    defer g.deinit();
    var b = @import("../builder.zig").Builder.init(&g);
    const x = try b.parameter("x", Shape.init(.f32, &.{ 2, 2 }));
    const y = try b.mul(x, x);
    const first = g.nodeCount();
    const left = try b.mul(x, x);
    const right = try b.mul(x, x);
    const p = try b.reduceSum(left, &.{0});
    const q = try b.reduceSum(right, &.{0});
    const r = try b.reduceSum(right, &.{1});
    const sum = try b.add(q, r);
    try g.markOutput(p);
    try g.markOutput(q);
    try g.markOutput(sum);
    try shareAdjoints(a, &g, first);
    try std.testing.expectEqualSlices(NodeId, &.{ p, q, sum }, g.outputs.items);
    try std.testing.expectEqualSlices(NodeId, &.{ p, r }, g.node(sum).getInputs());
    try std.testing.expectEqual(left, g.node(q).inputs[0]);
    try std.testing.expect(left != y);
}

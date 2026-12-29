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

//! Compile the immutable forward DAG before appending any adjoint nodes.
//! Scalar losses and externally seeded objectives share this schedule.
const std = @import("std");
const Graph = @import("graph.zig").Graph;
const NodeId = @import("node.zig").NodeId;
const nil = @import("node.zig").null_node;
const A = std.mem.Allocator;

pub const ReversePlan = struct {
    order: []const NodeId,
    needed: []const bool,
    pub fn compile(a: A, g: *const Graph, wrt: []const NodeId) !ReversePlan {
        const order = try forwardTopologicalOrder(a, g, g.nodeCount());
        errdefer a.free(order);
        return .{ .order = order, .needed = try mark(a, g, order, wrt) };
    }
    pub fn deinit(plan: ReversePlan, a: A) void {
        a.free(plan.order);
        a.free(plan.needed);
    }
    // Reuse the same order to check whether detached cotangents leaked
    // into forward computations. No second consumer table is required.
    pub fn dependencies(plan: ReversePlan, a: A, g: *const Graph, roots: []const NodeId) ![]bool {
        if (g.nodeCount() != plan.order.len) return error.InvalidAutodiffGraphInput;
        return mark(a, g, plan.order, roots);
    }
    fn mark(a: A, g: *const Graph, order: []const NodeId, roots: []const NodeId) ![]bool {
        const mask = try a.alloc(bool, order.len);
        errdefer a.free(mask);
        @memset(mask, false);
        for (roots) |root| {
            if (root == nil) continue;
            if (root >= mask.len) return error.InvalidAutodiffGraphInput;
            mask[root] = true;
        }
        for (order) |id| {
            for (g.node(id).getInputs()) |input| if (mask[input]) {
                mask[id] = true;
                break;
            };
        }
        return mask;
    }
    pub fn reverse(plan: ReversePlan) Cursor {
        return .{ .plan = plan, .remaining = plan.order.len };
    }
    pub const Cursor = struct {
        plan: ReversePlan,
        remaining: usize,
        // Adjoints become live as downstream operators publish gradients.
        pub fn next(cursor: *Cursor, adjoints: []const NodeId) ?NodeId {
            std.debug.assert(adjoints.len == cursor.plan.order.len);
            while (cursor.remaining != 0) {
                cursor.remaining -= 1;
                const id = cursor.plan.order[cursor.remaining];
                if (cursor.plan.needed[id] and adjoints[id] != nil) return id;
            }
            return null;
        }
    };
};

/// Return an input-before-consumer ordering of the immutable forward graph.
/// Kahn's algorithm makes the ordering independent of NodeId assignment and
/// rejects malformed cyclic forward graphs rather than silently dropping a
/// gradient path. Complexity is O(V + E).
fn forwardTopologicalOrder(
    allocator: std.mem.Allocator,
    graph: *const Graph,
    forward_count: u32,
) ![]NodeId {
    const node_count: usize = forward_count;
    const consumer_counts = try allocator.alloc(usize, node_count);
    defer allocator.free(consumer_counts);
    @memset(consumer_counts, 0);

    const in_degree = try allocator.alloc(usize, node_count);
    defer allocator.free(in_degree);
    @memset(in_degree, 0);

    var edge_count: usize = 0;
    for (0..node_count) |consumer_index| {
        for (graph.node(@intCast(consumer_index)).getInputs()) |input| {
            if (input >= forward_count) return error.InvalidAutodiffGraphInput;
            consumer_counts[input] = std.math.add(usize, consumer_counts[input], 1) catch
                return error.GraphTooLarge;
            in_degree[consumer_index] = std.math.add(usize, in_degree[consumer_index], 1) catch
                return error.GraphTooLarge;
            edge_count = std.math.add(usize, edge_count, 1) catch return error.GraphTooLarge;
        }
    }

    const offsets_len = std.math.add(usize, node_count, 1) catch return error.GraphTooLarge;
    const offsets = try allocator.alloc(usize, offsets_len);
    defer allocator.free(offsets);
    offsets[0] = 0;
    for (consumer_counts, 0..) |count, node_index| {
        offsets[node_index + 1] = std.math.add(usize, offsets[node_index], count) catch
            return error.GraphTooLarge;
    }

    const next_slot = try allocator.dupe(usize, offsets[0..node_count]);
    defer allocator.free(next_slot);
    const consumers = try allocator.alloc(NodeId, edge_count);
    defer allocator.free(consumers);
    for (0..node_count) |consumer_index| {
        for (graph.node(@intCast(consumer_index)).getInputs()) |input| {
            consumers[next_slot[input]] = @intCast(consumer_index);
            next_slot[input] += 1;
        }
    }

    var ready = std.ArrayListUnmanaged(NodeId).empty;
    defer ready.deinit(allocator);
    for (in_degree, 0..) |degree, node_index| {
        if (degree == 0) try ready.append(allocator, @intCast(node_index));
    }

    const order = try allocator.alloc(NodeId, node_count);
    errdefer allocator.free(order);
    var emitted: usize = 0;
    var ready_head: usize = 0;
    while (ready_head < ready.items.len) : (ready_head += 1) {
        const dependency = ready.items[ready_head];
        order[emitted] = dependency;
        emitted += 1;

        for (consumers[offsets[dependency]..offsets[dependency + 1]]) |consumer| {
            std.debug.assert(in_degree[consumer] > 0);
            in_degree[consumer] -= 1;
            if (in_degree[consumer] == 0) try ready.append(allocator, consumer);
        }
    }

    if (emitted != node_count) return error.AutodiffGraphCycle;
    return order;
}

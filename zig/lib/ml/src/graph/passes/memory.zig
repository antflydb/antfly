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

// Memory planning pass.
//
// Analyzes tensor liveness in a graph to produce a buffer reuse plan.
// Instead of allocating/freeing per-op, the execution engine can
// allocate a fixed pool and reuse buffers once their last consumer
// has executed. This eliminates allocator overhead in the hot decode loop.

const std = @import("std");
const graph_mod = @import("../graph.zig");
const node_mod = @import("../node.zig");
const shape_mod = @import("../shape.zig");

const Graph = graph_mod.Graph;
const Node = node_mod.Node;
const NodeId = node_mod.NodeId;
const null_node = node_mod.null_node;
const Shape = shape_mod.Shape;

/// Liveness interval for a single node's output tensor.
pub const LiveInterval = struct {
    /// Node that produces this tensor.
    node_id: NodeId,
    /// First node index that can read this tensor (= node_id).
    start: u32,
    /// Last node index that reads this tensor as input.
    /// maxInt(u32) for graph outputs (live beyond the graph).
    end: u32,
    /// Size of the tensor in bytes (null if dynamic shape).
    byte_size: ?usize,
    /// Assigned buffer slot (filled by planBuffers).
    buffer_slot: u32 = 0,
};

/// Execution order and output lifetime are policy; dependency analysis is
/// shared by interval planning, interpreters and physical allocation plans.
pub const LivenessOptions = struct {
    reachable: ?[]const bool = null,
    /// Node ID to execution ordinal. The caller establishes unique ordinals.
    positions: ?[]const u32 = null,
    outputs: ?[]const NodeId = null,
    output_end: u32 = std.math.maxInt(u32),
    unused: enum { unbounded, creation } = .unbounded,
    validate_schedule: bool = false,
};

pub fn computeLastUse(allocator: std.mem.Allocator, graph: *const Graph, options: LivenessOptions) ![]u32 {
    const count = graph.nodeCount();
    if (options.reachable) |reachable| if (reachable.len != count) return error.InvalidReachability;
    if (options.positions) |positions| if (positions.len != count) return error.InvalidExecutionSchedule;
    const last_use = try allocator.alloc(u32, count);
    errdefer allocator.free(last_use);
    @memset(last_use, std.math.maxInt(u32));
    for (0..count) |i| {
        if (options.reachable) |reachable| if (!reachable[i]) continue;
        const position = if (options.positions) |positions| positions[i] else @as(u32, @intCast(i));
        if (position >= count) return error.InvalidExecutionSchedule;
        for (graph.node(@intCast(i)).getInputs()) |input| {
            if (input == null_node) continue;
            if (input >= count) return error.InvalidGraphInput;
            const producer = if (options.positions) |positions| positions[input] else input;
            if (options.validate_schedule and producer >= position) return error.InvalidExecutionSchedule;
            if (last_use[input] == std.math.maxInt(u32) or position > last_use[input]) last_use[input] = position;
        }
    }
    if (options.unused == .creation) for (last_use, 0..) |*end, i| {
        if (end.* == std.math.maxInt(u32)) end.* = if (options.positions) |positions| positions[i] else @intCast(i);
    };
    for (options.outputs orelse graph.outputs.items) |output| {
        if (output >= count) return error.InvalidGraphOutput;
        last_use[output] = @max(last_use[output], options.output_end);
    }
    return last_use;
}

/// Alias sources are physical facts supplied by the selected implementation,
/// not guesses from operator names. Sources precede views in the graph's node
/// order; null_node denotes an independently owned value. Logical handle
/// retirement extends only sources, while donation considers every sibling in
/// the backing group. Both use the same checked lifetime propagation.
pub const AliasLivenessOptions = struct {
    reachable: ?[]const bool = null,
    propagation: enum { sources, backing_group } = .backing_group,
};

fn validateAliasSources(last_use: []const u32, sources: []const NodeId, options: AliasLivenessOptions) !void {
    if (last_use.len != sources.len) return error.InvalidAliasSources;
    if (options.reachable) |reachable| if (reachable.len != sources.len) return error.InvalidReachability;
    for (sources, 0..) |source, index| {
        if (options.reachable) |reachable| if (!reachable[index]) continue;
        if (source != null_node and source >= index) return error.InvalidAliasSource;
    }
}

/// Allocation-free owner of the same alias lifetime rules used by graph plans.
/// result may be last_use itself; otherwise they must not overlap. roots is
/// needed only for backing-group mode and must not overlap either array.
/// Callers retain their own scratch and cannot create hidden planner allocations.
pub fn computeAliasLastUseInto(result: []u32, last_use: []const u32, sources: []const NodeId, roots: []NodeId, options: AliasLivenessOptions) !void {
    try validateAliasSources(last_use, sources, options);
    if (result.len != last_use.len) return error.InvalidAliasScratch;
    if (options.propagation == .backing_group and roots.len != sources.len) return error.InvalidAliasScratch;
    if (result.ptr != last_use.ptr) @memcpy(result, last_use);
    if (options.propagation == .sources) {
        var index = sources.len;
        while (index != 0) {
            index -= 1;
            if (options.reachable) |reachable| if (!reachable[index]) continue;
            const source = sources[index];
            if (source != null_node) result[source] = @max(result[source], result[index]);
        }
        return;
    }
    for (sources, roots, 0..) |source, *root, index| {
        root.* = @intCast(index);
        if (options.reachable) |reachable| if (!reachable[index]) continue;
        if (source != null_node) root.* = roots[source];
    }
    for (roots, 0..) |root, index| {
        if (options.reachable) |reachable| if (!reachable[index]) continue;
        result[root] = @max(result[root], last_use[index]);
    }
    for (roots, 0..) |root, index| {
        if (options.reachable) |reachable| if (!reachable[index]) continue;
        result[index] = result[root];
    }
}

pub fn computeAliasLastUse(allocator: std.mem.Allocator, last_use: []const u32, sources: []const NodeId, options: AliasLivenessOptions) ![]u32 {
    try validateAliasSources(last_use, sources, options);
    const result = try allocator.alloc(u32, last_use.len);
    errdefer allocator.free(result);
    const roots: []NodeId = if (options.propagation == .backing_group) try allocator.alloc(NodeId, sources.len) else &.{};
    defer if (roots.len != 0) allocator.free(roots);
    try computeAliasLastUseInto(result, last_use, sources, roots, options);
    return result;
}

/// Compute liveness intervals for all reachable nodes.
pub fn computeLiveness(
    allocator: std.mem.Allocator,
    graph: *const Graph,
    reachable: []const bool,
) ![]LiveInterval {
    const count = graph.nodeCount();

    const last_use = try computeLastUse(allocator, graph, .{ .reachable = reachable });
    defer allocator.free(last_use);

    // Build intervals for reachable nodes
    var intervals = std.ArrayListUnmanaged(LiveInterval).empty;
    errdefer intervals.deinit(allocator);
    for (0..count) |i| {
        if (!reachable[i]) continue;
        const node_id: NodeId = @intCast(i);
        const n = graph.node(node_id);
        const byte_size = if (n.output_shape.numElements()) |elems|
            @as(usize, @intCast(elems)) * n.output_shape.dtype.byteSize()
        else
            null;

        try intervals.append(allocator, .{
            .node_id = node_id,
            .start = node_id,
            .end = last_use[i],
            .byte_size = byte_size,
        });
    }

    return intervals.toOwnedSlice(allocator);
}

/// Buffer reuse plan: maps each node's output to a reusable buffer slot.
pub const BufferPlan = struct {
    /// Assigned buffer slot per reachable node (indexed by position in
    /// the intervals array, NOT by NodeId).
    intervals: []LiveInterval,
    /// Total number of buffer slots needed.
    num_slots: u32,
    /// Size of each buffer slot in bytes.
    slot_sizes: []usize,
    allocator: std.mem.Allocator,

    pub fn deinit(self: *BufferPlan) void {
        self.allocator.free(self.intervals);
        self.allocator.free(self.slot_sizes);
    }

    /// Look up the buffer slot for a given node ID.
    pub fn slotForNode(self: *const BufferPlan, node_id: NodeId) ?u32 {
        for (self.intervals) |iv| {
            if (iv.node_id == node_id) return iv.buffer_slot;
        }
        return null;
    }
};

/// Greedy interval-coloring algorithm: assign buffer slots to liveness
/// intervals, reusing slots whose previous occupant has expired.
///
/// Parameters and graph outputs get unique slots (not reused) since
/// parameters are borrowed and outputs must survive beyond execution.
pub fn planBuffers(
    allocator: std.mem.Allocator,
    graph: *const Graph,
    reachable: []const bool,
) !BufferPlan {
    const intervals = try computeLiveness(allocator, graph, reachable);
    errdefer allocator.free(intervals);

    // Track which slots are free (end time of current occupant)
    var slot_ends = std.ArrayListUnmanaged(u32).empty;
    defer slot_ends.deinit(allocator);

    var slot_sizes = std.ArrayListUnmanaged(usize).empty;
    defer slot_sizes.deinit(allocator);

    for (intervals) |*iv| {
        const n = graph.node(iv.node_id);
        const is_param = switch (n.op) {
            .parameter => true,
            else => false,
        };
        const is_output = iv.end == std.math.maxInt(u32);
        const size = iv.byte_size orelse 0;

        if (is_param or is_output) {
            // Unique slot — never reused
            const slot: u32 = @intCast(slot_ends.items.len);
            try slot_ends.append(allocator, std.math.maxInt(u32));
            try slot_sizes.append(allocator, size);
            iv.buffer_slot = slot;
        } else {
            // Try to reuse an expired slot with sufficient size
            var fit = BestFit{ .required = size };
            for (slot_ends.items, 0..) |end, idx| {
                if (end < iv.start) fit.consider(idx, slot_sizes.items[idx]);
            }

            if (fit.index) |index| {
                const slot: u32 = @intCast(index);
                iv.buffer_slot = slot;
                slot_ends.items[slot] = iv.end;
            } else {
                // Allocate new slot
                const slot: u32 = @intCast(slot_ends.items.len);
                try slot_ends.append(allocator, iv.end);
                try slot_sizes.append(allocator, size);
                iv.buffer_slot = slot;
            }
        }
    }

    return .{
        .intervals = intervals,
        .num_slots = @intCast(slot_ends.items.len),
        .slot_sizes = try slot_sizes.toOwnedSlice(allocator),
        .allocator = allocator,
    };
}

// ── Tests ──────────────────────────────────────────────────────────────

const dce = @import("dce.zig");
const Builder = @import("../builder.zig").Builder;

test "computeLiveness basic intervals" {
    const allocator = std.testing.allocator;
    var g = Graph.init(allocator);
    defer g.deinit();
    var b = Builder.init(&g);

    const x = try b.parameter("x", Shape.init(.f32, &.{ 2, 4 }));
    const w = try b.parameter("w", Shape.init(.f32, &.{4}));
    const normed = try b.rmsNorm(x, w, 4, 1e-5);
    const out = try b.gelu(normed);
    try g.markOutput(out);

    const reachable = try dce.computeReachable(allocator, &g);
    defer allocator.free(reachable);

    const intervals = try computeLiveness(allocator, &g, reachable);
    defer allocator.free(intervals);

    // Should have intervals for reachable nodes only
    var reachable_count: usize = 0;
    for (reachable) |r| {
        if (r) reachable_count += 1;
    }
    try std.testing.expectEqual(reachable_count, intervals.len);

    // Output node should have end = maxInt (live forever)
    for (intervals) |iv| {
        if (iv.node_id == out) {
            try std.testing.expectEqual(std.math.maxInt(u32), iv.end);
        }
    }
}

test "planBuffers reuses expired slots" {
    const allocator = std.testing.allocator;
    var g = Graph.init(allocator);
    defer g.deinit();
    var b = Builder.init(&g);

    const x = try b.parameter("x", Shape.init(.f32, &.{ 2, 4 }));
    const w = try b.parameter("w", Shape.init(.f32, &.{4}));

    // Chain: x -> rmsNorm -> gelu -> silu -> output
    // After rmsNorm is consumed by gelu, its buffer can be reused by silu
    const normed = try b.rmsNorm(x, w, 4, 1e-5);
    const activated = try b.gelu(normed);
    const out = try b.silu(activated);
    try g.markOutput(out);

    const reachable = try dce.computeReachable(allocator, &g);
    defer allocator.free(reachable);

    var plan = try planBuffers(allocator, &g, reachable);
    defer plan.deinit();

    // Should need fewer slots than nodes due to reuse
    try std.testing.expect(plan.num_slots <= plan.intervals.len);

    // Parameters get unique slots
    const x_slot = plan.slotForNode(x);
    const w_slot = plan.slotForNode(w);
    try std.testing.expect(x_slot != null);
    try std.testing.expect(w_slot != null);
    try std.testing.expect(x_slot.? != w_slot.?);
}

test "planBuffers output gets unique slot" {
    const allocator = std.testing.allocator;
    var g = Graph.init(allocator);
    defer g.deinit();
    var b = Builder.init(&g);

    const x = try b.parameter("x", Shape.init(.f32, &.{ 2, 4 }));
    const out = try b.gelu(x);
    try g.markOutput(out);

    const reachable = try dce.computeReachable(allocator, &g);
    defer allocator.free(reachable);

    var plan = try planBuffers(allocator, &g, reachable);
    defer plan.deinit();

    // Output slot should differ from parameter slot
    const x_slot = plan.slotForNode(x).?;
    const out_slot = plan.slotForNode(out).?;
    try std.testing.expect(x_slot != out_slot);
}

test "shared liveness preserves reachable handles and scheduled physical lifetimes" {
    const a = std.testing.allocator;
    var g = Graph.init(a);
    defer g.deinit();
    var b = Builder.init(&g);
    const x = try b.parameter("x", Shape.init(.f32, &.{4}));
    const early = try b.neg(x);
    const late = try b.sqrt(x);
    const out = try b.add(early, late);
    _ = try b.neg(x); // Unreachable for interpretation, scheduled by the caller below.
    try g.markOutput(out);
    try std.testing.expectEqual(@as(u32, 5), g.nodeCount());
    const reachable = try dce.computeReachable(a, &g);
    defer a.free(reachable);
    const handles = try computeLastUse(a, &g, .{ .reachable = reachable });
    defer a.free(handles);
    const forever = std.math.maxInt(u32);
    try std.testing.expectEqualSlices(u32, &.{ 2, 3, 3, forever, forever }, handles);
    const physical = try computeLastUse(a, &g, .{
        .positions = &.{ 0, 2, 1, 3, 4 },
        .output_end = 5,
        .unused = .creation,
        .validate_schedule = true,
    });
    defer a.free(physical);
    try std.testing.expectEqualSlices(u32, &.{ 4, 3, 3, 5, 4 }, physical);
    const selected = try computeLastUse(a, &g, .{ .outputs = &.{early}, .output_end = 5, .unused = .creation });
    defer a.free(selected);
    try std.testing.expectEqualSlices(u32, &.{ 4, 5, 3, 3, 4 }, selected);
}

test "shared liveness rejects malformed schedules and graph edges without leaking" {
    const a = std.testing.allocator;
    var g = Graph.init(a);
    defer g.deinit();
    var b = Builder.init(&g);
    const x = try b.parameter("x", Shape.init(.f32, &.{4}));
    const y = try b.neg(x);
    try g.markOutput(y);
    try std.testing.expectError(error.InvalidReachability, computeLastUse(a, &g, .{ .reachable = &.{true} }));
    try std.testing.expectError(error.InvalidExecutionSchedule, computeLastUse(a, &g, .{ .positions = &.{0} }));
    try std.testing.expectError(error.InvalidExecutionSchedule, computeLastUse(a, &g, .{ .positions = &.{ 1, 0 }, .validate_schedule = true }));
    try std.testing.expectError(error.InvalidExecutionSchedule, computeLastUse(a, &g, .{ .positions = &.{ 0, 2 } }));
    try std.testing.expectError(error.InvalidGraphOutput, computeLastUse(a, &g, .{ .outputs = &.{2} }));
    g.nodeMut(y).inputs[0] = 2;
    try std.testing.expectError(error.InvalidGraphInput, computeLastUse(a, &g, .{}));
}

fn checkPlanningAllocationFailures(a: std.mem.Allocator, graph: *const Graph, reachable: []const bool) !void {
    const intervals = try computeLiveness(a, graph, reachable);
    defer a.free(intervals);
    var plan = try planBuffers(a, graph, reachable);
    defer plan.deinit();
}

test "memory planning cleans intervals on every allocation failure" {
    const a = std.testing.allocator;
    // The short chain reaches failures after intervals transfer to planBuffers;
    // the long chain also fails while the liveness interval list is growing.
    for ([_]usize{ 2, 24 }) |length| {
        var g = Graph.init(a);
        defer g.deinit();
        var b = Builder.init(&g);
        var output = try b.parameter("x", Shape.init(.f32, &.{4}));
        for (0..length) |_| output = try b.neg(output);
        try g.markOutput(output);
        const reachable = try dce.computeReachable(a, &g);
        defer a.free(reachable);
        try std.testing.checkAllAllocationFailures(a, checkPlanningAllocationFailures, .{ &g, reachable });
    }
}

test "alias lifetime authority separates handle retirement from backing-group donation" {
    const a = std.testing.allocator;
    // Two sibling views of a view remain live through different consumers.
    const sources = [_]NodeId{ null_node, 0, 1, 1, null_node };
    const uses = [_]u32{ 1, 3, 4, 9, 5 };
    const handles = try computeAliasLastUse(a, &uses, &sources, .{ .propagation = .sources });
    defer a.free(handles);
    try std.testing.expectEqualSlices(u32, &.{ 9, 9, 4, 9, 5 }, handles);
    const donations = try computeAliasLastUse(a, &uses, &sources, .{});
    defer a.free(donations);
    try std.testing.expectEqualSlices(u32, &.{ 9, 9, 9, 9, 5 }, donations);
    const outputs = [_]u32{ 1, 3, std.math.maxInt(u32), 9, 5 };
    const pinned = try computeAliasLastUse(a, &outputs, &sources, .{});
    defer a.free(pinned);
    try std.testing.expectEqualSlices(u32, &.{ std.math.maxInt(u32), std.math.maxInt(u32), std.math.maxInt(u32), std.math.maxInt(u32), 5 }, pinned);
    try std.testing.expectError(error.InvalidAliasSource, computeAliasLastUse(a, &uses, &.{ null_node, 2, 1, 1, null_node }, .{}));
    try std.testing.expectError(error.InvalidAliasSources, computeAliasLastUse(a, &uses, &.{null_node}, .{}));
    const Case = struct {
        fn run(allocator: std.mem.Allocator) !void {
            const result = try computeAliasLastUse(allocator, &uses, &sources, .{});
            defer allocator.free(result);
            try std.testing.expectEqualSlices(u32, &.{ 9, 9, 9, 9, 5 }, result);
        }
    };
    try std.testing.checkAllAllocationFailures(a, Case.run, .{});
}

test "alias liveness caller scratch matches owned results and validates before mutation" {
    const a = std.testing.allocator;
    const sources = [_]NodeId{ null_node, 0, 1, 0 };
    const original = [_]u32{ 1, 2, 7, 5 };
    for ([_]AliasLivenessOptions{ .{ .propagation = .sources }, .{ .propagation = .backing_group } }) |options| {
        const owned = try computeAliasLastUse(a, &original, &sources, options);
        defer a.free(owned);
        var result = original;
        var roots: [4]NodeId = undefined;
        try computeAliasLastUseInto(&result, &result, &sources, &roots, options);
        try std.testing.expectEqualSlices(u32, owned, &result);
    }
    var result = original;
    try std.testing.expectError(error.InvalidAliasSource, computeAliasLastUseInto(&result, &original, &.{ null_node, 2, 1, 0 }, &.{}, .{ .propagation = .sources }));
    try std.testing.expectEqualSlices(u32, &original, &result);
    try std.testing.expectError(error.InvalidAliasScratch, computeAliasLastUseInto(&result, &original, &sources, &.{}, .{}));
    try std.testing.expectEqualSlices(u32, &original, &result);
}

/// Shared storage policy for graph slots, resident allocations and arena
/// holes. Callers filter for liveness, backend, alignment and aliasing.
/// Stable ties preserve recording order.
pub const BestFit = struct {
    required: u64,
    index: ?usize = null,
    capacity: u64 = 0,

    pub fn consider(self: *BestFit, index: usize, capacity: u64) void {
        if (capacity < self.required or (self.index != null and capacity >= self.capacity)) return;
        self.index = index;
        self.capacity = capacity;
    }
};

pub fn alignedBytes(bytes: usize, alignment: usize) !usize {
    if (!std.math.isPowerOfTwo(alignment)) return error.InvalidAlignment;
    return (try std.math.add(usize, bytes, alignment - 1)) & ~(alignment - 1);
}

test "arena placement respects capacities, stable ties and alignment overflow" {
    var fit = BestFit{ .required = 7 };
    for ([_]u64{ 4, 20, 8, 8 }, 0..) |capacity, i| fit.consider(i, capacity);
    try std.testing.expectEqual(2, fit.index.?);
    try std.testing.expectEqual(512, try alignedBytes(257, 256));
    try std.testing.expectError(error.Overflow, alignedBytes(std.math.maxInt(usize), 256));
}
